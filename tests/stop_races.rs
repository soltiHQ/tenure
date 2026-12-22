use std::future::{pending, ready};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};
use std::task::{Context, Wake, Waker};
use std::time::Duration;
use tenure::{StopReason, Supervisor, TaskContext};

struct Reenter(Supervisor);
impl Wake for Reenter {
    fn wake(self: Arc<Self>) {
        let mut shutdown = std::pin::pin!(self.0.shutdown(Duration::ZERO));
        let _ = shutdown
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
    }
}
#[tokio::test]
async fn shutdown_in_replace_wake_signals_before_drop() {
    let s = Supervisor::new().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let a = s
        .submit("a", move |ctx: TaskContext| {
            tx.send(ctx).unwrap();
            pending::<Result<(), ()>>()
        })
        .unwrap();
    let ctx = rx.recv().await.unwrap();
    assert!(!ctx.is_cancelled());
    let (_, mut events) = s.subscribe();
    let mut f = std::pin::pin!(events.recv());
    let w = Waker::from(Arc::new(Reenter(s.clone())));
    assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
    let seen = Arc::new(AtomicUsize::new(0));
    let at_drop = seen.clone();
    let guard = std::mem::DropGuard::new(ctx.clone(), move |ctx| {
        at_drop.store(if ctx.is_cancelled() { 2 } else { 1 }, SeqCst);
    });
    let b = s
        .replace(a.key(), a.id(), Duration::MAX, move |_: TaskContext| {
            let _ = &guard;
            ready(Ok::<_, ()>(()))
        })
        .unwrap();
    let r = b.await;
    assert_eq!(r.attempts, 0);
    assert_eq!(r.stop_reason, Some(StopReason::Shutdown));
    assert!(ctx.is_cancelled());
    assert_eq!(seen.load(SeqCst), 2);
    assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
}

struct Pause {
    entered: tokio::sync::mpsc::UnboundedSender<()>,
    resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}
impl Wake for Pause {
    fn wake(self: Arc<Self>) {
        let _ = self.entered.send(());
        let _ = self
            .resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5));
    }
}
#[tokio::test]
async fn zero_grace_while_first_request_is_between_commit_and_signal() {
    for action in [Shorten::Cancel, Shorten::Replace, Shorten::ReplaceCurrent] {
        after_commit_before_stop_signal(action).await;
    }
}

enum Shorten {
    Cancel,
    Replace,
    ReplaceCurrent,
}

async fn after_commit_before_stop_signal(action: Shorten) {
    let s = Supervisor::new().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let go = Arc::new(tokio::sync::Notify::new());
    let release = go.clone();
    let a = s
        .submit("a", move |ctx: TaskContext| {
            let go = go.clone();
            let tx = tx.clone();
            async move {
                tx.send(ctx.clone()).unwrap();
                go.notified().await;
                Ok::<_, ()>(ctx.is_cancelled())
            }
        })
        .unwrap();
    let ctx = rx.recv().await.unwrap();
    let (_, mut events) = s.subscribe();
    let mut f = std::pin::pin!(events.recv());
    let (entered, mut mark) = tokio::sync::mpsc::unbounded_channel();
    let (send, resume) = std::sync::mpsc::channel();
    let w = Waker::from(Arc::new(Pause {
        entered,
        resume: resume.into(),
    }));
    assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
    let control = a.control();
    let bg = std::thread::spawn(move || control.cancel(Duration::MAX));
    tokio::time::timeout(Duration::from_secs(1), mark.recv())
        .await
        .unwrap()
        .unwrap();
    let next = |_: TaskContext| ready(Ok::<_, ()>(()));
    let reserved = match action {
        Shorten::Cancel => {
            assert_eq!(
                a.cancel(Duration::ZERO),
                tenure::CancelResult::AlreadyRequested
            );
            None
        }
        Shorten::Replace => Some(s.replace(a.key(), a.id(), Duration::ZERO, next).unwrap()),
        Shorten::ReplaceCurrent => Some(s.replace_current(a.key(), next, Duration::ZERO).unwrap()),
    };
    let signalled = ctx.is_cancelled();
    release.notify_one();
    let done = tokio::time::timeout(Duration::from_secs(1), a).await;
    send.send(()).unwrap();
    assert_eq!(bg.join().unwrap(), tenure::CancelResult::Accepted);
    let done = done.unwrap();
    assert!(signalled);
    if let Some(reserved) = reserved {
        assert!(reserved.await.result.is_ok());
    }
    assert_eq!(done.stop_reason, Some(StopReason::Requested));
    assert!(matches!(
        done.result,
        Err(tenure::TaskError::Cancelled { .. })
    ));
}

struct Displace {
    supervisor: Supervisor,
    key: tenure::Key,
    replace: bool,
}

impl Wake for Displace {
    fn wake(self: Arc<Self>) {
        let id = self
            .supervisor
            .lookup(&self.key)
            .unwrap()
            .reservation
            .unwrap()
            .id;
        if self.replace {
            let _new = self
                .supervisor
                .replace(&self.key, id, Duration::ZERO, |_: TaskContext| {
                    ready(Ok::<_, ()>(()))
                })
                .unwrap();
        } else {
            assert_eq!(
                self.supervisor.cancel(&self.key, id, Duration::ZERO),
                tenure::CancelResult::Accepted
            );
        }
    }
}

#[tokio::test]
async fn reentrant_disposal_signals_the_owner_before_dropping_the_reservation() {
    for replace in [false, true] {
        let s = Supervisor::new().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let a = s
            .submit("a", move |ctx: TaskContext| {
                tx.send(ctx).unwrap();
                pending::<Result<(), ()>>()
            })
            .unwrap();
        let ctx = rx.recv().await.unwrap();
        let (_, mut events) = s.subscribe();
        let mut wait = std::pin::pin!(events.recv());
        let waker = Waker::from(Arc::new(Displace {
            supervisor: s.clone(),
            key: a.key().clone(),
            replace,
        }));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = seen.clone();
        let guard =
            std::mem::DropGuard::new(ctx, move |ctx| flag.store(ctx.is_cancelled(), SeqCst));
        let b = s
            .replace(a.key(), a.id(), Duration::MAX, move |_: TaskContext| {
                let _ = &guard;
                ready(Ok::<_, ()>(()))
            })
            .unwrap();
        assert!(b.await.result.is_err());
        assert!(seen.load(SeqCst));
        s.shutdown(Duration::ZERO).await;
        assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
    }
}

#[tokio::test]
async fn shutdown_marks_every_owner_before_waking_even_one_context() {
    let s = Supervisor::new().unwrap();
    let (contexts, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let task = move |ctx: TaskContext| {
        contexts.send(ctx).unwrap();
        pending::<Result<(), ()>>()
    };
    let a = s.submit("a", task.clone()).unwrap();
    let b = s.submit("b", task).unwrap();
    let first = rx.recv().await.unwrap();
    let second = rx.recv().await.unwrap();
    let (entered, mut mark) = tokio::sync::mpsc::unbounded_channel();
    let (send, resume) = std::sync::mpsc::channel();
    let waker = Waker::from(Arc::new(Pause {
        entered,
        resume: resume.into(),
    }));
    let mut w_a = std::pin::pin!(first.cancelled());
    let mut w_b = std::pin::pin!(second.cancelled());
    let mut poll = Context::from_waker(&waker);
    assert!(w_a.as_mut().poll(&mut poll).is_pending());
    assert!(w_b.as_mut().poll(&mut poll).is_pending());

    let supervisor = s.clone();
    let shutdown = std::thread::spawn(move || {
        let mut call = std::pin::pin!(supervisor.shutdown(Duration::ZERO));
        let _ = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    });
    tokio::time::timeout(Duration::from_secs(1), mark.recv())
        .await
        .unwrap()
        .unwrap();
    let marked = first.is_cancelled() && second.is_cancelled();
    let mut poll = Context::from_waker(Waker::noop());
    let observed =
        w_a.as_mut().poll(&mut poll).is_ready() && w_b.as_mut().poll(&mut poll).is_ready();
    drop(send);
    shutdown.join().unwrap();
    assert!(marked && observed);
    assert_eq!(a.await.stop_reason, Some(StopReason::Shutdown));
    assert_eq!(b.await.stop_reason, Some(StopReason::Shutdown));
}
