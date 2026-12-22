use std::{
    future::Future,
    sync::{Arc, Mutex, mpsc},
    task::{Context, Wake, Waker},
    time::Duration as D,
};
use tenure::{CancelResult, StopReason, Supervisor, TaskContext, TaskError};
use tokio::{
    sync::{Notify, mpsc::unbounded_channel},
    time::timeout,
};
struct Pause(
    tokio::sync::mpsc::UnboundedSender<()>,
    Mutex<mpsc::Receiver<()>>,
);
impl Wake for Pause {
    fn wake(self: Arc<Self>) {
        self.0.send(()).unwrap();
        self.1
            .lock()
            .unwrap()
            .recv_timeout(D::from_secs(5))
            .unwrap();
    }
}
async fn race(initial: D, final_grace: D, repeat: bool) {
    let s = Supervisor::new().unwrap();
    let (at, mut ar) = unbounded_channel();
    let go = Arc::new(Notify::new());
    let ready = go.clone();
    let a = s
        .submit("grace", move |ctx: TaskContext| {
            let at = at.clone();
            let ready = ready.clone();
            async move {
                at.send("running").unwrap();
                ctx.cancelled().await;
                at.send("grace").unwrap();
                ready.notified().await;
                Ok::<_, ()>(42)
            }
        })
        .unwrap();
    assert_eq!(ar.recv().await, Some("running"));
    assert_eq!(a.cancel(D::MAX), CancelResult::Accepted);
    assert_eq!(ar.recv().await, Some("grace"));
    if initial != D::MAX {
        assert_eq!(a.cancel(initial), CancelResult::AlreadyRequested);
    }
    let (bt, mut br) = unbounded_channel();
    let b = s
        .submit("block", move |ctx: TaskContext| {
            bt.send(ctx).unwrap();
            std::future::pending::<Result<(), ()>>()
        })
        .unwrap();
    let bc = br.recv().await.unwrap();
    let (entered, mut mark) = unbounded_channel();
    let (resume, hold) = mpsc::channel();
    let w = Waker::from(Arc::new(Pause(entered, Mutex::new(hold))));
    let mut watch = std::pin::pin!(bc.cancelled());
    assert!(
        watch
            .as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending()
    );
    let ss = s.clone();
    let bg = std::thread::spawn(move || {
        let mut f = std::pin::pin!(ss.shutdown(final_grace));
        let _ = f.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    });
    timeout(D::from_secs(1), mark.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(s.snapshot().closed && bc.is_cancelled());
    assert_eq!(
        s.lookup(a.key()).unwrap().owner.stop_reason,
        Some(StopReason::Requested)
    );
    if repeat {
        assert_eq!(a.cancel(final_grace), CancelResult::AlreadyRequested);
    } else {
        tokio::time::sleep(final_grace).await;
        go.notify_one();
    }
    let done = timeout(D::from_secs(1), a).await;
    resume.send(()).unwrap();
    bg.join().unwrap();
    s.shutdown(D::ZERO).await;
    assert_eq!(b.await.stop_reason, Some(StopReason::Shutdown));
    let done = done.unwrap();
    assert_eq!(done.stop_reason, Some(StopReason::Requested));
    assert!(matches!(done.result, Err(TaskError::Cancelled { .. })));
}

#[tokio::test]
async fn deadline_dispatch_paused_in_another_owner_wake() {
    for (initial, final_grace) in [(D::MAX, D::ZERO), (D::from_secs(60), D::from_millis(20))] {
        for repeat in [false, true] {
            race(initial, final_grace, repeat).await;
        }
    }
}
