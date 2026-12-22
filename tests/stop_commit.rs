use std::{
    future::Future,
    mem::DropGuard,
    sync::{Arc, Mutex, mpsc},
    task::{Context, Wake, Waker},
    time::Duration,
};
use tenure::{CancelResult, StopReason, Supervisor, TaskContext, observe::RecvError};
use tokio::{
    sync::{Notify, mpsc::unbounded_channel},
    time::timeout,
};
const S: Duration = Duration::from_secs(2);
struct Pause(
    tokio::sync::mpsc::UnboundedSender<()>,
    Mutex<mpsc::Receiver<()>>,
);
impl Wake for Pause {
    fn wake(self: Arc<Self>) {
        self.0.send(()).unwrap();
        self.1.lock().unwrap().recv_timeout(S * 2).unwrap();
    }
}
async fn race(shutdown: bool) {
    let s = Supervisor::new().unwrap();
    let go = Arc::new(Notify::new());
    let run = go.clone();
    let (tx, mut rx) = unbounded_channel();
    let (d, mut dr) = unbounded_channel();
    let a = s
        .submit("a", move |ctx: TaskContext| {
            let run = run.clone();
            tx.send(ctx.clone()).unwrap();
            let d = d.clone();
            async move {
                let _drop = DropGuard::new(ctx.clone(), move |c| d.send(c.is_cancelled()).unwrap());
                run.notified().await;
                Ok::<_, ()>(ctx.is_cancelled())
            }
        })
        .unwrap();
    let ctx = rx.recv().await.unwrap();
    let (_, mut events) = s.subscribe();
    let (_, mut other) = s.subscribe();
    let mut wait = std::pin::pin!(events.recv());
    let (pause, mut entered) = unbounded_channel();
    let (release, resume) = mpsc::channel();
    let w = Waker::from(Arc::new(Pause(pause, Mutex::new(resume))));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&w))
            .is_pending()
    );
    let ss = s.clone();
    let c = a.control();
    let t = std::thread::spawn(move || {
        if shutdown {
            let mut f = std::pin::pin!(ss.shutdown(Duration::ZERO));
            let _ = f.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        } else {
            assert_eq!(c.cancel(Duration::ZERO), CancelResult::Accepted);
        }
    });
    timeout(S, entered.recv()).await.unwrap().unwrap();
    let reason = Some(if shutdown {
        StopReason::Shutdown
    } else {
        StopReason::Requested
    });
    if let Some(view) = s.lookup(a.key()) {
        assert_eq!(view.owner.stop_reason, reason);
    }
    go.notify_one();
    let done = timeout(S, a).await.unwrap();
    let dropped = dr.recv().await.unwrap();
    timeout(S, s.shutdown(Duration::ZERO)).await.unwrap();
    while !matches!(
        timeout(S, other.recv()).await.unwrap(),
        Err(RecvError::Closed)
    ) {}
    let at_closed = ctx.is_cancelled();
    release.send(()).unwrap();
    t.join().unwrap();
    assert_eq!(done.stop_reason, reason);
    assert!(dropped && at_closed);
}
#[tokio::test]
async fn cancel_before_user_drop() {
    race(false).await
}
#[tokio::test]
async fn shutdown_before_user_drop() {
    race(true).await
}
