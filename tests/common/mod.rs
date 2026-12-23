use std::future::pending;
use std::pin::Pin;
use std::task::{Context, Waker};

use tenure::{Handle, Supervisor, TaskContext};
use tokio::sync::mpsc::unbounded_channel;

pub(crate) async fn idle(_: TaskContext) -> Result<(), ()> {
    pending().await
}

/// Return only after the owner has started its attempt.
pub(crate) async fn stuck(s: &Supervisor, key: &str) -> (Handle<(), ()>, TaskContext) {
    let (tx, mut rx) = unbounded_channel();
    let handle = s
        .submit(key, move |ctx| {
            tx.send(ctx).unwrap();
            pending()
        })
        .unwrap();
    (handle, rx.recv().await.unwrap())
}

/// Keep the registration alive until the caller drops or polls the future.
#[track_caller]
pub(crate) fn park<F: Future>(future: F, waker: impl Into<Waker>) -> Pin<Box<F>> {
    let mut future = Box::pin(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(&waker.into()))
            .is_pending()
    );
    future
}
