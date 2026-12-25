//! Shared attempt limits for independent supervisors.
use std::{future::ready, time::Duration};
use tenure::{
    ConcurrencyLimit, Config, ConfigError, Supervisor, TaskContext,
    observe::Phase,
    policy::{Backoff, Restart},
};
use tokio::{
    sync::mpsc::unbounded_channel,
    time::{advance, timeout},
};

#[test]
fn invalid_limit_never_constructs_a_semaphore() {
    for max in [0, usize::MAX] {
        assert_eq!(
            ConcurrencyLimit::new(max).unwrap_err(),
            ConfigError::InvalidConcurrency
        );
    }
    let limit = ConcurrencyLimit::new(1).unwrap();
    assert_eq!(
        Supervisor::with_concurrency_limit(Config::default(), limit).unwrap_err(),
        ConfigError::NoRuntime
    );
}

#[tokio::test(start_paused = true)]
async fn backoff_releases_a_shared_permit_and_waiting_does_not_consume_attempt_time() {
    const SECOND: Duration = Duration::from_secs(1);
    let limit = ConcurrencyLimit::new(1).unwrap();
    let a = Supervisor::with_concurrency_limit(Config::default(), limit.clone()).unwrap();
    let b = Supervisor::with_concurrency_limit(Config::default(), limit).unwrap();
    let (tx, mut rx) = unbounded_channel();
    let retry = a
        .task(move |ctx: TaskContext| {
            tx.send(ctx.attempt()).unwrap();
            ready(if ctx.attempt() == 1 { Err(()) } else { Ok(()) })
        })
        .timeout(SECOND)
        .policy(Restart::on_failure().max_retries(1))
        .backoff(Backoff::constant(3 * SECOND))
        .submit("same")
        .unwrap();
    assert_eq!(rx.recv().await, Some(1));
    let (tx, mut started) = unbounded_channel();
    let holder = b
        .submit("same", move |ctx: TaskContext| {
            tx.send(()).unwrap();
            async move {
                ctx.cancelled().await;
                Ok::<_, ()>(())
            }
        })
        .unwrap();
    timeout(SECOND, started.recv()).await.unwrap().unwrap();
    assert!(matches!(
        a.snapshot().submissions[0].phase,
        Phase::Backoff { .. }
    ));
    assert!(timeout(10 * SECOND, rx.recv()).await.is_err());
    assert_eq!(a.snapshot().submissions[0].phase, Phase::Ready);
    advance(2 * SECOND).await;
    b.shutdown(SECOND).await;
    assert!(holder.await.result.is_ok());
    let done = timeout(SECOND, retry).await.unwrap();
    assert!(done.result.is_ok());
    assert_eq!(done.attempts, 2);
    assert_eq!(rx.recv().await, Some(2));
    a.shutdown(SECOND).await;
}
