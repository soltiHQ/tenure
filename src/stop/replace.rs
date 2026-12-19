use std::assert_matches;
use std::future::ready;
use std::mem::DropGuard;
use std::sync::{Barrier, OnceLock};

use tokio::sync::oneshot;
use tokio::time::timeout;

use super::*;
use crate::policy::{Backoff, Restart};
use crate::{AttemptError, Control, StopReason};
use CancelResult::{Accepted, Finished};
use RegistryError::{KeyBusy, StaleTarget};
use StopReason::{Replaced, Requested};

const GRACE: Duration = Duration::from_secs(5);

/// A is admitted and holds the key until released or grace expires.
async fn running(shared: &Arc<Shared>) -> (Handle<u32, ()>, CancellationToken) {
    let started = CancellationToken::new();
    let release = CancellationToken::new();
    let signal = started.clone();
    let gate = release.clone();
    let task = move |ctx: TaskContext| {
        signal.cancel();
        let gate = gate.clone();
        async move {
            ctx.cancelled().await;
            gate.cancelled().await;
            Ok::<_, ()>(42)
        }
    };
    let a = shared
        .submit(
            Key::from("worker"),
            task,
            Restart::never(),
            Backoff::default(),
            None,
        )
        .unwrap();
    timeout(GRACE, started.cancelled()).await.unwrap();
    (a, release)
}

async fn report(_: TaskContext) -> Result<&'static str, u16> {
    Err(503)
}

fn replace(
    shared: &Arc<Shared>,
    target: &Control,
) -> Result<Handle<&'static str, u16>, RegistryError> {
    shared.replace(
        (target.key(), target.id()),
        GRACE,
        report,
        Restart::never(),
        Backoff::default(),
        None,
    )
}

#[tokio::test(start_paused = true)]
async fn only_the_latest_reservation_runs_after_cleanup() {
    let shared = Shared::new();
    let (a, release) = running(&shared).await;
    let b = replace(&shared, &a.control()).unwrap();
    let old = a.control();
    let task = move |_: TaskContext| ready(Ok::<_, &'static str>(old.is_finished()));
    let c = shared
        .replace(
            (b.key(), b.id()),
            Duration::ZERO,
            task,
            Restart::never(),
            Backoff::default(),
            None,
        )
        .unwrap();

    assert_ne!(a.id(), b.id());
    assert_ne!(b.id(), c.id());
    assert!(b.is_finished());
    let skipped = b.await;
    assert_eq!(skipped.attempts, 0);
    assert_eq!(skipped.stop_reason, None);
    assert_matches!(skipped.result, Err(TaskError::Superseded));

    tokio::task::yield_now().await;
    assert!(!a.is_finished());
    assert!(!c.is_finished());
    release.cancel();
    let done = timeout(GRACE, a).await.unwrap();
    assert_eq!(done.stop_reason, Some(Replaced));
    assert_eq!(done.result.unwrap(), 42);
    let id = c.id();
    let done = timeout(GRACE, c).await.unwrap();
    assert_eq!(done.id, id);
    assert_eq!(done.attempts, 1);
    assert_eq!(done.stop_reason, None);
    assert!(done.result.unwrap());
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_reservation_keeps_the_key_busy() {
    let shared = Shared::new();
    let (a, release) = running(&shared).await;
    let b = replace(&shared, &a.control()).unwrap();
    assert_eq!(b.cancel(Duration::ZERO), Accepted);
    let done = timeout(GRACE, b).await.unwrap();
    assert_eq!(done.attempts, 0);
    assert_eq!(done.stop_reason, Some(Requested));
    assert_matches!(done.result, Err(TaskError::Cancelled { reason: Requested }));

    let key = a.key().clone();
    let submit = || {
        shared.submit(
            key.clone(),
            report,
            Restart::never(),
            Backoff::default(),
            None,
        )
    };
    assert_matches!(submit(), Err(KeyBusy));
    release.cancel();
    assert_eq!(a.await.stop_reason, Some(Replaced));
    let next = submit().unwrap();
    assert_eq!(next.await.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn handoff_preserves_the_first_stop_and_its_deadline() {
    for requested in [false, true] {
        let shared = Shared::new();
        let (a, _release) = running(&shared).await;
        let start = Instant::now();
        let expected = if requested {
            assert_eq!(a.cancel(GRACE), Accepted);
            tokio::time::advance(GRACE / 2).await;
            Requested
        } else {
            Replaced
        };
        let b = replace(&shared, &a.control()).unwrap();
        let done = timeout(2 * GRACE, a).await.unwrap();
        assert_eq!(start.elapsed(), GRACE);
        assert_eq!(done.attempts, 1);
        assert_eq!(done.stop_reason, Some(expected));
        assert_matches!(done.result, Err(TaskError::Cancelled { reason }) if reason == expected);

        let done = timeout(GRACE, b).await.unwrap();
        assert_eq!(done.attempts, 1);
        assert_matches!(
            done.result,
            Err(TaskError::Failed {
                error: AttemptError::Task { error: 503 },
                attempts: 1,
            })
        );
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_and_displaced_tasks_drop_after_unlock() {
    let shared = Shared::new();
    let (a, release) = running(&shared).await;
    let install = |target: &Control| {
        let dropped = CancellationToken::new();
        let weak = Arc::downgrade(&shared);
        let guard = DropGuard::new(dropped.clone(), move |signal| {
            if weak.upgrade().unwrap().registry.try_lock().is_ok() {
                signal.cancel();
            }
        });
        let task = move |_: TaskContext| {
            let _keep = &guard;
            ready(Ok::<_, ()>(()))
        };
        let result = shared.replace(
            (target.key(), target.id()),
            GRACE,
            task,
            Restart::never(),
            Backoff::default(),
            None,
        );
        (result, dropped)
    };

    let (b, displaced) = install(&a.control());
    let b = b.unwrap();
    let (stale, rejected) = install(&a.control());
    assert_matches!(stale, Err(StaleTarget));
    assert!(rejected.is_cancelled());
    assert!(!displaced.is_cancelled());

    let c = replace(&shared, &b.control()).unwrap();
    assert!(displaced.is_cancelled());
    assert_matches!(b.await.result, Err(TaskError::Superseded));
    release.cancel();
    assert_eq!(a.await.result.unwrap(), 42);
    assert_eq!(c.await.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn a_command_can_arrive_after_handoff_before_spawn() {
    for cancel in [true, false] {
        let shared = Shared::new();
        let target = Arc::new(OnceLock::<Control>::new());
        let at_drop = target.clone();
        let weak = Arc::downgrade(&shared);
        let (tx, rx) = oneshot::channel();

        // Dropping A's undelivered output runs between handoff and start.
        let mut output = Some(DropGuard::new(tx, move |tx| {
            let owner = at_drop.get().unwrap();
            let next = if cancel {
                assert_eq!(owner.cancel(Duration::ZERO), Accepted);
                None
            } else {
                Some(replace(&weak.upgrade().unwrap(), owner).unwrap())
            };
            assert!(tx.send(next).is_ok());
        }));
        let started = CancellationToken::new();
        let signal = started.clone();
        let task = move |ctx: TaskContext| {
            let value = output.take().unwrap();
            signal.cancel();
            async move {
                ctx.cancelled().await;
                Ok::<_, ()>(value)
            }
        };
        let a = shared
            .submit(
                Key::from("worker"),
                task,
                Restart::never(),
                Backoff::default(),
                None,
            )
            .unwrap();
        timeout(GRACE, started.cancelled()).await.unwrap();
        let b = replace(&shared, &a.control()).unwrap();
        target.set(b.control()).unwrap();
        drop(a);

        let c = timeout(GRACE, rx).await.unwrap().unwrap();
        let done = timeout(GRACE, b).await.unwrap();
        let expected = if cancel { Requested } else { Replaced };
        assert_eq!(done.attempts, 0);
        assert_eq!(done.stop_reason, Some(expected));
        assert_matches!(done.result, Err(TaskError::Cancelled { reason }) if reason == expected);
        if let Some(c) = c {
            assert_eq!(timeout(GRACE, c).await.unwrap().attempts, 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_and_replace_have_one_winner() {
    let shared = Shared::new();
    let (a, release) = running(&shared).await;
    let b = replace(&shared, &a.control()).unwrap();
    let target = b.control();
    let barrier = Barrier::new(2);
    let (cancel, next) = std::thread::scope(|scope| {
        let other = scope.spawn(|| {
            barrier.wait();
            target.cancel(Duration::ZERO)
        });
        barrier.wait();
        let next = replace(&shared, &target);
        (other.join().unwrap(), next)
    });

    let done = timeout(GRACE, b).await.unwrap();
    assert_eq!(done.attempts, 0);
    release.cancel();
    match (cancel, next) {
        (Accepted, Err(StaleTarget)) => {
            assert_matches!(done.result, Err(TaskError::Cancelled { reason: Requested }));
        }
        (Finished, Ok(c)) => {
            assert_matches!(done.result, Err(TaskError::Superseded));
            assert_eq!(timeout(GRACE, c).await.unwrap().attempts, 1);
        }
        _ => panic!("inconsistent cancellation and replacement"),
    }
    assert_eq!(a.await.stop_reason, Some(Replaced));
}

#[test]
fn shutdown_with_a_pending_replacement_releases_both_handles() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    };
    let (a, b, weak) = runtime().block_on(async {
        let shared = Shared::new();
        let (a, _release) = running(&shared).await;
        let b = replace(&shared, &a.control()).unwrap();
        (a, b, Arc::downgrade(&shared))
    });

    assert!(weak.upgrade().is_none());
    assert!(a.is_finished());
    assert!(b.is_finished());
    let done = runtime().block_on(b);
    assert_eq!(done.attempts, 0);
    assert_matches!(done.result, Err(TaskError::Interrupted));
}
