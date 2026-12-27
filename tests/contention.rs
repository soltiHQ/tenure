use std::assert_matches;
use std::future::pending;
use std::mem::DropGuard;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};
use std::time::Duration;

use tenure::{Config, StopReason, SubmitError, Supervisor, TaskContext, TaskError};
use tokio::sync::{Barrier, Notify};
use tokio::task::JoinSet;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(10);

async fn idle(_: TaskContext) -> Result<(), ()> {
    pending().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_winner_for_two_thousand_concurrent_submissions() {
    let s = Supervisor::new().unwrap();
    let start = Arc::new(Barrier::new(2000));
    let mut tasks = JoinSet::new();
    for _ in 0..2000 {
        let supervisor = s.clone();
        let ready = start.clone();
        tasks.spawn(async move {
            ready.wait().await;
            supervisor.submit("same", idle)
        });
    }
    let mut accepted = Vec::new();
    while let Some(result) = timeout(LIMIT, tasks.join_next()).await.unwrap() {
        match result.unwrap() {
            Err(SubmitError::KeyBusy) => {}
            Ok(handle) => accepted.push(handle),
            Err(other) => panic!("{other:?}"),
        }
    }
    assert_eq!(accepted.len(), 1);
    timeout(LIMIT, s.shutdown(Duration::ZERO)).await.unwrap();
    assert!(accepted[0].is_finished());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_attempts_respect_the_cap_and_release_on_drop() {
    let s = Supervisor::with_config(Config::default().with_max_concurrent_attempts(4)).unwrap();
    let live = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let full = Arc::new(Notify::new());
    let mut handles = Vec::new();
    for i in 0..256 {
        let count = live.clone();
        let peak = peak.clone();
        let full = full.clone();
        let task = move |_: TaskContext| {
            let n = count.fetch_add(1, SeqCst) + 1;
            peak.fetch_max(n, SeqCst);
            if n == 4 {
                full.notify_one();
            }
            let guard = DropGuard::new(count.clone(), |count| {
                count.fetch_sub(1, SeqCst);
            });
            async move {
                let _guard = guard;
                pending::<Result<(), ()>>().await
            }
        };
        handles.push(s.submit(i.to_string(), task).unwrap());
    }
    timeout(LIMIT, full.notified()).await.unwrap();
    timeout(LIMIT, s.shutdown(Duration::ZERO)).await.unwrap();
    assert_eq!(peak.load(SeqCst), 4);
    assert_eq!(live.load(SeqCst), 0);
    let mut admitted = 0;
    for handle in handles {
        assert!(handle.is_finished());
        let done = handle.await;
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        admitted += done.attempts;
    }
    assert_eq!(admitted, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacements_never_overlap_and_no_accepted_handle_is_lost() {
    let s = Supervisor::new().unwrap();
    let live = Arc::new(AtomicUsize::new(0));
    let overlap = Arc::new(AtomicBool::new(false));
    let make_task = || {
        let count = live.clone();
        let seen = overlap.clone();
        move |ctx: TaskContext| {
            if count.fetch_add(1, SeqCst) != 0 {
                seen.store(true, SeqCst);
            }
            let guard = DropGuard::new(count.clone(), |count| {
                count.fetch_sub(1, SeqCst);
            });
            async move {
                let _guard = guard;
                ctx.cancelled().await;
                tokio::task::yield_now().await;
                Ok::<_, ()>(())
            }
        }
    };
    let mut owner = s.submit("worker", make_task()).unwrap();
    let mut old = vec![];
    for _ in 0..500 {
        let next = s
            .replace(owner.key(), owner.id(), LIMIT, make_task())
            .unwrap();
        old.push(owner);
        owner = next;
        assert_matches!(s.submit("worker", idle), Err(SubmitError::KeyBusy));
        tokio::task::yield_now().await;
    }
    timeout(LIMIT, s.shutdown(Duration::ZERO)).await.unwrap();
    for handle in old {
        assert!(handle.is_finished());
        let done = handle.await;
        assert_matches!(
            done.result,
            Ok(())
                | Err(TaskError::Cancelled {
                    reason: StopReason::Replaced,
                    ..
                } | TaskError::Superseded)
        );
    }
    assert_eq!(owner.await.stop_reason, Some(StopReason::Shutdown));
    assert_eq!(live.load(SeqCst), 0);
    assert!(!overlap.load(SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_submit_or_replace_accepts_every_call_without_overlap() {
    const PRODUCERS: usize = 6;
    let supervisor = Supervisor::new().unwrap();
    let start = Arc::new(Barrier::new(PRODUCERS));
    let busy = Arc::new(AtomicBool::new(false));
    let mut producers = JoinSet::new();
    for _ in 0..PRODUCERS {
        let s = supervisor.clone();
        let start = start.clone();
        let busy = busy.clone();
        producers.spawn(async move {
            let task = move |_: TaskContext| {
                assert!(!busy.swap(true, SeqCst), "overlapping attempts");
                let guard = DropGuard::new(busy.clone(), |flag| flag.store(false, SeqCst));
                async move {
                    let _guard = guard;
                    tokio::task::yield_now().await;
                    Ok::<_, ()>(())
                }
            };
            let mut completed = 0;
            start.wait().await;
            for _ in 0..100 {
                let handle = s
                    .submit_or_replace("worker", Duration::ZERO, task.clone())
                    .unwrap();
                let id = handle.id();
                let done = handle.await;
                assert_eq!(done.id, id);
                match done.result {
                    Ok(()) => completed += 1,
                    Err(TaskError::Superseded) => assert_eq!(done.attempts, 0),
                    Err(TaskError::Cancelled { reason, .. }) => {
                        assert_eq!(reason, StopReason::Replaced);
                    }
                    Err(other) => panic!("{other:?}"),
                }
            }
            completed
        });
    }
    let counts = timeout(LIMIT, producers.join_all()).await.unwrap();
    assert!(counts.into_iter().any(|count| count > 0));
    assert!(!busy.load(SeqCst));
    assert!(supervisor.snapshot().submissions.is_empty());
    timeout(LIMIT, supervisor.shutdown(Duration::ZERO))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submit_or_replace_races_owner_exit() {
    let s = Supervisor::new().unwrap();
    let task = |_: TaskContext| std::future::ready(Ok::<_, ()>(()));
    // Revisit keys while workers are releasing them. Splitting admission
    // across two locks can turn a busy key into a stale replacement target.
    for _ in 0..256 {
        for key in 0..16 {
            let _job = s
                .submit_or_replace(key.to_string(), Duration::ZERO, task)
                .unwrap();
        }
    }
    timeout(LIMIT, s.shutdown(Duration::ZERO)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registration_replacement_and_cancel_racing_shutdown_are_drained() {
    for _ in 0..32 {
        let supervisor = Supervisor::new().unwrap();
        let a = supervisor.submit("key", idle).unwrap();
        let start = Arc::new(Barrier::new(5));
        let mut tasks = JoinSet::new();
        for action in 0..4 {
            let s = supervisor.clone();
            let target = a.control();
            let barrier = start.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                match action {
                    0 => s.submit("key", idle).map(Some),
                    1 => s
                        .replace(target.key(), target.id(), Duration::ZERO, idle)
                        .map(Some),
                    2 => {
                        let result = s.submit_or_replace("key", Duration::ZERO, idle);
                        assert_matches!(&result, Ok(_) | Err(SubmitError::Closed));
                        result.map(Some)
                    }
                    _ => {
                        let _ = target.cancel(Duration::ZERO);
                        Ok(None)
                    }
                }
            });
        }
        start.wait().await;
        timeout(LIMIT, supervisor.shutdown(Duration::ZERO))
            .await
            .unwrap();
        assert!(a.is_finished());
        while let Some(result) = tasks.join_next().await {
            match result.unwrap() {
                Ok(Some(handle)) => assert!(handle.is_finished()),
                Ok(None)
                | Err(SubmitError::KeyBusy | SubmitError::StaleTarget | SubmitError::Closed) => {}
                Err(error) => panic!("{error:?}"),
            }
        }
        assert!(supervisor.snapshot().submissions.is_empty());
    }
}
