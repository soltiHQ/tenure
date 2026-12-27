mod common;

use common::{idle, park, stuck};
use std::assert_matches;
use std::future::{pending, ready};
use std::time::Duration;

use tenure::observe::{Change, FinishKind, Phase};
use tenure::policy::{Backoff, Restart};
use tenure::{
    AttemptError, CancelResult, Config, ConfigError, StopReason, SubmitError, Supervisor,
    TaskContext, TaskError,
};
use tokio::sync::{Notify, mpsc::unbounded_channel};
use tokio::time::{Instant, timeout};

const SECOND: Duration = Duration::from_secs(1);

#[test]
fn invalid_settings_fail_before_runtime_lookup() {
    use ConfigError::{InvalidConcurrency, InvalidEventCapacity, InvalidKeyLimit, NoRuntime};

    let cfg = Config::default();
    for (config, error) in [
        (cfg.with_max_keys(0), InvalidKeyLimit),
        (cfg.with_event_capacity(0), InvalidEventCapacity),
        (cfg.with_max_concurrent_attempts(0), InvalidConcurrency),
        (
            cfg.with_max_concurrent_attempts(usize::MAX),
            InvalidConcurrency,
        ),
        (cfg, NoRuntime),
    ] {
        assert_eq!(Supervisor::with_config(config).unwrap_err(), error);
    }
}

#[tokio::test(start_paused = true)]
async fn one_attempt_by_default_and_typed_retry_filter() {
    let supervisor = Supervisor::new().unwrap();
    let failure = |_: TaskContext| ready(Err::<(), u16>(503));
    let done = supervisor.submit("job", failure).unwrap().await;
    assert_eq!(done.attempts, 1);
    assert_matches!(
        done.result,
        Err(TaskError::Failed {
            error: AttemptError::Task { error: 503, .. },
            ..
        })
    );
    let task = |ctx: TaskContext| ready(Err::<(), u16>(if ctx.attempt() == 1 { 503 } else { 400 }));
    let done = supervisor
        .task(task)
        .policy(Restart::on_failure().retry_if(|code: &u16| *code >= 500))
        .backoff(Backoff::constant(SECOND))
        .submit("job")
        .unwrap()
        .await;
    assert_eq!(done.attempts, 2);
    assert_matches!(
        done.result,
        Err(TaskError::Failed {
            error: AttemptError::Task { error: 400, .. },
            ..
        })
    );
    let timed = supervisor
        .task(idle)
        .timeout(SECOND)
        .submit("job")
        .unwrap()
        .await;
    assert_matches!(timed.result, Err(TaskError::Failed { error: AttemptError::Timeout { timeout, .. }, .. }) if timeout == SECOND);
}

#[tokio::test]
async fn application_middleware_progress_and_a_typed_chain() {
    use tokio::sync::mpsc;

    struct Context {
        task: TaskContext,
        progress: mpsc::Sender<u32>,
    }

    fn instrument<F, Fut>(mut run: F, progress: mpsc::Sender<u32>) -> impl FnMut(TaskContext) -> Fut
    where
        F: FnMut(Context) -> Fut,
        Fut: Future,
    {
        move |task| {
            run(Context {
                task,
                progress: progress.clone(),
            })
        }
    }

    #[derive(Debug)]
    struct Retry;
    struct User(String);
    let supervisor = Supervisor::new().unwrap();
    let (progress, mut received) = mpsc::channel(2);
    let mut replies = [Err(Retry), Ok(User("Ada".into()))].into_iter();
    let lookup = instrument(
        move |ctx| {
            let reply = replies.next().unwrap();
            async move {
                ctx.progress.send(ctx.task.attempt()).await.unwrap();
                reply
            }
        },
        progress,
    );
    let done = supervisor
        .task(lookup)
        .policy(Restart::on_failure().max_retries(1))
        .backoff(Backoff::constant(Duration::ZERO))
        .submit("lookup")
        .unwrap()
        .await;
    assert_eq!(done.attempts, 2);
    let user = done.result.unwrap();
    assert_eq!(received.recv().await, Some(1));
    assert_eq!(received.recv().await, Some(2));

    let report = supervisor
        .submit("report", move |_: TaskContext| {
            ready(Ok::<_, ()>(format!("Hello, {}", user.0)))
        })
        .unwrap();
    assert_eq!(report.await.result.unwrap(), "Hello, Ada");
    supervisor.shutdown(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn contexts_keep_their_attempt_number_and_share_one_stop_signal() {
    let s = Supervisor::new().unwrap();
    let (tx, mut contexts) = unbounded_channel();
    let job = s
        .task(move |ctx: TaskContext| {
            tx.send(ctx.clone()).unwrap();
            async move {
                match ctx.attempt() {
                    1 => Err(()),
                    2 => pending().await,
                    _ => {
                        ctx.cancelled().await;
                        Ok(())
                    }
                }
            }
        })
        .timeout(SECOND)
        .policy(Restart::on_failure().max_retries(2))
        .backoff(Backoff::constant(Duration::ZERO))
        .submit("retry")
        .unwrap();
    let first = contexts.recv().await.unwrap();
    let second = contexts.recv().await.unwrap();
    let third = contexts.recv().await.unwrap();
    let attempts = [first, second, third];
    assert_eq!(attempts.each_ref().map(TaskContext::attempt), [1, 2, 3]);
    assert!(attempts.iter().all(|ctx| !ctx.is_cancelled()));

    assert_eq!(job.cancel(SECOND), CancelResult::Accepted);
    let done = job.await;
    assert_eq!(done.stop_reason, Some(StopReason::Requested));
    done.result.unwrap();
    assert!(attempts.iter().all(TaskContext::is_cancelled));
}

#[tokio::test(start_paused = true)]
async fn completion_and_key_reuse_do_not_cancel_an_old_context() {
    let s = Supervisor::new().unwrap();
    let first = s
        .submit("worker", |ctx: TaskContext| ready(Ok::<_, ()>(ctx)))
        .unwrap()
        .await;
    let old = first.result.unwrap();
    assert_eq!(old.attempt(), 1);
    assert!(!old.is_cancelled());

    let (next, current) = stuck(&s, "worker").await;
    assert_ne!(next.id(), first.id);
    assert_eq!(current.attempt(), 1);
    s.shutdown(Duration::ZERO).await;
    assert_eq!(next.await.stop_reason, Some(StopReason::Shutdown));
    assert!(current.is_cancelled());
    assert!(timeout(SECOND, old.cancelled()).await.is_err());
    assert!(!old.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn a_nested_submission_needs_its_own_attempt_permit() {
    let s = Supervisor::with_config(Config::default().with_max_concurrent_attempts(1)).unwrap();
    let nested = s.clone();
    let parent = s
        .submit("parent", move |_: TaskContext| {
            let mut child = nested
                .task(|_: TaskContext| ready(Ok::<_, ()>(42)))
                .timeout(SECOND)
                .submit("child")
                .unwrap();
            async move {
                // Only the outer wait can time out before the child is admitted.
                assert!(timeout(2 * SECOND, &mut child).await.is_err());
                Ok::<_, ()>(child)
            }
        })
        .unwrap();

    let child = parent.await.result.unwrap();
    assert_eq!(timeout(SECOND, child).await.unwrap().result.unwrap(), 42);
}

#[tokio::test(start_paused = true)]
async fn backoff_keeps_the_key_but_releases_the_only_permit() {
    let s = Supervisor::with_config(
        Config::default()
            .with_max_concurrent_attempts(1)
            .with_max_keys(2),
    )
    .unwrap();
    let (_, mut events) = s.subscribe();
    let job = s
        .task(|_: TaskContext| ready(Err::<(), ()>(())))
        .policy(Restart::on_failure())
        .backoff(Backoff::constant(Duration::MAX))
        .submit("retry")
        .unwrap();
    loop {
        let event = timeout(SECOND, events.recv()).await.unwrap().unwrap();
        if event.changes.iter().any(|change| matches!(change, Change::Updated(state) if matches!(state.phase, Phase::Backoff { .. }))) {
            break;
        }
    }
    assert_matches!(s.submit("retry", idle), Err(SubmitError::KeyBusy));
    let other = s
        .submit("other", |_: TaskContext| ready(Ok::<_, ()>(42)))
        .unwrap();
    assert_matches!(s.submit("extra", idle), Err(SubmitError::KeyLimit));
    assert_eq!(timeout(SECOND, other).await.unwrap().result.unwrap(), 42);
    timeout(SECOND, s.shutdown(SECOND)).await.unwrap();
    let done = job.await;
    assert_eq!(done.attempts, 1);
    assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
}

async fn cooperative(s: &Supervisor, key: &str) -> tenure::Handle<u32, ()> {
    let (tx, mut started) = unbounded_channel();
    let job = s
        .submit(key, move |ctx: TaskContext| {
            tx.send(()).unwrap();
            async move {
                ctx.cancelled().await;
                Ok(42)
            }
        })
        .unwrap();
    started.recv().await.unwrap();
    job
}

#[tokio::test(start_paused = true)]
async fn cancellation_interrupts_admission_and_timeout_only_counts_execution() {
    let s = Supervisor::with_config(Config::default().with_max_concurrent_attempts(1)).unwrap();
    let owner = cooperative(&s, "occupy").await;
    let queued = s.submit("queued", idle).unwrap();
    let other = s
        .task(|ctx: TaskContext| ready(Ok::<_, ()>(ctx.attempt())))
        .timeout(SECOND)
        .submit("other")
        .unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(3 * SECOND).await;
    assert_eq!(
        s.cancel(queued.key(), queued.id(), SECOND),
        CancelResult::Accepted
    );
    let done = timeout(SECOND, queued).await.unwrap();
    assert_eq!(done.attempts, 0);
    assert_eq!(done.stop_reason, Some(StopReason::Requested));
    assert!(!other.is_finished());
    assert_eq!(owner.cancel(SECOND), CancelResult::Accepted);
    assert!(owner.await.result.is_ok());
    assert_eq!(timeout(SECOND, other).await.unwrap().result.unwrap(), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_detaches_reservations_and_keeps_the_first_stop() {
    let s = Supervisor::with_config(Config::default().with_max_keys(1)).unwrap();
    let a = s.submit("job", idle).unwrap();
    tokio::task::yield_now().await;
    let start = Instant::now();
    let b = s
        .task(idle)
        .timeout(SECOND)
        .replace(a.key(), a.id(), 5 * SECOND)
        .unwrap();
    let key = a.key().clone();
    let id = a.id();
    assert!(timeout(SECOND, s.shutdown(5 * SECOND)).await.is_err());
    assert!(s.snapshot().closed);
    assert_matches!(s.submit("x", idle), Err(SubmitError::Closed));
    assert_matches!(s.replace(&key, id, SECOND, idle), Err(SubmitError::Closed));
    let skipped = b.await;
    assert_eq!(skipped.attempts, 0);
    assert_matches!(
        skipped.result,
        Err(TaskError::Cancelled {
            reason: StopReason::Shutdown,
            ..
        })
    );
    let ((), ()) = tokio::join!(s.shutdown(SECOND), s.shutdown(Duration::ZERO));
    assert!(a.is_finished());
    assert_eq!(start.elapsed(), SECOND);
    assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
    assert!(s.snapshot().submissions.is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_last_supervisor_closes_admission_even_with_observers() {
    let s = Supervisor::new().unwrap();
    let clone = s.clone();
    let (_, mut events) = s.subscribe();
    let task = s.submit("worker", idle).unwrap();
    let control = task.control();
    drop(task);
    drop(s);
    tokio::task::yield_now().await;
    assert!(!control.is_finished());
    drop(clone);
    timeout(SECOND, control.wait()).await.unwrap();
    let mut finished = false;
    while let Ok(event) = timeout(SECOND, events.recv()).await.unwrap() {
        finished |= event.changes.iter().any(|change| {
            matches!(change, Change::Finished {
            id, stop_reason: Some(StopReason::Shutdown), result: FinishKind::Cancelled, ..
        } if *id == control.id())
        });
    }
    assert!(finished);
}

#[tokio::test]
async fn a_rejected_task_cannot_replace_a_registration_error_with_a_drop_panic() {
    let s = Supervisor::new().unwrap();
    let a = s.submit("busy", idle).unwrap();
    let guard = std::mem::DropGuard::new((), |_| panic!("user task drop"));
    let rejected = s.submit("busy", move |_: TaskContext| {
        let _keep = &guard;
        ready(Ok::<_, ()>(()))
    });
    assert_matches!(rejected, Err(SubmitError::KeyBusy));
    let b = s.replace(a.key(), a.id(), Duration::ZERO, idle).unwrap();
    let on_drop = || std::mem::DropGuard::new((), |_| panic!("rejected input drop"));
    let task = on_drop();
    let policy = on_drop();
    let delay = on_drop();
    let stale = s
        .task(move |_: TaskContext| {
            let _keep = &task;
            ready(Ok::<_, ()>(()))
        })
        .policy(move |_: &tenure::policy::Attempt<'_, (), ()>| {
            let _keep = &policy;
            tenure::policy::Decision::Finish
        })
        .backoff(move |_| {
            let _keep = &delay;
            Duration::ZERO
        })
        .replace(a.key(), a.id(), Duration::ZERO);
    assert_matches!(stale, Err(SubmitError::StaleTarget));
    assert!(!b.is_finished());
    s.shutdown(Duration::ZERO).await;
    assert!(a.is_finished());
}

#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_publication_even_after_the_last_key_leaves() {
    let s = Supervisor::new().unwrap();
    let a = s.submit("worker", idle).unwrap();
    let (entered, cleanup) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let guard = std::mem::DropGuard::new((), move |_| {
        entered.send(()).unwrap();
        wait.recv_timeout(5 * SECOND).unwrap();
    });
    let b = s
        .replace(a.key(), a.id(), Duration::ZERO, move |_: TaskContext| {
            let _keep = &guard;
            ready(Ok::<_, ()>(()))
        })
        .unwrap();

    // The synchronous cancel removes B, then blocks outside the mutex in Drop.
    let control = b.control();
    let caller = std::thread::spawn(move || control.cancel(Duration::ZERO));
    cleanup.recv_timeout(5 * SECOND).unwrap();
    let first = timeout(SECOND, s.shutdown(Duration::ZERO)).await;
    assert!(first.is_err());
    assert!(a.is_finished());
    assert!(s.snapshot().submissions.is_empty());
    assert!(!b.is_finished());
    // A detached reservation is no longer addressable, even during cleanup.
    assert_eq!(b.cancel(Duration::ZERO), CancelResult::Finished);
    let control = b.control();
    let wait = park(control.wait(), std::task::Waker::noop().clone());
    assert!(timeout(SECOND, wait).await.is_err());

    release.send(()).unwrap();
    assert_eq!(caller.join().unwrap(), CancelResult::Accepted);
    timeout(SECOND, s.shutdown(Duration::ZERO)).await.unwrap();
    assert!(b.is_finished());
    assert_eq!(b.await.stop_reason, Some(StopReason::Requested));
}

#[tokio::test(start_paused = true)]
async fn a_thousand_sleeping_owners_drain_without_retrying() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let s = Supervisor::with_config(Config::default().with_max_concurrent_attempts(4)).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let all_waiting = Arc::new(Notify::new());
    let mut handles = Vec::new();
    for i in 0..1000 {
        let count = count.clone();
        let signal = all_waiting.clone();
        let handle = s
            .task(|_: TaskContext| ready(Err::<(), ()>(())))
            .policy(Restart::on_failure())
            .backoff(move |_| {
                if count.fetch_add(1, Ordering::Relaxed) + 1 == 1000 {
                    signal.notify_one();
                }
                Duration::MAX
            })
            .submit(i.to_string())
            .unwrap();
        handles.push(handle);
    }
    timeout(SECOND, all_waiting.notified()).await.unwrap();
    assert!(
        s.snapshot()
            .submissions
            .iter()
            .all(|state| matches!(state.phase, Phase::Backoff { .. }))
    );
    timeout(SECOND, s.shutdown(Duration::ZERO)).await.unwrap();
    for handle in handles {
        let done = handle.await;
        assert_eq!(done.attempts, 1);
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
    }
}

#[tokio::test(start_paused = true)]
async fn infinite_grace_can_be_shortened_by_repeated_shutdown() {
    use tenure::observe::RecvError;
    let s = Supervisor::new().unwrap();
    let (_, mut events) = s.subscribe();
    let job = s.submit("worker", idle).unwrap();
    tokio::task::yield_now().await;
    assert!(timeout(SECOND, s.shutdown(Duration::MAX)).await.is_err());
    assert_eq!(job.cancel(4 * SECOND), CancelResult::AlreadyRequested);
    assert_eq!(job.cancel(Duration::MAX), CancelResult::AlreadyRequested);
    timeout(SECOND, s.shutdown(Duration::ZERO)).await.unwrap();
    assert_eq!(job.await.stop_reason, Some(StopReason::Shutdown));
    loop {
        match events.recv().await {
            Ok(_) => {}
            Err(RecvError::Closed) => break,
            Err(err) => panic!("{err:?}"),
        }
    }
}

#[tokio::test]
async fn foreign_ids_cannot_target_equal_keys_and_current_replace_is_atomic() {
    let a = Supervisor::with_config(Config::default().with_max_keys(1)).unwrap();
    let b = Supervisor::new().unwrap();
    let first = a.submit("same", idle).unwrap();
    let foreign = b.submit("same", idle).unwrap();
    let key = first.key();
    assert_ne!(first.id(), foreign.id());
    assert_eq!(
        a.cancel(key, foreign.id(), Duration::ZERO),
        CancelResult::Finished
    );
    assert_matches!(
        a.replace(key, foreign.id(), Duration::ZERO, idle),
        Err(SubmitError::StaleTarget)
    );
    assert_matches!(a.submit("same", idle), Err(SubmitError::KeyBusy));
    assert_matches!(a.submit("other", idle), Err(SubmitError::KeyLimit));
    let next = a.replace_current(key, Duration::MAX, idle).unwrap();
    for view in [a.lookup(key), a.lookup("same")] {
        let view = view.unwrap();
        assert_eq!(view.owner.id, first.id());
        assert_eq!(view.reservation.unwrap().id, next.id());
    }
    assert!(a.lookup("Same").is_none());
    let last = a
        .replace_current(key, Duration::ZERO, |_: TaskContext| ready(Ok::<_, ()>(42)))
        .unwrap();
    assert_matches!(next.await.result, Err(TaskError::Superseded));
    assert_eq!(first.await.stop_reason, Some(StopReason::Replaced));
    assert_eq!(last.await.result.unwrap(), 42);
}

#[tokio::test(start_paused = true)]
async fn stable_failure_resets_retry_budget_and_delay() {
    let s = Supervisor::new().unwrap();
    let (seen, streaks) = std::sync::mpsc::channel();
    let job = s
        .task(|ctx: TaskContext| async move {
            if ctx.attempt() == 2 {
                tokio::time::sleep(SECOND).await;
            }
            if ctx.attempt() == 3 { Ok(42) } else { Err(()) }
        })
        .policy(Restart::on_failure().max_retries(1))
        .backoff(move |failures| {
            seen.send(failures).unwrap();
            Duration::ZERO
        })
        .reset_after(SECOND)
        .submit("retry")
        .unwrap();
    assert_eq!(job.await.result.unwrap(), 42);
    assert_eq!(streaks.try_iter().collect::<Vec<_>>(), [0, 0]);
}

#[tokio::test(start_paused = true)]
async fn hung_attempts_use_up_retries_despite_reset_after() {
    let s = Supervisor::new().unwrap();
    let job = s
        .task(idle)
        .policy(Restart::on_failure().max_retries(2))
        .timeout(SECOND)
        .reset_after(SECOND / 2)
        .submit("hung")
        .unwrap();
    let done = timeout(60 * SECOND, job)
        .await
        .expect("the retry limit ends the job");
    assert_eq!(done.attempts, 3);
    assert_matches!(
        done.result,
        Err(TaskError::Failed {
            error: AttemptError::Timeout { .. },
            ..
        })
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_signals_every_owner_before_dropping_a_reservation() {
    let s = Supervisor::new().unwrap();
    let (a, a_ctx) = stuck(&s, "a").await;
    let (b, b_ctx) = stuck(&s, "b").await;
    let (tx, checked) = tokio::sync::oneshot::channel();
    let guard = std::mem::DropGuard::new(tx, move |tx| {
        tx.send(a_ctx.is_cancelled() && b_ctx.is_cancelled())
            .unwrap();
    });
    let reserved = s
        .replace(a.key(), a.id(), Duration::MAX, move |_: TaskContext| {
            let _ = &guard;
            ready(Ok::<_, ()>(()))
        })
        .unwrap();
    s.shutdown(Duration::ZERO).await;
    assert!(checked.await.unwrap());
    assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
    assert_eq!(b.await.stop_reason, Some(StopReason::Shutdown));
    assert_eq!(reserved.await.stop_reason, Some(StopReason::Shutdown));
}

#[tokio::test(start_paused = true)]
async fn cooperative_result_is_observed_deciding_while_stopping() {
    let s = Supervisor::new().unwrap();
    let (_, mut events) = s.subscribe();
    let task = cooperative(&s, "cooperative").await;
    assert_eq!(task.cancel(SECOND), CancelResult::Accepted);
    assert_eq!(task.await.result.unwrap(), 42);
    s.shutdown(SECOND).await;
    let mut found = false;
    while let Ok(event) = events.recv().await {
        found |= event.changes.iter().any(|change| {
            matches!(change,
            Change::Updated(status) if matches!(status.phase, Phase::Deciding { .. })
                && status.stop_reason == Some(StopReason::Requested))
        });
    }
    assert!(found);
}

#[tokio::test(start_paused = true)]
async fn graceful_stop_keeps_the_attempt_cap_without_retrying() {
    for (grace, expect_timeout) in [(3 * SECOND, true), (SECOND, false)] {
        let s = Supervisor::new().unwrap();
        let (signal, mut started) = unbounded_channel();
        let task = s
            .task(move |ctx: TaskContext| {
                signal.send(()).unwrap();
                async move {
                    ctx.cancelled().await;
                    pending::<Result<(), ()>>().await
                }
            })
            .policy(Restart::on_failure().max_retries(3))
            .timeout(2 * SECOND)
            .submit("capped")
            .unwrap();
        started.recv().await.unwrap();
        tokio::time::advance(SECOND).await;
        assert_eq!(task.cancel(grace), CancelResult::Accepted);
        let done = task.await;
        assert_eq!(done.stop_reason, Some(StopReason::Requested));
        assert_eq!(done.attempts, 1);
        if expect_timeout {
            assert_matches!(
                done.result,
                Err(TaskError::Failed {
                    error: AttemptError::Timeout { .. },
                    ..
                })
            );
        } else {
            assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
        }
    }
}
