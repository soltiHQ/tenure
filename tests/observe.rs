mod common;

use common::{idle, park, stuck};
use std::assert_matches;
use std::future::ready;
use std::sync::Arc;
use std::task::Wake;
use std::time::Duration;

use tenure::observe::{AttemptResult, Change, FinishKind, Phase, RecvError};
use tenure::policy::{Attempt, Backoff, Decision, Restart};
use tenure::{Config, StopReason, SubmitError, Supervisor, TaskContext, TaskError};
use tokio::time::timeout;

#[tokio::test(start_paused = true)]
async fn admission_counts_agree_across_retries_and_terminal_events() {
    for panic_in_policy in [false, true] {
        let s = Supervisor::with_config(Config::default().with_max_concurrent_attempts(1)).unwrap();
        let (_, mut events) = s.subscribe();
        let done = s
            .task(|ctx: TaskContext| ready(Err::<(), _>(ctx.attempt())))
            .policy(move |attempt: &Attempt<'_, (), u32>| match attempt.number {
                1 | 2 => Decision::Retry,
                _ if panic_in_policy => panic!("policy"),
                _ => Decision::Finish,
            })
            .backoff(Backoff::constant(Duration::ZERO))
            .submit("worker")
            .unwrap()
            .await;
        assert_eq!(done.attempts, 3);
        let expected = if panic_in_policy {
            assert_matches!(done.result, Err(TaskError::PolicyPanicked { .. }));
            FinishKind::PolicyPanicked
        } else {
            assert_matches!(
                done.result,
                Err(TaskError::Failed {
                    attempts: 3,
                    error: tenure::AttemptError::Task { error: 3, .. },
                    ..
                })
            );
            FinishKind::Completed(AttemptResult::Failed)
        };
        s.shutdown(Duration::ZERO).await;
        let mut running = Vec::new();
        let mut terminal = Vec::new();
        while let Ok(event) = events.recv().await {
            for change in event.changes.iter() {
                match change {
                    Change::Updated(job) if job.phase == Phase::Running => {
                        running.push(job.attempts)
                    }
                    Change::Finished {
                        id,
                        attempts,
                        result,
                        stop_reason,
                        ..
                    } => {
                        terminal.push((*id, *attempts, *result, *stop_reason));
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(running, [1, 2, 3]);
        assert_eq!(
            terminal,
            [(done.id, done.attempts, expected, done.stop_reason)]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn slow_cursor_detects_the_exact_gap_and_resyncs() {
    let s = Supervisor::with_config(Config::default().with_event_capacity(2)).unwrap();
    let (initial, mut fast) = s.subscribe();
    let (_, mut slow) = s.subscribe();
    let mut revision = initial.revision;
    for n in 0..5 {
        let _handle = s.submit(format!("worker-{n}"), idle).unwrap();
        let event = fast.recv().await.unwrap();
        assert!(event.revision > revision);
        revision = event.revision;
    }
    assert_eq!(slow.recv().await.unwrap_err(), RecvError::Lagged(3));
    let snapshot = slow.resync();
    assert_eq!(snapshot.revision, revision);
    assert_eq!(snapshot.submissions.len(), 5);
    let job = s.submit("six", idle).unwrap();
    let event = slow.recv().await.unwrap();
    assert_eq!(event.revision, fast.recv().await.unwrap().revision);
    assert_matches!(&event.changes[..], [Change::Updated(status)] if status.id == job.id());
    assert!(event.revision > snapshot.revision);
    drop(slow);
    drop(fast);
    let (current, mut fresh) = s.subscribe();
    assert_eq!(current.revision, event.revision);
    let seventh = s.submit("seven", idle).unwrap();
    let next = timeout(Duration::from_secs(1), fresh.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(next.revision > current.revision);
    assert_matches!(&next.changes[..], [Change::Updated(status)] if status.id == seventh.id());
    s.shutdown(Duration::ZERO).await;
    assert!(job.is_finished());
}

#[tokio::test(start_paused = true)]
async fn submit_or_replace_commits_one_batch_even_at_the_key_limit() {
    let s = Supervisor::with_config(Config::default().with_max_keys(1)).unwrap();
    let (_, mut events) = s.subscribe();
    let owner = s.submit_or_replace("worker", Duration::ZERO, idle).unwrap();
    for phase in [Phase::Ready, Phase::Running] {
        let event = events.recv().await.unwrap();
        assert_matches!(&event.changes[..], [Change::Updated(job)]
            if job.id == owner.id() && job.phase == phase);
    }
    assert_matches!(
        s.submit_or_replace("other", Duration::ZERO, idle),
        Err(SubmitError::KeyLimit)
    );

    let waiting = s.submit_or_replace("worker", Duration::MAX, idle).unwrap();
    let latest = s
        .task(|ctx: TaskContext| ready(if ctx.attempt() == 1 { Err(()) } else { Ok(42) }))
        .policy(Restart::on_failure().max_retries(1))
        .backoff(Backoff::constant(Duration::ZERO))
        .submit_or_replace("worker", Duration::ZERO)
        .unwrap();

    let stop = events.recv().await.unwrap();
    assert_matches!(&stop.changes[..], [Change::Updated(old), Change::Updated(next)]
        if old.id == owner.id() && old.stop_reason == Some(StopReason::Replaced)
        && next.id == waiting.id() && next.phase == Phase::Reserved);
    let swap = events.recv().await.unwrap();
    assert_matches!(&swap.changes[..], [Change::Finished { id, result: FinishKind::Superseded, attempts: 0, .. }, Change::Updated(next)]
        if *id == waiting.id() && next.id == latest.id() && next.phase == Phase::Reserved);
    let done = timeout(Duration::from_secs(1), latest).await.unwrap();
    assert_matches!(waiting.await.result, Err(TaskError::Superseded));
    assert_eq!(owner.await.stop_reason, Some(StopReason::Replaced));
    assert_eq!(done.attempts, 2);
    assert_eq!(done.result.unwrap(), 42);

    s.shutdown(Duration::ZERO).await;
    assert_matches!(
        s.submit_or_replace("worker", Duration::ZERO, idle),
        Err(SubmitError::Closed)
    );
}

#[tokio::test(start_paused = true)]
async fn atomic_replace_and_handoff_are_observed_as_whole_batches() {
    let s = Supervisor::with_config(Config::default().with_event_capacity(usize::MAX)).unwrap();
    let a = s.submit("worker", idle).unwrap();
    tokio::task::yield_now().await;
    let (initial, mut events) = s.subscribe();
    assert_eq!(initial.submissions[0].phase, Phase::Running);
    let b = s.replace(a.key(), a.id(), Duration::ZERO, idle).unwrap();
    let event = events.recv().await.unwrap();
    assert!(event.revision > initial.revision);
    assert_matches!(&event.changes[..], [Change::Updated(old), Change::Updated(next)]
        if old.id == a.id() && old.stop_reason == Some(StopReason::Replaced)
        && next.id == b.id() && next.phase == Phase::Reserved);
    assert_matches!(
        s.replace(a.key(), a.id(), Duration::ZERO, idle),
        Err(SubmitError::StaleTarget)
    );
    assert_eq!(event.revision, s.snapshot().revision);
    let c = s
        .replace(b.key(), b.id(), Duration::ZERO, |_: TaskContext| {
            ready(Ok::<_, ()>(42))
        })
        .unwrap();
    let displaced = events.recv().await.unwrap();
    assert_matches!(&displaced.changes[..], [Change::Finished { id, result: FinishKind::Superseded, .. }, Change::Updated(next)]
        if *id == b.id() && next.id == c.id());
    let handoff = events.recv().await.unwrap();
    assert_matches!(&handoff.changes[..], [Change::Finished { id, .. }, Change::Updated(next)]
        if *id == a.id() && next.id == c.id() && next.phase == Phase::Ready);
    let running = events.recv().await.unwrap();
    assert_matches!(&running.changes[..], [Change::Updated(job)] if job.phase == Phase::Running && job.attempts == 1);
    let result = events.recv().await.unwrap();
    assert_matches!(&result.changes[..], [Change::Updated(job)] if matches!(job.phase,
        Phase::Deciding { result: AttemptResult::Success, .. }));
    let finished = events.recv().await.unwrap();
    assert_matches!(&finished.changes[..], [Change::Finished { id, result: FinishKind::Completed(AttemptResult::Success), .. }] if *id == c.id());
    assert_eq!(c.await.result.unwrap(), 42);
    s.shutdown(Duration::ZERO).await;
    assert_matches!(
        &events.recv().await.unwrap().changes[..],
        [Change::Shutdown]
    );
    assert_matches!(events.recv().await, Err(RecvError::Closed));
}

#[tokio::test]
async fn a_mirror_tracks_atomic_batches_without_downcasting_results() {
    use std::collections::HashMap;
    use tenure::SubmissionId;
    use tenure::observe::{Snapshot, Status};

    fn project(snapshot: Snapshot) -> HashMap<SubmissionId, Status> {
        snapshot
            .submissions
            .into_iter()
            .map(|state| (state.id, state))
            .collect()
    }

    let supervisor = Supervisor::new().unwrap();
    let a = supervisor.submit("worker", idle).unwrap();
    let (base, mut stream) = supervisor.subscribe();
    let mut revision = base.revision;
    let mut view = project(base);
    let b = supervisor
        .replace(a.key(), a.id(), Duration::ZERO, |_: TaskContext| {
            std::future::pending::<Result<String, u32>>()
        })
        .unwrap();
    let waiting = supervisor.snapshot();
    assert_eq!(waiting.submissions.len(), 2);
    supervisor.shutdown(Duration::ZERO).await;
    assert!(b.is_finished());

    for snapshot in [waiting, supervisor.snapshot()] {
        while revision < snapshot.revision {
            let event = stream.recv().await.unwrap();
            for change in event.changes.iter() {
                match change {
                    Change::Updated(status) => {
                        view.insert(status.id, status.clone());
                    }
                    Change::Finished { id, .. } => {
                        view.remove(id).unwrap();
                    }
                    _ => {}
                }
            }
            revision = event.revision;
        }
        assert_eq!(revision, snapshot.revision);
        assert_eq!(view, project(snapshot));
    }
    assert!(view.is_empty());
    assert_eq!(stream.resync().revision, revision);
}

struct Reenter(Supervisor, std::sync::atomic::AtomicBool);

impl Wake for Reenter {
    fn wake(self: Arc<Self>) {
        let _ = self.0.snapshot();
        self.1.store(true, std::sync::atomic::Ordering::Release);
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_waiters_wake_on_drain_even_with_active_observers() {
    use std::sync::atomic::Ordering;
    let s = Supervisor::new().unwrap();
    let (_, mut events) = s.subscribe();
    let (release, wait) = tokio::sync::oneshot::channel();
    let mut wait = Some(wait);
    let last = s
        .submit("last", move |_: TaskContext| wait.take().unwrap())
        .unwrap();
    let first = s
        .submit("first", |ctx: TaskContext| async move {
            ctx.cancelled().await;
            Ok::<_, ()>(())
        })
        .unwrap();
    while s
        .snapshot()
        .submissions
        .iter()
        .any(|job| job.phase != Phase::Running)
    {
        events.recv().await.unwrap();
    }
    let observer = Arc::new(Reenter(s.clone(), false.into()));
    let shutdown = park(s.shutdown(Duration::from_secs(10)), observer.clone());
    first.await.result.unwrap();
    assert!(s.snapshot().closed);
    assert!(!observer.1.load(Ordering::Acquire));
    release.send(()).unwrap();
    last.await.result.unwrap();
    assert!(observer.1.load(Ordering::Acquire));
    shutdown.await;
    let mut finished = 0;
    loop {
        match events.recv().await {
            Ok(event) => {
                finished += event
                    .changes
                    .iter()
                    .filter(|c| matches!(c, Change::Finished { .. }))
                    .count()
            }
            Err(RecvError::Closed) => break,
            Err(error) => panic!("{error}"),
        }
    }
    assert_eq!(finished, 2);
}

struct Broken;

impl Wake for Broken {
    fn wake(self: Arc<Self>) {
        panic!("broken observer");
    }
}

#[tokio::test]
async fn observer_wakes_are_isolated_and_recv_is_cancel_safe() {
    let s = Supervisor::new().unwrap();
    let (_, mut events) = s.subscribe();
    let (_, mut peer) = s.subscribe();
    let observer = Arc::new(Reenter(s.clone(), false.into()));
    let handle = {
        let _read = park(events.recv(), Arc::new(Broken));
        let _another = park(peer.recv(), observer.clone());
        s.submit("job", |_: TaskContext| ready(Ok::<_, ()>(42)))
            .unwrap()
    };
    assert!(observer.1.load(std::sync::atomic::Ordering::Acquire));
    let event = peer.recv().await.unwrap();
    assert_matches!(&event.changes[..], [Change::Updated(job)]
        if job.key.as_str() == "job" && job.id == handle.id());
    assert_eq!(event.revision, events.recv().await.unwrap().revision);
    assert_eq!(handle.await.result.unwrap(), 42);
    timeout(Duration::from_secs(2), s.shutdown(Duration::ZERO))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn panicking_completion_waiters_cannot_interrupt_handoff() {
    let limit = Duration::from_secs(1);
    for poll_handle in [true, false] {
        let s = Supervisor::new().unwrap();
        let mut a = s.submit("a", idle).unwrap();
        let control = a.control();
        let mut wait = std::pin::pin!(control.wait());
        if poll_handle {
            drop(park(&mut a, Arc::new(Broken)));
        } else {
            drop(park(&mut wait, Arc::new(Broken)));
        }
        let b = s
            .replace(a.key(), a.id(), Duration::ZERO, |_: TaskContext| {
                ready(Ok::<_, ()>(42))
            })
            .unwrap();
        assert_eq!(timeout(limit, b).await.unwrap().result.unwrap(), 42);
        assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
        timeout(limit, wait).await.unwrap();
        assert!(s.snapshot().submissions.is_empty());
        let _next = s.submit("a", idle).unwrap();
        timeout(limit, s.shutdown(Duration::ZERO)).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_panicking_cancellation_waiter_cannot_interrupt_shutdown() {
    let s = Supervisor::new().unwrap();
    let (active, ctx) = stuck(&s, "a").await;
    let _wait = park(ctx.cancelled(), Arc::new(Broken));

    let b = s.submit("b", idle).unwrap();
    let c = s.replace(b.key(), b.id(), Duration::ZERO, idle).unwrap();
    timeout(Duration::from_secs(1), s.shutdown(Duration::ZERO))
        .await
        .unwrap();
    assert_eq!(active.await.stop_reason, Some(StopReason::Shutdown));
    assert_eq!(b.await.stop_reason, Some(StopReason::Replaced));
    assert_eq!(c.await.stop_reason, Some(StopReason::Shutdown));
    assert!(s.snapshot().submissions.is_empty());
}

#[tokio::test(start_paused = true)]
async fn displacing_a_reservation_survives_a_panicking_result_waker() {
    let s = Supervisor::new().unwrap();
    let a = s.submit("a", idle).unwrap();
    let mut b = s.replace(a.key(), a.id(), Duration::ZERO, idle).unwrap();
    drop(park(&mut b, Arc::new(Broken)));
    let c = s
        .replace(b.key(), b.id(), Duration::ZERO, |_: TaskContext| {
            ready(Ok::<_, ()>(42))
        })
        .unwrap();
    assert_matches!(b.await.result, Err(TaskError::Superseded));
    assert_eq!(c.await.result.unwrap(), 42);
    assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
    timeout(Duration::from_secs(1), s.shutdown(Duration::ZERO))
        .await
        .unwrap();
}
