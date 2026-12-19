use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::{AbortHandle, Id, JoinHandle};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::control::Cancel;
use crate::owner::{Exit, Host, drop_safely, lifecycle};
use crate::policy::{Attempt, Decision, Policy, RetryDelay};
use crate::submission::Publisher;
use crate::{
    CancelResult, Completion, Handle, Key, StopReason, SubmissionId, Task, TaskContext, TaskError,
};

type Timer = (Instant, Id);

#[derive(Default)]
struct Queue {
    entries: Mutex<BTreeMap<Timer, AbortHandle>>,
    changed: Notify,
}

impl Queue {
    async fn drive(self: Arc<Self>) {
        loop {
            let next = {
                let mut entries = self.entries.lock().unwrap();
                match entries.first_key_value() {
                    None => None,
                    Some((&(at, _), _)) if at > Instant::now() => Some(at),
                    Some(_) => {
                        let (_, handle) = entries.pop_first().unwrap();
                        drop(entries);
                        handle.abort();
                        continue;
                    }
                }
            };

            match next {
                None => self.changed.notified().await,
                Some(at) => tokio::select! {
                    () = self.changed.notified() => {},
                    () = sleep_until(at) => {},
                },
            }
        }
    }
}

/// One timer driver shared by all owners in this group.
pub(crate) struct StopGroup {
    queue: Arc<Queue>,
    runtime: tokio::runtime::Handle,
    driver: JoinHandle<()>,
}

impl Drop for StopGroup {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

// The first stop request and normal exit compete for the same cell.
enum Mark {
    Exited,
    Requested {
        reason: StopReason,
        timer: Option<Timer>,
    },
}

#[derive(Default)]
struct Signal {
    mark: OnceLock<Mark>,
    token: CancellationToken,
}

pub(crate) struct StopHandle {
    signal: Arc<Signal>,
    abort: AbortHandle,
    queue: Arc<Queue>,
}

impl StopHandle {
    /// The first request wins. A request is not proof of termination.
    pub(crate) fn request(&self, reason: StopReason, grace: Duration) -> CancelResult {
        // Keep publication and insertion together so finish cannot miss the timer.
        let mut entries = self.queue.entries.lock().unwrap();
        let timer = if grace.is_zero() {
            None
        } else {
            Instant::now()
                .checked_add(grace)
                .map(|at| (at, self.abort.id()))
        };

        if self
            .signal
            .mark
            .set(Mark::Requested { reason, timer })
            .is_err()
        {
            if self.abort.is_finished() || matches!(self.signal.mark.get(), Some(Mark::Exited)) {
                return CancelResult::Finished;
            }
            return CancelResult::AlreadyRequested;
        }
        if let Some(key) = timer {
            entries.insert(key, self.abort.clone());
        }
        drop(entries);

        if timer.is_some() {
            self.queue.changed.notify_one();
        }
        if grace.is_zero() {
            self.abort.abort();
        }
        self.signal.token.cancel();
        CancelResult::Accepted
    }
}

impl StopGroup {
    pub(crate) fn new() -> Arc<Self> {
        let queue = Arc::new(Queue::default());
        let runtime = tokio::runtime::Handle::current();
        let driver = runtime.spawn(queue.clone().drive());
        Arc::new(Self {
            queue,
            runtime,
            driver,
        })
    }

    pub(crate) fn spawn<J, P, B>(
        self: &Arc<Self>,
        gate: Gate<J::Output, J::Error>,
        task: J,
        policy: P,
        backoff: B,
        limit: Option<Duration>,
    ) -> (StopHandle, JoinHandle<()>)
    where
        J: Task + Send + 'static,
        J::Future: Send,
        J::Output: Send,
        J::Error: Send,
        P: Policy<J::Output, J::Error> + Send + 'static,
        B: RetryDelay + Send + 'static,
    {
        let signal = gate.signal.clone();
        let stops = self.clone();
        let owner = lifecycle::prepare(gate, task, policy, backoff, limit, move |gate, exit| {
            let reason = stops.finish(&gate.signal);
            gate.publish(reason, exit);
        });
        let join = self.runtime.spawn(owner);
        let stop = StopHandle {
            signal,
            abort: join.abort_handle(),
            queue: self.queue.clone(),
        };
        (stop, join)
    }

    fn finish(&self, signal: &Signal) -> Option<StopReason> {
        match signal.mark.get_or_init(|| Mark::Exited) {
            Mark::Exited => None,
            Mark::Requested { reason, timer } => {
                if let Some(key) = timer {
                    self.queue.entries.lock().unwrap().remove(key);
                    self.queue.changed.notify_one();
                }
                Some(*reason)
            }
        }
    }
}

/// Connects admission and completion for one submission.
pub(crate) struct Gate<T, E> {
    id: SubmissionId,
    key: Key,
    signal: Arc<Signal>,
    admitted: u32,
    publisher: Publisher<T, E>,
}

impl<T, E> Gate<T, E> {
    pub(crate) fn new(id: SubmissionId, key: Key, cancel: Cancel) -> (Self, Handle<T, E>) {
        let (publisher, handle) = Handle::channel(id, key.clone(), cancel);
        let gate = Self {
            id,
            key,
            signal: Arc::default(),
            admitted: 0,
            publisher,
        };
        (gate, handle)
    }

    fn publish(self, stop_reason: Option<StopReason>, exit: Option<Exit<T, E>>) {
        let done = match exit {
            Some(Exit::Finished { attempts, result }) => {
                Completion::from_execution(self.id, self.key, attempts, stop_reason, Some(result))
            }
            Some(Exit::Panicked { attempts, reason }) => Completion {
                id: self.id,
                key: self.key,
                attempts,
                stop_reason,
                result: Err(TaskError::PolicyPanicked { reason }),
            },
            Some(Exit::Stopped) | None => {
                Completion::from_execution(self.id, self.key, self.admitted, stop_reason, None)
            }
        };
        if let Err(undelivered) = self.publisher.send(done) {
            drop_safely(undelivered);
        }
    }

    fn check(&self) -> ControlFlow<()> {
        if self.signal.mark.get().is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl<T, E> Host for Gate<T, E> {
    async fn begin_attempt(&mut self, number: u32) -> Option<TaskContext> {
        // This check admits the attempt before any user code runs.
        if self.check().is_break() {
            return None;
        }
        self.admitted = number;
        Some(TaskContext {
            key: self.key.clone(),
            attempt: number,
            token: self.signal.token.clone(),
        })
    }

    fn finish_attempt<V, X>(&mut self, _: &Attempt<'_, V, X>) -> ControlFlow<()> {
        self.check()
    }

    fn waiting(&mut self, _: Decision, _: Duration) -> ControlFlow<()> {
        self.check()
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::future::{pending, ready};

    use tokio::time::{advance, sleep, timeout};

    use super::*;
    use crate::policy::{Backoff, Restart};
    use CancelResult::{Accepted, AlreadyRequested, Finished};

    const SECOND: Duration = Duration::from_secs(1);

    fn submission<T, E>(id: u64, key: &str) -> (Gate<T, E>, Handle<T, E>) {
        Gate::new(
            SubmissionId(id),
            Key::from(key),
            Arc::new(|_, _| panic!("unexpected cancel")),
        )
    }

    async fn stubborn(started: CancellationToken, cleanup: CancellationToken) -> Result<(), ()> {
        let _guard = cleanup.drop_guard();
        started.cancel();
        loop {
            sleep(SECOND).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn grace_expires_once_then_abort_runs_cleanup() {
        let stops = StopGroup::new();
        let target = Arc::new(OnceLock::<StopHandle>::new());
        let slot = target.clone();
        let cancel: Cancel = Arc::new(move |id, grace| {
            assert_eq!(id, SubmissionId(7));
            slot.get().unwrap().request(StopReason::Requested, grace)
        });
        let (gate, handle) = Gate::new(SubmissionId(7), Key::from("worker"), cancel);
        let control = handle.control();
        let started = CancellationToken::new();
        let signal = started.clone();
        let dropped = CancellationToken::new();
        let cleanup = dropped.clone();
        let (stop, join) = stops.spawn(
            gate,
            move |_: TaskContext| stubborn(signal.clone(), cleanup.clone()),
            Restart::always(SECOND),
            Backoff::default(),
            None,
        );
        assert!(target.set(stop).is_ok());
        started.cancelled().await;
        let start = Instant::now();

        assert_eq!(control.cancel(5 * SECOND), Accepted);
        advance(4 * SECOND).await;
        tokio::task::yield_now().await;
        assert!(!control.is_finished());
        assert_eq!(handle.cancel(10 * SECOND), AlreadyRequested);

        timeout(2 * SECOND, control.wait()).await.unwrap();
        assert!(dropped.is_cancelled());
        assert_eq!(start.elapsed(), 5 * SECOND);
        let done = handle.await;
        assert_eq!(done.id, SubmissionId(7));
        assert_eq!(done.key.as_str(), "worker");
        assert_eq!(done.attempts, 1);
        assert_eq!(done.stop_reason, Some(StopReason::Requested));
        assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
        assert!(join.await.unwrap_err().is_cancelled());
        assert_eq!(control.cancel(Duration::ZERO), Finished);
    }

    #[tokio::test(start_paused = true)]
    async fn cooperative_exit_keeps_its_result_and_disarms_abort() {
        let stops = StopGroup::new();
        for grace in [10 * SECOND, Duration::MAX] {
            let (gate, handle) = submission(1, "flush");
            let started = CancellationToken::new();
            let signal = started.clone();
            let (stop, join) = stops.spawn(
                gate,
                move |ctx: TaskContext| {
                    let signal = signal.clone();
                    async move {
                        signal.cancel();
                        ctx.cancelled().await;
                        sleep(SECOND).await;
                        Ok::<_, ()>(42)
                    }
                },
                Restart::always(SECOND),
                Backoff::default(),
                None,
            );
            started.cancelled().await;
            let start = Instant::now();
            assert_eq!(stop.request(StopReason::Replaced, grace), Accepted);
            let done = timeout(2 * SECOND, handle).await.unwrap();
            assert_eq!(done.stop_reason, Some(StopReason::Replaced));
            assert_eq!(done.attempts, 1);
            assert_eq!(done.result.unwrap(), 42);
            join.await.unwrap();
            assert_eq!(start.elapsed(), SECOND);
            assert!(stops.queue.entries.lock().unwrap().is_empty());
            assert_eq!(stop.request(StopReason::Shutdown, SECOND), Finished);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn zero_grace_aborts_before_the_first_poll() {
        let (gate, handle) = submission(1, "never");
        let (stop, join) = StopGroup::new().spawn(
            gate,
            |_: TaskContext| ready(Ok::<_, ()>(())),
            Restart::never(),
            Backoff::default(),
            None,
        );
        let start = Instant::now();
        let result = stop.request(StopReason::Requested, Duration::ZERO);
        assert_eq!(result, Accepted);
        assert!(join.await.unwrap_err().is_cancelled());
        assert_eq!(start.elapsed(), Duration::ZERO);
        let done = handle.await;
        assert_eq!(done.attempts, 0);
        assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn stop_during_backoff_counts_only_admitted_attempts() {
        let (gate, handle) = submission(1, "retry");
        let waiting = CancellationToken::new();
        let signal = waiting.clone();
        let (stop, join) = StopGroup::new().spawn(
            gate,
            |_: TaskContext| ready(Err::<(), _>(503)),
            Restart::on_failure(),
            move |failures| {
                if failures == 0 {
                    return Duration::ZERO;
                }
                signal.cancel();
                Duration::MAX
            },
            None,
        );
        waiting.cancelled().await;
        assert_eq!(stop.request(StopReason::Shutdown, SECOND), Accepted);
        timeout(SECOND, join).await.unwrap().unwrap();
        let done = handle.await;
        assert_eq!(done.attempts, 2);
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
    }

    #[tokio::test]
    async fn policy_panic_is_distinct_from_task_failure() {
        let (gate, handle) = submission(1, "retry");
        let (stop, join) = StopGroup::new().spawn(
            gate,
            |_: TaskContext| ready(Err::<(), _>(503)),
            |_: &Attempt<'_, (), i32>| -> Decision { panic!("policy") },
            Backoff::default(),
            None,
        );
        join.await.unwrap();
        let done = handle.await;
        assert_eq!(done.attempts, 1);
        assert_matches!(done.result, Err(TaskError::PolicyPanicked { reason }) if reason == "policy");
        assert_eq!(stop.request(StopReason::Requested, SECOND), Finished);
    }

    #[tokio::test(start_paused = true)]
    async fn an_earlier_timer_wakes_the_driver_and_ties_are_distinct() {
        let stops = StopGroup::new();
        let start = Instant::now();
        async fn blocked(
            stops: &Arc<StopGroup>,
            id: u64,
            key: &str,
        ) -> (StopHandle, JoinHandle<()>) {
            let started = CancellationToken::new();
            let signal = started.clone();
            let (gate, _handle) = submission(id, key);
            let pair = stops.spawn(
                gate,
                move |_: TaskContext| {
                    signal.cancel();
                    pending::<Result<(), ()>>()
                },
                Restart::never(),
                Backoff::default(),
                None,
            );
            started.cancelled().await;
            pair
        }

        let (a, first) = blocked(&stops, 1, "a").await;
        assert_eq!(a.request(StopReason::Requested, 10 * SECOND), Accepted);
        advance(SECOND).await;

        let (b, second) = blocked(&stops, 2, "b").await;
        let (c, third) = blocked(&stops, 3, "c").await;
        assert_eq!(b.request(StopReason::Requested, 2 * SECOND), Accepted);
        assert_eq!(c.request(StopReason::Requested, 2 * SECOND), Accepted);
        for join in [second, third] {
            let result = timeout(3 * SECOND, join).await.unwrap();
            assert!(result.unwrap_err().is_cancelled());
        }
        assert_eq!(start.elapsed(), 3 * SECOND);
        assert!(!first.is_finished());
        let result = timeout(8 * SECOND, first).await.unwrap();
        assert!(result.unwrap_err().is_cancelled());
        assert_eq!(start.elapsed(), 10 * SECOND);
    }
}
