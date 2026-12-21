use std::future::{pending, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::{Notify, Semaphore};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use super::{TaskBuilder, prepared::Pending};
use crate::observe::{Event, Events, RecvError, Revision, Snapshot};
use crate::policy::{Backoff, Restart};
use crate::registry::{Effect, Registry};
use crate::{CancelResult, Config, Key, SubmissionId, SubmitError, Task};

type Work = Box<dyn Pending>;

impl Effect<Work> {
    fn apply(self, shared: &Shared) {
        match self {
            Self::None => {}
            Self::Wake(token) => token.cancel(),
            Self::Removed(old, why) => {
                old.work.skip(old.id, why);
                shared.published();
            }
        }
    }
}

pub(crate) struct Shared {
    pub(super) registry: Mutex<Registry<Work>>,
    pub(super) runtime: tokio::runtime::Handle,
    pub(super) permits: Option<Arc<Semaphore>>,
    pub(crate) changed: Notify,
    drained: Notify,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").finish_non_exhaustive()
    }
}

impl Shared {
    #[cfg(test)]
    pub(crate) fn new() -> Arc<Self> {
        Self::create(tokio::runtime::Handle::current(), Config::default())
    }

    pub(crate) fn create(runtime: tokio::runtime::Handle, config: Config) -> Arc<Self> {
        Arc::new(Self {
            registry: Mutex::new(Registry::new(config.max_keys, config.event_capacity)),
            runtime,
            permits: config
                .max_concurrent_attempts
                .map(|n| Arc::new(Semaphore::new(n))),
            changed: Notify::new(),
            drained: Notify::new(),
        })
    }

    pub(super) fn update<T>(&self, change: impl FnOnce(&mut Registry<Work>) -> T) -> T {
        let (result, notify) = {
            let mut registry = self.registry.lock().unwrap();
            let result = change(&mut registry);
            let notify = registry.journal.commit();
            (result, notify)
        };
        // LOCK: waking a subscriber can synchronously reenter the supervisor.
        if notify {
            self.changed.notify_waiters();
        }
        result
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        self.registry.lock().unwrap().snapshot()
    }

    pub(crate) fn subscribe(self: &Arc<Self>) -> (Snapshot, Events) {
        let mut registry = self.registry.lock().unwrap();
        let snapshot = registry.snapshot();
        registry.journal.subscribe();
        let events = Events {
            shared: self.clone(),
            cursor: snapshot.revision,
        };
        (snapshot, events)
    }

    pub(crate) fn unsubscribe(&self) {
        self.registry.lock().unwrap().journal.unsubscribe();
    }

    pub(crate) fn read_event(&self, cursor: &mut Revision) -> Option<Result<Event, RecvError>> {
        let registry = self.registry.lock().unwrap();
        registry
            .journal
            .read(cursor)
            .or_else(|| registry.drained().then_some(Err(RecvError::Closed)))
    }

    pub(super) fn published(&self) {
        let drained = self.registry.lock().unwrap().published();
        if drained {
            self.drained.notify_waiters();
            // The last terminal event can be consumed before publication.
            self.changed.notify_waiters();
        }
    }

    pub(crate) fn close(&self, grace: Duration) {
        let effects = self.update(|registry| registry.close(grace));
        // Send every stop before running any pending task's destructor.
        for effect in &effects {
            if let Effect::Wake(token) = effect {
                token.cancel();
            }
        }
        for effect in effects {
            if let Effect::Removed(..) = effect {
                effect.apply(self);
            }
        }
    }

    pub(crate) async fn drained(&self) {
        loop {
            let notified = self.drained.notified();
            if self.registry.lock().unwrap().drained() {
                return;
            }
            crate::wake::wait(notified).await;
        }
    }

    pub(crate) fn task<J: Task>(self: &Arc<Self>, task: J) -> TaskBuilder<'_, J> {
        TaskBuilder {
            shared: self,
            task,
            policy: Restart::never(),
            backoff: Backoff::default(),
            limit: None,
        }
    }

    pub(super) fn replace(
        &self,
        key: &Key,
        target: SubmissionId,
        work: Work,
        grace: Duration,
    ) -> Result<SubmissionId, SubmitError> {
        // Release the lock before waking the owner or dropping user data.
        let result = self.update(|registry| registry.replace(key, target, work, grace));
        let (id, effect) = result.map_err(|(error, work)| {
            work.reject();
            error
        })?;
        effect.apply(self);
        Ok(id)
    }

    pub(crate) fn cancel(&self, key: &Key, id: SubmissionId, grace: Duration) -> CancelResult {
        let (result, effect) = self.update(|registry| registry.cancel(key, id, grace));
        effect.apply(self);
        result
    }

    pub(super) async fn expired(&self, key: &Key, id: SubmissionId, token: CancellationToken) {
        token.cancelled().await;
        let deadline = self.registry.lock().unwrap().deadline(key, id);
        let Some(at) = deadline else {
            return pending().await;
        };

        // Another wakeup may reach us before the timer fires.
        let mut timer = pin!(async { sleep_until(at).await });
        poll_fn(|cx| {
            if Instant::now() >= at {
                Poll::Ready(())
            } else {
                timer.as_mut().poll(cx)
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::future::ready;
    use tokio::time::{advance, timeout};

    use super::*;
    use crate::policy::{Attempt, Decision};
    use crate::{StopReason, TaskContext, TaskError};
    use CancelResult::{Accepted, AlreadyRequested, Finished};

    const SECOND: Duration = Duration::from_secs(1);

    async fn ok(_: TaskContext) -> Result<u32, ()> {
        Ok(42)
    }

    #[tokio::test(start_paused = true)]
    async fn grace_keeps_the_key_until_cleanup() {
        let shared = Shared::new();
        let key = Key::from("worker");
        let started = CancellationToken::new();
        let signal = started.clone();
        let dropped = CancellationToken::new();
        let guard = dropped.clone().drop_guard();
        let task = move |_: TaskContext| {
            let _keep = &guard;
            signal.cancel();
            pending::<Result<(), ()>>()
        };
        let handle = shared.task(task).submit(key.clone()).unwrap();
        let control = handle.control();
        started.cancelled().await;
        let start = Instant::now();
        assert_eq!(control.cancel(5 * SECOND), Accepted);
        advance(4 * SECOND).await;
        assert_eq!(handle.cancel(10 * SECOND), AlreadyRequested);
        let submit = || shared.task(ok).submit(key.clone());
        assert_eq!(submit().unwrap_err(), SubmitError::KeyBusy);
        timeout(2 * SECOND, control.wait()).await.unwrap();
        assert_eq!(start.elapsed(), 5 * SECOND);
        assert!(dropped.is_cancelled());
        let next = submit().unwrap();
        assert_eq!(control.cancel(Duration::ZERO), Finished);
        assert_eq!(next.await.result.unwrap(), 42);
        let done = handle.await;
        assert_eq!(done.attempts, 1);
        assert_eq!(done.stop_reason, Some(StopReason::Requested));
        assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_is_preserved_before_grace_expires() {
        let tick = Duration::from_micros(100);
        for grace in [Duration::ZERO, tick, SECOND, Duration::MAX] {
            let started = CancellationToken::new();
            let stopping = CancellationToken::new();
            let release = CancellationToken::new();
            let signals = (started.clone(), stopping.clone(), release.clone());
            let task = move |ctx: TaskContext| {
                let (started, stopping, release) = signals.clone();
                async move {
                    started.cancel();
                    ctx.cancelled().await;
                    stopping.cancel();
                    release.cancelled().await;
                    Ok::<_, ()>(42)
                }
            };
            let key = Key::from("flush");
            let policy = Restart::always(SECOND);
            let handle = Shared::new().task(task).policy(policy).submit(key).unwrap();
            started.cancelled().await;
            assert_eq!(handle.cancel(grace), Accepted);
            if !grace.is_zero() {
                stopping.cancelled().await;
                advance(tick).await;
                release.cancel();
            }
            let done = timeout(SECOND, handle).await.unwrap();
            assert_eq!(done.attempts, 1);
            assert_eq!(done.stop_reason, Some(StopReason::Requested));
            if grace > tick {
                assert_eq!(done.result.unwrap(), 42);
            } else {
                assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stop_before_admission_does_not_need_a_wakeup() {
        let shared = Shared::new();
        let key = Key::from("worker");
        let handle = shared.task(ok).submit(key.clone()).unwrap();
        let (result, effect) = shared
            .registry
            .lock()
            .unwrap()
            .cancel(&key, handle.id(), SECOND);
        assert_eq!(result, Accepted);
        let done = handle.await;
        assert!(matches!(effect, Effect::Wake(token) if !token.is_cancelled()));
        assert_eq!(done.attempts, 0);
        assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_in_backoff_preserves_the_attempt_count() {
        let waiting = CancellationToken::new();
        let signal = waiting.clone();
        let backoff = move |failures| {
            if failures == 0 {
                return Duration::ZERO;
            }
            signal.cancel();
            Duration::MAX
        };
        let task = |_: TaskContext| ready(Err::<(), _>(503));
        let key = Key::from("retry");
        let handle = Shared::new()
            .task(task)
            .policy(Restart::on_failure())
            .backoff(backoff)
            .submit(key)
            .unwrap();
        waiting.cancelled().await;
        assert_eq!(handle.cancel(5 * SECOND), Accepted);
        let done = timeout(SECOND, handle).await.unwrap();
        assert_eq!(done.attempts, 2);
        assert_matches!(done.result, Err(TaskError::Cancelled { .. }));
    }

    #[tokio::test]
    async fn policy_panics_are_distinct_from_task_failures() {
        let policy = |_: &Attempt<'_, u32, ()>| -> Decision { panic!("policy") };
        let key = Key::from("panic");
        let handle = Shared::new().task(ok).policy(policy).submit(key).unwrap();
        let done = handle.await;
        assert_matches!(done.result, Err(TaskError::PolicyPanicked { reason }) if reason == "policy");
    }
}
