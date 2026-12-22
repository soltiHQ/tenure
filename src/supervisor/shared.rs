use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use crate::context::StopSignal;
use tokio::sync::{Notify, Semaphore};
use tokio::time::{Instant, sleep_until};

use super::{TaskBuilder, prepared::Pending};
use crate::observe::{Event, Events, RecvError, Revision, Snapshot};
use crate::policy::{Backoff, Restart};
use crate::registry::{Effect, Registry};
use crate::{CancelResult, Config, Key, SubmissionId, SubmitError, Task};

type Work = Box<dyn Pending>;

impl Effect<Work> {
    fn publish(&self) {
        match self {
            Self::Wake(token) | Self::Removed(_, _, Some(token)) => token.publish(),
            _ => {}
        }
    }

    fn dispose(self, shared: &Shared) {
        if let Self::Removed(old, why, _) = self {
            old.work.skip(old.id, why);
            shared.published();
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
        self.update_signalled(change, |_| {})
    }

    fn update_signalled<T>(
        &self,
        change: impl FnOnce(&mut Registry<Work>) -> T,
        signal: impl FnOnce(&T),
    ) -> T {
        let (result, notify, deadlines) = {
            let mut registry = self.registry.lock().unwrap();
            let result = change(&mut registry);
            let notify = registry.journal.commit();
            (result, notify, registry.deadline_wakes.take())
        };
        // Flags were set under the lock. Deliver wakes before exposing the
        // committed operation to potentially reentrant observer callbacks.
        signal(&result);
        if let Some((first, rest)) = deadlines {
            first.notify_one();
            for wake in rest {
                wake.notify_one();
            }
        }
        // LOCK: waking a subscriber can synchronously reenter the supervisor.
        if notify {
            self.changed.notify_waiters();
        }
        result
    }

    pub(crate) fn lookup(&self, key: &Key) -> Option<crate::observe::KeySnapshot> {
        self.registry.lock().unwrap().lookup(key)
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

    pub(crate) fn close(&self, grace: Duration, tighten: bool) {
        let effects = self.update_signalled(
            |registry| registry.close(grace, tighten),
            |effects| effects.iter().for_each(Effect::publish),
        );
        for effect in effects {
            effect.dispose(self);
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
            reset_after: None,
        }
    }

    pub(super) fn replace(
        &self,
        key: &Key,
        target: Option<SubmissionId>,
        work: Work,
        grace: Duration,
    ) -> Result<SubmissionId, SubmitError> {
        // Release the lock before waking the owner or dropping user data.
        let result = self.update_signalled(
            |registry| registry.replace(key, target, work, grace),
            |result| {
                if let Ok((_, effect)) = result {
                    effect.publish();
                }
            },
        );
        let (id, effect) = result.map_err(|(error, work)| {
            work.reject();
            error
        })?;
        effect.dispose(self);
        Ok(id)
    }

    pub(crate) fn cancel(&self, key: &Key, id: SubmissionId, grace: Duration) -> CancelResult {
        let (result, effect) = self.update_signalled(
            |registry| registry.cancel(key, id, grace),
            |(_, effect)| effect.publish(),
        );
        effect.dispose(self);
        result
    }

    pub(super) async fn expired(&self, key: &Key, id: SubmissionId, token: StopSignal) {
        token.cancelled().await;
        let Some(wake) = self.registry.lock().unwrap().deadline_waiter(key, id) else {
            return;
        };
        Box::pin(self.wait_deadline(key, id, wake)).await;
    }

    async fn wait_deadline(&self, key: &Key, id: SubmissionId, wake: Arc<Notify>) {
        let mut changed = pin!(wake.notified());
        let mut timer = pin!(sleep_until(Instant::now()));
        poll_fn(|cx| {
            loop {
                // An unrelated owner/user wake may reach us before the
                // committed deadline change has been dispatched.
                let deadline = self.registry.lock().unwrap().deadline(key, id);
                if let Some(at) = deadline {
                    if Instant::now() >= at {
                        return Poll::Ready(());
                    }
                    if timer.deadline() != at {
                        timer.as_mut().reset(at);
                    }
                    if timer.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                }
                if changed.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                changed.set(wake.notified());
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::future::{pending, ready};
    use tokio::time::{advance, timeout};
    use tokio_util::sync::CancellationToken;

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
        assert!(
            matches!(effect, Effect::Wake(token) if token.is_cancelled() && !token.is_published())
        );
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
