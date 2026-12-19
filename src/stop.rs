use std::future::{pending, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::owner::{Exit, Host, drop_safely};
use crate::policy::{Attempt, Decision, Policy, RetryDelay};
use crate::registry::{Effect, Registry, RegistryError};
use crate::submission::Publisher;
use crate::{CancelResult, Completion, Handle, Key, SubmissionId, Task, TaskContext, TaskError};

mod prepared;
#[cfg(test)]
mod replace;

use prepared::{Pending, Prepared, Skipped};

type Work = Box<dyn Pending>;

impl Effect<Work> {
    fn apply(self, why: Skipped) {
        match self {
            Self::None => {}
            Self::Wake(token) => token.cancel(),
            Self::Removed(old) => old.work.skip(old.id, why),
        }
    }
}

pub(crate) struct Shared {
    registry: Mutex<Registry<Work>>,
    runtime: tokio::runtime::Handle,
}

impl Shared {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            registry: Mutex::default(),
            runtime: tokio::runtime::Handle::current(),
        })
    }

    pub(crate) fn submit<J, P, B>(
        self: &Arc<Self>,
        key: Key,
        task: J,
        policy: P,
        backoff: B,
        limit: Option<Duration>,
    ) -> Result<Handle<J::Output, J::Error>, RegistryError>
    where
        J: Task + Send + 'static,
        J::Future: Send,
        J::Output: Send,
        J::Error: Send,
        P: Policy<J::Output, J::Error> + Send + 'static,
        B: RetryDelay + Send + 'static,
    {
        let (id, token) = self.registry.lock().unwrap().submit(key.clone())?;

        let (publisher, bind) = Handle::channel(key.clone(), Arc::downgrade(self));
        let prepared = Prepared {
            key,
            task,
            policy,
            backoff,
            limit,
            publisher,
        };
        prepared.launch(id, self, token);
        Ok(bind(id))
    }

    pub(crate) fn replace<J, P, B>(
        self: &Arc<Self>,
        target: (&Key, SubmissionId),
        grace: Duration,
        task: J,
        policy: P,
        backoff: B,
        limit: Option<Duration>,
    ) -> Result<Handle<J::Output, J::Error>, RegistryError>
    where
        J: Task + Send + 'static,
        J::Future: Send,
        J::Output: Send,
        J::Error: Send,
        P: Policy<J::Output, J::Error> + Send + 'static,
        B: RetryDelay + Send + 'static,
    {
        let (key, target) = target;
        let (publisher, bind) = Handle::channel(key.clone(), Arc::downgrade(self));
        let work: Work = Box::new(Prepared {
            key: key.clone(),
            task,
            policy,
            backoff,
            limit,
            publisher,
        });

        // Release the lock before waking the owner or dropping user data.
        let result = self
            .registry
            .lock()
            .unwrap()
            .replace(key, target, work, grace);
        let (id, effect) = result.map_err(|(error, work)| {
            drop_safely(work);
            error
        })?;
        effect.apply(Skipped::Superseded);
        Ok(bind(id))
    }

    pub(crate) fn cancel(&self, key: &Key, id: SubmissionId, grace: Duration) -> CancelResult {
        let (result, effect) = self.registry.lock().unwrap().cancel(key, id, grace);
        effect.apply(Skipped::Cancelled);
        result
    }

    async fn expired(&self, key: &Key, id: SubmissionId, token: CancellationToken) {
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

struct Gate<T, E> {
    shared: Arc<Shared>,
    key: Key,
    id: SubmissionId,
    admitted: u32,
    publisher: Publisher<T, E>,
}

impl<T, E> Gate<T, E> {
    fn finish(self, exit: Option<Exit<T, E>>) {
        let finish = self
            .shared
            .registry
            .lock()
            .unwrap()
            .finish(&self.key, self.id);
        let stop_reason = finish.as_ref().and_then(|f| f.reason);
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

        if let Some((next, token)) = finish.and_then(|f| f.next) {
            next.work.start(next.id, self.shared, token);
        }
    }

    fn check(&self) -> ControlFlow<()> {
        let registry = self.shared.registry.lock().unwrap();
        if registry.running(&self.key, self.id).is_some() {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }
}

impl<T, E> Host for Gate<T, E> {
    async fn begin_attempt(&mut self, number: u32) -> Option<TaskContext> {
        let registry = self.shared.registry.lock().unwrap();
        let token = registry.running(&self.key, self.id)?.clone();
        self.admitted = number;
        Some(TaskContext {
            key: self.key.clone(),
            attempt: number,
            token,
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
    use std::future::ready;
    use tokio::time::{advance, timeout};

    use super::*;
    use crate::StopReason;
    use crate::policy::{Backoff, Restart};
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
        let policy = Restart::never();
        let handle = shared
            .submit(key.clone(), task, policy, Backoff::default(), None)
            .unwrap();
        let control = handle.control();
        started.cancelled().await;
        let start = Instant::now();
        assert_eq!(control.cancel(5 * SECOND), Accepted);
        advance(4 * SECOND).await;
        assert_eq!(handle.cancel(10 * SECOND), AlreadyRequested);
        let submit = || shared.submit(key.clone(), ok, Restart::never(), Backoff::default(), None);
        assert_eq!(submit().unwrap_err(), RegistryError::KeyBusy);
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
            let handle = Shared::new()
                .submit(key, task, policy, Backoff::default(), None)
                .unwrap();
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
        let policy = Restart::never();
        let handle = shared
            .submit(key.clone(), ok, policy, Backoff::default(), None)
            .unwrap();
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
            .submit(key, task, Restart::on_failure(), backoff, None)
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
        let handle = Shared::new()
            .submit(key, ok, policy, Backoff::default(), None)
            .unwrap();
        let done = handle.await;
        assert_matches!(done.result, Err(TaskError::PolicyPanicked { reason }) if reason == "policy");
    }
}
