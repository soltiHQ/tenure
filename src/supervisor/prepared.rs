use std::sync::Arc;
use std::time::Duration;

use crate::context::StopSignal;

use super::{Shared, gate::Gate};
use crate::owner::lifecycle;
use crate::policy::{Policy, RetryDelay};
use crate::registry::Skipped;
use crate::submission::Publisher;
use crate::{Completion, Key, SubmissionId, Task, TaskError};

/// Resolve a reservation after releasing the registry lock.
pub(super) trait Pending: Send {
    fn start(self: Box<Self>, id: SubmissionId, shared: Arc<Shared>, token: StopSignal);
    fn skip(self: Box<Self>, id: SubmissionId, why: Skipped);
    fn reject(self: Box<Self>);
}

/// Typed inputs and the result sender. The owner is created on launch.
pub(super) struct Prepared<J: Task, P, B> {
    pub(super) key: Key,
    pub(super) task: J,
    pub(super) policy: P,
    pub(super) backoff: B,
    pub(super) limit: Option<Duration>,
    pub(super) reset_after: Option<Duration>,
    pub(super) publisher: Publisher<J::Output, J::Error>,
}

impl<J, P, B> Prepared<J, P, B>
where
    J: Task + Send + 'static,
    J::Future: Send,
    J::Output: Send,
    J::Error: Send,
    P: Policy<J::Output, J::Error> + Send + 'static,
    B: RetryDelay + Send + 'static,
{
    pub(super) fn launch(self, id: SubmissionId, shared: &Arc<Shared>, token: StopSignal) {
        let gate = Gate {
            shared: shared.clone(),
            key: self.key.clone(),
            id,
            token: token.clone(),
            permit: None,
            publisher: self.publisher,
        };

        // Arm cleanup before handing the future to the runtime.
        let watcher = shared.clone();
        let owner = lifecycle::prepare(
            gate,
            self.task,
            self.policy,
            self.backoff,
            (self.limit, self.reset_after),
            async move { watcher.expired(&self.key, id, token).await },
            Gate::finish,
        );
        shared.runtime.spawn(owner);
    }
}

impl<J, P, B> Pending for Prepared<J, P, B>
where
    J: Task + Send + 'static,
    J::Future: Send,
    J::Output: Send,
    J::Error: Send,
    P: Policy<J::Output, J::Error> + Send + 'static,
    B: RetryDelay + Send + 'static,
{
    fn start(self: Box<Self>, id: SubmissionId, shared: Arc<Shared>, token: StopSignal) {
        self.launch(id, &shared, token);
    }

    fn reject(self: Box<Self>) {
        lifecycle::drop_inputs(self.task, self.policy, self.backoff);
    }

    fn skip(self: Box<Self>, id: SubmissionId, why: Skipped) {
        lifecycle::drop_inputs(self.task, self.policy, self.backoff);

        let (stop_reason, error) = match why {
            Skipped::Cancelled(reason) => (Some(reason), TaskError::Cancelled { reason }),
            Skipped::Superseded => (None, TaskError::Superseded),
        };
        let done = Completion {
            id,
            key: self.key,
            attempts: 0,
            stop_reason,
            result: Err(error),
        };
        self.publisher.send(done);
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::future::ready;
    use std::mem::DropGuard;
    use std::sync::Weak;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::policy::{Backoff, Restart};
    use crate::{Handle, StopReason, TaskContext};

    #[tokio::test]
    async fn start_uses_the_existing_registration() {
        let shared = Shared::new();
        let key = Key::from("report");
        let (id, token) = shared.registry.lock().unwrap().submit(&key).unwrap();
        let (publisher, bind) = Handle::channel(key.clone(), Arc::downgrade(&shared));
        let handle = bind(id);
        let work: Box<dyn Pending> = Box::new(Prepared {
            key,
            task: |ctx: TaskContext| ready(Ok::<_, ()>(ctx.attempt())),
            policy: Restart::never(),
            backoff: Backoff::default(),
            limit: None,
            reset_after: None,
            publisher,
        });

        work.start(id, shared, token);
        let done = handle.await;
        assert_eq!(done.id, id);
        assert_eq!(done.attempts, 1);
        assert_eq!(done.result.unwrap(), 1);
    }

    #[tokio::test]
    async fn skip_cleans_up_before_publishing_even_if_drop_panics() {
        for why in [
            Skipped::Cancelled(StopReason::Requested),
            Skipped::Superseded,
        ] {
            let id = SubmissionId(7, 0);
            let key = Key::from("report");
            let (publisher, bind) = Handle::channel(key.clone(), Weak::new());
            let handle = bind(id);
            let control = handle.control();
            let cleaned = CancellationToken::new();
            let guard = DropGuard::new(cleaned.clone(), move |signal| {
                if !control.is_finished() {
                    signal.cancel();
                }
                panic!("task drop");
            });
            let work: Box<dyn Pending> = Box::new(Prepared {
                key,
                task: move |_: TaskContext| {
                    let _keep = &guard;
                    ready(Ok::<_, ()>(42))
                },
                policy: Restart::never(),
                backoff: Backoff::default(),
                limit: None,
                reset_after: None,
                publisher,
            });

            let cancelled = matches!(why, Skipped::Cancelled(_));
            work.skip(id, why);
            assert!(cleaned.is_cancelled());
            assert!(handle.is_finished());
            let done = handle.await;
            assert_eq!(done.attempts, 0);
            if cancelled {
                assert_eq!(done.stop_reason, Some(StopReason::Requested));
                assert_matches!(
                    done.result,
                    Err(TaskError::Cancelled {
                        reason: StopReason::Requested
                    })
                );
            } else {
                assert_eq!(done.stop_reason, None);
                assert_matches!(done.result, Err(TaskError::Superseded));
            }
        }
    }
}
