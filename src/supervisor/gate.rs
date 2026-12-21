use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

use super::Shared;
use crate::observe::{AttemptResult, FinishKind, Phase};
use crate::owner::{Exit, Host};
use crate::policy::Attempt;
use crate::submission::Publisher;
use crate::{Completion, Key, SubmissionId, TaskContext};

/// Admits attempts and transfers ownership after the execution has been dropped.
pub(super) struct Gate<T, E> {
    pub(super) shared: Arc<Shared>,
    pub(super) key: Key,
    pub(super) id: SubmissionId,
    pub(super) token: CancellationToken,
    pub(super) permit: Option<OwnedSemaphorePermit>,
    pub(super) publisher: Publisher<T, E>,
}

impl<T, E> Gate<T, E> {
    pub(super) fn finish(self, exit: Exit<T, E>) {
        let kind = match &exit {
            Exit::Finished(result) => Some(FinishKind::Completed(AttemptResult::classify(result))),
            Exit::Panicked(_) => Some(FinishKind::PolicyPanicked),
            Exit::Stopped => None,
        };
        let finish = self
            .shared
            .update(|registry| registry.finish(&self.key, self.id, kind))
            .expect("only the owner can release its key");
        drop(self.permit);

        let done =
            Completion::from_execution(self.id, self.key, finish.attempts, finish.reason, exit);
        self.publisher.send(done);
        self.shared.published();
        if let Some((next, token)) = finish.next {
            next.work.start(next.id, self.shared, token);
        }
    }

    fn phase(&self, phase: Phase) -> ControlFlow<(), u32> {
        self.shared
            .update(|registry| registry.phase(&self.key, self.id, phase))
    }
}

impl<T, E> Host for Gate<T, E> {
    async fn begin_attempt(&mut self) -> Option<TaskContext> {
        if let Some(slots) = &self.shared.permits {
            self.phase(Phase::Ready).continue_value()?;
            self.permit = tokio::select! {
                biased;
                () = self.token.cancelled() => return None,
                permit = slots.clone().acquire_owned() => Some(permit.ok()?),
            };
        }

        // A stop can win while waiting for a permit, even before its wakeup.
        let attempt = self.phase(Phase::Running).continue_value()?;
        Some(TaskContext {
            key: self.key.clone(),
            attempt,
            token: self.token.clone(),
        })
    }

    fn finish_attempt<V, X>(&mut self, attempt: &Attempt<'_, V, X>) -> ControlFlow<()> {
        let flow = self.phase(Phase::Deciding {
            result: AttemptResult::classify(attempt.result),
            elapsed: attempt.elapsed,
        });
        drop(self.permit.take());
        flow.map_continue(|_| ())
    }

    fn waiting(&mut self, delay: Duration) -> ControlFlow<()> {
        self.phase(Phase::Backoff { delay }).map_continue(|_| ())
    }
}
