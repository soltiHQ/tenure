use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::sync::oneshot;

use crate::{AttemptError, Key, StopReason, TaskError};

/// Identifies one accepted submission within a supervisor.
///
/// All attempts of the same submission share this ID. A new submission
/// under the same key gets a different ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SubmissionId(pub(crate) u64);

/// The final result of one accepted submission.
///
/// # Examples
///
/// ```
/// use tenure::{Completion, TaskError};
///
/// fn saved<E>(done: Completion<u64, E>) -> Result<u64, TaskError<E>> {
///     done.result
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct Completion<T, E> {
    /// The ID assigned when this submission was accepted.
    pub id: SubmissionId,

    /// The key shared by it's attempts.
    pub key: Key,

    /// Number of attempts admitted, saturating at `u32::MAX`.
    pub attempts: u32,

    /// The first accepted stop request, if any.
    pub stop_reason: Option<StopReason>,

    /// The owned result.
    pub result: Result<T, TaskError<E>>,
}

impl<T, E> Completion<T, E> {
    pub(crate) fn from_execution(
        id: SubmissionId,
        key: Key,
        attempts: u32,
        stop_reason: Option<StopReason>,
        last: Option<Result<T, AttemptError<E>>>,
    ) -> Self {
        let result = match (last, stop_reason) {
            (Some(result), _) => result.map_err(|error| TaskError::Failed { error, attempts }),
            (None, Some(reason)) => Err(TaskError::Cancelled { reason }),
            (None, None) => Err(TaskError::Interrupted),
        };

        Self {
            id,
            key,
            attempts,
            stop_reason,
            result,
        }
    }
}

/// The solo receiver of a submission's [`Completion`].
///
/// Dropping a handle discards the right to receive the result. The
/// submission continues under the supervisor's control.
///
/// # Examples
///
/// ```
/// use tenure::{Handle, TaskError};
///
/// async fn saved<E>(handle: Handle<u64, E>) -> Result<u64, TaskError<E>> {
///     handle.await.result
/// }
/// ```
#[derive(Debug)]
#[must_use = "dropping the handle detaches from the submission"]
pub struct Handle<T, E> {
    id: SubmissionId,
    key: Key,
    receiver: oneshot::Receiver<Completion<T, E>>,
}

impl<T, E> Handle<T, E> {
    /// Once admitted, a submission must publish its completion even on abort.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "Supervisor is not wired up yet")
    )]
    pub(crate) fn channel(id: SubmissionId, key: Key) -> (oneshot::Sender<Completion<T, E>>, Self) {
        let (sender, receiver) = oneshot::channel();
        (sender, Self { id, key, receiver })
    }

    /// Returns the ID of this submission.
    pub fn id(&self) -> SubmissionId {
        self.id
    }

    /// Returns the key shared by all attempts.
    pub fn key(&self) -> &Key {
        &self.key
    }
}

impl<T, E> Future for Handle<T, E> {
    type Output = Completion<T, E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let received = ready!(Pin::new(&mut self.receiver).poll(cx));
        Poll::Ready(received.unwrap_or_else(|_| {
            Completion::from_execution(self.id, self.key.clone(), 0, None, None)
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn shutdown_keeps_the_value_or_the_original_error() {
        #[derive(Debug)]
        struct Saved(u64);
        #[derive(Debug)]
        struct FlushError(u16);

        let finish = |result: Result<Saved, FlushError>| {
            Completion::from_execution(
                SubmissionId(7),
                Key::from("worker"),
                2,
                Some(StopReason::Shutdown),
                Some(result.map_err(AttemptError::from)),
            )
        };

        let done = finish(Ok(Saved(42)));
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(done.result, Ok(Saved(42)));

        let done = finish(Err(FlushError(503)));
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(
            done.result,
            Err(TaskError::Failed {
                attempts: 2,
                error: AttemptError::Task {
                    error: FlushError(503)
                },
            })
        );
    }

    #[test]
    fn interruption_only_reports_a_known_stop_reason() {
        let finish = |reason| {
            Completion::<(), ()>::from_execution(
                SubmissionId(8),
                Key::from("worker"),
                1,
                reason,
                None,
            )
        };

        let stopped = finish(Some(StopReason::Requested));
        assert_matches!(
            stopped.result,
            Err(TaskError::Cancelled {
                reason: StopReason::Requested
            })
        );

        let lost = finish(None);
        assert_eq!(lost.stop_reason, None);
        assert_matches!(lost.result, Err(TaskError::Interrupted));
    }

    #[tokio::test]
    async fn losing_a_select_keeps_the_result_available() {
        #[derive(Debug)]
        struct Saved(u64);

        let id = SubmissionId(9);
        let key = Key::from("worker");
        let (sender, mut handle) = Handle::<Saved, ()>::channel(id, key.clone());

        tokio::select! {
            biased;
            _ = &mut handle => panic!("completed before publication"),
            () = std::future::ready(()) => {}
        }

        let done =
            Completion::from_execution(id, key, 2, Some(StopReason::Shutdown), Some(Ok(Saved(42))));
        sender.send(done).unwrap();
        let done = handle.await;

        assert_eq!(done.attempts, 2);
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(done.result, Ok(Saved(42)));
    }

    #[tokio::test]
    async fn losing_the_sender_before_admission_reports_interruption() {
        let (sender, handle) = Handle::<(), ()>::channel(SubmissionId(10), Key::from("worker"));
        let id = handle.id();
        let key = handle.key().clone();
        drop(sender);

        let done = handle.await;
        assert_eq!(done.id, id);
        assert_eq!(done.key, key);
        assert_eq!(done.attempts, 0);
        assert_eq!(done.stop_reason, None);
        assert_matches!(done.result, Err(TaskError::Interrupted));
    }

    #[tokio::test]
    async fn dropping_the_handle_leaves_the_producer_running() {
        let id = SubmissionId(11);
        let key = Key::from("worker");
        let (sender, handle) = Handle::<u32, ()>::channel(id, key.clone());

        let worker = tokio::spawn(async move {
            let done = Completion::from_execution(id, key, 1, None, Some(Ok(42)));
            sender.send(done)
        });

        drop(handle);
        let undelivered = worker.await.unwrap().unwrap_err();
        assert_eq!(undelivered.result.unwrap(), 42);
    }
}
