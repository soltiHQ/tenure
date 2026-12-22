use std::pin::Pin;
use std::sync::Weak;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::owner::Exit;
use crate::supervisor::Shared;
use crate::{CancelResult, Control, Key, StopReason, TaskError};

/// Identifies one accepted submission in this process.
///
/// All attempts of the same submission share this ID. A new submission
/// under the same key gets a different ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SubmissionId(pub(crate) u64, pub(crate) u64);

impl std::fmt::Display for SubmissionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.1, self.0)
    }
}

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

    /// The key shared by its attempts.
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
        exit: Exit<T, E>,
    ) -> Self {
        let result = match exit {
            Exit::Finished(result) => result.map_err(|error| TaskError::Failed { error, attempts }),
            Exit::Panicked(reason) => Err(TaskError::PolicyPanicked { reason }),
            Exit::Stopped => Err(match stop_reason {
                Some(reason) => TaskError::Cancelled { reason },
                None => TaskError::Interrupted,
            }),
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

/// Publishes completion after cleanup, even if the handle was dropped.
pub(crate) struct Publisher<T, E> {
    // Wake observers before the result receiver, including on early drop.
    finished: DropGuard,
    sender: oneshot::Sender<Completion<T, E>>,
}

impl<T, E> Publisher<T, E> {
    pub(crate) fn send(self, done: Completion<T, E>) {
        drop(self.finished);
        // There is just one receiver. Isolate delivery here, including the
        // destructor of an undeliverable result, without wrapping each poll.
        crate::wake::isolate(|| drop(self.sender.send(done)));
    }
}

/// The sole receiver of a submission's [`Completion`].
///
/// Dropping the handle detaches the receiver. Other controls remain valid.
/// Use `&mut handle` in [`tokio::select!`] to keep it if another branch wins.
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
    control: Control,
    receiver: oneshot::Receiver<Completion<T, E>>,
}

impl<T, E> Handle<T, E> {
    /// The receiver can be bound to its ID after registration.
    pub(crate) fn channel(
        key: Key,
        shared: Weak<Shared>,
    ) -> (Publisher<T, E>, impl FnOnce(SubmissionId) -> Self) {
        let (sender, receiver) = oneshot::channel();
        let finished = CancellationToken::new();
        let publisher = Publisher {
            finished: finished.clone().drop_guard(),
            sender,
        };
        let bind = move |id| Self {
            control: Control::new(id, key, shared, finished),
            receiver,
        };
        (publisher, bind)
    }

    /// Returns the ID of this submission.
    pub fn id(&self) -> SubmissionId {
        self.control.id()
    }

    /// Returns the key shared by all attempts.
    pub fn key(&self) -> &Key {
        self.control.key()
    }

    /// Returns an independent control for this submission.
    pub fn control(&self) -> Control {
        self.control.clone()
    }

    /// Requests cancellation without giving up the result.
    pub fn cancel(&self, grace: Duration) -> CancelResult {
        self.control.cancel(grace)
    }

    /// Returns whether this submission has finished.
    pub fn is_finished(&self) -> bool {
        self.control.is_finished()
    }
}

impl<T, E> Future for Handle<T, E> {
    type Output = Completion<T, E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let received = ready!(Pin::new(&mut self.receiver).poll(cx));
        Poll::Ready(received.unwrap_or_else(|_| {
            Completion::from_execution(self.id(), self.key().clone(), 0, None, Exit::Stopped)
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::sync::Arc;

    use tokio::time::{sleep, timeout};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{AttemptError, TaskContext};
    use CancelResult::{Accepted, AlreadyRequested, Finished};

    const SECOND: Duration = Duration::from_secs(1);

    #[tokio::test]
    async fn completion_can_arrive_before_binding_the_id() {
        let id = SubmissionId(7, 0);
        let key = Key::from("worker");
        let (publisher, bind) = Handle::<u32, ()>::channel(key.clone(), Weak::new());
        let done = Completion::from_execution(id, key.clone(), 1, None, Exit::Finished(Ok(42)));
        publisher.send(done);

        let handle = bind(id);
        assert!(handle.is_finished());
        assert_eq!(handle.id(), id);
        assert_eq!(handle.key(), &key);
        assert_eq!(handle.await.result.unwrap(), 42);
    }

    #[test]
    fn shutdown_keeps_the_value_or_the_original_error() {
        #[derive(Debug)]
        struct Saved(u64);
        #[derive(Debug)]
        struct FlushError(u16);

        let finish = |result: Result<Saved, FlushError>| {
            Completion::from_execution(
                SubmissionId(7, 0),
                Key::from("worker"),
                2,
                Some(StopReason::Shutdown),
                Exit::Finished(result.map_err(AttemptError::from)),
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
                SubmissionId(8, 0),
                Key::from("worker"),
                1,
                reason,
                Exit::Stopped,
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

        let id = SubmissionId(9, 0);
        let key = Key::from("worker");
        let (sender, bind) = Handle::<Saved, ()>::channel(key.clone(), Weak::new());
        let mut handle = bind(id);

        tokio::select! {
            biased;
            _ = &mut handle => panic!("completed before publication"),
            () = std::future::ready(()) => {}
        }

        let done = Completion::from_execution(
            id,
            key,
            2,
            Some(StopReason::Shutdown),
            Exit::Finished(Ok(Saved(42))),
        );
        sender.send(done);
        let done = handle.await;

        assert_eq!(done.attempts, 2);
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(done.result, Ok(Saved(42)));
    }

    #[tokio::test]
    async fn losing_the_sender_before_admission_reports_interruption() {
        let (sender, bind) = Handle::<(), ()>::channel(Key::from("worker"), Weak::new());
        let handle = bind(SubmissionId(10, 0));
        let id = handle.id();
        let key = handle.key().clone();
        let control = handle.control();
        drop(sender);
        timeout(SECOND, control.wait()).await.unwrap();

        let done = handle.await;
        assert_eq!(done.id, id);
        assert_eq!(done.key, key);
        assert_eq!(done.attempts, 0);
        assert_eq!(done.stop_reason, None);
        assert_matches!(done.result, Err(TaskError::Interrupted));
    }

    #[tokio::test]
    async fn dropping_the_handle_leaves_the_producer_running() {
        let id = SubmissionId(11, 0);
        let key = Key::from("worker");
        let (sender, bind) = Handle::<_, ()>::channel(key.clone(), Weak::new());
        let handle = bind(id);
        let control = handle.control();
        drop(handle);

        let dropped = CancellationToken::new();
        let signal = dropped.clone();
        let worker = tokio::spawn(async move {
            let value = std::mem::DropGuard::new(42, move |value| {
                if value == 42 {
                    signal.cancel();
                }
                panic!("undelivered result");
            });
            let done = Completion::from_execution(id, key, 1, None, Exit::Finished(Ok(value)));
            sender.send(done);
        });

        timeout(SECOND, control.wait()).await.unwrap();
        worker.await.unwrap();
        assert!(dropped.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn controls_can_stop_a_worker_without_keeping_shared_alive() {
        let shared = Shared::new();
        let weak = Arc::downgrade(&shared);
        let key = Key::from("worker");
        let started = CancellationToken::new();
        let signal = started.clone();
        let task = move |ctx: TaskContext| {
            signal.cancel();
            async move {
                ctx.cancelled().await;
                sleep(2 * SECOND).await;
                Ok::<_, ()>(42)
            }
        };

        let handle = shared.task(task).submit(key).unwrap();
        let first = handle.control();
        let second = first.clone();
        started.cancelled().await;
        drop(shared);

        assert_eq!(first.cancel(5 * SECOND), Accepted);
        assert_eq!(handle.cancel(5 * SECOND), AlreadyRequested);
        assert!(!handle.is_finished());
        assert!(timeout(SECOND, second.wait()).await.is_err());

        timeout(2 * SECOND, async {
            tokio::join!(first.wait(), second.wait());
        })
        .await
        .unwrap();

        assert!(handle.is_finished());
        assert!(weak.upgrade().is_none());
        assert_eq!(second.cancel(Duration::ZERO), Finished);
        timeout(SECOND, first.wait()).await.unwrap();
        let done = handle.await;
        assert_eq!(done.stop_reason, Some(StopReason::Requested));
        assert_eq!(done.result.unwrap(), 42);
    }
}
