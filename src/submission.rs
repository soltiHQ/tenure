use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use crate::control::{CompletionGuard, CompletionSignal};
use tokio::sync::oneshot;

use crate::owner::Exit;
use crate::supervisor::Shared;
use crate::{CancelResult, Control, DynSource, Key, StopReason, TaskError};

/// Identifies one accepted submission in this process.
///
/// All attempts of the same submission share this ID. A new submission
/// under the same key gets a different ID.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubmissionId(pub(crate) u64, pub(crate) u64);

impl std::fmt::Display for SubmissionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.1, self.0)
    }
}

impl std::fmt::Debug for SubmissionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SubmissionId({self})")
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
    /// Consumes the completion and exposes a dynamic application error as a source.
    ///
    /// Use this for tasks returning `anyhow::Error` or
    /// `Box<dyn std::error::Error + Send + Sync>`. For concrete errors such
    /// as [`std::io::Error`], use [`result`](Self::result) directly.
    ///
    /// # Errors
    ///
    /// Preserves the [`TaskError`] variant, including the attempt count in
    /// [`TaskError::Failed`].
    /// For an application failure, the source chain leads through
    /// [`AttemptError`](crate::AttemptError) to the error borrowed from `E`.
    ///
    /// # Examples
    ///
    /// ```
    /// use tenure::{Supervisor, TaskContext};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> anyhow::Result<()> {
    /// let supervisor = Supervisor::new()?;
    /// let job = supervisor.submit("read", |_: TaskContext| async {
    ///     Ok::<_, anyhow::Error>(42)
    /// })?;
    /// let done = job.await;
    /// assert_eq!(done.into_dyn_result()?, 42);
    /// # supervisor.shutdown(std::time::Duration::ZERO).await;
    /// # Ok(())
    /// # }
    /// ```
    pub fn into_dyn_result(self) -> Result<T, TaskError<DynSource<E>>>
    where
        E: std::fmt::Debug + AsRef<dyn std::error::Error + Send + Sync> + 'static,
    {
        self.result.map_err(TaskError::into_dyn_source)
    }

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
    // The result goes first, including on early drop: "finished" must never
    // promise a result that has not been delivered yet.
    sender: oneshot::Sender<Completion<T, E>>,
    finished: CompletionGuard,
}

impl<T, E> Publisher<T, E> {
    pub(crate) fn send(self, done: Completion<T, E>) {
        // There is just one receiver. Isolate delivery here, including the
        // destructor of an undeliverable result, without wrapping each poll.
        crate::wake::isolate(|| drop(self.sender.send(done)));
        drop(self.finished);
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
        let finished = Arc::new(CompletionSignal::default());
        let publisher = Publisher {
            finished: CompletionGuard(finished.clone()),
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

    /// Returns whether the result is ready or this handle already yielded it.
    ///
    /// Tokio can still yield `Pending` for cooperative scheduling even when
    /// the result is available. Await the handle to receive it.
    pub fn is_finished(&self) -> bool {
        !self.receiver.is_empty() || self.control.is_finished()
    }
}

impl<T, E> Future for Handle<T, E> {
    type Output = Completion<T, E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let received = ready!(Pin::new(&mut self.receiver).poll(cx));
        // Mark without waking controls: receiving a value must not run an
        // arbitrary control waker inline. The publisher owns notification.
        self.control.finish();
        Poll::Ready(received.unwrap_or_else(|_| {
            Completion::from_execution(self.id(), self.key().clone(), 0, None, Exit::Stopped)
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::pin::pin;
    use std::sync::{Arc, Mutex, mpsc};
    use std::task::{Wake, Waker};

    use tokio::time::{sleep, timeout};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{AttemptError, TaskContext};
    use CancelResult::{Accepted, AlreadyRequested, Finished};

    const SECOND: Duration = Duration::from_secs(1);
    const ID: SubmissionId = SubmissionId(7, 0);
    const KEY: &str = "worker";

    #[test]
    fn submission_id_formats_scope_before_sequence() {
        let id = SubmissionId(42, 7);
        assert_eq!(id.to_string(), "7:42");
        assert_eq!(format!("{id:?}"), "SubmissionId(7:42)");
    }

    fn channel<T, E>() -> (Publisher<T, E>, Handle<T, E>) {
        let (publisher, bind) = Handle::channel(Key::from(KEY), Weak::new());
        (publisher, bind(ID))
    }

    fn success<T>(value: T) -> Completion<T, ()> {
        Completion::from_execution(ID, Key::from(KEY), 1, None, Exit::Finished(Ok(value)))
    }

    #[tokio::test]
    async fn completion_can_arrive_before_binding_the_id() {
        let (publisher, bind) = Handle::channel(Key::from(KEY), Weak::new());
        publisher.send(success(42));

        let handle = bind(ID);
        assert!(handle.is_finished());
        assert_eq!(handle.id(), ID);
        assert_eq!(handle.key().as_str(), KEY);
        assert_eq!(handle.await.result.unwrap(), 42);
    }

    #[tokio::test]
    async fn losing_a_select_preserves_the_shutdown_value_or_error() {
        #[derive(Debug)]
        struct Saved(u64);
        #[derive(Debug)]
        struct FlushError(u16);

        for result in [Ok(Saved(42)), Err(FlushError(503))] {
            let (publisher, mut handle) = channel();
            tokio::select! {
                biased;
                _ = &mut handle => panic!("completed before publication"),
                () = std::future::ready(()) => {}
            }

            let saved = result.is_ok();
            publisher.send(Completion::from_execution(
                ID,
                Key::from(KEY),
                2,
                Some(StopReason::Shutdown),
                Exit::Finished(result.map_err(AttemptError::from)),
            ));
            let done = handle.await;
            assert_eq!(done.attempts, 2);
            assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
            if saved {
                assert_matches!(done.result, Ok(Saved(42)));
            } else {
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
        }
    }

    #[tokio::test]
    async fn losing_the_sender_before_admission_reports_interruption() {
        let (sender, handle) = channel::<(), ()>();
        let control = handle.control();
        drop(sender);
        timeout(SECOND, control.wait()).await.unwrap();

        let done = handle.await;
        assert_eq!(done.id, ID);
        assert_eq!(done.key.as_str(), KEY);
        assert_eq!(done.attempts, 0);
        assert_eq!(done.stop_reason, None);
        assert_matches!(done.result, Err(TaskError::Interrupted));
    }

    /// Runs a check at the very moment a waiter is woken.
    struct OnWake<F>(F);

    impl<F: Fn() + Send + Sync + 'static> Wake for OnWake<F> {
        fn wake(self: Arc<Self>) {
            (self.0)();
        }
    }

    fn poll_handle(handle: &mut Handle<u32, ()>, waker: &Waker) -> Poll<Completion<u32, ()>> {
        Pin::new(handle).poll(&mut Context::from_waker(waker))
    }

    #[test]
    fn finished_means_the_result_is_ready() {
        for lost in [false, true] {
            let (publisher, handle) = channel();
            let control = handle.control();
            let handle = Mutex::new(handle);
            let (seen, checks) = mpsc::channel();
            let waker = Waker::from(Arc::new(OnWake(move || {
                let mut handle = handle.lock().unwrap();
                let finished = handle.is_finished();
                let received = poll_handle(&mut handle, Waker::noop()).is_ready();
                seen.send((finished, received)).unwrap();
            })));
            let mut wait = pin!(control.wait());
            let mut cx = Context::from_waker(&waker);
            assert!(wait.as_mut().poll(&mut cx).is_pending());

            if lost {
                drop(publisher);
            } else {
                publisher.send(success(42));
            }
            assert_eq!(checks.try_recv(), Ok((true, true)), "lost: {lost}");
        }
    }

    #[test]
    fn a_received_result_means_finished() {
        let (publisher, handle) = channel();
        let control = handle.control();
        let handle = Arc::new(Mutex::new(handle));
        let (seen, checks) = mpsc::channel();
        let taken = handle.clone();
        let waker = Waker::from(Arc::new(OnWake(move || {
            let received = poll_handle(&mut taken.lock().unwrap(), Waker::noop()).is_ready();
            seen.send((received, control.is_finished())).unwrap();
        })));
        assert!(poll_handle(&mut handle.lock().unwrap(), &waker).is_pending());

        publisher.send(success(42));
        assert_eq!(checks.try_recv(), Ok((true, true)));
    }

    #[test]
    fn receiving_ready_value_does_not_run_a_control_waker_inline() {
        let (publisher, mut handle) = channel();
        let control = handle.control();
        let (entered, wake_entered) = mpsc::channel();
        let (resume, wait_resume) = mpsc::channel();
        let wait_resume = Mutex::new(wait_resume);
        let handle_waker = Waker::from(Arc::new(OnWake(move || {
            entered.send(()).unwrap();
            wait_resume.lock().unwrap().recv_timeout(SECOND).unwrap();
        })));
        assert!(poll_handle(&mut handle, &handle_waker).is_pending());

        let (control_woke, observed) = mpsc::channel();
        let control_waker = Waker::from(Arc::new(OnWake(move || control_woke.send(()).unwrap())));
        let mut waiter = pin!(control.wait());
        assert!(
            waiter
                .as_mut()
                .poll(&mut Context::from_waker(&control_waker))
                .is_pending()
        );
        let send = std::thread::spawn(move || publisher.send(success(42)));
        wake_entered.recv_timeout(SECOND).unwrap();
        assert!(handle.is_finished());
        assert!(poll_handle(&mut handle, Waker::noop()).is_ready());
        assert!(control.is_finished());
        assert!(observed.try_recv().is_err());
        resume.send(()).unwrap();
        send.join().unwrap();
        observed.recv_timeout(SECOND).unwrap();
    }

    #[tokio::test]
    async fn dropping_the_handle_leaves_the_producer_running() {
        let (sender, handle) = channel();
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
            sender.send(success(value));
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
