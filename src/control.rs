use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct CompletionSignal {
    ready: AtomicBool,
    changed: Notify,
}

impl CompletionSignal {
    fn mark(&self) {
        self.ready.store(true, Ordering::Release);
    }
}

pub(crate) struct CompletionGuard(pub(crate) Arc<CompletionSignal>);

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        self.0.mark();
        self.0.changed.notify_waiters();
    }
}

use crate::supervisor::Shared;
use crate::{Key, SubmissionId};

/// What happened to a cancellation request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum CancelResult {
    /// This request initiated the stop. Cleanup may still be running.
    Accepted,
    /// An earlier request set the reason; this call may shorten its grace.
    AlreadyRequested,
    /// No active owner or reservation matches this key and ID.
    /// Cleanup may still be running. Use [`Control::wait`] to await completion.
    Finished,
}

/// Shared control of one submission, independent of its result type.
///
/// Clones address the same submission, even when another one reuses its key.
/// Dropping a control leaves the submission running.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tenure::Control;
///
/// async fn stop(worker: Control) {
///     let _ = worker.cancel(Duration::from_secs(5));
///     worker.wait().await;
/// }
/// ```
#[derive(Clone)]
pub struct Control {
    id: SubmissionId,
    key: Key,
    shared: Weak<Shared>,
    finished: Arc<CompletionSignal>,
}

impl Control {
    pub(crate) fn new(
        id: SubmissionId,
        key: Key,
        shared: Weak<Shared>,
        finished: Arc<CompletionSignal>,
    ) -> Self {
        Self {
            id,
            key,
            shared,
            finished,
        }
    }

    /// Returns the ID of the submission under control.
    pub fn id(&self) -> SubmissionId {
        self.id
    }

    /// Returns the key shared by all attempts.
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Requests a stop with the given grace period.
    ///
    /// The first stop reason wins; a later request may shorten the deadline.
    /// Use [`wait`](Self::wait) to observe completion.
    pub fn cancel(&self, grace: Duration) -> CancelResult {
        if self.is_finished() {
            return CancelResult::Finished;
        }
        match self.shared.upgrade() {
            Some(shared) => shared.cancel(&self.key, self.id, grace),
            None => CancelResult::Finished,
        }
    }

    /// For the receiver of the result, which can be ahead of the publisher.
    pub(crate) fn finish(&self) {
        self.finished.mark();
    }

    /// Returns whether the submission has finished.
    pub fn is_finished(&self) -> bool {
        self.finished.ready.load(Ordering::Acquire)
    }

    /// Waits for completion without consuming the result.
    ///
    /// Multiple callers can wait concurrently or after completion. A result
    /// receiver's waker runs synchronously during publication and can delay
    /// notification of pending controls if it blocks. A control polled after
    /// the result has been consumed can complete without that notification.
    pub async fn wait(&self) {
        let mut changed = std::pin::pin!(self.finished.changed.notified());
        crate::wake::wait(std::future::poll_fn(|cx| {
            if self.is_finished() {
                Poll::Ready(())
            } else {
                changed.as_mut().poll(cx)
            }
        }))
        .await;
    }
}

impl fmt::Debug for Control {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Control")
            .field("id", &self.id)
            .field("key", &self.key)
            .field("finished", &self.is_finished())
            .finish()
    }
}
