use std::fmt;
use std::sync::Weak;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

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
    finished: CancellationToken,
}

impl Control {
    pub(crate) fn new(
        id: SubmissionId,
        key: Key,
        shared: Weak<Shared>,
        finished: CancellationToken,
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

    /// Returns whether the submission has finished.
    pub fn is_finished(&self) -> bool {
        self.finished.is_cancelled()
    }

    /// Waits for completion without consuming the result.
    ///
    /// Multiple callers can wait concurrently or after completion.
    pub async fn wait(&self) {
        crate::wake::wait(self.finished.cancelled()).await;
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
