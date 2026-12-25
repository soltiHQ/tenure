//! Bounded observation of lifecycle changes within one supervisor.
//!
//! Start with [`Supervisor::subscribe`](crate::Supervisor::subscribe).
//! The first event follows the snapshot's revision. Each event groups all
//! changes from a registry operation, including both sides of a handoff.
//! Revisions have meaning only within one supervisor.
//!
//! ```
//! # use tenure::Supervisor;
//! use tenure::observe::{Change, RecvError};
//! # async fn watch(supervisor: &Supervisor) {
//! let (snapshot, mut events) = supervisor.subscribe();
//! let mut closed = snapshot.closed;
//! let mut view: std::collections::HashMap<_, _> =
//!     snapshot.submissions.into_iter().map(|status| (status.id, status)).collect();
//! loop {
//!     match events.recv().await {
//!         Ok(event) => {
//!             for change in event.changes.iter() {
//!                 match change {
//!                     Change::Updated(status) => { view.insert(status.id, status.clone()); }
//!                     Change::Finished { id, .. } => { view.remove(id); }
//!                     Change::Shutdown => closed = true,
//!                     _ => {}
//!                 }
//!             }
//!         }
//!         Err(RecvError::Lagged(_)) => {
//!             let snapshot = events.resync();
//!             closed = snapshot.closed;
//!             view = snapshot.submissions.into_iter().map(|status| (status.id, status)).collect();
//!         }
//!
//!         Err(RecvError::Closed) => break, // All accepted submissions have drained.
//!         Err(_) => break,
//!     }
//! }
//! # let _ = (closed, view);
//! # }
//! ```

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use crate::supervisor::Shared;
use crate::{AttemptError, Key, StopReason, SubmissionId};

/// Position in one supervisor's sequence of committed changes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(u64);

/// An instantaneous view of all current owners and reservations.
/// A key can appear twice. Match by both key and submission ID.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Snapshot {
    /// All changes through this revision are reflected in the snapshot.
    pub revision: Revision,
    /// Admission has closed. Existing owners may still be stopping.
    pub closed: bool,
    /// Live submissions in unspecified order.
    pub submissions: Vec<Status>,
}

/// A live submission. A stop request can coexist with a running attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Status {
    /// The key shared by the owner and its possible replacement.
    pub key: Key,
    /// ID within the originating supervisor.
    pub id: SubmissionId,
    /// Number of attempts admitted so far.
    pub attempts: u32,
    /// The most recent execution phase.
    pub phase: Phase,
    /// First accepted stop request, retained until completion.
    pub stop_reason: Option<StopReason>,
}

/// Execution phase of a live submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Phase {
    /// Waiting for the previous owner to release the key.
    Reserved,
    /// Owns the key and has yet to enter the next attempt.
    Ready,
    /// An attempt has been admitted.
    Running,
    /// The attempt returned. The next policy decision or cleanup is pending.
    #[non_exhaustive]
    Deciding {
        /// Classification without borrowing the typed result.
        result: AttemptResult,
        /// Time spent executing the attempt.
        elapsed: Duration,
    },
    /// Waiting between attempts.
    #[non_exhaustive]
    Backoff {
        /// The original scheduled delay.
        delay: Duration,
    },
}

/// Classification of an attempt that returned to the owner loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AttemptResult {
    /// The task returned a value.
    Success,
    /// The task returned an application error.
    Failed,
    /// The attempt exceeded its time limit.
    TimedOut,
    /// Creating or polling the attempt panicked.
    Panicked,
}

impl AttemptResult {
    pub(crate) fn classify<T, E>(result: &Result<T, AttemptError<E>>) -> Self {
        match result {
            Ok(_) => Self::Success,
            Err(AttemptError::Task { .. }) => Self::Failed,
            Err(AttemptError::Timeout { .. }) => Self::TimedOut,
            Err(AttemptError::Panicked { .. }) => Self::Panicked,
        }
    }
}

/// Terminal classification. The typed value or error belongs to the handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FinishKind {
    /// The owner retained its final attempt result.
    Completed(AttemptResult),
    /// Execution stopped without a final attempt result.
    Cancelled,
    /// Another replacement displaced a reservation.
    Superseded,
    /// A policy or delay calculation panicked.
    PolicyPanicked,
    /// Execution ended without a stop request or a result.
    Interrupted,
}

/// One atomic change to the supervisor, including all affected submissions.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Event {
    /// Consecutive position of this transaction.
    pub revision: Revision,
    /// Apply the entire batch before exposing the resulting view.
    pub changes: Arc<[Change]>,
}

/// A change to a snapshot. Finishing removes the matching submission.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Change {
    /// Insert or replace the complete status of this submission.
    Updated(Status),
    /// The submission left the registry. Result publication can still be in progress.
    #[non_exhaustive]
    Finished {
        /// Logical key.
        key: Key,
        /// ID of the submission leaving the registry.
        id: SubmissionId,
        /// Number of admitted attempts.
        attempts: u32,
        /// First stop request, independent of the result.
        stop_reason: Option<StopReason>,
        /// How execution ended.
        result: FinishKind,
    },
    /// Admission closed permanently.
    Shutdown,
}

/// Why the next event could not be delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RecvError {
    /// Old revisions were overwritten. Use [`Events::resync`] to rebuild the current view.
    #[error("missed {0} revisions")]
    Lagged(u128),
    /// The supervisor has drained and this cursor has no more events.
    #[error("event stream closed")]
    Closed,
}

/// One independent cursor. Dropping it detaches the observer.
pub struct Events {
    pub(crate) shared: Arc<Shared>,
    pub(crate) cursor: Revision,
}

impl std::fmt::Debug for Events {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Events")
            .field("cursor", &self.cursor)
            .finish_non_exhaustive()
    }
}

impl Events {
    /// Waits for the next revision. Safe to cancel in a select loop.
    ///
    /// # Errors
    ///
    /// [`RecvError::Lagged`] advances to just before the oldest retained event.
    /// [`RecvError::Closed`] is permanent.
    pub async fn recv(&mut self) -> Result<Event, RecvError> {
        loop {
            // Register interest before checking the cursor to cover concurrent commits.
            let notified = self.shared.changed.notified();
            if let Some(item) = self.shared.read_event(&mut self.cursor) {
                return item;
            }
            crate::wake::wait(notified).await;
        }
    }

    /// Replaces the cursor with a fresh snapshot boundary, discarding any backlog.
    pub fn resync(&mut self) -> Snapshot {
        let snapshot = self.shared.snapshot();
        self.cursor = snapshot.revision;
        snapshot
    }
}

impl Drop for Events {
    fn drop(&mut self) {
        self.shared.unsubscribe();
    }
}

/// Accessed only under the registry mutex. No subscriber callbacks here.
pub(crate) struct Journal {
    capacity: usize,
    readers: usize,
    pub(crate) revision: Revision,
    ring: VecDeque<Event>,
    batch: Vec<Change>,
    dirty: bool,
}

impl Journal {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            readers: 0,
            revision: Revision::default(),
            ring: VecDeque::new(),
            batch: Vec::new(),
            dirty: false,
        }
    }

    pub(crate) fn subscribe(&mut self) {
        self.readers += 1;
    }

    pub(crate) fn unsubscribe(&mut self) {
        self.readers -= 1;
        if self.readers == 0 {
            self.ring = VecDeque::new();
            self.batch = Vec::new();
        }
    }

    pub(crate) fn record(&mut self, change: impl FnOnce() -> Change) {
        self.dirty = true;
        if self.readers > 0 {
            self.batch.push(change());
        }
    }

    pub(crate) fn commit(&mut self) -> bool {
        if !std::mem::take(&mut self.dirty) {
            return false;
        }
        self.revision.0 = self
            .revision
            .0
            .checked_add(1)
            .expect("journal revisions exhausted");
        if self.readers == 0 {
            return false;
        }
        if self.ring.len() == self.capacity {
            self.ring.pop_front();
        }
        self.ring.push_back(Event {
            revision: self.revision,
            changes: self.batch.drain(..).collect(),
        });
        true
    }

    pub(crate) fn read(&self, cursor: &mut Revision) -> Option<Result<Event, RecvError>> {
        let available = self.revision.0 - cursor.0;
        if available == 0 {
            return None;
        }
        let kept = self.ring.len() as u64;
        if available > kept {
            let missed = available - kept;
            cursor.0 += missed;
            return Some(Err(RecvError::Lagged(missed.into())));
        }
        let event = self.ring[(kept - available) as usize].clone();
        *cursor = event.revision;
        Some(Ok(event))
    }
}

/// Current owner and optional waiting replacement for a key.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeySnapshot {
    /// Submission that still owns the key.
    pub owner: Status,
    /// Replacement waiting for the owner's cleanup.
    pub reservation: Option<Status>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "journal revisions exhausted")]
    fn last_revision_is_readable_and_never_wraps() {
        let mut journal = Journal::new(1);
        journal.revision = Revision(u64::MAX - 1);
        journal.subscribe();
        journal.record(|| Change::Shutdown);
        assert!(journal.commit());
        assert!(!journal.commit());

        let mut cursor = Revision::default();
        let lag = journal.read(&mut cursor).unwrap().unwrap_err();
        assert_eq!(lag, RecvError::Lagged(u128::from(u64::MAX - 1)));
        let last = journal.read(&mut cursor).unwrap().unwrap();
        assert_eq!(last.revision, Revision(u64::MAX));
        assert_eq!(cursor, last.revision);
        assert!(journal.read(&mut cursor).is_none());

        journal.unsubscribe();
        journal.record(|| unreachable!());
        journal.commit();
    }
}
