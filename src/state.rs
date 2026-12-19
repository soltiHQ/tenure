use std::time::Duration;

use crate::{CancelResult, StopReason, SubmissionId};

/// Ownership of a single key. Vacant corresponds to an absent registry entry.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum KeyState {
    Vacant,
    Occupied(SubmissionId),
    Stopping {
        owner: SubmissionId,
        reason: StopReason,
        grace: Duration,
        pending: Option<SubmissionId>,
    },
}

/// The result of a replacement request for one key.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub(crate) enum Replacement {
    /// The target does not match or the new ID is already in use.
    Rejected,
    /// Initiate the owner's first stop.
    StopOwner,
    /// The owner is already stopping. Keep its original stop request.
    Reserved,
    /// Complete the displaced submission without starting it.
    Superseded(SubmissionId),
}

impl KeyState {
    /// Reserves a free key for a fresh submission.
    #[must_use]
    pub(crate) fn submit(&mut self, id: SubmissionId) -> bool {
        if !matches!(self, Self::Vacant) {
            return false;
        }
        *self = Self::Occupied(id);
        true
    }

    /// Replaces the pending submission if present, otherwise the owner.
    /// The caller supplies a fresh ID for the new submission.
    pub(crate) fn replace(
        &mut self,
        target: SubmissionId,
        next: SubmissionId,
        grace: Duration,
    ) -> Replacement {
        if next == target {
            return Replacement::Rejected;
        }

        match self {
            Self::Occupied(owner) if *owner == target => {
                *self = Self::Stopping {
                    owner: target,
                    reason: StopReason::Replaced,
                    grace,
                    pending: Some(next),
                };
                Replacement::StopOwner
            }
            Self::Stopping { owner, pending, .. }
                if *owner != next && pending.unwrap_or(*owner) == target =>
            {
                match pending.replace(next) {
                    Some(id) => Replacement::Superseded(id),
                    None => Replacement::Reserved,
                }
            }
            _ => Replacement::Rejected,
        }
    }

    /// Cancelling a pending submission leaves the owner's stop intact.
    pub(crate) fn cancel(&mut self, target: SubmissionId, grace: Duration) -> CancelResult {
        match self {
            Self::Occupied(owner) if *owner == target => {
                *self = Self::Stopping {
                    owner: target,
                    reason: StopReason::Requested,
                    grace,
                    pending: None,
                };
                CancelResult::Accepted
            }
            Self::Stopping { owner, .. } if *owner == target => CancelResult::AlreadyRequested,
            Self::Stopping { pending, .. } if *pending == Some(target) => {
                *pending = None;
                CancelResult::Accepted
            }
            _ => CancelResult::Finished,
        }
    }

    /// Releases or transfers the key after cleanup. Returns false for a stale exit.
    #[must_use]
    pub(crate) fn finish(&mut self, id: SubmissionId) -> bool {
        *self = match *self {
            Self::Occupied(owner) if owner == id => Self::Vacant,
            Self::Stopping { owner, pending, .. } if owner == id => {
                pending.map_or(Self::Vacant, Self::Occupied)
            }
            _ => return false,
        };
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CancelResult::{Accepted, AlreadyRequested, Finished};
    use KeyState::{Occupied, Stopping, Vacant};
    use Replacement::{Rejected, Reserved, StopOwner, Superseded};

    const A: SubmissionId = SubmissionId(10);
    const B: SubmissionId = SubmissionId(11);
    const C: SubmissionId = SubmissionId(12);
    const D: SubmissionId = SubmissionId(13);
    const GRACE: Duration = Duration::from_secs(5);
    const ZERO: Duration = Duration::ZERO;

    #[test]
    fn only_the_owner_can_release_an_occupied_key() {
        let mut key = Vacant;
        assert_eq!(key.replace(A, B, GRACE), Rejected);
        assert_eq!(key.cancel(A, GRACE), Finished);
        assert!(!key.finish(A));

        assert!(key.submit(A));
        assert!(!key.submit(B));
        assert!(!key.finish(B));
        assert_eq!(key, Occupied(A));

        assert!(key.finish(A));
        assert_eq!(key, Vacant);
        assert!(key.submit(B));
        assert!(!key.finish(A));
        assert_eq!(key.cancel(A, ZERO), Finished);
        assert_eq!(key.replace(A, C, ZERO), Rejected);
        assert_eq!(key, Occupied(B));
    }

    #[test]
    fn a_replacement_cannot_reuse_a_live_id() {
        let mut key = Occupied(A);
        assert_eq!(key.replace(A, A, GRACE), Rejected);
        assert_eq!(key.replace(A, B, GRACE), StopOwner);
        assert_eq!(key.replace(B, B, ZERO), Rejected);
        assert_eq!(key.replace(B, A, ZERO), Rejected);
        assert!(key.finish(A));
        assert_eq!(key, Occupied(B));
    }

    #[test]
    fn only_the_pending_id_can_replace_a_pending_submission() {
        let mut key = Occupied(A);
        assert_eq!(key.replace(A, B, GRACE), StopOwner);
        assert!(!key.submit(C));
        assert!(!key.finish(B));
        assert_eq!(key.replace(A, C, ZERO), Rejected);
        assert_eq!(key.replace(B, C, ZERO), Superseded(B));
        assert_eq!(key.cancel(B, ZERO), Finished);
        assert_eq!(key.replace(B, D, ZERO), Rejected);
        assert_eq!(key.replace(C, D, ZERO), Superseded(C));
        assert_eq!(
            key,
            Stopping {
                owner: A,
                reason: StopReason::Replaced,
                grace: GRACE,
                pending: Some(D),
            }
        );

        assert!(key.finish(A));
        assert_eq!(key, Occupied(D));
        assert!(!key.submit(SubmissionId(14)));
        assert!(!key.finish(A));
        assert_eq!(key, Occupied(D));
    }

    #[test]
    fn cancelling_a_replacement_keeps_the_owner_stopping() {
        let mut key = Occupied(A);
        assert_eq!(key.replace(A, B, GRACE), StopOwner);
        assert_eq!(key.cancel(B, ZERO), Accepted);
        assert_eq!(key.cancel(B, ZERO), Finished);
        assert!(!key.submit(C));
        assert_eq!(
            key,
            Stopping {
                owner: A,
                reason: StopReason::Replaced,
                grace: GRACE,
                pending: None,
            }
        );

        assert_eq!(key.replace(A, C, ZERO), Reserved);
        assert_eq!(key.cancel(C, ZERO), Accepted);
        assert!(key.finish(A));
        assert_eq!(key, Vacant);
    }

    #[test]
    fn the_first_stop_survives_later_requests_and_replacements() {
        let mut key = Occupied(A);
        assert_eq!(key.cancel(A, GRACE), Accepted);
        assert_eq!(key.replace(A, B, ZERO), Reserved);
        assert_eq!(key.cancel(A, ZERO), AlreadyRequested);
        assert_eq!(key.replace(B, C, ZERO), Superseded(B));
        assert_eq!(
            key,
            Stopping {
                owner: A,
                reason: StopReason::Requested,
                grace: GRACE,
                pending: Some(C),
            }
        );
        assert!(key.finish(A));
        assert_eq!(key, Occupied(C));
    }

    #[test]
    fn replacement_targets_the_same_id_on_either_side_of_handoff() {
        for finish_first in [false, true] {
            let mut key = Occupied(A);
            assert_eq!(key.replace(A, B, GRACE), StopOwner);

            if finish_first {
                assert!(key.finish(A));
                assert_eq!(key.replace(B, C, ZERO), StopOwner);
                assert!(key.finish(B));
            } else {
                assert_eq!(key.replace(B, C, ZERO), Superseded(B));
                assert!(key.finish(A));
            }

            assert_eq!(key, Occupied(C));
        }
    }
}
