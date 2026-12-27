use crate::{CancelResult, StopReason, SubmissionId};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Reservation<P> {
    pub(crate) id: SubmissionId,
    pub(crate) work: P,
}

/// Ownership of a single key. Only a waiting submission lives here.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum KeyState<P> {
    Vacant,
    Occupied(SubmissionId),
    Stopping {
        owner: SubmissionId,
        reason: StopReason,
        pending: Option<Reservation<P>>,
    },
}

/// Return rejected or displaced work to the caller.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub(crate) enum Replacement<P> {
    Rejected(Reservation<P>),
    StopOwner,
    Reserved,
    Superseded(Reservation<P>),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Release<P> {
    pub(crate) reason: Option<StopReason>,
    pub(crate) next: Option<Reservation<P>>,
}

impl<P> KeyState<P> {
    #[must_use]
    pub(crate) fn submit(&mut self, id: SubmissionId) -> bool {
        if !matches!(self, Self::Vacant) {
            return false;
        }
        *self = Self::Occupied(id);
        true
    }

    /// Target the pending submission if present, otherwise the owner.
    pub(crate) fn replace(&mut self, target: SubmissionId, next: Reservation<P>) -> Replacement<P> {
        if target == next.id {
            return Replacement::Rejected(next);
        }

        match self {
            Self::Occupied(owner) if *owner == target => {
                *self = Self::Stopping {
                    owner: target,
                    reason: StopReason::Replaced,
                    pending: Some(next),
                };
                Replacement::StopOwner
            }
            Self::Stopping { owner, pending, .. } => {
                let expected = pending.as_ref().map_or(*owner, |p| p.id);
                if target != expected || next.id == *owner {
                    return Replacement::Rejected(next);
                }

                match pending.replace(next) {
                    Some(old) => Replacement::Superseded(old),
                    None => Replacement::Reserved,
                }
            }
            _ => Replacement::Rejected(next),
        }
    }

    /// Keep an earlier stop and detach the reservation before draining.
    pub(crate) fn shutdown(&mut self) -> (bool, Option<Reservation<P>>) {
        match self {
            Self::Occupied(owner) => {
                *self = Self::Stopping {
                    owner: *owner,
                    reason: StopReason::Shutdown,
                    pending: None,
                };
                (true, None)
            }
            Self::Stopping { pending, .. } => (false, pending.take()),
            Self::Vacant => (false, None),
        }
    }

    /// Taking the reservation leaves the owner's stop intact.
    pub(crate) fn cancel(
        &mut self,
        target: SubmissionId,
    ) -> (CancelResult, Option<Reservation<P>>) {
        match self {
            Self::Occupied(owner) if *owner == target => {
                *self = Self::Stopping {
                    owner: target,
                    reason: StopReason::Requested,
                    pending: None,
                };
                (CancelResult::Accepted, None)
            }
            Self::Stopping { owner, .. } if *owner == target => {
                (CancelResult::AlreadyRequested, None)
            }
            Self::Stopping { pending, .. } if pending.as_ref().is_some_and(|p| p.id == target) => {
                (CancelResult::Accepted, pending.take())
            }
            _ => (CancelResult::Finished, None),
        }
    }

    /// A stale exit leaves the current owner and reservation untouched.
    pub(crate) fn finish(&mut self, id: SubmissionId) -> Option<Release<P>> {
        let (reason, next) = match self {
            Self::Occupied(owner) if *owner == id => (None, None),
            Self::Stopping {
                owner,
                reason,
                pending,
                ..
            } if *owner == id => (Some(*reason), pending.take()),
            _ => return None,
        };

        *self = next.as_ref().map_or(Self::Vacant, |p| Self::Occupied(p.id));
        Some(Release { reason, next })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CancelResult::{Accepted, AlreadyRequested, Finished};
    use KeyState::{Occupied, Stopping, Vacant};
    use Replacement::{Rejected, Reserved, StopOwner, Superseded};

    const A: SubmissionId = SubmissionId(10, 0);
    const B: SubmissionId = SubmissionId(11, 0);
    const C: SubmissionId = SubmissionId(12, 0);
    const D: SubmissionId = SubmissionId(13, 0);

    fn item(id: SubmissionId) -> Reservation<()> {
        Reservation { id, work: () }
    }

    #[test]
    fn only_the_owner_can_release_an_occupied_key() {
        let mut key = Vacant;
        assert_eq!(key.replace(A, item(B)), Rejected(item(B)));
        assert_eq!(key.cancel(A), (Finished, None));
        assert!(key.finish(A).is_none());

        assert!(key.submit(A));
        assert!(!key.submit(B));
        assert!(key.finish(B).is_none());
        assert_eq!(key, Occupied(A));

        assert!(key.finish(A).is_some());
        assert_eq!(key, Vacant);
        assert!(key.submit(B));
        assert!(key.finish(A).is_none());
        assert_eq!(key.cancel(A), (Finished, None));
        assert_eq!(key.replace(A, item(C)), Rejected(item(C)));
        assert_eq!(key, Occupied(B));
    }

    #[test]
    fn a_replacement_cannot_reuse_a_live_id() {
        let mut key = Occupied(A);
        assert_eq!(key.replace(A, item(A)), Rejected(item(A)));
        assert_eq!(key.replace(A, item(B)), StopOwner);
        assert_eq!(key.replace(B, item(B)), Rejected(item(B)));
        assert_eq!(key.replace(B, item(A)), Rejected(item(A)));
        assert!(key.finish(A).is_some());
        assert_eq!(key, Occupied(B));
    }

    #[test]
    fn only_the_pending_id_can_replace_a_pending_submission() {
        let mut key = Occupied(A);
        assert_eq!(key.replace(A, item(B)), StopOwner);
        assert!(!key.submit(C));
        assert!(key.finish(B).is_none());
        assert_eq!(key.replace(A, item(C)), Rejected(item(C)));
        assert_eq!(key.replace(B, item(C)), Superseded(item(B)));
        assert_eq!(key.cancel(B), (Finished, None));
        assert_eq!(key.replace(B, item(D)), Rejected(item(D)));
        assert_eq!(key.replace(C, item(D)), Superseded(item(C)));
        assert_eq!(
            key,
            Stopping {
                owner: A,
                reason: StopReason::Replaced,
                pending: Some(item(D)),
            }
        );

        assert_eq!(key.finish(A).unwrap().next, Some(item(D)));
        assert_eq!(key, Occupied(D));
        assert!(!key.submit(SubmissionId(14, 0)));
        assert!(key.finish(A).is_none());
        assert_eq!(key, Occupied(D));
    }

    #[test]
    fn cancelling_a_replacement_keeps_the_owner_stopping() {
        let mut key = Occupied(A);
        assert_eq!(key.replace(A, item(B)), StopOwner);
        assert_eq!(key.cancel(B), (Accepted, Some(item(B))));
        assert_eq!(key.cancel(B), (Finished, None));
        assert_eq!(key.replace(B, item(C)), Rejected(item(C)));
        assert!(!key.submit(C));
        assert_eq!(
            key,
            Stopping {
                owner: A,
                reason: StopReason::Replaced,
                pending: None,
            }
        );

        assert_eq!(key.replace(A, item(C)), Reserved);
        assert_eq!(key.cancel(C), (Accepted, Some(item(C))));
        assert!(key.finish(A).is_some());
        assert_eq!(key, Vacant);
    }

    #[test]
    fn the_first_stop_survives_later_requests_and_replacements() {
        let mut key = Occupied(A);
        assert_eq!(key.cancel(A), (Accepted, None));
        assert_eq!(key.replace(A, item(B)), Reserved);
        assert_eq!(key.cancel(A), (AlreadyRequested, None));
        assert_eq!(key.replace(B, item(C)), Superseded(item(B)));
        assert_eq!(
            key,
            Stopping {
                owner: A,
                reason: StopReason::Requested,
                pending: Some(item(C)),
            }
        );
        let release = key.finish(A).unwrap();
        assert_eq!(release.reason, Some(StopReason::Requested));
        assert_eq!(release.next, Some(item(C)));
        assert_eq!(key, Occupied(C));
    }

    #[test]
    fn replacement_targets_the_same_id_on_either_side_of_handoff() {
        for finish_first in [false, true] {
            let mut key = Occupied(A);
            assert_eq!(key.replace(A, item(B)), StopOwner);

            if finish_first {
                assert!(key.finish(A).is_some());
                assert_eq!(key.replace(B, item(C)), StopOwner);
                assert!(key.finish(B).is_some());
            } else {
                assert_eq!(key.replace(B, item(C)), Superseded(item(B)));
                assert!(key.finish(A).is_some());
            }

            assert_eq!(key, Occupied(C));
        }
    }
}
