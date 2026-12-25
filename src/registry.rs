use std::collections::HashMap;
use std::ops::ControlFlow;
use std::time::Duration;

use crate::context::StopSignal;
use crate::observe::{Change, FinishKind, Journal, KeySnapshot, Phase, Snapshot, Status};
use crate::state::{KeyState, Replacement, Reservation};
use crate::{CancelResult, Key, StopReason, SubmissionId, SubmitError};

struct Entry<P> {
    state: KeyState<P>,
    token: StopSignal,
    attempts: u32,
    phase: Phase,
}

/// Why a reservation left the registry without becoming an owner.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Skipped {
    Cancelled(StopReason),
    Superseded,
}

#[derive(Debug)]
#[must_use]
pub(crate) enum Effect<P> {
    None,
    Start(P, StopSignal),
    Wake(StopSignal),
    Removed(Reservation<P>, Skipped, Option<StopSignal>),
}

impl<P> Entry<P> {
    fn stop(&self, grace: Duration) -> Effect<P> {
        self.token.stop(grace);
        Effect::Wake(self.token.clone())
    }

    fn tighten(&self, grace: Duration) -> Effect<P> {
        self.token.tighten(grace);
        Effect::Wake(self.token.clone())
    }

    fn owner(&self, key: &Key) -> Status {
        let (id, stop_reason) = match &self.state {
            KeyState::Occupied(id) => (*id, None),
            KeyState::Stopping { owner, reason, .. } => (*owner, Some(*reason)),
            KeyState::Vacant => unreachable!("vacant entries are removed during finish"),
        };
        Status {
            key: key.clone(),
            id,
            stop_reason,
            phase: self.phase,
            attempts: self.attempts,
        }
    }
}

fn reservation(key: &Key, id: SubmissionId) -> Status {
    Status {
        key: key.clone(),
        id,
        attempts: 0,
        phase: Phase::Reserved,
        stop_reason: None,
    }
}

fn remove<P>(
    journal: &mut Journal,
    key: &Key,
    old: Reservation<P>,
    why: Skipped,
    signal: Option<StopSignal>,
) -> Effect<P> {
    journal.record(|| {
        let (stop_reason, result) = match why {
            Skipped::Cancelled(reason) => (Some(reason), FinishKind::Cancelled),
            Skipped::Superseded => (None, FinishKind::Superseded),
        };
        Change::Finished {
            key: key.clone(),
            id: old.id,
            attempts: 0,
            stop_reason,
            result,
        }
    });
    Effect::Removed(old, why, signal)
}

pub(crate) struct Registry<P> {
    keys: HashMap<Key, Entry<P>>,
    last_id: u64,
    scope: u64,
    max_keys: Option<usize>,
    closed: bool,
    // Includes retired submissions whose completion is still being published.
    outstanding: usize,
    pub(crate) journal: Journal,
}

pub(crate) struct Finish<P> {
    pub(crate) attempts: u32,
    pub(crate) reason: Option<StopReason>,
    pub(crate) next: Option<(Reservation<P>, StopSignal)>,
}

#[cfg(test)]
impl<P> Default for Registry<P> {
    fn default() -> Self {
        Self::new(None, 16)
    }
}

impl<P> Registry<P> {
    pub(crate) fn new(max_keys: Option<usize>, capacity: usize) -> Self {
        static NEXT_SCOPE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let scope = NEXT_SCOPE
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |id| id.checked_add(1),
            )
            .expect("supervisor identity exhausted");
        Self {
            scope,
            keys: HashMap::new(),
            last_id: 0,
            max_keys,
            closed: false,
            outstanding: 0,
            journal: Journal::new(capacity),
        }
    }

    pub(crate) fn lookup(&self, key: &str) -> Option<KeySnapshot> {
        let (key, entry) = self.keys.get_key_value(key)?;
        let pending = match &entry.state {
            KeyState::Stopping { pending, .. } => {
                pending.as_ref().map(|next| reservation(key, next.id))
            }
            _ => None,
        };
        Some(KeySnapshot {
            owner: entry.owner(key),
            reservation: pending,
        })
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        let mut submissions = Vec::with_capacity(self.keys.len());
        for (key, entry) in &self.keys {
            submissions.push(entry.owner(key));
            if let KeyState::Stopping {
                pending: Some(next),
                ..
            } = &entry.state
            {
                submissions.push(reservation(key, next.id));
            }
        }
        Snapshot {
            revision: self.journal.revision,
            closed: self.closed,
            submissions,
        }
    }

    pub(crate) fn submit(&mut self, key: &Key) -> Result<(SubmissionId, StopSignal), SubmitError> {
        let id = self.next_id()?;
        if self.max_keys.is_some_and(|max| self.keys.len() >= max) && !self.keys.contains_key(key) {
            return Err(SubmitError::KeyLimit);
        }
        let entry = self.keys.entry(key.clone()).or_insert_with(|| Entry {
            state: KeyState::Vacant,
            token: StopSignal::new(),
            attempts: 0,
            phase: Phase::Ready,
        });
        if !entry.state.submit(id) {
            return Err(SubmitError::KeyBusy);
        }
        self.last_id = id.0;
        self.outstanding += 1;
        self.journal.record(|| Change::Updated(entry.owner(key)));
        Ok((id, entry.token.clone()))
    }

    pub(crate) fn phase(
        &mut self,
        key: &Key,
        id: SubmissionId,
        phase: Phase,
    ) -> ControlFlow<(), u32> {
        let Some(entry) = self.keys.get_mut(key) else {
            return ControlFlow::Break(());
        };
        let running = match entry.state {
            KeyState::Occupied(owner) if owner == id => true,
            // A cooperative final result still belongs to the stopping owner.
            KeyState::Stopping { owner, .. }
                if owner == id && matches!(phase, Phase::Deciding { .. }) =>
            {
                false
            }
            _ => return ControlFlow::Break(()),
        };
        if entry.phase != phase {
            entry.phase = phase;
            if phase == Phase::Running {
                entry.attempts = entry.attempts.saturating_add(1);
            }
            self.journal.record(|| Change::Updated(entry.owner(key)));
        }
        if running {
            ControlFlow::Continue(entry.attempts)
        } else {
            ControlFlow::Break(())
        }
    }

    pub(crate) fn submit_or_replace(
        &mut self,
        key: &Key,
        work: P,
        grace: Duration,
    ) -> Result<(SubmissionId, Effect<P>), (SubmitError, P)> {
        // A busy submit leaves the ID and journal untouched. The key stays
        // occupied until this registry update completes.
        match self.submit(key) {
            Ok((id, token)) => Ok((id, Effect::Start(work, token))),
            Err(SubmitError::KeyBusy) => self.replace(key, None, work, grace),
            Err(error) => Err((error, work)),
        }
    }

    pub(crate) fn replace(
        &mut self,
        key: &Key,
        target: Option<SubmissionId>,
        work: P,
        grace: Duration,
    ) -> Result<(SubmissionId, Effect<P>), (SubmitError, P)> {
        let id = match self.next_id() {
            Ok(id) => id,
            Err(e) => return Err((e, work)),
        };
        let Some(entry) = self.keys.get_mut(key) else {
            return Err((SubmitError::StaleTarget, work));
        };
        let target = target.unwrap_or_else(|| match &entry.state {
            KeyState::Occupied(owner) => *owner,
            KeyState::Stopping { owner, pending, .. } => pending.as_ref().map_or(*owner, |p| p.id),
            KeyState::Vacant => unreachable!("vacant entries are not stored"),
        });
        let next = Reservation { id, work };
        let effect = match entry.state.replace(target, next) {
            Replacement::Rejected(next) => return Err((SubmitError::StaleTarget, next.work)),
            Replacement::StopOwner => {
                self.journal.record(|| Change::Updated(entry.owner(key)));
                entry.stop(grace)
            }
            Replacement::Reserved => entry.tighten(grace),
            Replacement::Superseded(old) => {
                entry.token.tighten(grace);
                let owner = Some(entry.token.clone());
                remove(&mut self.journal, key, old, Skipped::Superseded, owner)
            }
        };
        self.last_id = id.0;
        self.outstanding += 1;
        self.journal
            .record(|| Change::Updated(reservation(key, id)));
        Ok((id, effect))
    }

    pub(crate) fn cancel(
        &mut self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
    ) -> (CancelResult, Effect<P>) {
        let Some(entry) = self.keys.get_mut(key) else {
            return (CancelResult::Finished, Effect::None);
        };
        let (result, cancelled) = entry.state.cancel(target);
        let effect = match cancelled {
            Some(old) => remove(
                &mut self.journal,
                key,
                old,
                Skipped::Cancelled(StopReason::Requested),
                None,
            ),
            None if result == CancelResult::Accepted => {
                self.journal.record(|| Change::Updated(entry.owner(key)));
                entry.stop(grace)
            }
            None if result == CancelResult::AlreadyRequested => entry.tighten(grace),
            None => Effect::None,
        };
        (result, effect)
    }

    pub(crate) fn finish(
        &mut self,
        key: &Key,
        id: SubmissionId,
        result: Option<FinishKind>,
    ) -> Option<Finish<P>> {
        let entry = self.keys.get_mut(key)?;
        let release = entry.state.finish(id)?;
        let attempts = entry.attempts;
        self.journal.record(|| Change::Finished {
            key: key.clone(),
            id,
            attempts,
            stop_reason: release.reason,
            result: result.unwrap_or(if release.reason.is_some() {
                FinishKind::Cancelled
            } else {
                FinishKind::Interrupted
            }),
        });
        let next = if let Some(job) = release.next {
            entry.token = StopSignal::new();
            entry.phase = Phase::Ready;
            entry.attempts = 0;
            self.journal.record(|| Change::Updated(entry.owner(key)));
            Some((job, entry.token.clone()))
        } else {
            self.keys.remove(key);
            None
        };
        Some(Finish {
            attempts,
            reason: release.reason,
            next,
        })
    }

    pub(crate) fn close(&mut self, grace: Duration, tighten_existing: bool) -> Vec<Effect<P>> {
        let mut effects = Vec::new();
        if !self.closed {
            self.closed = true;
            self.journal.record(|| Change::Shutdown);
        }
        for (key, entry) in &mut self.keys {
            let (stop, pending) = entry.state.shutdown();
            if stop {
                self.journal.record(|| Change::Updated(entry.owner(key)));
                effects.push(entry.stop(grace));
            } else if tighten_existing {
                // This wakes even if the deadline stays: an earlier shutdown may be
                // held up in another owner's waker and not have come to this one.
                effects.push(entry.tighten(grace));
            }
            if let Some(old) = pending {
                effects.push(remove(
                    &mut self.journal,
                    key,
                    old,
                    Skipped::Cancelled(StopReason::Shutdown),
                    None,
                ));
            }
        }
        effects
    }

    pub(crate) fn published(&mut self) -> bool {
        self.outstanding -= 1;
        self.drained()
    }

    pub(crate) fn drained(&self) -> bool {
        self.closed && self.outstanding == 0
    }

    fn next_id(&self) -> Result<SubmissionId, SubmitError> {
        if self.closed {
            return Err(SubmitError::Closed);
        }
        let sequence = self
            .last_id
            .checked_add(1)
            .expect("submission IDs exhausted");
        Ok(SubmissionId(sequence, self.scope))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CancelResult::{Accepted, Finished};
    use Effect::{Removed, Wake};
    use SubmitError::{KeyBusy, StaleTarget};
    use std::assert_matches;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use tokio::time::Instant;

    const GRACE: Duration = Duration::from_secs(5);

    #[derive(Debug, PartialEq, Eq)]
    struct Job(&'static str);

    #[test]
    fn commands_require_a_matching_key_and_id() {
        let mut registry = Registry::default();
        let users = Key::from("users");
        let billing = Key::from("billing");
        let (a, _) = registry.submit(&users).unwrap();
        let (b, _) = registry.submit(&billing).unwrap();
        assert_ne!(a, b);

        for key in [&billing, &Key::from("missing")] {
            assert_matches!(
                registry.replace(key, Some(a), Job("new"), GRACE),
                Err((StaleTarget, Job("new")))
            );
            assert_matches!(registry.cancel(key, a, GRACE), (Finished, Effect::None));
            assert!(registry.finish(key, a, None).is_none());
        }
        assert!(registry.phase(&users, a, Phase::Ready).is_continue());
        assert!(registry.phase(&billing, b, Phase::Ready).is_continue());
    }

    #[tokio::test(start_paused = true)]
    async fn handoff_isolated_from_a_late_wakeup() {
        let mut registry = Registry::default();
        let key = Key::from("worker");
        let (a, _) = registry.submit(&key).unwrap();
        let (b, Wake(wake)) = registry.replace(&key, Some(a), Job("B"), GRACE).unwrap() else {
            panic!("the first replacement must wake A");
        };
        assert_matches!(
            registry.replace(&key, Some(a), Job("stale"), GRACE),
            Err((StaleTarget, Job("stale")))
        );

        let (c, effect) = registry
            .replace(&key, Some(b), Job("C"), Duration::ZERO)
            .unwrap();
        assert_matches!(effect, Removed(Reservation { id, work: Job("B") }, Skipped::Superseded, _) if id == b);
        assert_eq!(wake.deadline(), Some(Instant::now()));
        assert!(registry.phase(&key, a, Phase::Ready).is_break());
        assert!(registry.phase(&key, c, Phase::Ready).is_break());

        let finish = registry.finish(&key, a, None).unwrap();
        assert_eq!(finish.reason, Some(StopReason::Replaced));
        let (next, token) = finish.next.unwrap();
        assert_eq!((next.id, next.work), (c, Job("C")));
        wake.cancel();
        assert!(!token.is_cancelled());
        assert!(registry.phase(&key, c, Phase::Ready).is_continue());
        assert!(!registry.keys[&key].token.is_cancelled());
        assert!(registry.finish(&key, a, None).is_none());
        assert_matches!(registry.submit(&key), Err(KeyBusy));
        assert!(registry.finish(&key, c, None).unwrap().reason.is_none());
        assert!(registry.keys.is_empty());
    }

    #[test]
    fn cancelling_a_reservation_keeps_the_key_until_cleanup() {
        let mut registry = Registry::default();
        let key = Key::from("sync");
        let (a, _) = registry.submit(&key).unwrap();
        assert_matches!(registry.cancel(&key, a, GRACE), (Accepted, Wake(_)));
        let (b, effect) = registry
            .replace(&key, Some(a), Job("B"), Duration::ZERO)
            .unwrap();
        assert_matches!(effect, Effect::Wake(_));
        assert_matches!(
            registry.cancel(&key, b, GRACE),
            (Accepted, Removed(Reservation { id, work: Job("B") }, Skipped::Cancelled(StopReason::Requested), _)) if id == b
        );
        assert_matches!(registry.cancel(&key, b, GRACE), (Finished, Effect::None));
        assert_matches!(registry.submit(&key), Err(KeyBusy));
        let finish = registry.finish(&key, a, None).unwrap();
        assert_eq!(finish.reason, Some(StopReason::Requested));
        assert!(finish.next.is_none());
        assert!(registry.keys.is_empty());
    }

    #[test]
    fn rejected_requests_leave_the_last_id_available() {
        let mut registry = Registry {
            last_id: u64::MAX - 2,
            ..Registry::default()
        };
        let key = Key::from("last");
        let (a, _) = registry.submit(&key).unwrap();
        assert_eq!(a, SubmissionId(u64::MAX - 1, registry.scope));
        assert_matches!(registry.submit(&key), Err(KeyBusy));
        assert_matches!(
            registry.replace(&key, Some(SubmissionId(1, 0)), Job("X"), GRACE),
            Err((StaleTarget, Job("X")))
        );
        let (b, _) = registry.replace(&key, Some(a), Job("B"), GRACE).unwrap();
        assert_eq!(b, SubmissionId(u64::MAX, registry.scope));
        let exhausted = catch_unwind(AssertUnwindSafe(|| {
            registry.replace(&key, Some(b), Job("C"), GRACE)
        }));
        assert!(exhausted.is_err());
        let (next, token) = registry.finish(&key, a, None).unwrap().next.unwrap();
        assert_eq!((next.id, next.work), (b, Job("B")));
        let (Accepted, Wake(wake)) = registry.cancel(&key, b, GRACE) else {
            panic!("B must own the key");
        };
        wake.cancel();
        assert!(token.is_cancelled());
        assert!(registry.finish(&key, b, None).is_some());
        assert!(catch_unwind(AssertUnwindSafe(|| registry.submit(&key))).is_err());
        assert!(registry.keys.is_empty());
    }
}
