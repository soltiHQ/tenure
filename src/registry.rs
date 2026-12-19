use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::state::{KeyState, Replacement, Reservation};
use crate::{CancelResult, Key, StopReason, SubmissionId};

struct Entry<P> {
    state: KeyState<P>,
    token: CancellationToken,
    deadline: Option<Instant>,
}

/// Work for the caller after releasing the registry lock.
#[derive(Debug)]
#[must_use]
pub(crate) enum Effect<P> {
    None,
    Wake(CancellationToken),
    Removed(Reservation<P>),
}

impl<P> Entry<P> {
    /// Called once per owner, on the transition to Stopping.
    fn stop(&mut self, grace: Duration) -> Effect<P> {
        self.deadline = Instant::now().checked_add(grace);
        Effect::Wake(self.token.clone())
    }
}

pub(crate) struct Registry<P> {
    keys: HashMap<Key, Entry<P>>,
    last_id: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RegistryError {
    KeyBusy,
    StaleTarget,
    IdExhausted,
}

pub(crate) struct Finish<P> {
    pub(crate) reason: Option<StopReason>,
    pub(crate) next: Option<(Reservation<P>, CancellationToken)>,
}

impl<P> Default for Registry<P> {
    fn default() -> Self {
        Self {
            keys: HashMap::new(),
            last_id: 0,
        }
    }
}

impl<P> Registry<P> {
    pub(crate) fn submit(
        &mut self,
        key: Key,
    ) -> Result<(SubmissionId, CancellationToken), RegistryError> {
        let id = self.next_id()?;
        let entry = self.keys.entry(key).or_insert_with(|| Entry {
            state: KeyState::Vacant,
            token: CancellationToken::new(),
            deadline: None,
        });
        if !entry.state.submit(id) {
            return Err(RegistryError::KeyBusy);
        }
        self.last_id = id.0;
        Ok((id, entry.token.clone()))
    }

    pub(crate) fn running(&self, key: &Key, id: SubmissionId) -> Option<&CancellationToken> {
        let entry = self.keys.get(key)?;
        matches!(entry.state, KeyState::Occupied(owner) if owner == id).then_some(&entry.token)
    }

    pub(crate) fn deadline(&self, key: &Key, id: SubmissionId) -> Option<Instant> {
        let entry = self.keys.get(key)?;
        match entry.state {
            KeyState::Stopping { owner, .. } if owner == id => entry.deadline,
            _ => None,
        }
    }

    /// On failure return the input so it can be dropped after unlocking.
    pub(crate) fn replace(
        &mut self,
        key: &Key,
        target: SubmissionId,
        work: P,
        grace: Duration,
    ) -> Result<(SubmissionId, Effect<P>), (RegistryError, P)> {
        let id = match self.next_id() {
            Ok(id) => id,
            Err(e) => return Err((e, work)),
        };
        let Some(entry) = self.keys.get_mut(key) else {
            return Err((RegistryError::StaleTarget, work));
        };

        let next = Reservation { id, work };
        let effect = match entry.state.replace(target, next, grace) {
            Replacement::Rejected(next) => return Err((RegistryError::StaleTarget, next.work)),
            Replacement::StopOwner => entry.stop(grace),
            Replacement::Reserved => Effect::None,
            Replacement::Superseded(old) => Effect::Removed(old),
        };
        self.last_id = id.0;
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

        let (result, cancelled) = entry.state.cancel(target, grace);
        let effect = match cancelled {
            Some(old) => Effect::Removed(old),
            None if result == CancelResult::Accepted => entry.stop(grace),
            None => Effect::None,
        };
        (result, effect)
    }

    /// Give the successor its own token before unlocking.
    pub(crate) fn finish(&mut self, key: &Key, id: SubmissionId) -> Option<Finish<P>> {
        let entry = self.keys.get_mut(key)?;
        let release = entry.state.finish(id)?;
        let next = if let Some(job) = release.next {
            entry.deadline = None;
            entry.token = CancellationToken::new();
            Some((job, entry.token.clone()))
        } else {
            self.keys.remove(key);
            None
        };
        Some(Finish {
            reason: release.reason,
            next,
        })
    }

    fn next_id(&self) -> Result<SubmissionId, RegistryError> {
        self.last_id
            .checked_add(1)
            .map(SubmissionId)
            .ok_or(RegistryError::IdExhausted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CancelResult::{Accepted, Finished};
    use Effect::{Removed, Wake};
    use RegistryError::{IdExhausted, KeyBusy, StaleTarget};
    use std::assert_matches;

    const GRACE: Duration = Duration::from_secs(5);

    #[derive(Debug, PartialEq, Eq)]
    struct Job(&'static str);

    #[test]
    fn commands_require_a_matching_key_and_id() {
        let mut registry = Registry::default();
        let users = Key::from("users");
        let billing = Key::from("billing");
        let (a, _) = registry.submit(users.clone()).unwrap();
        let (b, _) = registry.submit(billing.clone()).unwrap();
        assert_ne!(a, b);

        for key in [&billing, &Key::from("missing")] {
            assert_matches!(
                registry.replace(key, a, Job("new"), GRACE),
                Err((StaleTarget, Job("new")))
            );
            assert_matches!(registry.cancel(key, a, GRACE), (Finished, Effect::None));
            assert!(registry.finish(key, a).is_none());
        }
        assert!(registry.running(&users, a).is_some());
        assert!(registry.running(&billing, b).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn handoff_isolated_from_a_late_wakeup() {
        let mut registry = Registry::default();
        let key = Key::from("worker");
        let (a, _) = registry.submit(key.clone()).unwrap();
        let (b, Wake(wake)) = registry.replace(&key, a, Job("B"), GRACE).unwrap() else {
            panic!("the first replacement must wake A");
        };
        assert_matches!(
            registry.replace(&key, a, Job("stale"), GRACE),
            Err((StaleTarget, Job("stale")))
        );

        let (c, effect) = registry.replace(&key, b, Job("C"), Duration::ZERO).unwrap();
        assert_matches!(effect, Removed(Reservation { id, work: Job("B") }) if id == b);
        assert_eq!(registry.deadline(&key, a), Some(Instant::now() + GRACE));
        assert!(registry.running(&key, a).is_none());
        assert!(registry.running(&key, c).is_none());

        let finish = registry.finish(&key, a).unwrap();
        assert_eq!(finish.reason, Some(StopReason::Replaced));
        let (next, token) = finish.next.unwrap();
        assert_eq!((next.id, next.work), (c, Job("C")));
        wake.cancel();
        assert!(!token.is_cancelled());
        assert!(!registry.running(&key, c).unwrap().is_cancelled());
        assert!(registry.finish(&key, a).is_none());
        assert_matches!(registry.submit(key.clone()), Err(KeyBusy));
        assert!(registry.finish(&key, c).unwrap().reason.is_none());
        assert!(registry.keys.is_empty());
    }

    #[test]
    fn cancelling_a_reservation_keeps_the_key_until_cleanup() {
        let mut registry = Registry::default();
        let key = Key::from("sync");
        let (a, _) = registry.submit(key.clone()).unwrap();
        assert_matches!(registry.cancel(&key, a, GRACE), (Accepted, Wake(_)));
        let (b, effect) = registry.replace(&key, a, Job("B"), Duration::ZERO).unwrap();
        assert_matches!(effect, Effect::None);
        assert_matches!(
            registry.cancel(&key, b, GRACE),
            (Accepted, Removed(Reservation { id, work: Job("B") })) if id == b
        );
        assert_matches!(registry.cancel(&key, b, GRACE), (Finished, Effect::None));
        assert_matches!(registry.submit(key.clone()), Err(KeyBusy));
        let finish = registry.finish(&key, a).unwrap();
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
        let (a, _) = registry.submit(key.clone()).unwrap();
        assert_eq!(a, SubmissionId(u64::MAX - 1));
        assert_matches!(registry.submit(key.clone()), Err(KeyBusy));
        assert_matches!(
            registry.replace(&key, SubmissionId(1), Job("X"), GRACE),
            Err((StaleTarget, Job("X")))
        );
        let (b, _) = registry.replace(&key, a, Job("B"), GRACE).unwrap();
        assert_eq!(b, SubmissionId(u64::MAX));
        assert_matches!(
            registry.replace(&key, b, Job("C"), GRACE),
            Err((IdExhausted, Job("C")))
        );
        let (next, token) = registry.finish(&key, a).unwrap().next.unwrap();
        assert_eq!((next.id, next.work), (b, Job("B")));
        let (Accepted, Wake(wake)) = registry.cancel(&key, b, GRACE) else {
            panic!("B must own the key");
        };
        wake.cancel();
        assert!(token.is_cancelled());
        assert!(registry.finish(&key, b).is_some());
        assert_matches!(registry.submit(key), Err(IdExhausted));
        assert!(registry.keys.is_empty());
    }
}
