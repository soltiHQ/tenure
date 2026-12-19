use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::state::{KeyState, Replacement};
use crate::{CancelResult, Key, StopReason, SubmissionId};

struct Entry {
    state: KeyState,
    token: CancellationToken,
    deadline: Option<Instant>,
}

impl Entry {
    /// Return a wakeup only for the transition from Occupied to Stopping.
    fn update<T>(
        &mut self,
        change: impl FnOnce(&mut KeyState) -> T,
    ) -> (T, Option<CancellationToken>) {
        let running = matches!(self.state, KeyState::Occupied(_));
        let result = change(&mut self.state);
        if running && let KeyState::Stopping { grace, .. } = self.state {
            self.deadline = Instant::now().checked_add(grace);
            return (result, Some(self.token.clone()));
        }
        (result, None)
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    keys: HashMap<Key, Entry>,
    last_id: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RegistryError {
    KeyBusy,
    StaleTarget,
    IdExhausted,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Finish {
    pub(crate) reason: Option<StopReason>,
    pub(crate) next: Option<SubmissionId>,
}

impl Registry {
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
        (entry.state == KeyState::Occupied(id)).then_some(&entry.token)
    }

    pub(crate) fn deadline(&self, key: &Key, id: SubmissionId) -> Option<Instant> {
        let entry = self.keys.get(key)?;
        match entry.state {
            KeyState::Stopping { owner, .. } if owner == id => entry.deadline,
            _ => None,
        }
    }

    pub(crate) fn replace(
        &mut self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
    ) -> Result<(SubmissionId, Replacement, Option<CancellationToken>), RegistryError> {
        let id = self.next_id()?;
        let entry = self.keys.get_mut(key).ok_or(RegistryError::StaleTarget)?;
        let (action, wake) = entry.update(|state| state.replace(target, id, grace));
        if action == Replacement::Rejected {
            return Err(RegistryError::StaleTarget);
        }
        self.last_id = id.0;
        Ok((id, action, wake))
    }

    /// An accepted cancellation without a token targets a pending submission.
    pub(crate) fn cancel(
        &mut self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
    ) -> (CancelResult, Option<CancellationToken>) {
        let Some(entry) = self.keys.get_mut(key) else {
            return (CancelResult::Finished, None);
        };
        entry.update(|state| state.cancel(target, grace))
    }

    /// Keep the old reason and give the successor its own token.
    pub(crate) fn finish(&mut self, key: &Key, id: SubmissionId) -> Option<Finish> {
        let entry = self.keys.get_mut(key)?;
        let reason = match entry.state {
            KeyState::Stopping { reason, .. } => Some(reason),
            _ => None,
        };
        if !entry.state.finish(id) {
            return None;
        }
        let next = if let KeyState::Occupied(next) = entry.state {
            entry.token = CancellationToken::new();
            entry.deadline = None;
            Some(next)
        } else {
            self.keys.remove(key);
            None
        };
        Some(Finish { reason, next })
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
    use RegistryError::{IdExhausted, KeyBusy, StaleTarget};
    use Replacement::{Reserved, StopOwner, Superseded};
    use std::assert_matches;

    const GRACE: Duration = Duration::from_secs(5);

    #[test]
    fn commands_require_a_matching_key_and_id() {
        let mut registry = Registry::default();
        let users = Key::from("users");
        let billing = Key::from("billing");
        let (a, _) = registry.submit(users.clone()).unwrap();
        let (b, _) = registry.submit(billing.clone()).unwrap();
        assert_ne!(a, b);
        for key in [&billing, &Key::from("missing")] {
            assert_matches!(registry.replace(key, a, GRACE), Err(StaleTarget));
            assert_matches!(registry.cancel(key, a, GRACE), (Finished, None));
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
        let (b, action, wake) = registry.replace(&key, a, GRACE).unwrap();
        assert_eq!(action, StopOwner);
        assert_matches!(registry.replace(&key, a, GRACE), Err(StaleTarget));
        let (c, action, other) = registry.replace(&key, b, Duration::ZERO).unwrap();
        assert_eq!(action, Superseded(b));
        assert!(other.is_none());
        assert_eq!(registry.deadline(&key, a), Some(Instant::now() + GRACE));
        assert!(registry.running(&key, a).is_none());
        assert!(registry.running(&key, c).is_none());

        let finish = registry.finish(&key, a).unwrap();
        assert_eq!(finish.reason, Some(StopReason::Replaced));
        assert_eq!(finish.next, Some(c));
        wake.unwrap().cancel();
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
        assert_matches!(registry.cancel(&key, a, GRACE), (Accepted, Some(_)));
        let (b, action, wake) = registry.replace(&key, a, Duration::ZERO).unwrap();
        assert_eq!(action, Reserved);
        assert!(wake.is_none());
        assert_matches!(registry.cancel(&key, b, GRACE), (Accepted, None));
        assert_matches!(registry.submit(key.clone()), Err(KeyBusy));
        let finish = registry.finish(&key, a).unwrap();
        assert_eq!(finish.reason, Some(StopReason::Requested));
        assert_eq!(finish.next, None);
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
            registry.replace(&key, SubmissionId(1), GRACE),
            Err(StaleTarget)
        );
        let (b, _, _) = registry.replace(&key, a, GRACE).unwrap();
        assert_eq!(b, SubmissionId(u64::MAX));
        assert_matches!(registry.replace(&key, b, GRACE), Err(IdExhausted));
        assert_eq!(registry.finish(&key, a).unwrap().next, Some(b));
        assert_eq!(registry.cancel(&key, b, GRACE).0, Accepted);
        assert!(registry.finish(&key, b).is_some());
        assert_matches!(registry.submit(key), Err(IdExhausted));
        assert!(registry.keys.is_empty());
    }
}
