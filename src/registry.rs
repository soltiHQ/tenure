use std::collections::HashMap;
use std::time::Duration;

use crate::state::{KeyState, Replacement};
use crate::{CancelResult, Key, SubmissionId};

/// Owns the live keys and the ID sequence of one supervisor.
#[derive(Default)]
pub(crate) struct Registry {
    keys: HashMap<Key, KeyState>,
    last_id: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RegistryError {
    KeyBusy,
    StaleTarget,
    IdExhausted,
}

/// What happened to the key after an owner reported cleanup.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub(crate) enum Finish {
    Stale,
    Released,
    Transferred(SubmissionId),
}

impl Registry {
    /// Reserves a free key and commits the ID only on success.
    pub(crate) fn submit(&mut self, key: Key) -> Result<SubmissionId, RegistryError> {
        let id = self.next_id()?;
        let state = self.keys.entry(key).or_insert(KeyState::Vacant);
        if !state.submit(id) {
            return Err(RegistryError::KeyBusy);
        }

        self.last_id = id.0;
        Ok(id)
    }

    /// Returns the new ID and the action required by the transition.
    pub(crate) fn replace(
        &mut self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
    ) -> Result<(SubmissionId, Replacement), RegistryError> {
        let id = self.next_id()?;
        let state = self.keys.get_mut(key).ok_or(RegistryError::StaleTarget)?;
        let action = state.replace(target, id, grace);
        if action == Replacement::Rejected {
            return Err(RegistryError::StaleTarget);
        }

        self.last_id = id.0;
        Ok((id, action))
    }

    pub(crate) fn cancel(
        &mut self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
    ) -> CancelResult {
        match self.keys.get_mut(key) {
            Some(state) => state.cancel(target, grace),
            None => CancelResult::Finished,
        }
    }

    /// Called after cleanup. A stale exit must never remove the current owner.
    pub(crate) fn finish(&mut self, key: &Key, id: SubmissionId) -> Finish {
        let Some(state) = self.keys.get_mut(key) else {
            return Finish::Stale;
        };
        if !state.finish(id) {
            return Finish::Stale;
        }

        match state {
            KeyState::Vacant => {
                self.keys.remove(key);
                Finish::Released
            }
            KeyState::Occupied(next) => Finish::Transferred(*next),
            KeyState::Stopping { .. } => unreachable!("a finished owner cannot be stopping"),
        }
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
    use Finish::{Released, Stale, Transferred};
    use RegistryError::{IdExhausted, KeyBusy, StaleTarget};
    use Replacement::{Reserved, StopOwner, Superseded};

    const GRACE: Duration = Duration::from_secs(5);

    #[test]
    fn commands_require_a_matching_key_and_id() {
        let mut registry = Registry::default();
        let users = Key::from("users");
        let billing = Key::from("billing");
        let missing = Key::from("missing");

        let a = registry.submit(users.clone()).unwrap();
        let b = registry.submit(billing.clone()).unwrap();
        assert_ne!(a, b);
        assert_eq!(registry.submit(Key::from("users")), Err(KeyBusy));

        for key in [&billing, &missing] {
            assert_eq!(registry.replace(key, a, GRACE), Err(StaleTarget));
            assert_eq!(registry.cancel(key, a, GRACE), Finished);
            assert_eq!(registry.finish(key, a), Stale);
        }

        assert_eq!(registry.keys.len(), 2);
        assert_eq!(registry.finish(&users, a), Released);
        assert_eq!(registry.finish(&billing, b), Released);
        assert!(registry.keys.is_empty());
    }

    #[test]
    fn handoff_keeps_the_entry_and_reports_the_new_owner() {
        let mut registry = Registry::default();
        let key = Key::from("worker");
        let a = registry.submit(key.clone()).unwrap();
        let (b, action) = registry.replace(&key, a, GRACE).unwrap();
        assert_eq!(action, StopOwner);
        assert_eq!(registry.replace(&key, a, GRACE), Err(StaleTarget));

        let (c, action) = registry.replace(&key, b, GRACE).unwrap();
        assert_eq!(action, Superseded(b));
        assert_eq!(registry.finish(&key, a), Transferred(c));
        assert_eq!(registry.finish(&key, a), Stale);
        assert_eq!(registry.submit(key.clone()), Err(KeyBusy));
        assert_eq!(registry.finish(&key, c), Released);
        assert!(registry.keys.is_empty());

        let d = registry.submit(key.clone()).unwrap();
        assert_ne!(c, d);
        assert_eq!(registry.cancel(&key, c, GRACE), Finished);
        assert_eq!(registry.finish(&key, d), Released);
    }

    #[test]
    fn cancelling_a_reservation_keeps_the_key_until_cleanup() {
        let mut registry = Registry::default();
        let key = Key::from("sync");
        let a = registry.submit(key.clone()).unwrap();
        assert_eq!(registry.cancel(&key, a, GRACE), Accepted);

        let (b, action) = registry.replace(&key, a, Duration::ZERO).unwrap();
        assert_eq!(action, Reserved);
        assert_eq!(registry.cancel(&key, b, GRACE), Accepted);
        assert_eq!(registry.submit(key.clone()), Err(KeyBusy));
        assert_eq!(registry.finish(&key, a), Released);
        assert!(registry.keys.is_empty());
    }

    #[test]
    fn rejected_requests_leave_the_last_id_available() {
        let mut registry = Registry {
            last_id: u64::MAX - 2,
            ..Registry::default()
        };
        let key = Key::from("last");
        let a = registry.submit(key.clone()).unwrap();
        assert_eq!(a, SubmissionId(u64::MAX - 1));
        assert_eq!(registry.submit(key.clone()), Err(KeyBusy));
        assert_eq!(
            registry.replace(&key, SubmissionId(1), GRACE),
            Err(StaleTarget)
        );

        let (b, action) = registry.replace(&key, a, GRACE).unwrap();
        assert_eq!(b, SubmissionId(u64::MAX));
        assert_eq!(action, StopOwner);

        assert_eq!(registry.replace(&key, b, GRACE), Err(IdExhausted));
        assert_eq!(registry.submit(Key::from("other")), Err(IdExhausted));
        assert_eq!(registry.finish(&key, a), Transferred(b));
        assert_eq!(registry.cancel(&key, b, GRACE), Accepted);
        assert_eq!(registry.finish(&key, b), Released);
        assert!(registry.keys.is_empty());
        assert_eq!(registry.submit(key), Err(IdExhausted));
        assert!(registry.keys.is_empty());
    }
}
