mod gate;
mod prepared;
#[cfg(test)]
mod replace;
mod shared;

pub(crate) use shared::Shared;

use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::sync::Semaphore;

use self::prepared::Prepared;
use crate::observe::{Events, Snapshot};
use crate::policy::{Backoff, Policy, Restart, RetryDelay};
use crate::submission::Publisher;
use crate::{CancelResult, Handle, Key, SubmissionId, Task};

/// Per-supervisor resource limits. Both execution limits are opt-in.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Maximum number of occupied keys. Replacements share the owner's key.
    pub max_keys: Option<usize>,
    /// Limit on simultaneous attempts. Reservations and retry delays use no permit.
    ///
    /// A running attempt keeps its permit while awaiting a nested submission.
    /// If all permits are held by parents waiting for children on this supervisor,
    /// the children cannot start. Their attempt timeouts start only after admission.
    pub max_concurrent_attempts: Option<usize>,
    /// Number of recent revisions available to a lagging observer. Defaults to 1024.
    pub event_capacity: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_keys: None,
            max_concurrent_attempts: None,
            event_capacity: 1024,
        }
    }
}

/// Invalid supervisor settings or missing runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// Construction requires an entered Tokio runtime.
    #[error("no current Tokio runtime")]
    NoRuntime,
    /// At least one key must be allowed.
    #[error("max_keys must be positive")]
    InvalidKeyLimit,
    /// The limit must fit a Tokio semaphore and allow at least one attempt.
    #[error("max_concurrent_attempts must be between 1 and Tokio's maximum permit count")]
    InvalidConcurrency,
    /// The event ring needs at least one slot.
    #[error("event_capacity must be positive")]
    InvalidEventCapacity,
}

/// Registration failed before the task could run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SubmitError {
    /// Another submission owns this key.
    #[error("key is already occupied")]
    KeyBusy,
    /// The key and ID no longer identify the current replacement target.
    #[error("stale replacement target")]
    StaleTarget,
    /// All configured key slots are occupied.
    #[error("key limit reached")]
    KeyLimit,
    /// Shutdown has begun.
    #[error("supervisor closed")]
    Closed,
    /// The supervisor has used every submission ID.
    #[error("submission IDs exhausted")]
    IdExhausted,
}

// Only public supervisor clones own this lease. Running tasks keep Shared alive.
struct Lease(Arc<Shared>);

impl Drop for Lease {
    fn drop(&mut self) {
        self.0.close(Duration::ZERO);
    }
}

/// Supervises keyed async tasks on the runtime entered at construction.
///
/// Clones share a registry. Dropping the last supervisor closes admission and
/// requests zero grace for owners that have no earlier stop. Use
/// [`shutdown`](Self::shutdown) to wait for completion.
#[derive(Clone)]
pub struct Supervisor {
    lease: Arc<Lease>,
}

impl std::fmt::Debug for Supervisor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Supervisor").finish_non_exhaustive()
    }
}

impl Supervisor {
    /// Uses [`Config::default`]. Enter a Tokio runtime with time enabled.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::NoRuntime`] outside a Tokio runtime.
    pub fn new() -> Result<Self, ConfigError> {
        Self::with_config(Config::default())
    }

    /// Checks all limits before admitting any task. The runtime must enable time.
    /// The constructor checks for a runtime and leaves timer configuration to the caller.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] for invalid limits or a missing runtime.
    pub fn with_config(config: Config) -> Result<Self, ConfigError> {
        if config.max_keys == Some(0) {
            return Err(ConfigError::InvalidKeyLimit);
        }
        if config
            .max_concurrent_attempts
            .is_some_and(|n| n == 0 || n > Semaphore::MAX_PERMITS)
        {
            return Err(ConfigError::InvalidConcurrency);
        }
        if config.event_capacity == 0 {
            return Err(ConfigError::InvalidEventCapacity);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| ConfigError::NoRuntime)?;
        Ok(Self {
            lease: Arc::new(Lease(Shared::create(runtime, config))),
        })
    }

    fn shared(&self) -> &Arc<Shared> {
        &self.lease.0
    }

    /// Starts a single attempt without a timeout.
    ///
    /// When calling this from a supervised task, awaiting the returned handle
    /// can deadlock if the child needs a permit held by its parent. See
    /// [`Config::max_concurrent_attempts`].
    ///
    /// # Errors
    ///
    /// Returns [`SubmitError`] if the key is busy or admission fails.
    pub fn submit<J>(
        &self,
        key: impl Into<Key>,
        task: J,
    ) -> Result<Handle<J::Output, J::Error>, SubmitError>
    where
        J: Task + Send + 'static,
        J::Future: Send,
        J::Output: Send,
        J::Error: Send,
    {
        self.task(task).submit(key)
    }

    /// Atomically reserves the next owner and requests a stop of the current one.
    ///
    /// Target the reservation if one exists, otherwise target the owner.
    /// Use IDs from this supervisor only. The first stop retains its reason and grace.
    /// The returned handle may still be waiting for the previous owner to exit.
    ///
    /// # Errors
    ///
    /// Returns [`SubmitError::StaleTarget`] for a missing or stale target,
    /// or another [`SubmitError`] if admission fails.
    pub fn replace<J>(
        &self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
        task: J,
    ) -> Result<Handle<J::Output, J::Error>, SubmitError>
    where
        J: Task + Send + 'static,
        J::Future: Send,
        J::Output: Send,
        J::Error: Send,
    {
        self.task(task).replace(key, target, grace)
    }

    /// Configures a task before submitting or replacing it.
    pub fn task<J: Task>(&self, task: J) -> TaskBuilder<'_, J> {
        self.shared().task(task)
    }

    /// Stops a specific owner or reservation identified by an observation.
    /// Use the key and ID from this supervisor together.
    pub fn cancel(&self, key: &Key, id: SubmissionId, grace: Duration) -> CancelResult {
        self.shared().cancel(key, id, grace)
    }

    /// Reads all active submissions at one revision.
    pub fn snapshot(&self) -> Snapshot {
        self.shared().snapshot()
    }

    /// Returns a snapshot and a cursor immediately after its revision.
    /// A slow reader can detect overwrites and request a new snapshot.
    pub fn subscribe(&self) -> (Snapshot, Events) {
        self.shared().subscribe()
    }

    /// Closes admission on first poll and waits for all accepted completions.
    ///
    /// Cancels reservations immediately and requests a stop of every active owner.
    /// Existing stop requests keep their original grace. Dropping this future
    /// after it starts leaves shutdown in progress. Repeated calls join the drain.
    /// Synchronous user code can delay completion indefinitely. Await this from
    /// outside the supervised tasks so the caller never waits for itself.
    pub async fn shutdown(&self, grace: Duration) {
        self.shared().close(grace);
        self.shared().drained().await;
    }
}

/// Typed submission options. Nothing runs until [`submit`](Self::submit)
/// or [`replace`](Self::replace) succeeds.
#[must_use]
#[derive(Debug)]
pub struct TaskBuilder<'a, J, P = Restart, B = Backoff> {
    shared: &'a Arc<Shared>,
    task: J,
    policy: P,
    backoff: B,
    limit: Option<Duration>,
}

impl<'a, J: Task, P, B> TaskBuilder<'a, J, P, B> {
    /// Overrides the default single attempt.
    pub fn policy<Q: Policy<J::Output, J::Error>>(self, policy: Q) -> TaskBuilder<'a, J, Q, B> {
        TaskBuilder {
            shared: self.shared,
            task: self.task,
            policy,
            backoff: self.backoff,
            limit: self.limit,
        }
    }

    /// Provides delays for retry decisions.
    pub fn backoff<D: RetryDelay>(self, backoff: D) -> TaskBuilder<'a, J, P, D> {
        TaskBuilder {
            shared: self.shared,
            task: self.task,
            policy: self.policy,
            backoff,
            limit: self.limit,
        }
    }

    /// Sets a timeout per attempt. Zero permits one poll.
    pub fn timeout(mut self, limit: Duration) -> Self {
        self.limit = Some(limit);
        self
    }
}

impl<J, P, B> TaskBuilder<'_, J, P, B>
where
    J: Task + Send + 'static,
    J::Future: Send,
    J::Output: Send,
    J::Error: Send,
    P: Policy<J::Output, J::Error> + Send + 'static,
    B: RetryDelay + Send + 'static,
{
    fn prepare(self, key: Key, publisher: Publisher<J::Output, J::Error>) -> Prepared<J, P, B> {
        Prepared {
            key,
            task: self.task,
            policy: self.policy,
            backoff: self.backoff,
            limit: self.limit,
            publisher,
        }
    }

    /// Submits the configured task.
    ///
    /// When awaiting a nested submission, the parent still holds its attempt
    /// permit. See [`Config::max_concurrent_attempts`] for the deadlock risk.
    ///
    /// # Errors
    ///
    /// Has the same admission errors as [`Supervisor::submit`].
    pub fn submit(self, key: impl Into<Key>) -> Result<Handle<J::Output, J::Error>, SubmitError> {
        let key = key.into();
        let shared = self.shared;
        let (id, token) = match shared.update(|registry| registry.submit(&key)) {
            Ok(accepted) => accepted,
            Err(error) => {
                crate::owner::lifecycle::drop_inputs(self.task, self.policy, self.backoff);
                return Err(error);
            }
        };
        let (publisher, bind) = Handle::channel(key.clone(), Arc::downgrade(shared));
        self.prepare(key, publisher).launch(id, shared, token);
        Ok(bind(id))
    }

    /// Reserves the configured task using [`Supervisor::replace`] semantics.
    ///
    /// # Errors
    ///
    /// Has the same admission errors as [`Supervisor::replace`].
    pub fn replace(
        self,
        key: &Key,
        target: SubmissionId,
        grace: Duration,
    ) -> Result<Handle<J::Output, J::Error>, SubmitError> {
        let shared = self.shared;
        let (publisher, bind) = Handle::channel(key.clone(), Arc::downgrade(shared));
        let work = Box::new(self.prepare(key.clone(), publisher));
        let id = shared.replace(key, target, work, grace)?;
        Ok(bind(id))
    }
}
