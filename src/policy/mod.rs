//! Policies decide what happens after a task attempt.

use std::time::Duration;

use crate::AttemptError;

mod backoff;
pub use backoff::{Backoff, BackoffError, Jitter, RetryDelay};

mod restart;
pub use restart::{FilteredRestart, Restart};

/// Borrows the result of one completed attempt.
#[derive(Debug)]
#[non_exhaustive]
pub struct Attempt<'a, T, E> {
    /// Attempt number, starting at one.
    pub number: u32,
    /// Consecutive failures immediately before this attempt, or zero if this
    /// attempt reached the configured stable-run reset threshold without
    /// timing out.
    pub previous_failures: u32,
    /// Time spent executing this attempt.
    pub elapsed: Duration,
    /// The value or failure returned by the attempt.
    pub result: &'a Result<T, AttemptError<E>>,
}

impl<'a, T, E> Attempt<'a, T, E> {
    /// Creates a completed attempt for a policy to inspect.
    pub fn new(
        number: u32,
        previous_failures: u32,
        elapsed: Duration,
        result: &'a Result<T, AttemptError<E>>,
    ) -> Self {
        Self {
            number,
            previous_failures,
            elapsed,
            result,
        }
    }
}

/// Specifies what to do with the current result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum Decision {
    /// Finish with the current result.
    Finish,

    /// Try again using the configured backoff.
    Retry,

    /// Start another attempt after the specified delay.
    After(Duration),
}

impl Decision {
    /// Returns the delay before the next attempt, or `None` to finish.
    pub fn delay<T, E>(
        self,
        attempt: &Attempt<'_, T, E>,
        backoff: &mut (impl RetryDelay + ?Sized),
    ) -> Option<Duration> {
        match self {
            Self::Finish => None,
            Self::Retry => Some(backoff.delay(attempt.previous_failures)),
            Self::After(delay) => Some(delay),
        }
    }
}

/// Decides whether to finish or schedule another attempt.
///
/// A policy may keep state between calls.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tenure::policy::{Attempt, Decision, Policy};
///
/// let mut policy = |attempt: &Attempt<'_, u16, ()>| match attempt.result {
///     Ok(202) => Decision::After(Duration::from_secs(2)),
///     _ => Decision::Finish,
/// };
///
/// let request = Attempt::new(1, 0, Duration::ZERO, &Ok(202));
/// assert_eq!(policy.decide(&request), Decision::After(Duration::from_secs(2)));
/// ```
pub trait Policy<T, E> {
    /// Inspects a completed attempt without taking its result.
    fn decide(&mut self, attempt: &Attempt<'_, T, E>) -> Decision;
}

impl<T, E, F> Policy<T, E> for F
where
    F: FnMut(&Attempt<'_, T, E>) -> Decision,
{
    fn decide(&mut self, attempt: &Attempt<'_, T, E>) -> Decision {
        self(attempt)
    }
}
