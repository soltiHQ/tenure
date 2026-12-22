use std::{ops::RangeInclusive, time::Duration};

use thiserror::Error;

/// Computes the delay for a retry, starting at index zero.
///
/// A closure can keep state between calls.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tenure::policy::RetryDelay;
///
/// let mut linear = |retry: u32| Duration::from_secs(u64::from(retry) + 1);
/// assert_eq!(linear.delay(0), Duration::from_secs(1));
/// assert_eq!(linear.delay(2), Duration::from_secs(3));
/// ```
pub trait RetryDelay {
    /// Receives the number of previous consecutive failures, or zero if the
    /// current attempt reached the configured stable-run reset threshold.
    fn delay(&mut self, retry: u32) -> Duration;
}

impl<F> RetryDelay for F
where
    F: FnMut(u32) -> Duration,
{
    fn delay(&mut self, retry: u32) -> Duration {
        self(retry)
    }
}

/// Randomizes a delay after applying its cap.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub enum Jitter {
    /// Use the exact base delay.
    #[default]
    None,

    /// Sample from the floor up to the base delay.
    Full,

    /// Sample from at least half the base delay up to the base delay.
    Equal,
}

/// The initial delay exceeds the configured maximum.
#[derive(Debug, Error)]
#[error("initial delay {first:?} exceeds maximum delay {max:?}")]
#[non_exhaustive]
pub struct BackoffError {
    /// Requested initial delay.
    pub first: Duration,
    /// Requested upper bound.
    pub max: Duration,
}

/// A constant or exponentially increasing retry delay.
///
/// The default doubles from 200ms up to 30s with [`Jitter::Equal`].
/// Choosing a delay doesn't enable retries.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tenure::policy::{Backoff, RetryDelay};
///
/// let ms = Duration::from_millis;
/// let mut fixed = Backoff::constant(ms(250));
/// assert_eq!(fixed.delay(3), ms(250));
///
/// let mut growing = Backoff::exponential(ms(100), ms(500))?;
/// assert_eq!(growing.delay(0), ms(100));
/// assert_eq!(growing.delay(3), ms(500));
///
/// # Ok::<(), tenure::policy::BackoffError>(())
/// ```
#[derive(Clone, Copy, Debug)]
#[must_use]
pub struct Backoff {
    first: Duration,
    max: Duration,
    jitter: Jitter,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            first: Duration::from_millis(200),
            max: Duration::from_secs(30),
            jitter: Jitter::Equal,
        }
    }
}

impl Backoff {
    /// Uses the same delay for every retry, without jitter.
    pub fn constant(delay: Duration) -> Self {
        Self {
            first: delay,
            max: delay,
            jitter: Jitter::None,
        }
    }

    /// Doubles delay on each retry up to `max`, without jitter.
    ///
    /// # Errors
    ///
    /// Returns [`BackoffError`] if `first` exceeds `max`.
    pub fn exponential(first: Duration, max: Duration) -> Result<Self, BackoffError> {
        if first > max {
            return Err(BackoffError { first, max });
        }
        Ok(Self {
            first,
            max,
            jitter: Jitter::None,
        })
    }

    /// Applies jitter to the capped delay.
    pub fn with_jitter(mut self, jitter: Jitter) -> Self {
        self.jitter = jitter;
        self
    }

    fn bounds(&self, retry: u32) -> RangeInclusive<Duration> {
        let mut base = self.first;
        for _ in 0..retry {
            if base.is_zero() || base == self.max {
                break;
            }
            base = base.saturating_mul(2).min(self.max);
        }

        let floor = Duration::from_millis(1).min(base);
        let low = match self.jitter {
            Jitter::None => base,
            Jitter::Full => floor,
            Jitter::Equal => (base - base / 2).max(floor),
        };
        low..=base
    }
}

impl RetryDelay for Backoff {
    fn delay(&mut self, retry: u32) -> Duration {
        let (low, high) = self.bounds(retry).into_inner();
        if low == high {
            return low;
        }

        let nanos = fastrand::u128(low.as_nanos()..=high.as_nanos());
        Duration::from_nanos_u128(nanos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AttemptError;
    use crate::policy::{Attempt, Decision, Policy, Restart};

    #[test]
    fn only_retry_calls_the_strategy() {
        let ms = Duration::from_millis;
        let mut seen = Vec::new();
        let mut backoff = |retry| {
            seen.push(retry);
            ms(25)
        };

        let mut policy = Restart::always(ms(500)).max_retries(2);
        let error = Err::<(), _>(AttemptError::from("offline"));
        let success = Ok(());
        for (number, previous, result, expected) in [
            (7, 0, &error, Some(ms(25))),
            (8, 1, &error, Some(ms(25))),
            (9, 2, &success, Some(ms(500))),
            (10, 0, &error, Some(ms(25))),
            (11, 1, &error, Some(ms(25))),
            (12, 2, &error, None),
        ] {
            let attempt = Attempt::new(number, previous, ms(5), result);
            let decision = policy.decide(&attempt);
            assert_eq!(decision.delay(&attempt, &mut backoff), expected);
        }
        assert_eq!(seen, [0, 1, 0, 1]);
    }

    #[test]
    fn zero_delay_still_requests_a_retry() {
        let result = Err::<(), _>(AttemptError::from(()));
        let attempt = Attempt::new(1, 0, Duration::ZERO, &result);
        let mut backoff = Backoff::constant(Duration::ZERO);
        assert_eq!(
            Decision::Retry.delay(&attempt, &mut backoff),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn exponential_growth_stops_at_the_cap() {
        let ms = Duration::from_millis;
        let mut backoff = Backoff::exponential(ms(100), ms(350)).unwrap();
        for (retry, expected) in [(0, 100), (1, 200), (2, 350), (u32::MAX, 350)] {
            assert_eq!(backoff.delay(retry), ms(expected));
        }

        let mut zero = Backoff::exponential(Duration::ZERO, Duration::MAX).unwrap();
        assert_eq!(zero.delay(u32::MAX), Duration::ZERO);
        let mut huge = Backoff::exponential(Duration::from_nanos(1), Duration::MAX).unwrap();
        assert_eq!(huge.delay(u32::MAX), Duration::MAX);

        let err = Backoff::exponential(ms(200), ms(100)).unwrap_err();
        assert_eq!((err.first, err.max), (ms(200), ms(100)));
    }

    #[test]
    fn jitter_uses_the_capped_delay() {
        let ms = Duration::from_millis;
        let mut backoff = Backoff::default();
        for (retry, low, high) in [(0, 100, 200), (1, 200, 400), (20, 15_000, 30_000)] {
            let bounds = ms(low)..=ms(high);
            assert_eq!(backoff.bounds(retry), bounds);
            assert!(bounds.contains(&backoff.delay(retry)));
        }

        let full = Backoff::constant(ms(2)).with_jitter(Jitter::Full);
        assert_eq!(full.bounds(0), ms(1)..=ms(2));
        let tiny = Duration::from_micros(50);
        let mut small = Backoff::constant(tiny).with_jitter(Jitter::Full);
        assert_eq!(small.delay(0), tiny);
    }
}
