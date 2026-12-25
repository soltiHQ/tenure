use std::time::Duration;

use crate::AttemptError;

use super::{Attempt, Decision, Policy};

#[derive(Clone, Copy, Debug, Default)]
enum Mode {
    #[default]
    Never,
    OnFailure,
    Always(Duration),
}

/// A built-in policy that runs once by default.
///
/// With retries enabled, application errors, timeouts and panics all count
/// toward the retry limit. A successful attempt resets the failure streak.
///
/// # Examples
///
/// ```
/// use std::{io, time::Duration};
/// use tenure::AttemptError;
/// use tenure::policy::{Attempt, Decision, Policy, Restart};
///
/// let mut policy = Restart::on_failure()
///     .retry_if(|e: &io::Error| e.kind() == io::ErrorKind::ConnectionReset)
///     .max_retries(2);
///
/// let denied = io::Error::from(io::ErrorKind::PermissionDenied);
/// let result = Err::<(), _>(AttemptError::from(denied));
/// let attempt = Attempt::new(1, 0, Duration::ZERO, &result);
///
/// assert_eq!(policy.decide(&attempt), Decision::Finish);
/// ```
#[derive(Clone, Copy, Debug, Default)]
#[must_use]
pub struct Restart {
    mode: Mode,
    max_retries: Option<u32>,
}

impl Restart {
    /// Finishes after the first attempt.
    pub fn never() -> Self {
        Self::default()
    }

    /// Retries failures until success, subject to any configured retry limit.
    pub fn on_failure() -> Self {
        Self {
            mode: Mode::OnFailure,
            max_retries: None,
        }
    }

    /// Waits for `interval` after success and retries failures with backoff.
    /// After a fast success the delay is at least the remainder of the
    /// first millisecond since the attempt started.
    pub fn always(interval: Duration) -> Self {
        Self {
            mode: Mode::Always(interval),
            max_retries: None,
        }
    }

    /// Limits retries per consecutive run of failures.
    pub fn max_retries(mut self, limit: u32) -> Self {
        self.max_retries = Some(limit);
        self
    }

    /// Restricts retries of application errors to those accepted by `filter`.
    /// Timeouts and panics still follow the restart mode and retry limit.
    /// You can set the retry limit before or after calling this method.
    pub fn retry_if<T, E>(
        self,
        mut filter: impl FnMut(&E) -> bool,
    ) -> FilteredRestart<impl FnMut(&Attempt<'_, T, E>) -> bool> {
        FilteredRestart {
            restart: self,
            filter: move |attempt: &Attempt<'_, T, E>| match attempt.result {
                Err(AttemptError::Task { error, .. }) => filter(error),
                _ => true,
            },
        }
    }
}

impl<T, E> Policy<T, E> for Restart {
    fn decide(&mut self, attempt: &Attempt<'_, T, E>) -> Decision {
        match (self.mode, attempt.result) {
            (Mode::Never, _) => Decision::Finish,
            (Mode::OnFailure, Ok(_)) => Decision::Finish,
            (Mode::Always(interval), Ok(_)) => {
                let floor = Duration::from_millis(1).saturating_sub(attempt.elapsed);
                Decision::After(interval.max(floor))
            }
            (_, Err(_)) => match self.max_retries {
                Some(limit) if attempt.previous_failures >= limit => Decision::Finish,
                _ => Decision::Retry,
            },
        }
    }
}

/// A restart policy with an application error filter from [`Restart::retry_if`].
#[derive(Debug)]
#[must_use]
pub struct FilteredRestart<F> {
    restart: Restart,
    filter: F,
}

impl<F> FilteredRestart<F> {
    /// Limits retries per consecutive run of failures.
    pub fn max_retries(mut self, limit: u32) -> Self {
        self.restart = self.restart.max_retries(limit);
        self
    }
}

impl<T, E, F: FnMut(&Attempt<'_, T, E>) -> bool> Policy<T, E> for FilteredRestart<F> {
    fn decide(&mut self, attempt: &Attempt<'_, T, E>) -> Decision {
        match self.restart.decide(attempt) {
            Decision::Retry if !(self.filter)(attempt) => Decision::Finish,
            decision => decision,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_finishes_and_limits_count_only_retries() {
        let error = Err::<(), _>(AttemptError::from("offline"));
        let first = Attempt::new(1, 0, Duration::ZERO, &error);

        assert_eq!(Restart::default().decide(&first), Decision::Finish);
        let mut no_retries = Restart::on_failure().max_retries(0);
        assert_eq!(no_retries.decide(&first), Decision::Finish);

        let mut policy = Restart::on_failure().max_retries(2);
        for (number, previous, expected) in [
            (1, 0, Decision::Retry),
            (2, 1, Decision::Retry),
            (3, 2, Decision::Finish),
            (9, 0, Decision::Retry),
        ] {
            let attempt = Attempt::new(number, previous, Duration::ZERO, &error);
            assert_eq!(policy.decide(&attempt), expected);
        }
    }

    #[test]
    fn retry_limit_works_on_either_side_of_the_filter() {
        let filter = |code: &u16| *code == 503;
        let restart = Restart::on_failure();
        for mut policy in [
            restart.max_retries(1).retry_if::<(), u16>(filter),
            restart.retry_if(filter).max_retries(1),
        ] {
            let result = Err(AttemptError::from(503));
            let first = Attempt::new(1, 0, Duration::ZERO, &result);
            let second = Attempt::new(2, 1, Duration::ZERO, &result);
            assert_eq!(policy.decide(&first), Decision::Retry);
            assert_eq!(policy.decide(&second), Decision::Finish);
        }
    }

    #[test]
    fn filter_only_sees_eligible_application_errors() {
        let mut seen = Vec::new();
        {
            let mut policy = Restart::on_failure().max_retries(1).retry_if(|e: &u16| {
                seen.push(*e);
                *e == 503
            });

            let mut check = |previous, error| {
                let result = Err::<(), _>(error);
                let attempt = Attempt::new(previous + 1, previous, Duration::ZERO, &result);
                policy.decide(&attempt)
            };

            assert_eq!(check(0, AttemptError::from(503)), Decision::Retry);
            assert_eq!(check(0, AttemptError::from(403)), Decision::Finish);
            assert_eq!(check(1, AttemptError::from(503)), Decision::Finish);

            let timeout = AttemptError::Timeout {
                timeout: Duration::ZERO,
            };
            let panic = AttemptError::Panicked {
                reason: "panic".into(),
            };
            assert_eq!(check(0, timeout), Decision::Retry);
            assert_eq!(check(0, panic), Decision::Retry);
        }
        assert_eq!(seen, [503, 403]);
    }

    #[test]
    fn periodic_runs_distinguish_success_from_failure() {
        let ms = Duration::from_millis;
        let ok = Ok::<_, AttemptError<()>>(42);
        let fast = Attempt::new(1, 0, ms(0), &ok);
        let slow = Attempt::new(2, 0, ms(5), &ok);

        let mut policy = Restart::always(ms(0));
        assert_eq!(policy.decide(&fast), Decision::After(ms(1)));
        assert_eq!(policy.decide(&slow), Decision::After(ms(0)));

        let mut periodic = Restart::always(ms(10));
        assert_eq!(periodic.decide(&slow), Decision::After(ms(10)));
        assert_eq!(Restart::on_failure().decide(&fast), Decision::Finish);

        let error = Err::<i32, _>(AttemptError::from(()));
        let failed = Attempt::new(3, 0, ms(0), &error);
        assert_eq!(policy.decide(&failed), Decision::Retry);
    }
}
