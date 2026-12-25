use std::{fmt, time::Duration};

use thiserror::Error;

/// Describes why a single attempt failed.
///
/// The policy decides whether to try again. The application error stays
/// available by value even if it doesn't implement [`std::error::Error`].
///
/// # Examples
///
/// ```
/// use std::io;
/// use tenure::AttemptError;
///
/// let error = io::Error::from(io::ErrorKind::ConnectionReset);
/// let failure = AttemptError::from(error);
///
/// assert!(matches!(
///     failure,
///     AttemptError::Task { error, .. }
///         if error.kind() == io::ErrorKind::ConnectionReset
/// ));
/// ```
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AttemptError<E> {
    /// The task returned an error.
    #[error("task returned an error")]
    #[non_exhaustive]
    Task {
        /// The original error.
        #[from]
        error: E,
    },

    /// The attempt exceeded its time limit.
    #[error("attempt timed out after {timeout:?}")]
    #[non_exhaustive]
    Timeout {
        /// The configured time limit.
        timeout: Duration,
    },

    /// The task panicked while creating or polling its future.
    #[error("task panicked: {reason}")]
    #[non_exhaustive]
    Panicked {
        /// A description of the panic.
        reason: String,
    },
}

/// Holds the original application error after
/// [`Completion::into_dyn_result`](crate::Completion::into_dyn_result).
///
/// [`AttemptError`] borrows the underlying error through [`AsRef`] so this
/// wrapper adds no extra step to the [`source()`](std::error::Error::source) chain.
#[derive(Debug)]
pub struct DynSource<E>(pub E);

// DynSource deliberately has no Error impl, so this impl is disjoint
// from the one derived for AttemptError<E> where E: Error.
impl<E> std::error::Error for AttemptError<DynSource<E>>
where
    E: fmt::Debug + AsRef<dyn std::error::Error + Send + Sync>,
{
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Task { error } => Some(error.0.as_ref()),
            Self::Timeout { .. } | Self::Panicked { .. } => None,
        }
    }
}

/// Describes how an accepted submission ended without a value.
///
/// A submission may end before its first attempt starts. When the application
/// error implements [`std::error::Error`] and is `'static`, the error chain
/// for an application failure leads through [`AttemptError`] to that error.
/// For dynamic errors, see [`Completion::into_dyn_result`](crate::Completion::into_dyn_result).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TaskError<E> {
    /// The last attempt failed and no retry followed.
    #[error("task failed on attempt {attempts}")]
    #[non_exhaustive]
    Failed {
        /// The final attempt's error.
        #[source]
        error: AttemptError<E>,

        /// The number of the attempt.
        attempts: u32,
    },

    /// The submission was cancelled while running or waiting.
    #[error("task cancelled: {reason}")]
    #[non_exhaustive]
    Cancelled {
        /// What triggered the stop.
        reason: StopReason,
    },

    /// The retry policy or backoff panicked while deciding what to do next.
    #[error("retry logic panicked: {reason}")]
    #[non_exhaustive]
    PolicyPanicked {
        /// The panic message.
        reason: String,
    },

    /// Execution ended without a result or a recorded stop request.
    #[error("task execution was interrupted")]
    Interrupted,

    /// A newer replacement displaced this one before it started.
    #[error("superseded by a new replacement")]
    Superseded,
}

impl<E> TaskError<E> {
    pub(crate) fn into_dyn_source(self) -> TaskError<DynSource<E>> {
        match self {
            Self::Failed { error, attempts } => TaskError::Failed {
                error: match error {
                    AttemptError::Task { error } => AttemptError::from(DynSource(error)),
                    AttemptError::Timeout { timeout } => AttemptError::Timeout { timeout },
                    AttemptError::Panicked { reason } => AttemptError::Panicked { reason },
                },
                attempts,
            },
            Self::Cancelled { reason } => TaskError::Cancelled { reason },
            Self::PolicyPanicked { reason } => TaskError::PolicyPanicked { reason },
            Self::Interrupted => TaskError::Interrupted,
            Self::Superseded => TaskError::Superseded,
        }
    }
}

/// Identifies what triggered a stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StopReason {
    /// The caller requested cancellation.
    Requested,

    /// A replacement was accepted for the same key.
    Replaced,

    /// The supervisor began shutting down.
    Shutdown,
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Requested => "cancellation requested",
            Self::Replaced => "replacement accepted",
            Self::Shutdown => "supervisor shutting down",
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{assert_matches, error::Error, io};

    use super::*;

    #[test]
    fn failure_keeps_the_original_error_in_the_chain() {
        let cause = io::Error::from(io::ErrorKind::PermissionDenied);
        let failure = TaskError::Failed {
            error: AttemptError::from(cause),
            attempts: 2,
        };

        let attempt = failure.source().unwrap();
        let original = attempt
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap();

        assert_eq!(original.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn dynamic_sources_preserve_timeout_and_cancellation() {
        use StopReason::Shutdown;

        type Failure = TaskError<Box<dyn Error + Send + Sync>>;

        let timeout = Duration::from_secs(3);
        let failure = Failure::Failed {
            error: AttemptError::Timeout { timeout },
            attempts: 2,
        }
        .into_dyn_source();
        assert!(failure.source().unwrap().source().is_none());
        assert_matches!(
            failure,
            TaskError::Failed {
                error: AttemptError::Timeout { timeout: limit },
                attempts: 2,
            } if limit == timeout
        );

        let stopped = Failure::Cancelled { reason: Shutdown }.into_dyn_source();
        assert!(stopped.source().is_none());
        assert_matches!(stopped, TaskError::Cancelled { reason: Shutdown });
    }
}
