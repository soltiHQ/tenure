use std::{fmt, time::Duration};

use thiserror::Error;

/// Describes why a single attempt failed.
///
/// The policy decides whether to try again. The application error stays
/// available by a value even if it doesn't implement [`std::error::Error`].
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
    #[error("attempt time out after {timeout:?}")]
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

/// Describes how an accepted submission ended without a value.
///
/// A submission may end before its first attempt starts. When the application
/// error implements [`std::error::Error`] and is `'static`, the error chain
/// for an application failure leads through [`AttemptError`] to that error.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TaskError<E> {
    /// The last attempt failed and no entry followed.
    #[error("task failed on attempt {attempts}")]
    #[non_exhaustive]
    Failed {
        /// The final attempt's error.
        #[source]
        error: AttemptError<E>,

        /// The number of the attempt.
        attempts: u32,
    },

    /// The submission was cancelled while running or queued.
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

/// Identifies what triggered a stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StopReason {
    /// The caller requested cancellation.
    Requested,

    /// A replacement was accepted for the same key.
    Replaced,

    /// The caller removed the key and its queue.
    Removed,

    /// The supervisor began shutting down.
    Shutdown,
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Requested => "cancellation requested",
            Self::Replaced => "replacement accepted",
            Self::Removed => "key removed",
            Self::Shutdown => "supervisor shutting down",
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, io};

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
}
