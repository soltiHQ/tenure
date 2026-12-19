use crate::{AttemptError, Key, StopReason, TaskError};

/// Identifies one accepted submission within a supervisor.
///
/// All attempts of the same submission share this ID. A new submission
/// under the same key gets a different ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SubmissionId(pub(crate) u64);

/// The final result of one accepted submission.
///
/// # Examples
///
/// ```
/// use tenure::{Completion, TaskError};
///
/// fn saved<E>(done: Completion<u64, E>) -> Result<u64, TaskError<E>> {
///     done.result
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct Completion<T, E> {
    /// The ID assigned when this submission was accepted.
    pub id: SubmissionId,

    /// The key shared by it's attempts.
    pub key: Key,

    /// Number of attempts admitted, saturating at `u32::MAX`.
    pub attempts: u32,

    /// The first accepted stop request, if any.
    pub stop_reason: Option<StopReason>,

    /// The owned result.
    pub result: Result<T, TaskError<E>>,
}

impl<T, E> Completion<T, E> {
    #[cfg_attr(not(test), expect(dead_code, reason = "Handle is not wired up yet"))]
    pub(crate) fn from_execution(
        id: SubmissionId,
        key: Key,
        attempts: u32,
        stop_reason: Option<StopReason>,
        last: Option<Result<T, AttemptError<E>>>,
    ) -> Self {
        let result = match (last, stop_reason) {
            (Some(result), _) => result.map_err(|error| TaskError::Failed { error, attempts }),
            (None, Some(reason)) => Err(TaskError::Cancelled { reason }),
            (None, None) => Err(TaskError::Interrupted),
        };

        Self {
            id,
            key,
            attempts,
            stop_reason,
            result,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn shutdown_keeps_the_value_or_the_original_error() {
        #[derive(Debug)]
        struct Saved(u64);
        #[derive(Debug)]
        struct FlushError(u16);

        let finish = |result: Result<Saved, FlushError>| {
            Completion::from_execution(
                SubmissionId(7),
                Key::from("worker"),
                2,
                Some(StopReason::Shutdown),
                Some(result.map_err(AttemptError::from)),
            )
        };

        let done = finish(Ok(Saved(42)));
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(done.result, Ok(Saved(42)));

        let done = finish(Err(FlushError(503)));
        assert_eq!(done.stop_reason, Some(StopReason::Shutdown));
        assert_matches!(
            done.result,
            Err(TaskError::Failed {
                attempts: 2,
                error: AttemptError::Task {
                    error: FlushError(503)
                },
            })
        );
    }

    #[test]
    fn interruption_only_reports_a_known_stop_reason() {
        let finish = |reason| {
            Completion::<(), ()>::from_execution(
                SubmissionId(8),
                Key::from("worker"),
                1,
                reason,
                None,
            )
        };

        let stopped = finish(Some(StopReason::Requested));
        assert_matches!(
            stopped.result,
            Err(TaskError::Cancelled {
                reason: StopReason::Requested
            })
        );

        let lost = finish(None);
        assert_eq!(lost.stop_reason, None);
        assert_matches!(lost.result, Err(TaskError::Interrupted));
    }
}
