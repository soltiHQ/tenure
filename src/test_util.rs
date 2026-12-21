//! Test tasks without starting a supervisor.

use tokio_util::sync::CancellationToken;

use crate::{Key, TaskContext};

/// Creates attempt contexts for one submission under test.
///
/// # Example
///
/// ```
/// use tenure::test_util::TestContext;
/// let mut test = TestContext::new("report");
/// let ctx = test.next_attempt();
/// assert_eq!(ctx.attempt(), 1);
/// test.cancel();
/// assert!(ctx.is_cancelled());
/// ```
#[derive(Debug)]
pub struct TestContext {
    next: TaskContext,
}

impl TestContext {
    /// Starts a new sequence of attempts for this key.
    pub fn new(key: impl Into<Key>) -> Self {
        Self {
            next: TaskContext {
                key: key.into(),
                attempt: 1,
                token: CancellationToken::new(),
            },
        }
    }

    /// Returns the next context, counting from one up to `u32::MAX`.
    pub fn next_attempt(&mut self) -> TaskContext {
        let ctx = self.next.clone();
        self.next.attempt = ctx.attempt.saturating_add(1);
        ctx
    }

    /// Cancels all contexts created by this instance.
    pub fn cancel(&self) {
        self.next.token.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn cancellation_reaches_a_waiting_task() {
        async fn worker(ctx: TaskContext) -> Result<u32, &'static str> {
            assert!(!ctx.is_cancelled());
            ctx.cancelled().await;
            assert!(ctx.is_cancelled());
            Ok(ctx.attempt())
        }

        let mut test = TestContext::new("worker");
        let task = worker(test.next_attempt());
        let stop = async { test.cancel() };

        let (result, ()) = tokio::join!(biased; timeout(Duration::from_secs(1), task), stop);
        assert_eq!(result.unwrap(), Ok(1));
        assert!(test.next_attempt().is_cancelled());
    }

    #[tokio::test]
    async fn attempts_have_independent_numbers() {
        let mut test = TestContext::new("sync");
        let mut replies = [Err("offline"), Ok(42)].into_iter();
        let mut task = move |ctx: TaskContext| {
            let reply = replies.next().unwrap();
            async move { reply.map(|value| (ctx.attempt(), value)) }
        };

        let first = test.next_attempt();
        assert_eq!(task(first.clone()).await, Err("offline"));
        assert_eq!(task(test.next_attempt()).await, Ok((2, 42)));
        assert_eq!(first.attempt(), 1);
    }
}
