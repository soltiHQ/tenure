use crate::TaskContext;

/// Creates a future for each attempt.
///
/// Ordinary async functions and closures that implement
/// `FnMut(TaskContext) -> Fut` implement this trait automatically
/// when `Fut` resolves to a `Result`.
///
/// Calling [`run`](Self::run) doesn't spawn a Tokio task or retry a failure.
///
/// # Examples
///
/// ```
/// use tenure::{Task, TaskContext};
///
/// async fn worker(ctx: TaskContext) -> std::io::Result<u32> {
///     Ok(ctx.attempt())
/// }
///
/// # async fn example(ctx: TaskContext) -> std::io::Result<()> {
/// let number = ctx.attempt();
/// let future = worker.run(ctx);
/// assert_eq!(future.await?, number);
/// # Ok(())
/// # }
/// ```
pub trait Task {
    /// The value returned by a successful attempt.
    type Output;

    /// The application error returned by a failed attempt.
    type Error;

    /// The future created for one attempt.
    type Future: Future<Output = Result<Self::Output, Self::Error>>;

    /// Creates one attempt using the supplied context.
    ///
    /// Keep sync setup short. Move work into the returned future.
    fn run(&mut self, ctx: TaskContext) -> Self::Future;
}

impl<F, Fut, T, E> Task for F
where
    F: FnMut(TaskContext) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    type Future = Fut;
    type Output = T;
    type Error = E;

    fn run(&mut self, ctx: TaskContext) -> Self::Future {
        self(ctx)
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, time::Duration};

    use super::*;
    use crate::AttemptError;
    use crate::policy::{Attempt, Backoff, Decision, Policy, Restart};
    use crate::test_util::TestContext;

    #[tokio::test]
    async fn named_function_runs_with_the_supplied_ctx() {
        async fn worker(ctx: TaskContext) -> Result<(String, u32), std::io::Error> {
            tokio::task::yield_now().await;
            Ok((ctx.key().as_str().to_owned(), ctx.attempt()))
        }

        let mut test = TestContext::new("sync");
        let future = worker.run(test.next_attempt());
        let result = tokio::spawn(future).await.unwrap().unwrap();

        assert_eq!(result, (String::from("sync"), 1));
    }

    #[tokio::test]
    async fn retry_reuses_the_closure_and_creates_future() {
        #[derive(Debug)]
        struct ApiError {
            status: u16,
        }

        let mut test = TestContext::new("user");
        let mut replies = [Err(ApiError { status: 503 }), Ok(String::from("Ada"))].into_iter();
        let mut task = |ctx: TaskContext| {
            let reply = replies.next().unwrap();
            async move {
                tokio::task::yield_now().await;
                reply.map(|name| (ctx.attempt(), name))
            }
        };

        let mut policy = Restart::on_failure()
            .max_retries(1)
            .retry_if(|error: &ApiError| error.status == 503);
        let mut backoff = Backoff::constant(Duration::ZERO);

        let ctx = test.next_attempt();
        let number = ctx.attempt();
        let first = task.run(ctx).await.map_err(AttemptError::from);
        let attempt = Attempt::new(number, 0, Duration::ZERO, &first);
        let decision = policy.decide(&attempt);

        assert_eq!(decision, Decision::Retry);
        assert_eq!(decision.delay(&attempt, &mut backoff), Some(Duration::ZERO));

        let second = task.run(test.next_attempt()).await.unwrap();
        assert_eq!(second, (2, String::from("Ada")));
        assert!(replies.next().is_none());
    }

    #[tokio::test]
    async fn dropping_an_unpolled_future_skip_its_body() {
        let mut test = TestContext::new("worker");
        let mut created = 0;
        let polled = Cell::new(0);
        let mut task = |_: TaskContext| {
            created += 1;

            let id = created;
            let polled = &polled;
            async move {
                polled.set(polled.get() + 1);
                Ok::<_, ()>(id)
            }
        };

        let first = task.run(test.next_attempt());
        drop(first);
        assert_eq!(polled.get(), 0);

        let second = task.run(test.next_attempt()).await.unwrap();
        assert_eq!(second, 2);
        assert_eq!(polled.get(), 1);
    }
}
