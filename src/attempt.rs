use std::any::Any;
use std::future::poll_fn;
use std::mem::{self, DropGuard};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Duration;

use crate::{AttemptError, Task, TaskContext};

type Payload = Box<dyn Any + Send>;

/// Runs one attempt inline.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "The owner loop is not wired up yet")
)]
pub(crate) async fn execute<J: Task>(
    task: &mut J,
    ctx: TaskContext,
    limit: Option<Duration>,
) -> Result<J::Output, AttemptError<J::Error>> {
    let future = catch_unwind(AssertUnwindSafe(|| task.run(ctx))).map_err(panicked)?;

    let slot = pin!(Some(future));
    let mut guard = DropGuard::new(slot, drop_future);
    let mut future = guard.as_mut().as_pin_mut().expect("new slot is occupied");

    let run = poll_fn(|cx| {
        let polled = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx)));
        match polled {
            Ok(Poll::Ready(result)) => Poll::Ready(result.map_err(AttemptError::from)),
            Ok(Poll::Pending) if limit == Some(Duration::ZERO) => {
                Poll::Ready(Err(AttemptError::Timeout {
                    timeout: Duration::ZERO,
                }))
            }
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(panicked(payload))),
        }
    });

    match limit {
        None | Some(Duration::ZERO) => run.await,
        Some(timeout) => tokio::time::timeout(timeout, run)
            .await
            .unwrap_or(Err(AttemptError::Timeout { timeout })),
    }
}

fn drop_future<F>(mut slot: Pin<&mut Option<F>>) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| slot.set(None))) {
        discard(payload);
    }
}

fn panicked<E>(payload: Payload) -> AttemptError<E> {
    let reason = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .unwrap_or("non-string panic payload");
            discard(payload);
            message.to_owned()
        }
    };
    AttemptError::Panicked { reason }
}

fn discard(payload: Payload) {
    if let Err(nested) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        mem::forget(nested);
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::cell::Cell;
    use std::future::{Ready, pending, ready};
    use std::panic::panic_any;

    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::test_util::TestContext;

    #[tokio::test]
    async fn one_call_runs_one_attempt_and_preserves_the_error() {
        #[derive(Debug)]
        struct ApiError(u16);

        let mut test = TestContext::new("user");
        let mut replies = [Err(ApiError(503)), Ok(String::from("Ada"))].into_iter();
        let mut task = |_: TaskContext| ready(replies.next().unwrap());

        let first = execute(&mut task, test.next_attempt(), None).await;
        assert_matches!(
            first,
            Err(AttemptError::Task {
                error: ApiError(503),
                ..
            })
        );

        let second = execute(&mut task, test.next_attempt(), None).await;
        assert_eq!(second.unwrap(), "Ada");
    }

    #[tokio::test]
    async fn zero_timeout_allows_one_poll() {
        let mut test = TestContext::new("zero");
        let limit = Some(Duration::ZERO);

        let mut fast = |_: TaskContext| ready(Ok::<_, ()>(42));
        let result = execute(&mut fast, test.next_attempt(), limit).await;
        assert_eq!(result.unwrap(), 42);

        let mut slow = |_: TaskContext| async {
            tokio::task::yield_now().await;
            Ok::<_, ()>(42)
        };
        let result = execute(&mut slow, test.next_attempt(), limit).await;
        assert_matches!(result, Err(AttemptError::Timeout { timeout, .. }) if timeout.is_zero());
    }

    #[tokio::test]
    async fn panics_during_creating_and_polling() {
        fn create(_: TaskContext) -> Ready<Result<(), ()>> {
            panic!("create");
        }

        async fn run(_: TaskContext) -> Result<(), ()> {
            tokio::task::yield_now().await;
            panic_any(String::from("poll"));
        }

        let mut test = TestContext::new("panic");
        let result = execute(&mut create, test.next_attempt(), None).await;
        assert_matches!(result, Err(AttemptError::Panicked { reason, .. }) if reason == "create");

        let result = execute(&mut run, test.next_attempt(), None).await;
        assert_matches!(result, Err(AttemptError::Panicked { reason, .. }) if reason == "poll");
    }

    #[tokio::test]
    async fn panic_payload_can_public_on_drop() {
        async fn run(_: TaskContext) -> Result<(), ()> {
            panic_any(DropGuard::new((), |()| panic!("payload drop")));
        }

        let mut test = TestContext::new("payload");
        let result = execute(&mut run, test.next_attempt(), None).await;
        assert_matches!(result, Err(AttemptError::Panicked { reason, .. }) if reason == "non-string panic payload");
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_expires_only_while_pending() {
        let mut test = TestContext::new("slow");
        let mut task = |_: TaskContext| async {
            sleep(Duration::from_secs(1)).await;
            Ok::<_, ()>(42)
        };

        let start = Instant::now();
        let limit = Duration::from_millis(100);
        let result = execute(&mut task, test.next_attempt(), Some(limit)).await;
        assert_matches!(result, Err(AttemptError::Timeout { timeout, .. }) if timeout == limit);
        assert!(start.elapsed() >= limit);
        assert!(start.elapsed() < Duration::from_secs(1));

        let result = execute(&mut task, test.next_attempt(), Some(Duration::MAX)).await;
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test(start_paused = true)]
    async fn cleanup_is_guarded_on_timeout_and_cancellation() {
        let mut test = TestContext::new("cleanup");
        let drops = Cell::new(0);
        let mut task = |_: TaskContext| async {
            let _guard = DropGuard::new((), |()| {
                drops.set(drops.get() + 1);
                panic!("future drop");
            });
            pending::<Result<(), ()>>().await
        };

        let limit = Duration::from_secs(1);
        let result = execute(&mut task, test.next_attempt(), Some(limit)).await;
        assert_matches!(result, Err(AttemptError::Timeout { .. }));
        assert_eq!(drops.get(), 1);

        tokio::select! {
            biased;
            _ = execute(&mut task, test.next_attempt(), None) => panic!("unexpected completion"),
            () = ready(()) => {}
        }
        assert_eq!(drops.get(), 2);
    }
}
