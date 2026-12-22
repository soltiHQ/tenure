use std::future::pending;
use std::mem::DropGuard;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use tokio::time::{Instant, sleep_until};

use crate::attempt;
use crate::policy::{Attempt, Policy, RetryDelay};
use crate::{AttemptError, Task, TaskContext};

pub(crate) mod lifecycle;

/// Connects one submission to the supervisor.
pub(crate) trait Host {
    /// Returns a context only after the attempt has been admitted.
    async fn begin_attempt(&mut self) -> Option<TaskContext>;

    /// Records the attempt and releases its slot before policy evaluation.
    fn finish_attempt<T, E>(&mut self, attempt: &Attempt<'_, T, E>) -> ControlFlow<()>;

    /// Commits the wait unless a stop has already won.
    fn waiting(&mut self, delay: Duration) -> ControlFlow<()>;
}

#[derive(Debug)]
pub(crate) enum Exit<T, E> {
    Finished(Result<T, AttemptError<E>>),
    Panicked(String),
    Stopped,
}

pub(crate) async fn run<J: Task>(
    host: &mut impl Host,
    task: &mut J,
    policy: &mut impl Policy<J::Output, J::Error>,
    backoff: &mut impl RetryDelay,
    (limit, reset_after): (Option<Duration>, Option<Duration>),
) -> Exit<J::Output, J::Error> {
    let mut failures = 0_u32;

    loop {
        let Some(ctx) = host.begin_attempt().await else {
            return Exit::Stopped;
        };

        let started = Instant::now();
        let result = attempt::execute(task, ctx.clone(), limit).await;
        let result = DropGuard::new(result, drop_safely);

        let elapsed = started.elapsed();
        // A hung attempt also runs for long; it must still use up the retry limit.
        let timed_out = matches!(*result, Err(AttemptError::Timeout { .. }));
        if !timed_out && reset_after.is_some_and(|span| elapsed >= span) {
            failures = 0;
        }
        let next = {
            let info = Attempt::new(ctx.attempt(), failures, elapsed, &result);
            if host.finish_attempt(&info).is_break() {
                Ok(None)
            } else {
                catch_unwind(AssertUnwindSafe(|| {
                    policy.decide(&info).delay(&info, backoff)
                }))
            }
        };

        let delay = match next {
            Ok(Some(delay)) if host.waiting(delay).is_continue() => delay,
            Ok(_) => return Exit::Finished(DropGuard::dismiss(result)),
            Err(payload) => return Exit::Panicked(attempt::panic_reason(payload)),
        };

        failures = if result.is_err() {
            failures.saturating_add(1)
        } else {
            0
        };
        drop(result);

        if !wait(&ctx, delay).await {
            return Exit::Stopped;
        }
    }
}

fn drop_safely<T>(value: T) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value))) {
        attempt::discard(payload);
    }
}

async fn wait(ctx: &TaskContext, delay: Duration) -> bool {
    let timer = async {
        if delay.is_zero() {
            tokio::task::yield_now().await;
        } else if let Some(deadline) = Instant::now().checked_add(delay) {
            sleep_until(deadline).await;
        } else {
            pending::<()>().await;
        }
    };

    tokio::select! {
        biased;
        () = ctx.token.cancelled() => false,
        () = timer => true,
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::future::ready;
    use std::ops::ControlFlow::{Break, Continue};

    use super::*;
    use crate::policy::{Backoff, Decision, Restart};
    use crate::test_util::TestContext;

    #[derive(Clone, Copy)]
    enum StopAt {
        Finish,
        Wait,
    }

    struct FakeHost {
        stop_at: Option<StopAt>,
        test: TestContext,
        completed: Vec<(u32, u32)>,
        waits: Vec<Duration>,
    }

    impl FakeHost {
        fn new() -> Self {
            Self {
                stop_at: None,
                test: TestContext::new("worker"),
                completed: Vec::new(),
                waits: Vec::new(),
            }
        }
    }

    impl Host for FakeHost {
        async fn begin_attempt(&mut self) -> Option<TaskContext> {
            let ctx = self.test.next_attempt();
            (!ctx.is_cancelled()).then_some(ctx)
        }

        fn finish_attempt<T, E>(&mut self, attempt: &Attempt<'_, T, E>) -> ControlFlow<()> {
            self.completed
                .push((attempt.number, attempt.previous_failures));
            if matches!(self.stop_at, Some(StopAt::Finish)) {
                return Break(());
            }
            Continue(())
        }

        fn waiting(&mut self, delay: Duration) -> ControlFlow<()> {
            if matches!(self.stop_at, Some(StopAt::Wait)) {
                return Break(());
            }
            self.waits.push(delay);
            Continue(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn success_resets_the_streak_and_after_skips_backoff() {
        let mut host = FakeHost::new();
        let mut replies = [Err(1), Err(2), Ok(()), Err(3), Err(4), Err(5)].into_iter();
        let mut task = |_: TaskContext| ready(replies.next().unwrap());
        let ms = Duration::from_millis;
        let mut policy = Restart::always(ms(500)).max_retries(2);
        let mut backoff = Backoff::exponential(ms(100), ms(800)).unwrap();

        let start = Instant::now();
        let exit = run(
            &mut host,
            &mut task,
            &mut policy,
            &mut backoff,
            (None, None),
        )
        .await;

        assert_matches!(
            exit,
            Exit::Finished(Err(AttemptError::Task { error: 5, .. }))
        );
        assert_eq!(
            host.completed,
            [(1, 0), (2, 1), (3, 2), (4, 0), (5, 1), (6, 2)]
        );
        assert_eq!(host.waits, [ms(100), ms(200), ms(500), ms(100), ms(200)]);
        assert_eq!(start.elapsed(), ms(1100));
    }

    #[tokio::test]
    async fn refused_start_never_calls_the_task() {
        let mut host = FakeHost::new();
        host.test.cancel();
        let mut task = |_: TaskContext| -> std::future::Ready<Result<(), ()>> {
            panic!("unexpected start");
        };
        let mut policy = Restart::never();
        let mut backoff = Backoff::default();
        let exit = run(
            &mut host,
            &mut task,
            &mut policy,
            &mut backoff,
            (None, None),
        )
        .await;
        assert_matches!(exit, Exit::Stopped);
        assert!(host.completed.is_empty());
    }

    #[tokio::test]
    async fn stop_before_wait_keeps_the_result() {
        for stop in [StopAt::Finish, StopAt::Wait] {
            let mut host = FakeHost::new();
            host.stop_at = Some(stop);

            let mut task = |_: TaskContext| ready(Err::<(), _>(42));
            let mut called = false;
            let mut policy = |_: &Attempt<'_, (), i32>| {
                called = true;
                Decision::Retry
            };
            let mut backoff = Backoff::default();

            let exit = run(
                &mut host,
                &mut task,
                &mut policy,
                &mut backoff,
                (None, None),
            )
            .await;
            assert_matches!(
                exit,
                Exit::Finished(Err(AttemptError::Task { error: 42, .. }))
            );
            assert_eq!(called, matches!(stop, StopAt::Wait));
            assert!(host.waits.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_interrupts_long_waits() {
        let second = Duration::from_secs(1);
        for delay in [Duration::from_secs(86_400), Duration::MAX] {
            let mut host = FakeHost::new();
            let mut task = move |ctx: TaskContext| {
                tokio::spawn(async move {
                    tokio::time::sleep(second).await;
                    ctx.token.cancel();
                });
                ready(Err::<(), _>(()))
            };
            let mut policy = Restart::on_failure().max_retries(1);
            let mut backoff = Backoff::constant(delay);

            let start = Instant::now();
            let owner = run(
                &mut host,
                &mut task,
                &mut policy,
                &mut backoff,
                (None, None),
            );
            let exit = tokio::time::timeout(2 * second, owner).await.unwrap();
            assert_matches!(exit, Exit::Stopped);
            assert_eq!(start.elapsed(), second);
            assert_eq!(host.waits, [delay]);
            assert_eq!(host.completed, [(1, 0)]);
        }
    }

    #[tokio::test]
    async fn immediate_retry_yields_before_the_next_attempt() {
        let mut host = FakeHost::new();
        let mut task = |_: TaskContext| ready(Err::<(), _>(()));
        let mut policy = Restart::on_failure().max_retries(1);
        let mut backoff = Backoff::constant(Duration::ZERO);
        {
            let mut owner = std::pin::pin!(run(
                &mut host,
                &mut task,
                &mut policy,
                &mut backoff,
                (None, None)
            ));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());

            assert!(owner.as_mut().poll(&mut cx).is_pending());
            assert_matches!(owner.await, Exit::Finished(Err(_)));
        }
        assert_eq!(host.completed, [(1, 0), (2, 1)]);
    }

    #[tokio::test]
    async fn panic_in_retry_logic_ends_the_loop() {
        for source in ["policy", "backoff"] {
            let mut host = FakeHost::new();
            let mut task = |_: TaskContext| ready(Err::<(), _>(()));
            let mut policy = |_: &Attempt<'_, (), ()>| {
                if source == "policy" {
                    panic!("policy");
                }
                Decision::Retry
            };
            let mut backoff = |_: u32| -> Duration { panic!("backoff") };

            let exit = run(
                &mut host,
                &mut task,
                &mut policy,
                &mut backoff,
                (None, None),
            )
            .await;
            assert_matches!(exit, Exit::Panicked(reason) if reason == source);
            assert!(host.waits.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn discarded_result_is_dropped_before_sleep_even_if_drop_panics() {
        let dropped_at = std::cell::Cell::new(None);
        let mut host = FakeHost::new();
        let mut task = |ctx: TaskContext| {
            ready(if ctx.attempt() == 1 {
                Err(DropGuard::new((), |()| {
                    dropped_at.set(Some(Instant::now()));
                    panic!("error drop");
                }))
            } else {
                Ok(())
            })
        };
        let mut policy = Restart::on_failure();
        let mut backoff = Backoff::constant(Duration::from_secs(60));
        let start = Instant::now();

        let exit = run(
            &mut host,
            &mut task,
            &mut policy,
            &mut backoff,
            (None, None),
        )
        .await;
        assert!(matches!(exit, Exit::Finished(Ok(()))));
        assert_eq!(dropped_at.get(), Some(start));
    }
}
