use std::mem::DropGuard;
use std::time::Duration;

use super::{Exit, Host, drop_safely, run};
use crate::Task;
use crate::policy::{Policy, RetryDelay};

struct State<H, J: Task, P, B> {
    host: H,
    task: J,
    policy: P,
    backoff: B,
    exit: Option<Exit<J::Output, J::Error>>,
}

/// Arms cleanup before the first poll.
pub(crate) fn prepare<H: Host, J: Task>(
    host: H,
    task: J,
    policy: impl Policy<J::Output, J::Error>,
    backoff: impl RetryDelay,
    limit: Option<Duration>,
    on_exit: impl FnOnce(H, Option<Exit<J::Output, J::Error>>),
) -> impl Future<Output = ()> {
    let state = State {
        host,
        task,
        policy,
        backoff,
        exit: None,
    };

    let mut guard = DropGuard::new(state, move |state| {
        drop_safely(state.task);
        drop_safely(state.policy);
        drop_safely(state.backoff);
        on_exit(state.host, state.exit);
    });

    async move {
        let state = &mut *guard;
        let exit = run(
            &mut state.host,
            &mut state.task,
            &mut state.policy,
            &mut state.backoff,
            limit,
        )
        .await;
        state.exit = Some(exit);
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::future::{pending, ready};
    use std::ops::ControlFlow::{self, Continue};
    use std::sync::{Arc, Mutex};

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::TaskContext;
    use crate::policy::{Attempt, Backoff, Decision, Restart};
    use crate::test_util::TestContext;

    impl Host for TestContext {
        async fn begin_attempt(&mut self, _: u32) -> Option<TaskContext> {
            Some(self.next_attempt())
        }

        fn finish_attempt<T, E>(&mut self, _: &Attempt<'_, T, E>) -> ControlFlow<()> {
            Continue(())
        }

        fn waiting(&mut self, _: Decision, _: Duration) -> ControlFlow<()> {
            Continue(())
        }
    }

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<&'static str>>>);

    impl Log {
        fn push(&self, event: &'static str) {
            self.0.lock().unwrap().push(event);
        }

        fn on_drop(self, event: &'static str, fail: bool) -> impl Drop {
            DropGuard::new((), move |()| {
                self.push(event);
                assert!(!fail, "panic dropped {event}");
            })
        }
    }

    #[tokio::test]
    async fn cleanup_preserves_the_result_even_if_destructors_panic() {
        let log = Log::default();
        let task_guard = log.clone().on_drop("task", true);
        let policy_guard = log.clone().on_drop("policy", true);
        let backoff_guard = log.clone().on_drop("backoff", true);
        let task = move |_: TaskContext| {
            let _keep = &task_guard;
            ready(Ok::<_, ()>(String::from("done")))
        };
        let policy = move |_: &Attempt<'_, String, ()>| {
            let _keep = &policy_guard;
            Decision::Finish
        };
        let backoff = move |_: u32| {
            let _keep = &backoff_guard;
            Duration::ZERO
        };

        let host = TestContext::new("report");
        prepare(host, task, policy, backoff, None, |_, exit| {
            log.push("exit");
            assert_matches!(
                exit,
                Some(Exit::Finished { attempts: 1, result: Ok(value) }) if value == "done"
            );
        })
        .await;
        assert_eq!(
            *log.0.lock().unwrap(),
            ["task", "policy", "backoff", "exit"]
        );
    }

    fn worker(log: Log, started: CancellationToken) -> impl Future<Output = ()> {
        let resource = log.clone().on_drop("task", false);
        let events = log.clone();
        let task = move |_: TaskContext| {
            let _keep = &resource;
            let attempt = events.clone().on_drop("attempt", false);
            let started = started.clone();
            async move {
                let _guard = attempt;
                started.cancel();
                pending::<Result<(), ()>>().await
            }
        };

        prepare(
            TestContext::new("report"),
            task,
            Restart::never(),
            Backoff::default(),
            None,
            move |_, exit| {
                assert!(exit.is_none());
                log.push("release");
            },
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abort_before_first_poll_still_reports_exit() {
        let log = Log::default();
        let started = CancellationToken::new();
        let handle = tokio::spawn(worker(log.clone(), started.clone()));
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(!started.is_cancelled());
        assert_eq!(*log.0.lock().unwrap(), ["task", "release"]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abort_reports_exit_only_after_cleanup() {
        let log = Log::default();
        let started = CancellationToken::new();
        let handle = tokio::spawn(worker(log.clone(), started.clone()));
        started.cancelled().await;

        handle.abort();
        assert!(log.0.lock().unwrap().is_empty());
        assert!(handle.await.unwrap_err().is_cancelled());
        assert_eq!(*log.0.lock().unwrap(), ["attempt", "task", "release"]);
    }

    #[test]
    fn runtime_shutdown_also_reports_exit() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let log = Log::default();
        let started = CancellationToken::new();
        let _handle = rt.spawn(worker(log.clone(), started.clone()));
        rt.block_on(started.cancelled());
        drop(rt);
        assert_eq!(*log.0.lock().unwrap(), ["attempt", "task", "release"]);
    }
}
