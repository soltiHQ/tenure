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
    exit: Exit<J::Output, J::Error>,
}

// Catch each destructor separately so a second panic cannot unwind through the first.
pub(crate) fn drop_inputs<J, P, B>(task: J, policy: P, backoff: B) {
    drop_safely(task);
    drop_safely(policy);
    drop_safely(backoff);
}

/// Arms cleanup before the first poll.
pub(crate) fn prepare<H: Host, J: Task>(
    host: H,
    task: J,
    policy: impl Policy<J::Output, J::Error>,
    backoff: impl RetryDelay,
    timing: (Option<Duration>, Option<Duration>),
    expired: impl Future<Output = ()>,
    on_exit: impl FnOnce(H, Exit<J::Output, J::Error>),
) -> impl Future<Output = ()> {
    let state = State {
        host,
        task,
        policy,
        backoff,
        exit: Exit::Stopped,
    };

    let mut guard = DropGuard::new(state, move |state| {
        drop_inputs(state.task, state.policy, state.backoff);
        on_exit(state.host, state.exit);
    });

    async move {
        let state = &mut *guard;
        let owner = run(
            &mut state.host,
            &mut state.task,
            &mut state.policy,
            &mut state.backoff,
            timing,
        );
        tokio::select! {
            biased;
            () = expired => {}
            exit = owner => state.exit = exit,
        }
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
        async fn begin_attempt(&mut self) -> Option<TaskContext> {
            Some(self.next_attempt())
        }

        fn finish_attempt<T, E>(&mut self, _: &Attempt<'_, T, E>) -> ControlFlow<()> {
            Continue(())
        }

        fn waiting(&mut self, _: Duration) -> ControlFlow<()> {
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
        prepare(
            host,
            task,
            policy,
            backoff,
            (None, None),
            pending(),
            |_, exit| {
                log.push("exit");
                assert_matches!(
                    exit,
                    Exit::Finished(Ok(value)) if value == "done"
                );
            },
        )
        .await;
        assert_eq!(
            *log.0.lock().unwrap(),
            ["task", "policy", "backoff", "exit"]
        );
    }

    fn worker(
        log: Log,
        started: CancellationToken,
        expired: impl Future<Output = ()>,
    ) -> impl Future<Output = ()> {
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
            (None, None),
            expired,
            move |_, exit| {
                assert_matches!(exit, Exit::Stopped);
                log.push("release");
            },
        )
    }

    #[tokio::test]
    async fn expired_grace_wins_before_the_first_attempt() {
        let log = Log::default();
        let started = CancellationToken::new();
        worker(log.clone(), started.clone(), ready(())).await;
        assert!(!started.is_cancelled());
        assert_eq!(*log.0.lock().unwrap(), ["task", "release"]);
    }

    #[tokio::test]
    async fn grace_expiry_drops_the_live_attempt_before_releasing_the_key() {
        let log = Log::default();
        let started = CancellationToken::new();
        worker(log.clone(), started.clone(), tokio::task::yield_now()).await;
        assert!(started.is_cancelled());
        assert_eq!(*log.0.lock().unwrap(), ["attempt", "task", "release"]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abort_before_first_poll_still_reports_exit() {
        let log = Log::default();
        let started = CancellationToken::new();
        let handle = tokio::spawn(worker(log.clone(), started.clone(), pending()));
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(!started.is_cancelled());
        assert_eq!(*log.0.lock().unwrap(), ["task", "release"]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abort_reports_exit_only_after_cleanup() {
        let log = Log::default();
        let started = CancellationToken::new();
        let handle = tokio::spawn(worker(log.clone(), started.clone(), pending()));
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
        let _handle = rt.spawn(worker(log.clone(), started.clone(), pending()));
        rt.block_on(started.cancelled());
        drop(rt);
        assert_eq!(*log.0.lock().unwrap(), ["attempt", "task", "release"]);
    }
}
