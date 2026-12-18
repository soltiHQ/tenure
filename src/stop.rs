use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::{AbortHandle, Id, JoinHandle};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::owner::{Exit, Host, lifecycle};
use crate::policy::{Attempt, Decision, Policy, RetryDelay};
use crate::{Key, StopReason, Task, TaskContext};

type Timer = (Instant, Id);

#[derive(Default)]
struct Queue {
    entries: Mutex<BTreeMap<Timer, AbortHandle>>,
    changed: Notify,
}

impl Queue {
    async fn drive(self: Arc<Self>) {
        loop {
            let next = {
                let mut entries = self.entries.lock().unwrap();
                match entries.first_key_value() {
                    None => None,
                    Some((&(at, _), _)) if at > Instant::now() => Some(at),
                    Some(_) => {
                        let (_, handle) = entries.pop_first().unwrap();
                        drop(entries);
                        handle.abort();
                        continue;
                    }
                }
            };

            match next {
                None => self.changed.notified().await,
                Some(at) => tokio::select! {
                    () = self.changed.notified() => {},
                    () = sleep_until(at) => {},
                },
            }
        }
    }
}

/// One timer driver shared by all owners in this group.
pub(crate) struct StopGroup {
    queue: Arc<Queue>,
    runtime: tokio::runtime::Handle,
    driver: JoinHandle<()>,
}

impl Drop for StopGroup {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

// The first stop request and normal exit compete for the same cell.
enum Mark {
    Exited,
    Requested {
        reason: StopReason,
        timer: Option<Timer>,
    },
}

#[derive(Default)]
struct Signal {
    mark: OnceLock<Mark>,
    token: CancellationToken,
}

pub(crate) struct StopHandle {
    signal: Arc<Signal>,
    abort: AbortHandle,
    queue: Arc<Queue>,
}

impl StopHandle {
    /// The first request wins. A request is not proof of termination.
    pub(crate) fn request(&self, reason: StopReason, grace: Duration) -> bool {
        // Keep publication and insertion together so finish cannot miss the timer.
        let mut entries = self.queue.entries.lock().unwrap();
        let timer = if grace.is_zero() {
            None
        } else {
            Instant::now()
                .checked_add(grace)
                .map(|at| (at, self.abort.id()))
        };

        if self
            .signal
            .mark
            .set(Mark::Requested { reason, timer })
            .is_err()
        {
            return false;
        }
        if let Some(key) = timer {
            entries.insert(key, self.abort.clone());
        }
        drop(entries);

        if timer.is_some() {
            self.queue.changed.notify_one();
        }
        if grace.is_zero() {
            self.abort.abort();
        }
        self.signal.token.cancel();
        true
    }
}

impl StopGroup {
    pub(crate) fn new() -> Arc<Self> {
        let queue = Arc::new(Queue::default());
        let runtime = tokio::runtime::Handle::current();
        let driver = runtime.spawn(queue.clone().drive());
        Arc::new(Self {
            queue,
            runtime,
            driver,
        })
    }

    pub(crate) fn spawn<J, P, B, F>(
        self: &Arc<Self>,
        key: Key,
        task: J,
        policy: P,
        backoff: B,
        limit: Option<Duration>,
        on_exit: F,
    ) -> (StopHandle, JoinHandle<()>)
    where
        J: Task + Send + 'static,
        J::Future: Send,
        J::Output: Send,
        J::Error: Send,
        P: Policy<J::Output, J::Error> + Send + 'static,
        B: RetryDelay + Send + 'static,
        F: FnOnce(Option<StopReason>, Option<Exit<J::Output, J::Error>>) + Send + 'static,
    {
        let signal = Arc::new(Signal::default());
        let host = Gate {
            key,
            signal: signal.clone(),
        };
        let stops = self.clone();
        let owner = lifecycle::prepare(host, task, policy, backoff, limit, move |host, exit| {
            let reason = stops.finish(&host.signal);
            on_exit(reason, exit);
        });
        let join = self.runtime.spawn(owner);
        let stop = StopHandle {
            signal,
            abort: join.abort_handle(),
            queue: self.queue.clone(),
        };
        (stop, join)
    }

    fn finish(&self, signal: &Signal) -> Option<StopReason> {
        match signal.mark.get_or_init(|| Mark::Exited) {
            Mark::Exited => None,
            Mark::Requested { reason, timer } => {
                if let Some(key) = timer {
                    self.queue.entries.lock().unwrap().remove(key);
                    self.queue.changed.notify_one();
                }
                Some(*reason)
            }
        }
    }
}

struct Gate {
    key: Key,
    signal: Arc<Signal>,
}

impl Gate {
    fn check(&self) -> ControlFlow<()> {
        if self.signal.mark.get().is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl Host for Gate {
    async fn begin_attempt(&mut self, number: u32) -> Option<TaskContext> {
        // This check admits the attempt before any user code runs.
        self.check().is_continue().then(|| TaskContext {
            key: self.key.clone(),
            attempt: number,
            token: self.signal.token.clone(),
        })
    }

    fn finish_attempt<T, E>(&mut self, _: &Attempt<'_, T, E>) -> ControlFlow<()> {
        self.check()
    }

    fn waiting(&mut self, _: Decision, _: Duration) -> ControlFlow<()> {
        self.check()
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::mem::DropGuard;
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::time::{advance, sleep, timeout};

    use super::*;
    use crate::policy::{Backoff, Restart};

    const SECOND: Duration = Duration::from_secs(1);

    async fn stubborn(started: CancellationToken, dropped: Arc<AtomicBool>) -> Result<(), ()> {
        let _guard = DropGuard::new((), move |()| dropped.store(true, Ordering::SeqCst));
        started.cancel();
        loop {
            sleep(SECOND).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn grace_expires_once_then_abort_runs_cleanup() {
        let stops = StopGroup::new();
        let started = CancellationToken::new();
        let signal = started.clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = dropped.clone();
        let reported = CancellationToken::new();
        let done = reported.clone();
        let (stop, join) = stops.spawn(
            Key::from("worker"),
            move |_: TaskContext| stubborn(signal.clone(), flag.clone()),
            Restart::always(SECOND),
            Backoff::default(),
            None,
            move |reason, exit| {
                assert_eq!(reason, Some(StopReason::Requested));
                assert!(exit.is_none());
                assert!(dropped.load(Ordering::SeqCst));
                done.cancel();
            },
        );
        started.cancelled().await;
        let start = Instant::now();
        assert!(stop.request(StopReason::Requested, 5 * SECOND));
        advance(4 * SECOND).await;
        tokio::task::yield_now().await;
        assert!(!join.is_finished());
        assert!(!stop.request(StopReason::Shutdown, 10 * SECOND));
        drop(stop);

        let result = timeout(2 * SECOND, join).await.unwrap();
        assert!(result.unwrap_err().is_cancelled());
        assert_eq!(start.elapsed(), 5 * SECOND);
        assert!(reported.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn cooperative_exit_keeps_its_result_and_disarms_abort() {
        let stops = StopGroup::new();
        for grace in [10 * SECOND, Duration::MAX] {
            let started = CancellationToken::new();
            let signal = started.clone();
            let (stop, join) = stops.spawn(
                Key::from("flush"),
                move |ctx: TaskContext| {
                    let signal = signal.clone();
                    async move {
                        signal.cancel();
                        ctx.cancelled().await;
                        sleep(SECOND).await;
                        Ok::<_, ()>(42)
                    }
                },
                Restart::always(SECOND),
                Backoff::default(),
                None,
                |reason, exit| {
                    assert_eq!(reason, Some(StopReason::Replaced));
                    assert_matches!(
                        exit,
                        Some(Exit::Finished {
                            attempts: 1,
                            result: Ok(42)
                        })
                    );
                },
            );
            started.cancelled().await;
            let start = Instant::now();
            assert!(stop.request(StopReason::Replaced, grace));
            timeout(2 * SECOND, join).await.unwrap().unwrap();
            assert_eq!(start.elapsed(), SECOND);
            assert!(stops.queue.entries.lock().unwrap().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn zero_grace_aborts_before_the_first_poll() {
        let stops = StopGroup::new();
        let (stop, join) = stops.spawn(
            Key::from("never"),
            |_: TaskContext| std::future::ready(Ok::<_, ()>(())),
            Restart::never(),
            Backoff::default(),
            None,
            |_, exit| assert!(exit.is_none()),
        );
        let start = Instant::now();
        assert!(stop.request(StopReason::Requested, Duration::ZERO));
        assert!(join.await.unwrap_err().is_cancelled());
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn an_earlier_timer_wakes_the_driver_and_ties_are_distinct() {
        let stops = StopGroup::new();
        let start = Instant::now();
        async fn blocked(stops: &Arc<StopGroup>, key: &str) -> (StopHandle, JoinHandle<()>) {
            let started = CancellationToken::new();
            let signal = started.clone();
            let pair = stops.spawn(
                Key::from(key),
                move |_: TaskContext| {
                    signal.cancel();
                    std::future::pending::<Result<(), ()>>()
                },
                Restart::never(),
                Backoff::default(),
                None,
                |_, _| {},
            );
            started.cancelled().await;
            pair
        }

        let (a, first) = blocked(&stops, "a").await;
        assert!(a.request(StopReason::Requested, 10 * SECOND));
        advance(SECOND).await;

        let (b, second) = blocked(&stops, "b").await;
        let (c, third) = blocked(&stops, "c").await;
        assert!(b.request(StopReason::Requested, 2 * SECOND));
        assert!(c.request(StopReason::Requested, 2 * SECOND));
        for join in [second, third] {
            let result = timeout(3 * SECOND, join).await.unwrap();
            assert!(result.unwrap_err().is_cancelled());
        }
        assert_eq!(start.elapsed(), 3 * SECOND);
        assert!(!first.is_finished());
        assert!(
            timeout(8 * SECOND, first)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        assert_eq!(start.elapsed(), 10 * SECOND);
    }
}
