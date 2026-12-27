use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, ready};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::{Instant, Sleep, sleep_until};

/// The stop of one submission: a flag, its deadline and two groups of waiters.
///
/// The registry changes it under its lock and wakes nobody there. Wakes follow
/// after unlocking, owners first: public wakers can run arbitrary code.
#[derive(Clone, Default)]
pub(crate) struct StopSignal(Arc<StopState>);

#[derive(Default)]
struct StopState {
    stopped: AtomicBool,
    // None until the stop, and for a grace too long to represent.
    deadline: Mutex<Option<Instant>>,
    owner: Notify,
    public: Notify,
}

impl std::fmt::Debug for StopSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StopSignal")
            .field("stopped", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl StopSignal {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Records the stop. The deadline goes first, so that whoever sees the flag
    /// also sees when the grace ends.
    pub(crate) fn stop(&self, grace: Duration) {
        self.tighten(grace);
        self.0.stopped.store(true, Ordering::Release);
    }

    /// Later requests can only bring the deadline closer.
    pub(crate) fn tighten(&self, grace: Duration) {
        if let Some(at) = Instant::now().checked_add(grace) {
            let mut deadline = self.0.deadline.lock().unwrap();
            *deadline = Some(deadline.map_or(at, |old| old.min(at)));
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.stopped.load(Ordering::Acquire)
    }

    /// When the grace ends. `None` before the stop and for an unlimited grace.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        if self.is_cancelled() {
            *self.0.deadline.lock().unwrap()
        } else {
            None
        }
    }

    /// Wakes the owner's task, where every wait checks the flag on each poll.
    pub(crate) fn wake_owner(&self) {
        self.0.owner.notify_one();
    }

    /// Wakes everyone else. Repeating it is harmless and can help: an earlier
    /// shutdown, held up in another owner's waker, may not have come here yet.
    pub(crate) fn wake_public(&self) {
        self.0.public.notify_waiters();
    }

    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn cancel(&self) {
        self.stop(Duration::MAX);
        self.wake_owner();
        self.wake_public();
    }

    pub(crate) async fn cancelled(&self) {
        let mut notified = pin!(self.0.public.notified());
        poll_fn(|cx| {
            if self.is_cancelled() {
                Poll::Ready(())
            } else {
                notified.as_mut().poll(cx)
            }
        })
        .await;
    }

    /// Completes once the stop has been requested and its grace is over.
    pub(crate) async fn expired(&self) {
        let mut changed = pin!(self.0.owner.notified());
        let mut timer: Option<Pin<Box<Sleep>>> = None;
        poll_fn(|cx| {
            loop {
                // Any wake can bring the task here, so look at the deadline anew.
                if let Some(at) = self.deadline() {
                    if Instant::now() >= at {
                        return Poll::Ready(());
                    }
                    let timer = timer.get_or_insert_with(|| Box::pin(sleep_until(at)));
                    if timer.deadline() != at {
                        timer.as_mut().reset(at);
                    }
                    if timer.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                }
                ready!(changed.as_mut().poll(cx));
                changed.set(self.0.owner.notified());
            }
        })
        .await;
    }
}

use crate::Key;

/// Identifies one attempt and lets the task observe cancellation.
///
/// Each context and its clones keep the original attempt number. All attempts
/// of a submission share a stop signal. A cancellation request, replacement
/// or supervisor shutdown can trigger it while the submission owns its key.
///
/// Success, failure and attempt timeout leave the signal unchanged. A context
/// saved across retries can observe a later stop of the same submission.
/// Reusing the key for another submission gives it a separate signal.
///
/// # Examples
///
/// ```
/// use tenure::TaskContext;
///
/// async fn worker(ctx: TaskContext) -> Result<(), std::io::Error> {
///     ctx.cancelled().await;
///     flush(ctx.key().as_str()).await
/// }
/// # async fn flush(_: &str) -> std::io::Result<()> { Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct TaskContext {
    pub(crate) key: Key,
    pub(crate) attempt: u32,
    pub(crate) token: StopSignal,
}

impl TaskContext {
    /// Returns the key shared by all attempts of this submission.
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Returns the attempt number.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Returns whether this submission's stop signal has fired.
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Waits for the submission's stop signal, returning immediately if already set.
    ///
    /// If the submission finishes without a stop request, this wait can stay
    /// pending forever. Use [`Control::wait`](crate::Control::wait) or the
    /// [`Handle`](crate::Handle) to wait for completion.
    pub async fn cancelled(&self) {
        crate::wake::wait(self.token.cancelled()).await;
    }

    /// Waits for `future` to complete or for cancellation to be requested.
    ///
    /// Returns `Some(output)` on completion, including `Some(Err(_))` on error.
    /// Cancellation is checked first on every poll. If observed, this method
    /// drops `future` and returns `None` without polling it again.
    ///
    /// # Cancellation safety
    ///
    /// Use this method only when it is safe to drop the supplied future.
    ///
    /// # Examples
    ///
    /// Stop accepting jobs on cancellation. Finish the current job and flush
    /// before returning. The single attempt takes ownership of the receiver.
    ///
    /// ```
    /// use std::{io, time::Duration};
    /// use tenure::{Supervisor, TaskContext};
    /// use tokio::sync::{mpsc, oneshot};
    ///
    /// type Job = (String, oneshot::Sender<()>);
    ///
    /// async fn worker(ctx: TaskContext, mut rx: mpsc::Receiver<Job>) -> io::Result<()> {
    ///     while let Some(Some((job, ack))) = ctx.run_until_cancelled(rx.recv()).await {
    ///         process(job).await?;
    ///         let _ = ack.send(());
    ///     }
    ///     flush().await
    /// }
    /// # async fn process(_: String) -> io::Result<()> { Ok(()) }
    /// # async fn flush() -> io::Result<()> { Ok(()) }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let s = Supervisor::new()?;
    /// let (tx, rx) = mpsc::channel(8);
    /// let mut rx = Some(rx);
    /// let handle = s.submit("worker", move |ctx| worker(ctx, rx.take().unwrap()))?;
    ///
    /// let (ack, done) = oneshot::channel();
    /// tx.send(("index".into(), ack)).await?;
    /// done.await?;
    /// let _ = handle.cancel(Duration::from_secs(5));
    /// handle.await.result?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run_until_cancelled<F: Future>(&self, future: F) -> Option<F::Output> {
        let mut future = pin!(future);
        let mut cancelled = pin!(self.cancelled());
        let mut subscribed = false;
        poll_fn(|cx| {
            // Yield on an exhausted Tokio budget, as select! does.
            if !tokio::task::coop::has_budget_remaining() {
                drop(ready!(tokio::task::coop::poll_proceed(cx)));
            }

            // Once subscribed, refresh the waker before polling the operation.
            let stopped = if subscribed {
                cancelled.as_mut().poll(cx).is_ready()
            } else {
                self.is_cancelled()
            };
            if stopped {
                return Poll::Ready(None);
            }

            let result = future.as_mut().poll(cx);
            if result.is_pending() && !subscribed {
                subscribed = cancelled.as_mut().poll(cx).is_pending();
                if !subscribed {
                    // Cancellation raced the first poll. Preserve its Pending
                    // and arrange the wake we missed before subscribing.
                    crate::wake::isolate(|| cx.waker().wake_by_ref());
                }
            }
            result.map(Some)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::{pending, ready};
    use std::mem::DropGuard;
    use std::time::Duration;

    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use crate::test_util::TestContext;

    #[tokio::test]
    async fn completion_preserves_the_entire_result() {
        let ctx = TestContext::new("worker").next_attempt();

        for result in [Ok(42), Err("offline")] {
            assert_eq!(ctx.run_until_cancelled(ready(result)).await, Some(result));
        }
    }

    #[tokio::test]
    async fn prior_cancellation_skips_the_first_poll() {
        let mut test = TestContext::new("worker");
        let ctx = test.next_attempt();
        let mut polled = false;
        test.cancel();

        let result = ctx.run_until_cancelled(async { polled = true }).await;

        assert_eq!(result, None);
        assert!(!polled);
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_drops_the_pending_operation() {
        let mut test = TestContext::new("worker");
        let ctx = test.next_attempt();
        let dropped = Cell::new(false);
        let operation = async {
            let _guard = DropGuard::new((), |()| dropped.set(true));
            pending::<()>().await;
        };

        let wait = ctx.run_until_cancelled(operation);
        let (result, ()) = tokio::join!(
            biased;
            timeout(Duration::from_secs(1), wait),
            async { test.cancel() },
        );

        assert_eq!(result.unwrap(), None);
        assert!(dropped.get());
    }

    #[tokio::test]
    async fn cancellation_wins_when_a_message_is_also_ready() {
        let mut test = TestContext::new("worker");
        let ctx = test.next_attempt();
        let (tx, mut rx) = mpsc::channel(1);

        let (result, ()) = tokio::join!(
            biased;
            ctx.run_until_cancelled(rx.recv()),
            async {
                tx.try_send(42).unwrap();
                test.cancel();
            },
        );

        assert_eq!(result, None);
        assert_eq!(rx.try_recv(), Ok(42));
    }
}
