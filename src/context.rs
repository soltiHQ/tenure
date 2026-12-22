use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};
use tokio::sync::Notify;

// Record stop while holding the registry lock, without invoking any waker.
// Publication happens after unlocking; the flag itself is never rolled back.
#[derive(Debug, Clone, Default)]
pub(crate) struct StopSignal(Arc<StopState>);

#[derive(Debug, Default)]
struct StopState {
    bits: AtomicU8,
    wake: Notify,
}

impl StopSignal {
    const STOPPED: u8 = 1;
    const PUBLISHED: u8 = 2;

    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn mark(&self) {
        self.0.bits.fetch_or(Self::STOPPED, Ordering::Release);
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.bits.load(Ordering::Acquire) & Self::STOPPED != 0
    }

    pub(crate) fn is_published(&self) -> bool {
        self.0.bits.load(Ordering::Acquire) & Self::PUBLISHED != 0
    }

    pub(crate) fn publish(&self) {
        if self.0.bits.fetch_or(Self::PUBLISHED, Ordering::AcqRel) & Self::PUBLISHED == 0 {
            self.0.wake.notify_waiters();
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn cancel(&self) {
        self.mark();
        self.publish();
    }

    pub(crate) async fn cancelled(&self) {
        let mut notified = std::pin::pin!(self.0.wake.notified());
        std::future::poll_fn(|cx| {
            if self.is_cancelled() {
                std::task::Poll::Ready(())
            } else {
                notified.as_mut().poll(cx)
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
    /// Stop waiting for new jobs on cancellation. Finish processing a job
    /// already received before checking for cancellation again.
    ///
    /// ```
    /// use std::io;
    /// use tenure::TaskContext;
    /// use tokio::sync::mpsc;
    ///
    /// async fn worker(ctx: TaskContext, mut rx: mpsc::Receiver<String>) -> io::Result<()> {
    ///     while let Some(Some(job)) = ctx.run_until_cancelled(rx.recv()).await {
    ///         process(job).await?;
    ///     }
    ///     flush().await
    /// }
    /// # async fn process(_: String) -> io::Result<()> { Ok(()) }
    /// # async fn flush() -> io::Result<()> { Ok(()) }
    /// ```
    pub async fn run_until_cancelled<F: Future>(&self, future: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            () = self.cancelled() => None,
            result = future => Some(result),
        }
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
