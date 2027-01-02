use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

// Notifying a public waiter can synchronously call arbitrary code. Isolate
// each wake so one panic cannot interrupt a handoff or silence other waiters.
struct Isolated(Waker);

impl Wake for Isolated {
    fn wake(self: Arc<Self>) {
        isolate(move || self.0.wake_by_ref());
    }
}

pub(crate) fn isolate(notify: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(notify)) {
        crate::attempt::discard(payload);
    }
}

pin_project_lite::pin_project! {
    /// A signal with an isolated wake callback, created by [`crate::wait_isolated`].
    #[must_use = "futures do nothing unless polled"]
    pub struct IsolatedWait<F> {
        #[pin]
        signal: Option<F>,
        cached: Option<Arc<Isolated>>,
    }
}

impl<F> fmt::Debug for IsolatedWait<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IsolatedWait").finish_non_exhaustive()
    }
}

/// Wait for a signal while isolating panics in the caller's wake callback.
///
/// Use this when extending supervision with shared completion signals.
/// A faulty waiter must not interrupt notification of the other waiters.
/// Panics while polling the signal itself still propagate to the caller.
/// Cancellation safety is inherited from the supplied future.
pub fn wait<F: Future>(signal: F) -> IsolatedWait<F> {
    IsolatedWait {
        signal: Some(signal),
        cached: None,
    }
}

impl<F: Future> Future for IsolatedWait<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let polled = catch_unwind(AssertUnwindSafe(|| {
            let signal = this
                .signal
                .as_mut()
                .as_pin_mut()
                .expect("polled after completion");
            // The same wait may be polled by a different task after a move.
            let isolated = match this.cached.as_ref() {
                Some(current) if current.0.will_wake(cx.waker()) => current,
                _ => this.cached.insert(Arc::new(Isolated(cx.waker().clone()))),
            };
            let waker = Waker::from(isolated.clone());
            signal.poll(&mut Context::from_waker(&waker))
        }));
        // Match async fn cleanup even if the caller keeps the future after a panic.
        if !matches!(polled, Ok(Poll::Pending)) {
            this.signal.set(None);
            *this.cached = None;
        }
        polled.unwrap_or_else(|payload| resume_unwind(payload))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::poll_fn;
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[derive(Default)]
    struct Flag(AtomicBool);

    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn reuse_the_wrapper_until_the_waiter_changes() {
        let seen = Cell::new(None);
        let mut waiter = pin!(wait(poll_fn(|cx| {
            seen.set(Some(cx.waker().clone()));
            Poll::<()>::Pending
        })));
        let mut poll = |waker: &Waker| {
            assert!(
                waiter
                    .as_mut()
                    .poll(&mut Context::from_waker(waker))
                    .is_pending()
            );
            seen.take().unwrap()
        };

        let old = Arc::new(Flag::default());
        let initial = Waker::from(old.clone());
        let first = poll(&initial);
        assert!(first.will_wake(&poll(&initial)));

        let flag = Arc::new(Flag::default());
        let next = Waker::from(flag.clone());
        let updated = poll(&next);
        assert!(!first.will_wake(&updated));
        assert!(updated.will_wake(&poll(&next)));
        updated.wake();
        assert!(!old.0.load(Ordering::Relaxed));
        assert!(flag.0.load(Ordering::Relaxed));
    }

    #[test]
    fn ready_and_unwind_release_the_signal_and_cached_waker() {
        for fail in [false, true] {
            let held = Arc::new(());
            let guard = held.clone();
            let mut waiter = pin!(wait(poll_fn(move |_| {
                let _ = &guard;
                assert!(!fail, "signal panic");
                Poll::Ready(42)
            })));
            let flag = Arc::new(Flag::default());
            let waker = Waker::from(flag.clone());
            let result = catch_unwind(AssertUnwindSafe(|| {
                waiter.as_mut().poll(&mut Context::from_waker(&waker))
            }));
            if fail {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap(), Poll::Ready(42));
            }
            assert_eq!(Arc::strong_count(&held), 1);
            assert_eq!(Arc::strong_count(&flag), 2);
        }
    }
}
