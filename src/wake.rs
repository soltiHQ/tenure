use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};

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

/// Wait for a signal while isolating panics in the caller's wake callback.
///
/// Use this when extending supervision with shared completion signals.
/// A faulty waiter must not interrupt notification of the other waiters.
/// Panics while polling the signal itself still propagate to the caller.
/// Cancellation safety is inherited from the supplied future.
pub async fn wait<F: Future>(signal: F) -> F::Output {
    let mut signal = pin!(signal);
    // The same wait may be polled by a different task after a move.
    let mut cached: Option<Arc<Isolated>> = None;
    poll_fn(|cx| {
        let isolated = match &cached {
            Some(current) if current.0.will_wake(cx.waker()) => current,
            _ => cached.insert(Arc::new(Isolated(cx.waker().clone()))),
        };
        let waker = Waker::from(isolated.clone());
        signal.as_mut().poll(&mut Context::from_waker(&waker))
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Poll;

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
}
