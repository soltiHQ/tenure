//! Who learns about a stop, in what order, and whose deadline applies.
//!
//! Wakers and destructors run user code synchronously. Most tests here block
//! one of them and check that everyone else still moves on.
mod common;

use common::{idle, park, stuck};
use std::future::{pending, ready};
use std::mem::DropGuard;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use tenure::observe::{Phase, RecvError, Status};
use tenure::policy::Restart;
use tenure::{CancelResult, Config, Handle, StopReason, Supervisor, TaskContext, TaskError};
use tokio::sync::{Notify, mpsc::unbounded_channel, oneshot};
use tokio::time::{sleep, timeout};

const SECOND: Duration = Duration::from_secs(1);
const TICK: Duration = Duration::from_millis(1);
// Long enough for a busy machine, shorter than a gate that nobody opens.
const SOON: Duration = Duration::from_secs(5);

type Unit = Result<(), ()>;

/// The callback runs on a separate thread. Wait for entry before polling the owner.
struct Gate {
    entered: mpsc::Sender<()>,
    open: Mutex<mpsc::Receiver<()>>,
    used: AtomicBool,
}

impl Gate {
    fn new() -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, seen) = mpsc::channel();
        let (release, open) = mpsc::channel();
        let gate = Self {
            entered,
            open: Mutex::new(open),
            used: AtomicBool::new(false),
        };
        (Arc::new(gate), seen, release)
    }

    fn pass(&self) {
        if self.used.swap(true, SeqCst) {
            return;
        }
        // A task this worker has just spawned sits in its private slot. Push it
        // out, so that an idle worker can run it while this one is blocked.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async {});
        }
        self.entered.send(()).unwrap();
        self.open
            .lock()
            .unwrap()
            .recv_timeout(4 * SOON)
            .expect("gate not released");
    }
}

impl Wake for Gate {
    fn wake(self: Arc<Self>) {
        self.pass();
    }
}

struct OnWake<F>(F);

impl<F: Fn() + Send + Sync + 'static> Wake for OnWake<F> {
    fn wake(self: Arc<Self>) {
        (self.0)();
    }
}

#[derive(Default)]
struct Woken(AtomicBool);
impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, SeqCst);
    }
}

#[tokio::test]
async fn a_ready_operation_finishes_without_registering_a_stop_waiter() {
    let supervisor = Supervisor::new().unwrap();
    let (job, ctx) = stuck(&supervisor, "ready").await;
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let control = job.control();
    let mut wait = std::pin::pin!(ctx.run_until_cancelled(async move {
        assert_eq!(control.cancel(Duration::ZERO), CancelResult::Accepted);
        42
    }));
    let result = wait.as_mut().poll(&mut Context::from_waker(&waker));
    assert_eq!(result, std::task::Poll::Ready(Some(42)));
    assert!(!woken.0.load(SeqCst));
    assert_eq!(job.await.stop_reason, Some(StopReason::Requested));
}

#[tokio::test]
async fn a_stop_during_the_first_pending_poll_wakes_the_waiter_safely() {
    let supervisor = Supervisor::new().unwrap();
    let (job, ctx) = stuck(&supervisor, "pending").await;
    let (tx, rx) = mpsc::channel();
    let waker = Arc::new(OnWake(move || {
        tx.send(()).unwrap();
        panic!("broken waiter");
    }));
    let wait = park(
        ctx.run_until_cancelled(async {
            assert_eq!(job.cancel(Duration::ZERO), CancelResult::Accepted);
            pending::<()>().await
        }),
        waker,
    );
    rx.try_recv().unwrap();
    assert_eq!(wait.await, None);
    assert_eq!(job.await.stop_reason, Some(StopReason::Requested));
}

fn start_shutdown(s: &Supervisor, grace: Duration) -> std::thread::JoinHandle<()> {
    let s = s.clone();
    std::thread::spawn(move || {
        let mut f = std::pin::pin!(s.shutdown(grace));
        let _ = f.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    })
}

async fn slow_cleanup(ctx: TaskContext) -> Unit {
    ctx.cancelled().await;
    sleep(5 * SECOND).await;
    Ok(())
}

async fn stop_both_while_one_waker_blocks() {
    let s = Supervisor::new().unwrap();
    let (gate, entered, open) = Gate::new();
    let (a, first) = stuck(&s, "a").await;
    let (b, second) = stuck(&s, "b").await;
    let mut waits = [&first, &second].map(|ctx| park(ctx.cancelled(), gate.clone()));

    let shutdown = start_shutdown(&s, Duration::ZERO);
    entered.recv_timeout(SOON).unwrap();
    assert!(first.is_cancelled() && second.is_cancelled());
    for wait in &mut waits {
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    }
    let done = timeout(SOON, async { (a.await, b.await) }).await;
    open.send(()).unwrap();
    shutdown.join().unwrap();
    let (a, b) = done.expect("both owners stop before the callback returns");
    assert_eq!(a.stop_reason, Some(StopReason::Shutdown));
    assert_eq!(b.stop_reason, Some(StopReason::Shutdown));
}

#[tokio::test]
async fn shutdown_marks_every_owner_before_waking_even_one_context() {
    stop_both_while_one_waker_blocks().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_waker_does_not_delay_other_owners() {
    stop_both_while_one_waker_blocks().await;
}

enum DuringGrace {
    NoWake,
    RepeatCancel,
    FinishCleanup,
}

async fn shorten_while_peer_blocks(initial: Duration, grace: Duration, action: DuringGrace) {
    let s = Supervisor::new().unwrap();
    let (tx, mut phase) = unbounded_channel();
    let go = Arc::new(Notify::new());
    let release = go.clone();
    let a = s
        .submit("grace", move |ctx: TaskContext| {
            let tx = tx.clone();
            let release = release.clone();
            async move {
                tx.send("running").unwrap();
                ctx.cancelled().await;
                tx.send("grace").unwrap();
                release.notified().await;
                Ok::<_, ()>(42)
            }
        })
        .unwrap();
    assert_eq!(phase.recv().await, Some("running"));
    assert_eq!(a.cancel(Duration::MAX), CancelResult::Accepted);
    assert_eq!(phase.recv().await, Some("grace"));
    if initial != Duration::MAX {
        assert_eq!(a.cancel(initial), CancelResult::AlreadyRequested);
    }
    let (b, peer) = stuck(&s, "block").await;
    let (gate, entered, open) = Gate::new();
    let _watch = park(peer.cancelled(), gate.clone());
    let shutdown = start_shutdown(&s, grace);
    entered.recv_timeout(SOON).unwrap();
    assert!(s.snapshot().closed && peer.is_cancelled());
    if let Some(view) = s.lookup(a.key()) {
        assert_eq!(view.owner.stop_reason, Some(StopReason::Requested));
    }
    match action {
        DuringGrace::NoWake => {}
        DuringGrace::RepeatCancel => assert_ne!(a.cancel(grace), CancelResult::Accepted),
        DuringGrace::FinishCleanup => {
            sleep(grace).await;
            go.notify_one();
        }
    }
    let done = timeout(SOON, a).await;
    open.send(()).unwrap();
    shutdown.join().unwrap();
    s.shutdown(Duration::ZERO).await;
    assert_eq!(b.await.stop_reason, Some(StopReason::Shutdown));
    let done = done.expect("the owner's own timer must wake it");
    assert_eq!(done.stop_reason, Some(StopReason::Requested));
    assert!(matches!(done.result, Err(TaskError::Cancelled { .. })));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_waker_does_not_delay_a_shorter_deadline() {
    shorten_while_peer_blocks(Duration::MAX, 20 * TICK, DuringGrace::NoWake).await;
}

#[tokio::test]
async fn deadline_dispatch_paused_in_another_owner_wake() {
    for (initial, grace) in [(Duration::MAX, Duration::ZERO), (60 * SECOND, 20 * TICK)] {
        for action in [DuringGrace::RepeatCancel, DuringGrace::FinishCleanup] {
            shorten_while_peer_blocks(initial, grace, action).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_waker_does_not_delay_owners_between_attempts() {
    let config = Config::default().with_max_concurrent_attempts(1);
    let s = Supervisor::with_config(config).unwrap();
    let (tx, mut contexts) = unbounded_channel();
    let mut waiting = Vec::new();
    for i in 0..4 {
        let tx = tx.clone();
        let fails = move |ctx: TaskContext| {
            tx.send(ctx).unwrap();
            ready(Err::<(), _>(()))
        };
        let job = s
            .task(fails)
            .policy(Restart::on_failure())
            .backoff(|_| Duration::MAX)
            .submit(format!("backoff-{i}"));
        waiting.push(job.unwrap());
    }
    let resting = |job: &Status| matches!(job.phase, Phase::Backoff { .. });
    timeout(SOON, async {
        while !s.snapshot().submissions.iter().all(resting) {
            sleep(TICK).await;
        }
    })
    .await
    .expect("all four wait for their next attempt");
    let (_busy, busy_ctx) = stuck(&s, "busy").await;
    for i in 0..4 {
        let job = s.submit(format!("queued-{i}"), idle);
        waiting.push(job.unwrap());
    }
    sleep(50 * TICK).await;
    // The gate hangs on every context that exists, so the shutdown gets stuck
    // at the first of them, with others still to tell.
    let (gate, entered, open) = Gate::new();
    let mut listeners = vec![busy_ctx];
    while let Ok(ctx) = contexts.try_recv() {
        listeners.push(ctx);
    }
    assert_eq!(listeners.len(), 5);
    let _gates: Vec<_> = listeners
        .iter()
        .map(|ctx| park(ctx.cancelled(), gate.clone()))
        .collect();

    let first = start_shutdown(&s, Duration::MAX);
    entered.recv_timeout(SOON).unwrap();
    let done = timeout(SOON, async {
        for job in waiting {
            job.await;
        }
    })
    .await;
    open.send(()).unwrap();
    first.join().unwrap();
    done.expect("nothing runs in these owners, so they stop at once");
}

/// A shutdown stuck in the waker of one owner has not told the other one yet.
async fn repeat_a_blocked_shutdown(repeat: impl FnOnce(&Supervisor, [&Handle<(), ()>; 2])) {
    let s = Supervisor::new().unwrap();
    let (gate, entered, open) = Gate::new();
    let (a, a_ctx) = stuck(&s, "a").await;
    let (b, b_ctx) = stuck(&s, "b").await;
    let woken = [Arc::<Woken>::default(), Arc::default()];
    let _listeners = (
        park(a_ctx.cancelled(), woken[0].clone()),
        park(b_ctx.cancelled(), woken[1].clone()),
    );
    let _gates = [&a_ctx, &b_ctx].map(|ctx| park(ctx.cancelled(), gate.clone()));

    let first = start_shutdown(&s, Duration::MAX);
    entered.recv_timeout(SOON).unwrap();
    let told = || woken.each_ref().map(|w| w.0.load(SeqCst));
    let before = told();
    repeat(&s, [&a, &b]);
    let after = told();
    let done = timeout(SOON, async { (a.await, b.await) }).await;
    open.send(()).unwrap();
    first.join().unwrap();
    assert_ne!(before[0], before[1], "the first request is stuck halfway");
    assert_eq!(after, [true, true]);
    done.expect("both owners stop while the first request is blocked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_reaches_those_a_blocked_shutdown_has_not() {
    repeat_a_blocked_shutdown(|_, jobs| {
        for job in jobs {
            assert_eq!(job.cancel(Duration::ZERO), CancelResult::AlreadyRequested);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_reaches_those_a_blocked_shutdown_has_not() {
    repeat_a_blocked_shutdown(|s, _| start_shutdown(s, Duration::ZERO).join().unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_does_not_wait_for_observers() {
    let s = Supervisor::new().unwrap();
    let (job, _) = stuck(&s, "worker").await;
    let (_, mut events) = s.subscribe();
    let (gate, _entered, open) = Gate::new();
    // Only hold the cancelling thread. The owner can publish before it gets here.
    let waker = OnWake(move || {
        if tokio::runtime::Handle::try_current().is_err() {
            gate.pass();
        }
    });
    let _read = park(events.recv(), Arc::new(waker));
    let control = job.control();
    let stopper = std::thread::spawn(move || control.cancel(Duration::ZERO));
    let done = timeout(SOON, job).await;
    let _ = open.send(());
    assert_eq!(stopper.join().unwrap(), CancelResult::Accepted);
    assert_eq!(done.unwrap().stop_reason, Some(StopReason::Requested));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owners_do_not_wait_for_the_destructor_of_a_replacement() {
    let s = Supervisor::new().unwrap();
    let (gate, entered, open) = Gate::new();
    let (mut plain, mut replacements) = (Vec::new(), Vec::new());
    for i in 0..8 {
        plain.push(stuck(&s, &format!("plain-{i}")).await.0);
        let (old, _) = stuck(&s, &format!("replaced-{i}")).await;
        let guard = DropGuard::new(gate.clone(), |gate| gate.pass());
        let next = move |_: TaskContext| {
            let _keep = &guard;
            pending::<Unit>()
        };
        replacements.push(s.replace(old.key(), old.id(), Duration::MAX, next).unwrap());
    }

    let stopper = start_shutdown(&s, Duration::ZERO);
    entered.recv_timeout(SOON).unwrap();
    let done = timeout(SOON, async {
        for job in plain {
            job.await;
        }
    })
    .await;
    open.send(()).unwrap();
    stopper.join().unwrap();
    done.expect("owners stop while a waiting replacement is being destroyed");
}

#[tokio::test(start_paused = true)]
async fn a_shorter_deadline_reaches_every_idle_owner() {
    let s = Supervisor::new().unwrap();
    let mut jobs = Vec::new();
    for i in 0..8 {
        jobs.push(stuck(&s, &format!("worker-{i}")).await.0);
    }
    for job in &jobs {
        assert_eq!(job.cancel(Duration::MAX), CancelResult::Accepted);
    }
    sleep(TICK).await;
    timeout(SECOND, s.shutdown(Duration::ZERO))
        .await
        .expect("no owner keeps its unlimited grace");
}

#[tokio::test(start_paused = true)]
async fn any_later_request_can_end_the_grace_of_an_idle_owner() {
    let next = |_: TaskContext| ready(Ok::<_, ()>(()));
    for request in ["cancel", "replace", "replace the reservation"] {
        let s = Supervisor::new().unwrap();
        let (owner, _) = stuck(&s, "worker").await;
        assert_eq!(owner.cancel(Duration::MAX), CancelResult::Accepted);
        let mut waiting = Vec::new();
        if request == "replace the reservation" {
            waiting.push(s.replace_current(owner.key(), Duration::MAX, next));
        }
        // The owner falls asleep with nothing to wait for but a new request.
        sleep(TICK).await;
        if request == "cancel" {
            let result = owner.cancel(Duration::ZERO);
            assert_eq!(result, CancelResult::AlreadyRequested);
        } else {
            waiting.push(s.replace_current(owner.key(), Duration::ZERO, next));
        }
        assert!(waiting.iter().all(Result::is_ok));
        timeout(SECOND, owner).await.expect(request);
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_the_supervisor_keeps_granted_grace() {
    let s = Supervisor::new().unwrap();
    let job = s.submit("worker", slow_cleanup).unwrap();
    sleep(TICK).await;
    assert_eq!(job.cancel(10 * SECOND), CancelResult::Accepted);
    drop(s);
    assert!(job.await.result.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_successor_gets_its_own_deadline() {
    let s = Supervisor::new().unwrap();
    let (old, _) = stuck(&s, "worker").await;
    let new = s
        .replace(old.key(), old.id(), SECOND, slow_cleanup)
        .unwrap();
    old.await;
    sleep(TICK).await;
    assert_eq!(new.cancel(10 * SECOND), CancelResult::Accepted);
    assert!(new.await.result.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_starts_after_the_old_result_is_out() {
    let s = Supervisor::new().unwrap();
    let (gate, entered, open) = Gate::new();
    let (old, _) = stuck(&s, "worker").await;
    let (key, id) = (old.key().clone(), old.id());
    let _wait = park(old, gate.clone());

    let started = Arc::new(AtomicBool::new(false));
    let flag = started.clone();
    let next = move |_: TaskContext| {
        flag.store(true, SeqCst);
        ready(Ok::<_, ()>(()))
    };
    let new = s.replace(&key, id, Duration::ZERO, next).unwrap();
    entered.recv_timeout(SOON).unwrap();
    sleep(100 * TICK).await;
    let early = started.load(SeqCst);
    open.send(()).unwrap();
    assert!(!early, "it ran while the old result was being delivered");
    assert!(new.await.result.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_result_wakes_all_control_and_shutdown_waiters() {
    let s = Supervisor::new().unwrap();
    let (gate, entered, open) = Gate::new();
    let (job, _) = stuck(&s, "worker").await;
    let (tx, rx) = mpsc::channel();
    let waker = |name| {
        let tx = tx.clone();
        Waker::from(Arc::new(OnWake(move || tx.send(name).unwrap())))
    };
    let control = job.control();
    let first = park(control.wait(), waker("first"));
    let _wait = park(job, gate.clone());
    let drain_waker = waker("drain");
    let mut drain = park(s.shutdown(Duration::ZERO), drain_waker.clone());
    entered.recv_timeout(SOON).unwrap();

    // The key is free, but the result receiver is still inside its wake callback.
    let second = park(control.wait(), waker("second"));
    let other = park(s.shutdown(Duration::ZERO), waker("other"));
    assert!(
        drain
            .as_mut()
            .poll(&mut Context::from_waker(&drain_waker))
            .is_pending()
    );
    assert!(rx.try_recv().is_err(), "waiter woke before publication");
    open.send(()).unwrap();
    let mut woken = std::array::from_fn(|_| rx.recv_timeout(SOON).expect("missing wake"));
    woken.sort_unstable();
    assert_eq!(woken, ["drain", "first", "other", "second"]);
    timeout(SOON, async { tokio::join!(first, second, drain, other) })
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_reader_sees_the_end() {
    let s = Supervisor::new().unwrap();
    let (gate, entered, open) = Gate::new();
    let (job, _) = stuck(&s, "worker").await;
    let (_, mut events) = s.subscribe();
    let control = job.control();
    let _wait = park(control.wait(), gate.clone());
    start_shutdown(&s, Duration::ZERO).join().unwrap();
    entered.recv_timeout(SOON).unwrap();
    // Consume the terminal event and register for Closed before allowing publication.
    let (tx, rx) = mpsc::channel();
    let read_all = async {
        loop {
            match events.recv().await {
                Ok(_) => {}
                Err(RecvError::Closed) => break,
                Err(error) => panic!("{error}"),
            }
        }
    };
    let reader = park(read_all, Arc::new(OnWake(move || tx.send(()).unwrap())));
    open.send(()).unwrap();
    rx.recv_timeout(SOON).expect("reader was not woken");
    timeout(SOON, reader).await.unwrap();
}

#[derive(Clone, Copy)]
enum Disposal {
    Shutdown,
    Cancel,
    Replace,
}

#[tokio::test]
async fn reentrant_disposal_signals_the_owner_before_dropping_the_reservation() {
    for action in [Disposal::Shutdown, Disposal::Cancel, Disposal::Replace] {
        let s = Supervisor::new().unwrap();
        let (a, ctx) = stuck(&s, "a").await;
        assert!(!ctx.is_cancelled());
        let (_, mut events) = s.subscribe();
        let peer = s.clone();
        let key = a.key().clone();
        let callback = OnWake(move || {
            let id = peer.lookup(&key).unwrap().reservation.unwrap().id;
            match action {
                Disposal::Shutdown => {
                    let mut shutdown = std::pin::pin!(peer.shutdown(Duration::ZERO));
                    let _ = shutdown
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()));
                }
                Disposal::Cancel => assert_eq!(
                    peer.cancel(&key, id, Duration::ZERO),
                    CancelResult::Accepted
                ),
                Disposal::Replace => {
                    let _next = peer.replace(&key, id, Duration::ZERO, idle).unwrap();
                }
            }
        });
        let _wait = park(events.recv(), Arc::new(callback));
        let (tx, seen) = oneshot::channel();
        let guard = DropGuard::new(ctx.clone(), move |ctx| tx.send(ctx.is_cancelled()).unwrap());
        let b = s
            .replace(a.key(), a.id(), Duration::MAX, move |_| {
                let _keep = &guard;
                ready(Ok::<_, ()>(()))
            })
            .unwrap();
        let done = timeout(SOON, b).await.unwrap();
        assert_eq!(done.attempts, 0);
        match action {
            Disposal::Shutdown => assert_eq!(done.stop_reason, Some(StopReason::Shutdown)),
            Disposal::Cancel => assert_eq!(done.stop_reason, Some(StopReason::Requested)),
            Disposal::Replace => assert!(matches!(done.result, Err(TaskError::Superseded))),
        }
        assert!(done.result.is_err());
        assert!(ctx.is_cancelled() && seen.await.unwrap());
        s.shutdown(Duration::ZERO).await;
        assert_eq!(a.await.stop_reason, Some(StopReason::Replaced));
    }
}

#[tokio::test]
async fn zero_grace_while_the_first_observer_wake_is_blocked() {
    for action in [Shorten::Cancel, Shorten::Replace, Shorten::ReplaceCurrent] {
        shorten_during_observer_wake(action).await;
    }
}

enum Shorten {
    Cancel,
    Replace,
    ReplaceCurrent,
}

async fn shorten_during_observer_wake(action: Shorten) {
    let s = Supervisor::new().unwrap();
    let (tx, mut rx) = unbounded_channel();
    let go = Arc::new(Notify::new());
    let release = go.clone();
    let a = s
        .submit("a", move |ctx: TaskContext| {
            let go = go.clone();
            let tx = tx.clone();
            async move {
                tx.send(ctx.clone()).unwrap();
                go.notified().await;
                Ok::<_, ()>(ctx.is_cancelled())
            }
        })
        .unwrap();
    let ctx = rx.recv().await.unwrap();
    let (_, mut events) = s.subscribe();
    let (gate, entered, open) = Gate::new();
    let _wait = park(events.recv(), gate.clone());
    let control = a.control();
    let bg = std::thread::spawn(move || control.cancel(Duration::MAX));
    entered.recv_timeout(SOON).unwrap();
    let next = |_: TaskContext| ready(Ok::<_, ()>(()));
    let reserved = match action {
        Shorten::Cancel => {
            assert_eq!(a.cancel(Duration::ZERO), CancelResult::AlreadyRequested);
            None
        }
        Shorten::Replace => Some(s.replace(a.key(), a.id(), Duration::ZERO, next).unwrap()),
        Shorten::ReplaceCurrent => Some(s.replace_current(a.key(), Duration::ZERO, next).unwrap()),
    };
    let signalled = ctx.is_cancelled();
    release.notify_one();
    let done = timeout(SOON, a).await;
    open.send(()).unwrap();
    assert_eq!(bg.join().unwrap(), CancelResult::Accepted);
    let done = done.unwrap();
    assert!(signalled);
    if let Some(reserved) = reserved {
        assert!(reserved.await.result.is_ok());
    }
    assert_eq!(done.stop_reason, Some(StopReason::Requested));
    assert!(matches!(done.result, Err(TaskError::Cancelled { .. })));
}

async fn stop_before_user_drop(reason: StopReason) {
    let s = Supervisor::new().unwrap();
    let go = Arc::new(Notify::new());
    let run = go.clone();
    let (tx, mut rx) = unbounded_channel();
    let (d, mut dr) = unbounded_channel();
    let a = s
        .submit("a", move |ctx: TaskContext| {
            let run = run.clone();
            tx.send(ctx.clone()).unwrap();
            let d = d.clone();
            async move {
                let _drop = DropGuard::new(ctx.clone(), move |c| d.send(c.is_cancelled()).unwrap());
                run.notified().await;
                Ok::<_, ()>(ctx.is_cancelled())
            }
        })
        .unwrap();
    let ctx = rx.recv().await.unwrap();
    let (_, mut events) = s.subscribe();
    let (_, mut other) = s.subscribe();
    let (gate, entered, open) = Gate::new();
    let _wait = park(events.recv(), gate.clone());
    let control = a.control();
    let stopper = if reason == StopReason::Shutdown {
        start_shutdown(&s, Duration::ZERO)
    } else {
        std::thread::spawn(move || {
            assert_eq!(control.cancel(Duration::ZERO), CancelResult::Accepted)
        })
    };
    entered.recv_timeout(SOON).unwrap();
    if let Some(view) = s.lookup(a.key()) {
        assert_eq!(view.owner.stop_reason, Some(reason));
    }
    go.notify_one();
    let done = timeout(SOON, a).await.unwrap();
    let dropped = dr.recv().await.unwrap();
    timeout(SOON, s.shutdown(Duration::ZERO)).await.unwrap();
    while !matches!(
        timeout(SOON, other.recv()).await.unwrap(),
        Err(RecvError::Closed)
    ) {}
    let at_closed = ctx.is_cancelled();
    open.send(()).unwrap();
    stopper.join().unwrap();
    assert_eq!(done.stop_reason, Some(reason));
    assert!(dropped && at_closed);
}

#[tokio::test]
async fn cancel_before_user_drop() {
    stop_before_user_drop(StopReason::Requested).await;
}

#[tokio::test]
async fn shutdown_before_user_drop() {
    stop_before_user_drop(StopReason::Shutdown).await;
}
