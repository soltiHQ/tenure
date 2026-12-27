//! Run `cargo test --release --test perf -- --ignored --nocapture --test-threads=1`.
//! Allocation counts and cumulative allocated bytes include all runtime threads.
use std::alloc::{GlobalAlloc, Layout, System};
use std::future::{pending, ready};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tenure::{Key, Supervisor, TaskContext};

const N: usize = 50_000;
const BATCH: usize = 8_192;

struct Count;
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: Count = Count;

// SAFETY: forwarding unchanged layout and pointer to System.
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
    }
}

async fn measure(name: &str, n: usize, work: impl Future<Output = ()>) {
    let before = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    let start = Instant::now();
    work.await;
    let elapsed = start.elapsed();
    let n = n as f64;
    eprintln!(
        "{name}: {:.0} ops/s, {:.2} allocs/op, {:.0} B/op",
        n / elapsed.as_secs_f64(),
        (ALLOCS.load(Relaxed) - before.0) as f64 / n,
        (BYTES.load(Relaxed) - before.1) as f64 / n,
    );
}

fn immediate(_: TaskContext) -> std::future::Ready<Result<(), ()>> {
    ready(Ok(()))
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual release measurement"]
async fn submit_only() {
    let supervisor = Supervisor::new().unwrap();
    let keys: Vec<_> = (0..BATCH).map(|i| Key::from(i.to_string())).collect();
    let mut jobs = Vec::with_capacity(BATCH);
    // Without a yield on this runtime, no owner can execute during submission.
    measure("submit only", BATCH, async {
        for key in &keys {
            jobs.push(supervisor.submit(key.clone(), immediate).unwrap());
        }
    })
    .await;
    for job in jobs {
        job.await.result.unwrap();
    }
    supervisor.shutdown(Duration::ZERO).await;
}

async fn round_trips(supervisor: &Supervisor, key: &Key, count: usize) {
    for _ in 0..count {
        let handle = supervisor.submit(key.clone(), immediate).unwrap();
        handle.await.result.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release measurement"]
async fn supervisor_round_trip() {
    for (name, readers) in [
        ("sequential", 0),
        ("subscriber", 1),
        ("four subscribers", 4),
    ] {
        let supervisor = Supervisor::new().unwrap();
        let mut observers = Vec::new();
        for _ in 0..readers {
            let (_, mut stream) = supervisor.subscribe();
            observers.push(tokio::spawn(async move {
                let mut resyncs = 0;
                loop {
                    match stream.recv().await {
                        Ok(_) => {}
                        Err(tenure::observe::RecvError::Lagged(_)) => {
                            stream.resync();
                            resyncs += 1;
                        }
                        Err(tenure::observe::RecvError::Closed) => return resyncs,
                        Err(error) => panic!("{error}"),
                    }
                }
            }));
        }
        let key = Key::from("sequential");
        measure(name, N, round_trips(&supervisor, &key, N)).await;
        supervisor.shutdown(Duration::ZERO).await;
        let mut resyncs = 0;
        for observer in observers {
            resyncs += observer.await.unwrap();
        }
        if resyncs > 0 {
            eprintln!("{name}: {resyncs} observer resyncs");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release measurement"]
async fn concurrent_round_trip() {
    let supervisor = Supervisor::new().unwrap();
    measure("four producers", N, async {
        let mut producers = Vec::new();
        for i in 0..4 {
            let supervisor = supervisor.clone();
            let key = Key::from(format!("producer-{i}"));
            producers.push(tokio::spawn(async move {
                round_trips(&supervisor, &key, N / 4).await;
            }));
        }
        for producer in producers {
            producer.await.unwrap();
        }
    })
    .await;
    supervisor.shutdown(Duration::ZERO).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release measurement"]
async fn mass_stop() {
    for individual in [false, true] {
        let supervisor = Supervisor::new().unwrap();
        let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
        let jobs: Vec<_> = (0..BATCH)
            .map(|i| {
                let started = started.clone();
                supervisor
                    .submit(format!("stopping-{i}"), move |_: TaskContext| {
                        started.send(()).unwrap();
                        pending::<Result<(), ()>>()
                    })
                    .unwrap()
            })
            .collect();
        for _ in &jobs {
            starts.recv().await.unwrap();
        }
        measure(
            if individual {
                "cancel storm"
            } else {
                "mass shutdown"
            },
            jobs.len(),
            async {
                if individual {
                    for job in &jobs {
                        let _ = job.cancel(Duration::ZERO);
                    }
                    for job in jobs {
                        let _ = job.await;
                    }
                } else {
                    supervisor.shutdown(Duration::ZERO).await;
                }
            },
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release measurement"]
async fn shorten_infinite_grace() {
    let supervisor = Supervisor::new().unwrap();
    let (state, mut progress) = tokio::sync::mpsc::unbounded_channel();
    let jobs: Vec<_> = (0..BATCH)
        .map(|i| {
            let state = state.clone();
            supervisor
                .submit(format!("escalating-{i}"), move |ctx: TaskContext| {
                    let state = state.clone();
                    async move {
                        state.send(()).unwrap();
                        ctx.cancelled().await;
                        state.send(()).unwrap();
                        pending::<Result<(), ()>>().await
                    }
                })
                .unwrap()
        })
        .collect();
    for _ in &jobs {
        progress.recv().await.unwrap();
    }
    for job in &jobs {
        let _ = job.cancel(Duration::MAX);
    }
    // The expiry branch is polled first; an observed stop confirms the
    // waiter was installed before we shorten its deadline.
    for _ in &jobs {
        progress.recv().await.unwrap();
    }
    measure("shorten infinite grace", jobs.len(), async {
        for job in &jobs {
            let _ = job.cancel(Duration::ZERO);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            for job in jobs {
                assert_eq!(job.await.stop_reason, Some(tenure::StopReason::Requested));
            }
        })
        .await
        .unwrap();
    })
    .await;
}
