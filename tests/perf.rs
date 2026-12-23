//! Run with: cargo test --release --test perf -- --ignored --nocapture --test-threads=1
use std::alloc::{GlobalAlloc, Layout, System};
use std::future::{pending, ready};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tenure::{Key, Supervisor, TaskContext};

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local performance measurement, not an acceptance threshold"]
async fn supervisor_round_trip() {
    const N: usize = 50_000;
    for observed in [false, true] {
        let supervisor = Supervisor::new().unwrap();
        let observer = observed.then(|| {
            let (_, mut stream) = supervisor.subscribe();
            tokio::spawn(async move {
                loop {
                    match stream.recv().await {
                        Ok(_) => {}
                        Err(tenure::observe::RecvError::Lagged(_)) => {
                            stream.resync();
                        }
                        Err(_) => break,
                    }
                }
            })
        });
        let key = Key::from("sequential");
        measure(
            if observed { "subscriber" } else { "sequential" },
            N,
            async {
                for _ in 0..N {
                    let handle = supervisor
                        .submit(key.clone(), |_: TaskContext| ready(Ok::<_, ()>(())))
                        .unwrap();
                    assert!(handle.await.result.is_ok());
                }
            },
        )
        .await;
        supervisor.shutdown(Duration::ZERO).await;
        if let Some(observer) = observer {
            observer.await.unwrap();
        }
    }

    let supervisor = Supervisor::new().unwrap();
    measure("four producers", N, async {
        let mut producers = Vec::new();
        for i in 0..4 {
            let supervisor = supervisor.clone();
            let key = Key::from(format!("producer-{i}"));
            producers.push(tokio::spawn(async move {
                for _ in 0..N / 4 {
                    let handle = supervisor
                        .submit(key.clone(), |_: TaskContext| ready(Ok::<_, ()>(())))
                        .unwrap();
                    assert!(handle.await.result.is_ok());
                }
            }));
        }
        for producer in producers {
            producer.await.unwrap();
        }
    })
    .await;

    for individual in [false, true] {
        let supervisor = Supervisor::new().unwrap();
        let jobs: Vec<_> = (0..8_192)
            .map(|i| {
                supervisor
                    .submit(format!("stopping-{i}"), |_: TaskContext| {
                        pending::<Result<(), ()>>()
                    })
                    .unwrap()
            })
            .collect();
        tokio::task::yield_now().await;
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
#[ignore = "deadline escalation was unsupported before this change"]
async fn shorten_infinite_grace() {
    let supervisor = Supervisor::new().unwrap();
    let (state, mut progress) = tokio::sync::mpsc::unbounded_channel();
    let jobs: Vec<_> = (0..8192)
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
