//! A consumer restricted to the crate's public surface.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use tenure::observe::{Change, Snapshot, Status};
use tenure::policy::{Backoff, Restart};
use tenure::{Key, SubmissionId, Supervisor, TaskContext};
use tokio::sync::mpsc;

struct Context {
    task: TaskContext,
    progress: mpsc::Sender<u32>,
}

fn instrument<F, Fut>(
    mut run: F,
    progress: mpsc::Sender<u32>,
    count: Arc<AtomicUsize>,
) -> impl FnMut(TaskContext) -> Fut
where
    F: FnMut(Context) -> Fut,
    Fut: Future,
{
    move |task| {
        count.fetch_add(1, Ordering::Relaxed);
        run(Context {
            task,
            progress: progress.clone(),
        })
    }
}

#[tokio::test]
async fn application_middleware_progress_and_a_typed_chain() {
    #[derive(Debug)]
    struct Retry;
    struct User(String);
    let supervisor = Supervisor::new().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let (progress, mut received) = mpsc::channel(2);
    let mut calls = 0;
    let lookup = instrument(
        move |ctx| {
            calls += 1;
            let n = calls;
            async move {
                ctx.progress.send(ctx.task.attempt()).await.unwrap();
                if n == 1 {
                    Err(Retry)
                } else {
                    Ok(User("Ada".into()))
                }
            }
        },
        progress,
        count.clone(),
    );

    let user = supervisor
        .task(lookup)
        .policy(Restart::on_failure().max_retries(1))
        .backoff(Backoff::constant(Duration::ZERO))
        .submit("lookup")
        .unwrap()
        .await
        .result
        .unwrap();
    assert_eq!(received.recv().await, Some(1));
    assert_eq!(received.recv().await, Some(2));
    assert_eq!(count.load(Ordering::Relaxed), 2);

    let report = supervisor
        .submit("report", move |_: TaskContext| {
            std::future::ready(Ok::<_, ()>(format!("Hello, {}", user.0)))
        })
        .unwrap();
    assert_eq!(report.await.result.unwrap(), "Hello, Ada");
    supervisor.shutdown(Duration::ZERO).await;
}

type View = HashMap<(Key, SubmissionId), Status>;

fn project(snapshot: Snapshot) -> View {
    snapshot
        .submissions
        .into_iter()
        .map(|state| ((state.key.clone(), state.id), state))
        .collect()
}

#[tokio::test]
async fn a_mirror_tracks_atomic_batches_without_downcasting_results() {
    let supervisor = Supervisor::new().unwrap();
    let a = supervisor
        .submit("worker", |_: TaskContext| {
            std::future::pending::<Result<(), ()>>()
        })
        .unwrap();
    let (base, mut stream) = supervisor.subscribe();
    let mut view = project(base);
    let b = supervisor
        .replace(a.key(), a.id(), Duration::ZERO, |_: TaskContext| {
            std::future::pending::<Result<String, u32>>()
        })
        .unwrap();
    let event = stream.recv().await.unwrap();
    for change in event.changes.iter() {
        match change {
            Change::Updated(status) => {
                view.insert((status.key.clone(), status.id), status.clone());
            }
            Change::Finished { key, id, .. } => {
                view.remove(&(key.clone(), *id));
            }
            _ => {}
        }
    }
    assert_eq!(view.len(), 2);
    let snapshot = supervisor.snapshot();
    assert_eq!(snapshot.revision, event.revision);
    assert_eq!(view, project(snapshot));
    supervisor.shutdown(Duration::ZERO).await;
    assert!(b.is_finished());
    assert!(project(stream.resync()).is_empty());
}

#[tokio::test]
async fn an_external_clock_can_submit_the_same_key_again() {
    let supervisor = Supervisor::new().unwrap();
    let mut clock = tokio::time::interval(Duration::from_millis(1));
    let mut ids = Vec::new();
    for _ in 0..3 {
        clock.tick().await;
        let handle = supervisor
            .submit("tick", |ctx: TaskContext| {
                std::future::ready(Ok::<_, ()>(ctx.attempt()))
            })
            .unwrap();
        ids.push(handle.id());
        assert_eq!(handle.await.result.unwrap(), 1);
    }
    assert!(ids.windows(2).all(|pair| pair[0] != pair[1]));
    supervisor.shutdown(Duration::ZERO).await;
}

#[tokio::test]
async fn a_process_adapter_owns_the_child_and_captures_stdout() {
    // The harness lists its tests and exits without recursively running them.
    async fn list(_: TaskContext) -> std::io::Result<std::process::Output> {
        tokio::task::spawn_blocking(|| {
            std::process::Command::new(std::env::current_exe()?)
                .arg("--list")
                .output()
        })
        .await
        .map_err(std::io::Error::other)?
    }
    let s = Supervisor::new().unwrap();
    let output = s.submit("list", list).unwrap().await.result.unwrap();
    assert!(output.status.success());
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("application_middleware_progress")
    );
    s.shutdown(Duration::ZERO).await;
}
