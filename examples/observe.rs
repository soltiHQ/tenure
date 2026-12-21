//! A slow observer rebuilds its view from a snapshot after an overwrite.
use std::time::Duration;
use tenure::observe::{Change, RecvError};
use tenure::{Config, Supervisor, TaskContext};

async fn worker(ctx: TaskContext) -> Result<(), ()> {
    ctx.cancelled().await;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = Supervisor::with_config(Config {
        event_capacity: 2,
        ..Config::default()
    })?;
    let (initial, mut events) = supervisor.subscribe();
    println!("{} active at startup", initial.submissions.len());

    // Three commits already exceed this observer's two-revision buffer.
    let mut handles = Vec::new();
    for key in ["a", "b", "c"] {
        handles.push(supervisor.submit(key, worker)?);
    }
    if let Err(RecvError::Lagged(n)) = events.recv().await {
        let fresh = events.resync();
        println!(
            "Missed {n} revisions, now tracking {} jobs",
            fresh.submissions.len()
        );
    }

    supervisor.shutdown(Duration::from_secs(1)).await;
    loop {
        match events.recv().await {
            Ok(event) => {
                for change in event.changes.iter() {
                    if let Change::Finished { key, result, .. } = change {
                        println!("{} finished with {result:?}", key.as_str());
                    }
                }
            }
            Err(RecvError::Lagged(_)) => {
                let snapshot = events.resync();
                println!("Resynced at {:?}", snapshot.revision);
            }
            Err(RecvError::Closed) => break,
            Err(error) => return Err(error.into()),
        }
    }
    for handle in handles {
        println!("{} attempts", handle.await.attempts);
    }
    Ok(())
}
