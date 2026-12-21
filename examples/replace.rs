//! Replace a live worker while retaining the result of its final flush.
use std::sync::Arc;
use std::time::Duration;

use tenure::{StopReason, Supervisor, TaskContext};
use tokio::sync::Notify;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = Supervisor::new()?;
    let ready = Arc::new(Notify::new());
    let signal = ready.clone();
    let old = supervisor.submit("index", move |ctx: TaskContext| {
        let signal = signal.clone();
        async move {
            signal.notify_one();
            ctx.cancelled().await;
            Ok::<_, std::io::Error>(42_u64)
        }
    })?;
    ready.notified().await;

    let new = supervisor.replace(
        old.key(),
        old.id(),
        Duration::from_secs(1),
        |_: TaskContext| async { Ok::<_, std::io::Error>("new index ready") },
    )?;
    let flushed = old.await;
    assert_eq!(flushed.stop_reason, Some(StopReason::Replaced));
    println!("Flushed {} records", flushed.result?);
    println!("{}", new.await.result?);
    supervisor.shutdown(Duration::ZERO).await;
    Ok(())
}
