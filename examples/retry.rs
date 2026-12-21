//! Retry transient errors at most twice. A submitted job still owns one key.
use std::{io, time::Duration};

use tenure::policy::{Backoff, Restart};
use tenure::{Supervisor, TaskContext};

async fn fetch(ctx: TaskContext) -> io::Result<String> {
    if ctx.attempt() == 1 {
        return Err(io::ErrorKind::ConnectionReset.into());
    }
    Ok(String::from("Ada"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = Supervisor::new()?;
    let policy = Restart::on_failure()
        .max_retries(2)
        .retry_if(|err: &io::Error| err.kind() == io::ErrorKind::ConnectionReset);

    let done = supervisor
        .task(fetch)
        .policy(policy)
        .backoff(Backoff::constant(Duration::from_millis(10)))
        .timeout(Duration::from_secs(1))
        .submit("fetch")?
        .await;

    println!("{} after {} attempts", done.result?, done.attempts);
    supervisor.shutdown(Duration::ZERO).await;
    Ok(())
}
