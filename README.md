[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

# Tenure

**Keyed async task supervision for Tokio.** Keep a typed result for each
submission, retry selected failures and replace a worker without letting two
versions own the same key.

- **Own a key.** At most one execution owns it; a replacement waits for cleanup.
- **Keep the result.** Await a typed result with its attempt count and stop
  reason.
- **Choose what to retry.** Configure failure filters, backoff and per-attempt
  timeouts; by default, a task runs once.
- **Observe lifecycle changes.** Subscribe from a snapshot and resync if the
  cursor falls behind.

## Get started

Use a Tokio runtime with its time driver enabled. Before the first crates.io
release, point the dependency at your local checkout:

```toml
[dependencies]
tenure = { path = "../tenure" }
tokio = { version = "1", features = ["rt", "macros", "time"] }
```

```rust
use std::time::Duration;
use tenure::{Supervisor, TaskContext};

async fn lookup(ctx: TaskContext) -> std::io::Result<String> {
    Ok(format!("{} is ready", ctx.key().as_str()))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = Supervisor::new()?;
    let job = supervisor.submit("index", lookup)?;
    let done = job.await;
    assert_eq!(done.attempts, 1);
    assert_eq!(done.result?, "index is ready");
    supervisor.shutdown(Duration::from_secs(1)).await;
    Ok(())
}
```

The first `?` on submission handles admission errors, such as an occupied key.
The second, on `done.result`, handles execution errors. A cooperative task can
return a successful value and a stop reason together.

For tasks returning `anyhow::Error` or `Box<dyn Error + Send + Sync>`, use
`done.into_dyn_result()?`. This preserves the `source()` chain through
`TaskError` and `AttemptError` to the original error. Read any metadata you need
before the call consumes `done`. The retry filter still receives `&E`.

## Pick a scenario

| Run in this checkout | What to look for |
| -- | -- |
| `cargo run --example retry` | [Retry a transient failure](examples/retry.rs) with an error filter, a delay and a per-attempt timeout. |
| `cargo run --example replace` | [Replace a live worker](examples/replace.rs) and keep its last successful result. |
| `cargo run --example observe` | [Recover from an event gap](examples/observe.rs) using a snapshot. |

### Retries are opt-in

```rust
use std::{io, time::Duration};
use tenure::{Supervisor, TaskContext};
use tenure::policy::{Backoff, Restart};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let s = Supervisor::new()?;
    let job = s.task(|ctx: TaskContext| async move {
        if ctx.attempt() == 1 {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        Ok(42)
    })
    .policy(Restart::on_failure().max_retries(2)
        .retry_if(|e: &io::Error| e.kind() == io::ErrorKind::Interrupted))
    .backoff(Backoff::constant(Duration::from_millis(10)))
    .timeout(Duration::from_secs(1))
    .submit("lookup")?;

    let done = job.await;
    assert_eq!(done.attempts, 2);
    assert_eq!(done.result?, 42);
    s.shutdown(Duration::ZERO).await;
    Ok(())
}
```

The retry filter sees application errors. Timeouts and panics follow the
selected restart policy. The default retry delay doubles from 200 ms to a 30 s
cap with equal jitter. A custom policy can also finish or request a specific
delay.

### Ownership and replacement

Keys are scoped to their supervisor. Submission IDs are unique within the
process. A normal submission to a busy key returns `SubmitError::KeyBusy`, even
during backoff. Use the key and ID from the same supervisor for targeted
commands.

Use `supervisor.submit_or_replace(key, grace, task)` to start a task if the key
is free or replace the current target in one atomic operation. The builder form
is `supervisor.task(task).submit_or_replace(key, grace)`. A replacement can use
an existing key even when the supervisor has reached its key limit.

1. Replacing A with B requests a stop of A and reserves B.
1. While B is pending, target B to replace it with C. B receives `Superseded`
   with zero attempts. Targeting A instead returns `StaleTarget`.
1. When A finishes cleanup, the registry transfers the key directly to C. A
   fresh submit cannot interleave. Cancelling C while it is pending leaves A's
   stop in force.

A handle has a single result receiver. Dropping it detaches the receiver. A
cloned control can still cancel the submission or wait for completion.
`CancelResult::Finished` means the key and ID no longer match an owner or
reservation. Cleanup may still be running. Await `Control::wait()` or the handle
to observe completion.

### What the context observes

Each `TaskContext` keeps its original attempt number. All attempts of one
submission share a stop signal. If attempt 1 times out and attempt 2 starts, a
saved context from attempt 1 still reports `attempt() == 1`. Cancelling the
submission during attempt 2 signals both contexts.

Success, failure and timeout do not trigger cancellation. If the submission
finishes without a stop request, a cloned context can wait forever in
`cancelled()`. Give independently spawned work its own cleanup path. A new
submission under the same key gets a fresh signal.

### Limits and shutdown

| Setting | Default | Behavior |
| -- | -- | -- |
| `Config::max_keys` | `None` | At capacity, a new key is rejected. A replacement shares an occupied key. |
| `Config::max_concurrent_attempts` | `None` | Owners wait for a permit. Backoff and reservations hold no permit. |
| `Config::event_capacity` | 1024 | Bounds the ring by revisions. A revision can contain multiple changes. |

Set both limits to bound admitted keys and active execution separately. A
timeout covers an attempt after admission. Cancellation also works while waiting
for a permit.

**Nested submissions can deadlock.** With one attempt permit, a parent that
calls `submit` on the same supervisor under another key and awaits the child
keeps the only permit. The child cannot start, so its attempt timeout cannot
expire. The same cycle can occur when every permit is held by a waiting parent.
One way to avoid it is to return the child's handle and await it outside the
parent attempt.

Await `shutdown(grace)` from outside supervised tasks. The first poll closes
admission, cancels waiting replacements and signals owners. The first stop
reason for each owner wins; later explicit requests can shorten, but never
extend, the deadline. Repeated shutdown calls wait for the same drain. Dropping
the last supervisor initiates a zero-grace stop for owners still running. Keep a
supervisor alive while using handles. Prefer explicit shutdown, especially if
tasks capture supervisor clones.

### Observe safely

`subscribe()` returns a snapshot and a cursor starting just after its revision.
Apply each event as a complete batch. A key can have both an owner and a
reservation. Track entries by key and ID. When a cursor lags, `resync()` gives
it a new snapshot boundary.

`Snapshot::closed` signals that admission has closed. Keep reading until
`RecvError::Closed` to see the remaining changes as shutdown drains.

A snapshot restores the current view. A submission that started and finished
during a gap may already be gone. Use the handle for its typed result. Observers
never acknowledge events or block execution waiting for delivery.

## Operational boundaries

- Keys, IDs and events live in one supervisor in one process. Persistence,
  distributed coordination, scheduling and application events belong to the
  caller.
- At grace expiry the runtime can drop the execution future when control returns
  to it. Synchronous work can delay timeouts, cleanup and shutdown indefinitely.
  Dropping a future cannot stop an external process or undo side effects.
- The application owns any spawned children and blocking work. Ensure that
  retries and replacements are safe for external resources.
- Unwinding panics in task creation, polling and policy evaluation are
  classified separately. The normal panic hook can still run. With
  `panic = "abort"` a panic ends the process.
