# Architecture

A supervisor controls access to keys and admission to attempts. A submission has one typed completion and can run many attempts. Only the active owner runs an execution loop. A reservation is data held until the previous owner exits.

## Module map

| Module | Responsibility |
| --- | --- |
| `supervisor` | Public entry points, configuration checks, typed task options and the last-supervisor lease |
| `state` | Valid transitions of a single key and ownership of the optional reservation |
| `registry` | Keys, IDs, first stop deadline, phases, capacity and drain accounting |
| `observe` | Snapshots, revisions, bounded event batches and independent cursors |
| `supervisor::shared` | Serialized registry updates, notifications, shutdown and deadline polling |
| `supervisor::gate` | Admission permits, phase transitions, completion and handoff |
| `supervisor::prepared` | Typed inputs, type erasure for reservations and launch on the captured runtime |
| `wake` | Panic isolation for public waiters and result delivery |
| `owner`, `owner::lifecycle` | Attempt loop, policy decisions, cancellation during backoff and cleanup even before first poll |
| `attempt` | Inline future polling, cooperative timeout and panic containment |
| `submission`, `control` | A single result receiver, cloneable controls and a shared completion signal |

## One key, one owner

The registry mutex serializes key transitions. Commands use a key and an ID scoped to the originating supervisor. A reservation carries its ID and a boxed pending task. Only the reservation erases the task type. Its sender stays typed, and the receiver can bind the accepted ID after the transaction.

On exit, the lifecycle guard drops the task, policy and delay object before releasing the key. The registry installs the successor and a fresh cancellation token in the same transition. The outgoing owner publishes its completion before starting its successor. A command can arrive between transfer and launch. The successor owns the token from the transfer and rechecks admission before calling user code.

The supervisor constructs the grace deadline future and arms the cleanup guard before spawning. Inside the lifecycle future, the owner loop borrows the guarded state. A biased select polls expiry first. On expiry the live attempt drops before the guard releases the key.

A submission occupies a key during backoff. An attempt permit is held from admission through execution. The normal path releases it before policy evaluation. Unwinding or dropping the execution releases it on the cleanup path. A blocked owner races its permit against cancellation and rechecks the key under the mutex after acquiring a permit.

The registry increments the attempt number when it admits an attempt. The context and policy use this number. The terminal event and completion use the same count captured before the next owner takes the key.

## Lock boundary

- Perform only internal state changes under the registry mutex. Never poll, await, wake observers, cancel tokens, run user callbacks or destroy user-owned inputs there.
- A failed replacement returns the rejected work. Displacement, cancellation and shutdown transfer ownership of pending work to the caller for cleanup.
- Capture observation changes inside the transaction. Commit a revision once and release the mutex before notifying readers. A subscriber's waker can call back into the supervisor.
- Isolate each waiter on a shared notification so a panicking waker cannot interrupt the other wakeups. A handle has only one receiver. Its publisher isolates the send and disposal of an undeliverable result before accounting for completion and starting any successor.
- Each wait caches its own isolated waker. It reuses that wrapper only when `will_wake` confirms the same destination.
- The key registry is the source of truth for a stop. The cancellation token is a wakeup. The absolute deadline belongs to the first accepted stop, even when that wakeup arrives late.

## Observation

An update records the full new status for each affected live submission. A terminal change removes the corresponding key and ID. One revision groups all changes of one transition. Shutdown can touch every live key in one batch. The ring counts batches independently of their byte size. It grows on demand and is released when the last subscriber leaves. With no readers, revisions still advance.

Registration of a cursor and creation of its initial snapshot use the same lock. A reader creates its notification future before inspecting its cursor. A gap advances the cursor to the oldest available boundary. Resynchronization resets it to a new snapshot. The cursor carries a revision, never a reference to a mutable registry entry.

## Completion and shutdown

The public lease is shared only by supervisor clones. Owners and observers hold internal state independently. Controls use weak references. Avoid relying on last-clone shutdown if a task stores a supervisor.

Closing is irreversible. The registry detaches reservations and starts stopping active owners. Previously stopping owners retain their original reason and grace. The drain counter covers every accepted submission until publication, including a reservation removed by a concurrent command. Checking only whether the key map is empty would let shutdown return during cleanup of detached work.

Shutdown waits on a separate notification. The last publication after closing wakes both shutdown callers and event readers. This lets a reader that already consumed the terminal event observe stream closure.

Completion keeps the stop reason independent of the final result. A successful flush during shutdown can still return a value. Cancellation without a final result uses the recorded reason. Unexpected loss of execution without a stop becomes `Interrupted`. A panic during policy evaluation is distinct from an attempt panic.

The supervisor cannot preempt synchronous work. External effects, child processes and long-lived blocking calls require application-level cleanup. The crate has no persistence or process-wide registry.

## Verification

Use `cargo test --locked --all-features` and `cargo clippy --locked --all-targets --all-features -- -D warnings`. Public tests cover concurrent registration, permit accounting, replacement during shutdown, reentrant observation and lag recovery. The SDK fixture consumes only public types.
