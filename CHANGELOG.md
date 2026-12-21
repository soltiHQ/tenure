# Changelog

## Unreleased

### Added

- Supervise Tokio tasks by key with typed completions and independent cancellation controls.
- Configure retry policies, per-attempt timeouts, backoff and jitter.
- Replace an owner atomically with one pending successor.
- Observe active submissions through revisioned snapshots and bounded event batches.
- Limit occupied keys and simultaneous attempts independently.
- Close admission and wait for pending and active submissions to complete.
- Test individual tasks using the optional `test-util` feature.

### Changed

- Moved the grace deadline check inside the lifecycle future to reduce the size of spawned tasks.
- Reuse the isolated waker across polls of the same wait when the wake destination matches.
- Documented cancellation across retries and the risk of awaiting nested submissions with limited concurrency.
- Removed the unused pre-release `StopReason::Removed` variant. No operation generated it.
- The registry assigns the attempt number used by the task, policy, events and completion.
- Clarified cancellation during cleanup and how to read events through shutdown.

### Fixed

- Isolated panicking result and cancellation waiters so they cannot strand a replacement or interrupt shutdown.
