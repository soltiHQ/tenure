//! In-memory supervision of keyed asynchronous tasks on Tokio.
//!
//! A [`Supervisor`] accepts tasks that return `Result<T, E>`. A submission
//! owns one [`Key`] across its attempts, including any delay between retries.
//! It gets a fresh, process-unique [`SubmissionId`].
//!
//! # Getting started
//!
//! ```
//! use std::time::Duration;
//! use tenure::{Supervisor, TaskContext};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let s = Supervisor::new()?;
//! let job = s.submit("answer", |_: TaskContext| async {
//!     Ok::<_, std::io::Error>(42)
//! })?;
//! let done = job.await;
//! assert_eq!(done.result?, 42);
//! s.shutdown(Duration::ZERO).await;
//! # Ok(())
//! # }
//! ```
//!
//! # Ownership and execution
//!
//! * [`Supervisor::submit`] runs once by default. Use [`Supervisor::task`]
//!   with a [`policy::Policy`] to change the retry behavior.
//! * [`Supervisor::replace`] reserves a successor while the previous owner stops.
//!   Only the latest reservation can acquire the key. A replaced reservation
//!   completes with [`TaskError::Superseded`] and zero attempts.
//! * Await the [`Handle`] once for a typed [`Completion`]. Clone its [`Control`]
//!   to request cancellation or share a completion signal.
//! * [`Supervisor::subscribe`] provides a consistent [`observe::Snapshot`] and
//!   an ordered, bounded stream of [`observe::Event`] batches.
//!
//! # Stopping
//!
//! A task can wait for [`TaskContext::cancelled`] and finish its own cleanup.
//! When grace expires the owner stops polling the attempt and drops the future.
//! A synchronous or blocking poll can delay this indefinitely. Spawned children
//! and external resources remain the application's responsibility.
//!
//! See [`Supervisor::shutdown`] for drain semantics. State is local to a
//! supervisor and disappears with the process. The `test-util` feature
//! enables standalone task contexts for tests.

#![forbid(unsafe_code)]
#![deny(clippy::print_stdout, clippy::print_stderr, clippy::dbg_macro)]
#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod attempt;
mod wake;
pub use wake::{IsolatedWait, wait as wait_isolated};

mod context;
pub use context::TaskContext;

mod key;
pub use key::Key;

mod error;
pub use error::{AttemptError, DynSource, StopReason, TaskError};

mod owner;

mod control;
pub use control::{CancelResult, Control};

mod submission;
pub use submission::{Completion, Handle, SubmissionId};

mod registry;
mod state;

pub mod observe;

mod supervisor;
pub use supervisor::{ConcurrencyLimit, Config, ConfigError, SubmitError, Supervisor, TaskBuilder};

pub mod policy;

mod task;
pub use task::Task;

#[cfg(any(test, feature = "test-util"))]
pub mod test_util;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
