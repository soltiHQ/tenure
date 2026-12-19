//! Task supervision for Tokio applications.

#![forbid(unsafe_code)]
#![deny(clippy::print_stdout, clippy::print_stderr, clippy::dbg_macro)]
#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod attempt;

mod context;
pub use context::TaskContext;

mod key;
pub use key::Key;

mod error;
pub use error::{AttemptError, StopReason, TaskError};

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Supervisor is not wired up yet")
)]
mod owner;

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Supervisor is not wired up yet")
)]
mod stop;

mod control;
pub use control::{CancelResult, Control};

mod submission;
pub use submission::{Completion, Handle, SubmissionId};

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Supervisor is not wired up yet")
)]
mod state;

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Supervisor is not wired up yet")
)]
mod registry;

pub mod policy;

mod task;
pub use task::Task;

#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
