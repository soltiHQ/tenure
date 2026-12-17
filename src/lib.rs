//! Task supervision for Tokio applications.

#![forbid(unsafe_code)]
#![deny(clippy::print_stdout, clippy::print_stderr, clippy::dbg_macro)]
#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod key;
pub use key::Key;

mod context;
pub use context::TaskContext;

mod task;
pub use task::Task;

mod error;
pub use error::{AttemptError, StopReason, TaskError};

mod attempt;

pub mod policy;

#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
