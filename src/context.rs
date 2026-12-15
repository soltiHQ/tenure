use tokio_util::sync::CancellationToken;

use crate::Key;

/// Identifies one attempt and lets the task observe cancellation.
///
/// Clones keep the same attempt number and share the cancellation signal.
///
/// # Examples
///
/// ```
/// use tenure::TaskContext;
///
/// async fn worker(ctx: TaskContext) -> Result<(), std::io::Error> {
///     ctx.cancelled().await;
///     flush(ctx.key().as_str()).await
/// }
/// # async fn flush(_: &str) -> std::io::Result<()> { Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct TaskContext {
    pub(crate) key: Key,
    pub(crate) attempt: u32,
    pub(crate) token: CancellationToken,
}

impl TaskContext {
    /// Returns the key shared by all attempts of this submission.
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Returns the attempt number.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Returns whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Waits for cancellation, returning immediately if already requested.
    pub async fn cancelled(&self) {
        self.token.cancelled().await;
    }
}
