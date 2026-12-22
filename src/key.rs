use std::{borrow::Borrow, sync::Arc};

/// An application-defined name for work managed by a supervisor.
///
/// A supervisor assigns at most one owner to each key. Keys compare by exact
/// string contents. Clones share the same storage.
///
/// # Examples
///
/// ```
/// use std::collections::HashSet;
/// use tenure::Key;
///
/// let mut active = HashSet::new();
/// let tenant = String::from("tenant-42");
///
/// assert!(active.insert(Key::from(tenant)));
/// assert!(!active.insert(Key::from("tenant-42")));
/// assert!(active.contains("tenant-42"));
/// assert!(!active.contains("Tenant-42"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key(Arc<str>);

impl Key {
    /// Returns the original string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for Key {
    fn from(value: &str) -> Self {
        Self(value.into())
    }
}

impl From<String> for Key {
    fn from(value: String) -> Self {
        Self(value.into())
    }
}

impl Borrow<str> for Key {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
