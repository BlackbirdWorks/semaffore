//! The keys of a document that no field knows.

/// How many paths of unknown keys one document keeps, and how long a path is (semaphore:
/// `flagruntime.MaxUnknownFieldPaths`, `MaxUnknownFieldPathBytes`).
pub(crate) const MAX_UNKNOWN_PATHS: usize = 10;
/// How many of them a check is told: the bound of its other lists.
pub(crate) const MAX_CHECKED_PATHS: usize = 2 * MAX_UNKNOWN_PATHS;
pub(crate) const MAX_UNKNOWN_PATH_BYTES: usize = 128;

/// The keys of a document that no field knows: how many, and the first paths of them. Never a value.
///
/// Returned by [`Flags::from_yaml_noting`](super::Flags::from_yaml_noting), which has an example.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnknownKeys {
    count: usize,
    paths: Vec<String>,
}

impl UnknownKeys {
    pub(crate) const fn new(count: usize, paths: Vec<String>) -> Self {
        Self { count, paths }
    }

    /// Count one more unknown key and keep its path while there is room.
    pub(crate) fn note(&mut self, path: impl FnOnce() -> String) {
        self.count = self.count.saturating_add(1);
        if self.paths.len() < MAX_CHECKED_PATHS {
            self.paths.push(path());
        }
    }

    /// The number of unknown keys, those without a kept path included.
    #[must_use]
    pub const fn count(&self) -> usize {
        self.count
    }

    /// The first ten paths as `flag.rule[0].key`, in the order of semaphore's reader (the keys of each mapping sorted,
    /// a list in order). A path is at most 128 bytes, and its control characters are spaces.
    #[must_use]
    pub fn paths(&self) -> &[String] {
        let logged = self.paths.len().min(MAX_UNKNOWN_PATHS);
        self.paths.get(..logged).unwrap_or_default()
    }

    /// The first twenty such paths, for a check.
    #[must_use]
    pub fn checked_paths(&self) -> &[String] {
        &self.paths
    }
}
