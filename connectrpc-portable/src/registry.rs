use alloc::collections::BTreeMap;

/// Two registrations claim the same exact procedure path.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("Connect procedure {path} is already registered")]
pub struct RegistrationError {
    /// Case-sensitive path that appeared more than once.
    pub path: &'static str,
}

/// A registry of generated procedure routes and application-selected service keys.
pub struct Registry<K> {
    paths: BTreeMap<&'static str, K>,
}

impl<K> Registry<K> {
    /// Create an empty registry.
    pub const fn new() -> Self {
        Self {
            paths: BTreeMap::new(),
        }
    }

    /// Look up a complete, case-sensitive procedure path.
    pub fn get(&self, path: &str) -> Option<&K> {
        self.paths.get(path)
    }

    /// Register each route in one generated service table under the same key.
    ///
    /// # Errors
    ///
    /// Returns the first conflicting path. The original registry is preserved
    /// if the table contains a duplicate or overlaps an earlier registration.
    pub fn register(&mut self, key: K, paths: &[&'static str]) -> Result<(), RegistrationError>
    where
        K: Clone,
    {
        let mut additions = BTreeMap::new();
        for &path in paths {
            if self.paths.contains_key(path) || additions.insert(path, key.clone()).is_some() {
                return Err(RegistrationError { path });
            }
        }
        self.paths.append(&mut additions);
        Ok(())
    }
}

impl<K> Default for Registry<K> {
    fn default() -> Self {
        Self::new()
    }
}
