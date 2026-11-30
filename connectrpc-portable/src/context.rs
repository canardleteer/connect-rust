use core::{any::Any, fmt};

/// Application data and an optional absolute deadline borrowed for one call.
///
/// Attach this context after preparing the request. The adapter owns the
/// values and enforces any deadlines. A deadline keeps its concrete type and
/// stays in the adapter's clock domain.
#[derive(Clone, Copy)]
pub struct RequestContext<'a> {
    extensions: &'a [&'a (dyn Any + Sync)],
    deadline: Option<&'a (dyn Any + Sync)>,
}

impl fmt::Debug for RequestContext<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RequestContext")
            .field("extensions", &self.extensions.len())
            .field("has_deadline", &self.deadline.is_some())
            .finish()
    }
}

impl<'a> RequestContext<'a> {
    /// Borrow a set of typed extensions for this call.
    pub const fn new(extensions: &'a [&'a (dyn Any + Sync)]) -> Self {
        Self {
            extensions,
            deadline: None,
        }
    }

    /// Attach an absolute deadline using the caller's clock instant type.
    pub fn with_deadline<D: Any + Sync>(mut self, absolute: &'a D) -> Self {
        self.deadline = Some(absolute);
        self
    }

    /// Find the last supplied extension of the requested type.
    pub fn extension<T: Any>(&self) -> Option<&'a T> {
        self.extensions
            .iter()
            .rev()
            .copied()
            .find_map(|value| (value as &dyn Any).downcast_ref())
    }

    /// Read the absolute deadline in its original clock domain.
    pub fn deadline<D: Any>(&self) -> Option<&'a D> {
        (self.deadline? as &dyn Any).downcast_ref()
    }
}
