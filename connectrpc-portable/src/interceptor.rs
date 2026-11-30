use alloc::boxed::Box;
use core::error::Error;

use crate::Status;

/// A local middleware failure paired with the status sent to the peer.
#[derive(Debug, thiserror::Error)]
#[error("{status}")]
pub struct MiddlewareError {
    status: Status,
    cause: Box<dyn Error + Send + Sync>,
}

impl MiddlewareError {
    /// Pair a public status with its typed local cause.
    pub fn new(status: Status, cause: impl Error + Send + Sync + 'static) -> Self {
        Self {
            status,
            cause: Box::new(cause),
        }
    }

    /// The public status sent to the peer.
    pub const fn status(&self) -> &Status {
        &self.status
    }

    /// The original error retained for local diagnostics.
    pub fn cause(&self) -> &(dyn Error + Send + Sync + 'static) {
        self.cause.as_ref()
    }
}
