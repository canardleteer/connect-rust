use alloc::{
    alloc::{Allocator, Global},
    collections::TryReserveError,
    vec::Vec,
};

/// Reusable, bounded byte storage backed by a caller-selected allocator.
///
/// Existing capacity is retained until this value is dropped. Buffa and
/// protocol JSON continue to use the firmware's global allocator.
pub struct Scratch<A: Allocator = Global> {
    bytes: Vec<u8, A>,
    limit: usize,
}

/// A failure to acquire Connect scratch bytes.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ScratchError {
    /// The requested length exceeds this scratch buffer's limit.
    #[error("scratch needs {requested} bytes, above the {limit}-byte limit")]
    Limit {
        /// Requested byte length.
        requested: usize,
        /// Configured maximum byte length.
        limit: usize,
    },
    /// The selected allocator could not supply the requested capacity.
    #[error("could not reserve {requested} scratch bytes: {source}")]
    Allocation {
        /// Requested byte length.
        requested: usize,
        /// Allocation failure reported by the vector.
        source: TryReserveError,
    },
}

impl Scratch {
    /// Construct empty scratch storage using the global allocator.
    pub fn new(limit: usize) -> Self {
        Self::new_in(limit, Global)
    }
}

impl<A: Allocator> Scratch<A> {
    /// Construct empty scratch storage with the given allocator.
    pub fn new_in(limit: usize, allocator: A) -> Self {
        Self {
            bytes: Vec::new_in(allocator),
            limit,
        }
    }

    /// The current retained allocation capacity, in bytes.
    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Borrow `len` initialized bytes for receive or encode operations.
    ///
    /// Growth initializes the additional bytes to zero. Reused bytes retain
    /// their contents. Use the I/O or codec's returned length as the payload.
    ///
    /// # Errors
    ///
    /// Returns an error if the configured limit or allocator capacity is
    /// exceeded. Previously acquired scratch storage stays usable.
    pub fn buffer(&mut self, len: usize) -> Result<&mut [u8], ScratchError> {
        if len > self.limit {
            return Err(ScratchError::Limit {
                requested: len,
                limit: self.limit,
            });
        }
        if len > self.bytes.len() {
            self.bytes
                .try_reserve_exact(len - self.bytes.len())
                .map_err(|source| ScratchError::Allocation {
                    requested: len,
                    source,
                })?;
            self.bytes.resize(len, 0);
        }
        Ok(&mut self.bytes[..len])
    }
}

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use alloc::alloc::{AllocError, Layout};
    use core::{cell::Cell, ptr::NonNull};

    use buffa::SizeCache;
    use buffa_types::google::protobuf::StringValue;

    use super::*;

    struct Meter<'a> {
        calls: &'a Cell<usize>,
        max: usize,
    }

    // SAFETY: all successful allocations and their deallocations are
    // forwarded unchanged to the global allocator.
    unsafe impl Allocator for Meter<'_> {
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            self.calls.set(self.calls.get() + 1);
            if layout.size() > self.max {
                Err(AllocError)
            } else {
                Global.allocate(layout)
            }
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            // SAFETY: the pointer and layout came from Global above.
            unsafe { Global.deallocate(ptr, layout) }
        }
    }

    #[test]
    fn scratch_reuses_warm_storage_and_propagates_failed_growth() {
        let calls = Cell::new(0);
        let mut scratch = Scratch::new_in(
            8,
            Meter {
                calls: &calls,
                max: 7,
            },
        );
        assert_eq!(scratch.capacity(), 0);
        assert!(scratch.buffer(0).unwrap().is_empty());
        assert_eq!(calls.get(), 0);

        let mut cache = SizeCache::new();
        let message = StringValue {
            value: "hello".into(),
            ..Default::default()
        };
        for _ in 0..2 {
            let output = scratch.buffer(7).unwrap();
            let len = crate::binary::encode(&message, output, 8, &mut cache).unwrap();
            assert_eq!(&output[..len], b"\x0a\x05hello");
        }
        assert_eq!(calls.get(), 1);
        assert!(matches!(
            scratch.buffer(9),
            Err(ScratchError::Limit {
                requested: 9,
                limit: 8
            })
        ));
        assert_eq!(calls.get(), 1);
        assert!(matches!(
            scratch.buffer(8),
            Err(ScratchError::Allocation { requested: 8, .. })
        ));
        assert_eq!(calls.get(), 2);
        assert_eq!(scratch.buffer(7).unwrap(), b"\x0a\x05hello");
        assert_eq!(calls.get(), 2);
    }
}
