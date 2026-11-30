use alloc::string::String;

use base64::{DecodeSliceError, Engine as _};
use buffa::{DecodeOptions, Message, MessageName, SizeCache};

use crate::{ErrorDetail, binary, metadata::BINARY};

/// Failure to encode or decode a portable Connect error detail.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DetailError {
    /// The detail carries a different protobuf message name.
    #[error("error detail is not a {expected}")]
    WrongType {
        /// Fully qualified name of the requested message.
        expected: &'static str,
    },
    /// The detail's value is invalid standard base64.
    #[error("invalid error detail base64: {0}")]
    Base64(base64::DecodeError),
    /// Decoded detail bytes exceed the supplied scratch space.
    #[error("decoded error detail exceeds {capacity} bytes of storage")]
    OutputTooSmall {
        /// Supplied decoded byte capacity.
        capacity: usize,
    },
    /// Buffa rejected the detail message or its decoding budgets.
    #[error(transparent)]
    Decode(#[from] buffa::DecodeError),
}

impl ErrorDetail {
    /// Encode a named protobuf message into bounded scratch and standard base64.
    ///
    /// `max_bytes` limits the binary protobuf before base64 expansion. Set
    /// [`crate::Limits::max_error_bytes`] to bound the complete JSON status.
    ///
    /// # Errors
    ///
    /// Returns an encoding error if the message exceeds its wire or storage budget.
    pub fn from_message<M: Message + MessageName>(
        message: &M,
        scratch: &mut [u8],
        max_bytes: usize,
        cache: &mut SizeCache,
    ) -> Result<Self, binary::EncodeError> {
        let length = binary::encode(message, scratch, max_bytes, cache)?;
        Ok(Self {
            type_name: String::from(M::FULL_NAME),
            value: BINARY.encode(&scratch[..length]),
            debug: None,
        })
    }

    /// Decode the raw bytes of a known or unknown detail into caller storage.
    ///
    /// Accepts padded and unpadded standard base64. Scratch may be partially
    /// written on error.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid base64 or insufficient scratch.
    pub fn decode_bytes<'a>(&self, scratch: &'a mut [u8]) -> Result<&'a [u8], DetailError> {
        let length = BINARY
            .decode_slice(&self.value, scratch)
            .map_err(|error| match error {
                DecodeSliceError::DecodeError(error) => DetailError::Base64(error),
                DecodeSliceError::OutputSliceTooSmall => DetailError::OutputTooSmall {
                    capacity: scratch.len(),
                },
            })?;
        Ok(&scratch[..length])
    }

    /// Decode a detail whose `type` matches the requested protobuf message name.
    ///
    /// # Errors
    ///
    /// Distinguishes a different type, invalid base64, insufficient scratch,
    /// and malformed protobuf or an exceeded Buffa decoding budget.
    pub fn decode_message<M: Message + MessageName>(
        &self,
        scratch: &mut [u8],
        options: &DecodeOptions,
    ) -> Result<M, DetailError> {
        if self.type_name != M::FULL_NAME {
            return Err(DetailError::WrongType {
                expected: M::FULL_NAME,
            });
        }
        Ok(options.decode_from_slice(self.decode_bytes(scratch)?)?)
    }
}
