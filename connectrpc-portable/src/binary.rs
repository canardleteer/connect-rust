//! Binary protobuf codecs for caller-owned storage.

use buffa::{DecodeError, DecodeOptions, HasMessageView, Message, SizeCache, ViewEncode};
use bytes::Bytes;

/// Decode a protobuf view borrowing the contiguous wire bytes.
///
/// Pass the endpoint's wire size and binary decoding budgets in `options`.
/// To retain a view's contents past the input lifetime, convert it with
/// [`MessageView::to_owned_message`](buffa::view::MessageView::to_owned_message).
///
/// # Errors
///
/// Returns a Buffa error for invalid protobuf or an exceeded decode budget.
pub fn decode<'a, M: HasMessageView>(
    input: &'a [u8],
    options: &DecodeOptions,
) -> Result<M::View<'a>, DecodeError> {
    options.decode_view(input)
}

/// Decode a self-contained view using existing `Bytes` backing.
///
/// The handle retains the entire backing allocation for as long as it lives.
/// Copy a field into its own allocation when the large backing should be freed.
///
/// # Errors
///
/// Returns a Buffa error for invalid protobuf or an exceeded decode budget.
pub fn decode_owned<M: HasMessageView>(
    input: Bytes,
    options: &DecodeOptions,
) -> Result<M::ViewHandle, DecodeError> {
    M::decode_view_handle_with_options(input, options)
}

/// A failure to encode binary protobuf within the configured limits.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EncodeError {
    /// The message exceeds the configured wire limit.
    #[error("encoded message is {needed} bytes, above the {limit}-byte wire limit")]
    WireLimit {
        /// Size of the encoded message.
        needed: usize,
        /// Maximum permitted message size.
        limit: usize,
    },
    /// The caller's output slice is too short for an allowed message.
    #[error("encoded message needs {needed} bytes and output has {capacity}")]
    OutputTooSmall {
        /// Size of the encoded message.
        needed: usize,
        /// Length of the output slice.
        capacity: usize,
    },
    /// Buffa rejected the message.
    #[error(transparent)]
    Protobuf(#[from] buffa::EncodeError),
}

/// Encode an owned message into a fixed output slice, returning bytes written.
///
/// Reuse the cache to retain sizing capacity for nested messages.
///
/// # Errors
///
/// Returns an error before writing when the protobuf size, wire limit, or
/// output slice length is exceeded.
pub fn encode(
    message: &impl Message,
    output: &mut [u8],
    max_bytes: usize,
    cache: &mut SizeCache,
) -> Result<usize, EncodeError> {
    encode_bounded(output, max_bytes, |budget, sink| {
        message.try_encode_bounded_with_cache(budget, cache, sink)
    })
}

/// Encode a borrowed view into a fixed output slice, returning bytes written.
///
/// # Errors
///
/// Returns an error before writing when the protobuf size, wire limit, or
/// output slice length is exceeded.
pub fn encode_view<'a>(
    view: &impl ViewEncode<'a>,
    output: &mut [u8],
    max_bytes: usize,
    cache: &mut SizeCache,
) -> Result<usize, EncodeError> {
    encode_bounded(output, max_bytes, |budget, sink| {
        view.try_encode_bounded_with_cache(budget, cache, sink)
    })
}

fn encode_bounded(
    mut output: &mut [u8],
    max_bytes: usize,
    encode: impl FnOnce(u32, &mut &mut [u8]) -> Result<u32, buffa::EncodeError>,
) -> Result<usize, EncodeError> {
    let capacity = output.len();
    let budget = u32::try_from(capacity.min(max_bytes)).unwrap_or(u32::MAX);
    match encode(budget, &mut output) {
        Ok(written) => Ok(written as usize),
        Err(buffa::EncodeError::ExceedsBudget { len, .. }) => {
            let needed = len as usize;
            if needed > max_bytes {
                Err(EncodeError::WireLimit {
                    needed,
                    limit: max_bytes,
                })
            } else {
                Err(EncodeError::OutputTooSmall { needed, capacity })
            }
        }
        Err(other) => Err(other.into()),
    }
}

#[cfg(test)]
mod tests {
    use alloc::{sync::Arc, vec};

    use buffa::view::MessageView;
    use buffa_types::google::protobuf::{BytesValue, Empty, ListValue, StringValue, Value, value};

    use super::*;

    #[test]
    fn borrowed_fields_point_into_the_received_bytes() {
        let payload = *b"\x0a\x05hello";
        let options = DecodeOptions::new().with_max_message_size(payload.len());
        let string = decode::<StringValue>(&payload, &options).unwrap();
        let bytes = decode::<BytesValue>(&payload, &options).unwrap();
        for (actual, expected) in [
            (string.value.as_bytes(), b"hello".as_slice()),
            (bytes.value, b"hello".as_slice()),
        ] {
            assert_eq!(actual, expected);
            assert_eq!(actual.as_ptr(), payload[2..].as_ptr());
        }
        assert_eq!(string.to_owned_message().unwrap().value, "hello");
        assert!(matches!(
            decode::<StringValue>(&payload, &options.with_max_message_size(payload.len() - 1)),
            Err(DecodeError::MessageTooLarge)
        ));
    }

    #[test]
    fn owned_view_retains_and_releases_the_original_backing() {
        struct Owner(Arc<[u8]>);
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        let payload: Arc<[u8]> = Arc::from(b"\x0a\x05hello".as_slice());
        let original = payload.as_ptr();
        let reference = Arc::downgrade(&payload);
        let handle = decode_owned::<BytesValue>(
            Bytes::from_owner(Owner(payload)),
            &DecodeOptions::new().with_max_message_size(7),
        )
        .unwrap();
        assert_eq!(handle.as_ref().bytes().as_ptr(), original);
        let view = handle.as_ref().reborrow();
        assert_eq!(view.value.as_ptr(), handle.as_ref().bytes()[2..].as_ptr());
        assert!(reference.upgrade().is_some());
        drop(handle);
        assert!(reference.upgrade().is_none());
    }

    #[test]
    fn encode_checks_wire_and_output_limits_before_writing() {
        let mut cache = SizeCache::new();
        let message = StringValue {
            value: "hello".into(),
            ..Default::default()
        };
        let expected = message.encode_to_vec();
        let view = decode::<StringValue>(&expected, &DecodeOptions::new()).unwrap();
        let mut exact = [0; 7];
        assert_eq!(encode(&message, &mut exact, 7, &mut cache).unwrap(), 7);
        assert_eq!(exact, expected.as_slice());
        assert_eq!(encode_view(&view, &mut exact, 8, &mut cache).unwrap(), 7);
        assert_eq!(exact, expected.as_slice());

        let mut short = [0xfe; 6];
        assert!(matches!(
            encode(&message, &mut short, 7, &mut cache),
            Err(EncodeError::OutputTooSmall {
                needed: 7,
                capacity: 6
            })
        ));
        assert!(matches!(
            encode_view(&view, &mut short, 6, &mut cache),
            Err(EncodeError::WireLimit {
                needed: 7,
                limit: 6
            })
        ));
        assert_eq!(short, [0xfe; 6]);
        assert_eq!(
            encode(&Empty::default(), &mut [], 0, &mut cache).unwrap(),
            0
        );
    }

    #[test]
    fn reuses_the_size_cache_for_messages_that_spill() {
        let mut cache = SizeCache::new();
        let mut message = ListValue {
            values: vec![
                Value {
                    kind: Some(value::Kind::StringValue("nested".into())),
                    ..Default::default()
                };
                32
            ],
            ..Default::default()
        };
        let mut output = [0; 512];
        let size = encode(&message, &mut output, 512, &mut cache).unwrap();
        assert_eq!(&output[..size], message.encode_to_vec());
        let spill = cache.into_spill_buffer();
        assert!(spill.capacity() > 0);
        let original = spill.as_ptr();
        let mut cache = SizeCache::with_spill_buffer(spill);
        message.values.pop();
        let size = encode(&message, &mut output, 512, &mut cache).unwrap();
        assert_eq!(&output[..size], message.encode_to_vec());
        let spill = cache.into_spill_buffer();
        assert_eq!(spill.as_ptr(), original);
    }
}
