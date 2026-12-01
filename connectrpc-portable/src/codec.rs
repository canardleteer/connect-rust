#[cfg(feature = "json")]
use alloc::vec::Vec;

use buffa::{DecodeError, HasMessageView, view::MessageView};
#[cfg(feature = "json")]
use serde_json_slice::{EncodeError, Write};

#[cfg(any(feature = "unary", feature = "json"))]
use crate::protocol::JSON;
use crate::protocol::{PROTO, ProtocolError, has_media};

/// The message codec of a Connect call.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum Codec {
    /// Binary protobuf with borrowed decode.
    #[default]
    Proto,
    /// ProtoJSON with owned decode.
    #[cfg(feature = "json")]
    Json,
}

impl Codec {
    #[cfg(feature = "unary")]
    pub(crate) fn from_content_type(value: Option<&str>) -> Result<Self, ProtocolError> {
        Self::from_media(value, PROTO, JSON)
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn from_stream_content_type(value: Option<&str>) -> Result<Self, ProtocolError> {
        Self::from_media(
            value,
            "application/connect+proto",
            "application/connect+json",
        )
    }

    fn from_media(value: Option<&str>, protobuf: &str, _json: &str) -> Result<Self, ProtocolError> {
        if has_media(value, protobuf) {
            return Ok(Self::Proto);
        }
        #[cfg(feature = "json")]
        if value.is_some_and(|value| valid_json_content_type(value, _json)) {
            return Ok(Self::Json);
        }
        Err(ProtocolError::ContentType)
    }

    /// The unary HTTP content type for this codec.
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Proto => PROTO,
            #[cfg(feature = "json")]
            Self::Json => JSON,
        }
    }

    /// The streaming HTTP content type for this codec.
    #[cfg(feature = "streaming")]
    pub const fn stream_content_type(self) -> &'static str {
        match self {
            Self::Proto => "application/connect+proto",
            #[cfg(feature = "json")]
            Self::Json => "application/connect+json",
        }
    }
}

/// A decoded message with ownership determined by the wire codec.
#[non_exhaustive]
pub enum Decoded<'a, M: HasMessageView> {
    /// A protobuf view borrowing the receive buffer.
    Binary(M::View<'a>),
    /// A message deserialized from ProtoJSON.
    #[cfg(feature = "json")]
    Json(M),
}

impl<'a, M: HasMessageView> Decoded<'a, M> {
    /// Borrow the protobuf view, if the message used binary protobuf.
    pub fn view(&self) -> Option<&M::View<'a>> {
        match self {
            Self::Binary(view) => Some(view),
            #[cfg(feature = "json")]
            Self::Json(_) => None,
        }
    }

    /// Take ownership of the message independently of receive storage.
    ///
    /// # Errors
    ///
    /// Returns a Buffa error if conversion of the protobuf view fails.
    pub fn into_owned(self) -> Result<M, DecodeError> {
        match self {
            Self::Binary(view) => view.to_owned_message(),
            #[cfg(feature = "json")]
            Self::Json(message) => Ok(message),
        }
    }
}

#[cfg(feature = "json")]
fn valid_json_content_type(value: &str, expected_media: &str) -> bool {
    let (media, attributes) = value.split_once(';').unwrap_or((value, ""));
    if !media.trim_ascii().eq_ignore_ascii_case(expected_media) {
        return false;
    }

    // A semicolon may occur in an unrelated quoted parameter.
    let mut quoted = false;
    let mut escaped = false;
    let mut parameters = attributes.split(|character| {
        match character {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            ';' if !quoted => return true,
            _ => {}
        }
        false
    });
    let valid = parameters.all(|parameter| {
        let Some((name, value)) = parameter.split_once('=') else {
            return !parameter.trim_ascii().eq_ignore_ascii_case("charset");
        };
        if !name.trim_ascii().eq_ignore_ascii_case("charset") {
            return true;
        }
        let value = value.trim_ascii();
        let value = value
            .strip_prefix('"')
            .and_then(|value| value.strip_suffix('"'))
            .unwrap_or(value);
        value.eq_ignore_ascii_case("utf-8")
    });
    valid && !quoted && !escaped
}

/// Failure to use a portable ProtoJSON message codec.
#[cfg(feature = "json")]
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum JsonError {
    /// The procedure descriptor has no ProtoJSON codecs.
    #[error("procedure has no ProtoJSON codec")]
    Unavailable,
    /// The input was invalid ProtoJSON.
    #[error("invalid ProtoJSON: {0}")]
    Decode(#[source] serde_json::Error),
    /// Serialization failed.
    #[error("could not encode ProtoJSON: {0}")]
    Encode(#[source] serde_json::Error),
    /// The serialized message exceeded the wire limit.
    #[error("encoded ProtoJSON is {needed} bytes, above the {limit}-byte wire limit")]
    WireLimit {
        /// Serialized byte length.
        needed: usize,
        /// Maximum wire bytes.
        limit: usize,
    },
    /// The caller's output storage cannot hold the serialized message.
    #[error("encoded ProtoJSON needs {needed} bytes and output has {capacity}")]
    OutputTooSmall {
        /// Serialized byte length.
        needed: usize,
        /// Length of the output slice.
        capacity: usize,
    },
}

#[cfg(feature = "json")]
pub(crate) struct JsonCodec<M> {
    serialize: fn(&M, &mut JsonStaging) -> Result<(), EncodeError>,
    deserialize: fn(&[u8]) -> Result<M, serde_json::Error>,
}

#[cfg(feature = "json")]
impl<M> JsonCodec<M> {
    pub(crate) const fn new() -> Self
    where
        M: serde::Serialize + serde::de::DeserializeOwned,
    {
        Self {
            serialize: |message, output| serde_json_slice::to_writer(output, message),
            deserialize: |input| serde_json::from_slice(input),
        }
    }

    pub(crate) fn decode(&self, input: &[u8]) -> Result<M, JsonError> {
        (self.deserialize)(input).map_err(JsonError::Decode)
    }

    pub(crate) fn encode(
        &self,
        message: &M,
        output: &mut [u8],
        limit: usize,
    ) -> Result<usize, JsonError> {
        let capacity = output.len();
        let mut staging = JsonStaging {
            bytes: Vec::new(),
            capacity: limit.min(capacity),
            needed: 0,
        };
        (self.serialize)(message, &mut staging)
            .map_err(|error| JsonError::Encode(serde::ser::Error::custom(error)))?;
        let needed = staging.needed;
        if needed > limit {
            return Err(JsonError::WireLimit { needed, limit });
        }
        let destination = output
            .get_mut(..needed)
            .ok_or(JsonError::OutputTooSmall { needed, capacity })?;
        destination.copy_from_slice(&staging.bytes);
        Ok(needed)
    }
}

#[cfg(feature = "json")]
struct JsonStaging {
    bytes: Vec<u8>,
    capacity: usize,
    needed: usize,
}

#[cfg(feature = "json")]
impl Write for JsonStaging {
    fn write_all(&mut self, bytes: &[u8]) -> Result<(), EncodeError> {
        self.needed = self
            .needed
            .checked_add(bytes.len())
            .ok_or(EncodeError::BufferFull)?;
        // Keep counting after the message outgrows the staging budget.
        if self.needed > self.capacity {
            return Ok(());
        }
        if self.needed > self.bytes.capacity() {
            let new_capacity = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(self.needed)
                .min(self.capacity);
            self.bytes
                .try_reserve_exact(new_capacity - self.bytes.len())
                .map_err(|_| serde::ser::Error::custom("could not allocate ProtoJSON staging"))?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

#[cfg(all(test, feature = "json"))]
mod tests {
    use alloc::{format, string::ToString};

    use buffa_types::google::protobuf::{Int64Value, StringValue, Struct, Timestamp};

    use super::*;

    #[cfg(feature = "unary")]
    #[test]
    fn json_media_type_accepts_utf8_and_ignores_unrelated_parameters() {
        for value in [
            "application/json",
            "Application/JSON; CHARSET=\"UTF-8\"",
            "application/json; other=\"a;charset=latin1\"; charset=utf-8",
        ] {
            assert_eq!(Codec::from_content_type(Some(value)), Ok(Codec::Json));
        }
        for value in [
            "application/json; charset=latin1",
            "application/json; charset",
            "application/json; charset=\"utf-8",
            "text/json",
        ] {
            assert_eq!(
                Codec::from_content_type(Some(value)),
                Err(ProtocolError::ContentType)
            );
        }
    }

    #[test]
    fn json_encoding_checks_wire_and_scratch_limits() {
        let codec = JsonCodec::<Int64Value>::new();
        let message = codec.decode(br#""9007199254740993""#).unwrap();
        assert_eq!(message.value, 9_007_199_254_740_993);
        let mut output = [0xff; 18];
        assert!(matches!(
            codec.encode(&message, &mut output, 17),
            Err(JsonError::WireLimit {
                needed: 18,
                limit: 17
            })
        ));
        assert!(matches!(
            codec.encode(&message, &mut output[..17], 18),
            Err(JsonError::OutputTooSmall {
                needed: 18,
                capacity: 17
            })
        ));
        assert_eq!(output, [0xff; 18]);
        assert_eq!(codec.encode(&message, &mut output, 18).unwrap(), 18);
        assert_eq!(output, *br#""9007199254740993""#);
    }

    #[test]
    fn serialization_errors_keep_the_encode_variant_and_leave_output_untouched() {
        let input = Timestamp {
            seconds: i64::MAX,
            ..Default::default()
        };
        let mut output = [0xff; 1];
        assert!(matches!(
            JsonCodec::new().encode(&input, &mut output, 0),
            Err(JsonError::Encode(error)) if error.is_data()
        ));
        assert_eq!(output, [0xff; 1]);
    }

    #[test]
    fn retains_the_json_recursion_guard() {
        let nested = format!("{{\"key\":{}0{}}}", "[".repeat(150), "]".repeat(150));
        assert!(matches!(
            JsonCodec::<Struct>::new().decode(nested.as_bytes()),
            Err(JsonError::Decode(error)) if error.to_string().contains("recursion limit")
        ));
        assert_eq!(
            JsonCodec::<StringValue>::new()
                .decode(br#""line\nquote: \"test\"""#)
                .unwrap()
                .value,
            "line\nquote: \"test\"",
        );
    }
}
