use alloc::{collections::BTreeMap, string::String, vec::Vec};

use serde::{Deserialize, Serialize, Serializer, ser::SerializeMap};
use serde_json_slice::Write as _;

use crate::{
    Code, Header, Limits, Metadata, MetadataError, Status,
    json_staging::{JsonStaging, StagingError},
    status::WireStatus,
};

/// The final JSON envelope of a Connect response stream.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EndStream {
    /// The remote error, if the call failed.
    pub error: Option<Status>,
    /// Trailing application metadata.
    pub metadata: Metadata,
}

/// A failure encoding or decoding a terminal response.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EndStreamError {
    /// The terminal JSON exceeds the wire limit.
    #[error("end-stream JSON exceeds the {0}-byte wire limit")]
    Limit(usize),
    /// The caller's output slice cannot hold the JSON.
    #[error("end-stream JSON does not fit the {0}-byte output slice")]
    OutputTooSmall(usize),
    /// The terminal payload does not begin with a JSON object.
    #[error("end-stream JSON must be an object")]
    Object,
    /// The terminal response failed JSON serialization or parsing.
    #[error("end-stream JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    /// Trailing metadata failed syntax validation or exceeded its budget.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
}

impl EndStream {
    /// Decode a terminal response, applying wire and metadata budgets.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed JSON, invalid metadata, or exceeded limits.
    pub fn decode(body: &[u8], limits: &Limits) -> Result<Self, EndStreamError> {
        #[derive(Deserialize)]
        struct Incoming {
            error: Option<WireStatus>,
            metadata: Option<BTreeMap<String, Vec<String>>>,
        }

        if body.len() > limits.max_error_bytes {
            return Err(EndStreamError::Limit(limits.max_error_bytes));
        }
        if !body.trim_ascii_start().starts_with(b"{") {
            return Err(EndStreamError::Object);
        }
        let decoded = serde_json::from_slice::<Incoming>(body)?;
        let mut metadata = Metadata::default();
        if let Some(fields) = decoded.metadata {
            limits.check_headers(fields.iter().flat_map(|(name, values)| {
                values
                    .iter()
                    .map(|value| Header::new(name, value.as_bytes()))
            }))?;
            for (name, values) in fields {
                for value in values {
                    metadata.append(&name, &value)?;
                }
            }
        }
        Ok(Self {
            error: decoded
                .error
                .map(|error| error.with_fallback(Code::Unknown)),
            metadata,
        })
    }

    /// Encode terminal JSON into caller storage, returning the bytes written.
    ///
    /// Staging is capped by the wire limit and the output slice length.
    /// The output slice is only written once the JSON fits both limits.
    ///
    /// # Errors
    ///
    /// Returns an error for a serialization, storage, or budget failure.
    pub fn encode(&self, output: &mut [u8], limits: &Limits) -> Result<usize, EndStreamError> {
        limits.check_headers(self.metadata.iter())?;
        JsonStaging::encode(output, limits.max_error_bytes, |staging| {
            staging.write_all(b"{")?;
            if let Some(error) = &self.error {
                staging.write_all(br#""error":"#)?;
                error.write_json(staging)?;
            }
            if self.metadata.pairs().next().is_some() {
                if self.error.is_some() {
                    staging.write_all(b",")?;
                }
                staging.write_all(br#""metadata":"#)?;
                staging.serialize(&Trailers(&self.metadata))?;
            }
            staging.write_all(b"}")
        })
        .map_err(|error| match error {
            StagingError::Serialize(error) => EndStreamError::Json(error),
            StagingError::WireLimit { limit, .. } => EndStreamError::Limit(limit),
            StagingError::OutputTooSmall { capacity, .. } => {
                EndStreamError::OutputTooSmall(capacity)
            }
        })
    }
}

struct Trailers<'a>(&'a Metadata);

impl Serialize for Trailers<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        struct Values<'a> {
            metadata: &'a Metadata,
            key: &'a str,
        }

        impl Serialize for Values<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_seq(
                    self.metadata
                        .pairs()
                        .filter_map(|(name, value)| (name == self.key).then_some(value)),
                )
            }
        }

        // Metadata stores entries in insertion order. Visit distinct keys in
        // lexical order and emit each key's values in their original order.
        let mut map = serializer.serialize_map(None)?;
        let mut previous = None;
        while let Some(key) = self
            .0
            .pairs()
            .map(|(name, _)| name)
            .filter(|name| previous.is_none_or(|previous| *name > previous))
            .min()
        {
            map.serialize_entry(
                key,
                &Values {
                    metadata: self.0,
                    key,
                },
            )?;
            previous = Some(key);
        }
        map.end()
    }
}
