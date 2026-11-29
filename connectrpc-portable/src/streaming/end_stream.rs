use alloc::{collections::BTreeMap, string::String, vec::Vec};

use serde::{Deserialize, Serialize};

use crate::{Code, Header, Limits, Metadata, MetadataError, Status, status::WireStatus};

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
    /// The serializer uses a temporary allocation from the global heap.
    /// The output slice is only written once the JSON fits both limits.
    ///
    /// # Errors
    ///
    /// Returns an error for a serialization, storage, or budget failure.
    pub fn encode(&self, output: &mut [u8], limits: &Limits) -> Result<usize, EndStreamError> {
        #[derive(Serialize)]
        struct Outgoing<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            error: Option<&'a Status>,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            metadata: BTreeMap<&'a str, Vec<&'a str>>,
        }

        limits.check_headers(self.metadata.iter())?;
        let mut metadata = BTreeMap::<_, Vec<_>>::new();
        for (name, value) in self.metadata.pairs() {
            metadata.entry(name).or_default().push(value);
        }
        let json = serde_json::to_vec(&Outgoing {
            error: self.error.as_ref(),
            metadata,
        })?;
        if json.len() > limits.max_error_bytes {
            return Err(EndStreamError::Limit(limits.max_error_bytes));
        }
        let capacity = output.len();
        output
            .get_mut(..json.len())
            .ok_or(EndStreamError::OutputTooSmall(capacity))?
            .copy_from_slice(&json);
        Ok(json.len())
    }
}
