use alloc::{string::String, vec::Vec};
use core::fmt;

use serde::{Deserialize, Serialize};

#[cfg(any(feature = "unary", feature = "streaming"))]
mod detail;
#[cfg(any(feature = "unary", feature = "streaming"))]
pub use detail::DetailError;

/// A Connect protocol error code.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Code {
    /// The caller or endpoint canceled the RPC.
    Canceled,
    /// No more specific code is available.
    Unknown,
    /// The request contains an invalid argument.
    InvalidArgument,
    /// The deadline elapsed.
    DeadlineExceeded,
    /// The requested resource does not exist.
    NotFound,
    /// The requested resource already exists.
    AlreadyExists,
    /// The caller lacks the required permission.
    PermissionDenied,
    /// A configured or physical resource limit was reached.
    ResourceExhausted,
    /// The current state prevents the requested operation.
    FailedPrecondition,
    /// The caller may need to retry a larger operation.
    Aborted,
    /// The request falls outside a supported range.
    OutOfRange,
    /// The endpoint does not support the requested operation.
    Unimplemented,
    /// An internal invariant failed.
    Internal,
    /// The service is temporarily unavailable.
    Unavailable,
    /// Data has been lost or corrupted.
    DataLoss,
    /// The caller's credentials are missing or invalid.
    Unauthenticated,
}

impl Code {
    /// The HTTP status for a unary error with this code.
    pub const fn http_status(self) -> u16 {
        match self {
            Self::Canceled => 499,
            Self::Unknown | Self::Internal | Self::DataLoss => 500,
            Self::InvalidArgument | Self::FailedPrecondition | Self::OutOfRange => 400,
            Self::DeadlineExceeded => 504,
            Self::NotFound => 404,
            Self::AlreadyExists | Self::Aborted => 409,
            Self::PermissionDenied => 403,
            Self::ResourceExhausted => 429,
            Self::Unimplemented => 501,
            Self::Unavailable => 503,
            Self::Unauthenticated => 401,
        }
    }

    /// The fallback code for an HTTP error without a usable Connect body.
    pub const fn from_http_status(status: u16) -> Self {
        match status {
            400 => Self::Internal,
            401 => Self::Unauthenticated,
            403 => Self::PermissionDenied,
            404 => Self::Unimplemented,
            429 | 502 | 503 | 504 => Self::Unavailable,
            _ => Self::Unknown,
        }
    }
}

/// A protobuf detail carried in a Connect error.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ErrorDetail {
    /// The fully qualified protobuf message name.
    #[serde(rename = "type")]
    pub type_name: String,
    /// The message bytes encoded as base64.
    pub value: String,
    /// Optional JSON supplied by the endpoint for diagnostic use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debug: Option<serde_json::Value>,
}

/// A status reported by a Connect handler or a remote endpoint.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Status {
    /// The machine-readable classification of the failure.
    pub code: Code,
    /// Optional human-readable information.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Optional protobuf error details.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<ErrorDetail>,
}

impl Status {
    /// Construct a status with the given code.
    pub const fn new(code: Code) -> Self {
        Self {
            code,
            message: None,
            details: Vec::new(),
        }
    }

    #[cfg(any(feature = "unary", feature = "streaming"))]
    pub(crate) fn write_json(
        &self,
        output: &mut crate::json_staging::JsonStaging,
    ) -> Result<(), serde_json_slice::EncodeError> {
        use serde_json_slice::Write as _;

        // Match the derived wire fields while writing debug numbers directly.
        output.write_all(br#"{"code":"#)?;
        output.serialize(&self.code)?;
        if let Some(message) = &self.message {
            output.write_all(br#","message":"#)?;
            output.serialize(message)?;
        }
        if !self.details.is_empty() {
            output.write_all(br#","details":["#)?;
            for (index, detail) in self.details.iter().enumerate() {
                if index != 0 {
                    output.write_all(b",")?;
                }
                output.write_all(br#"{"type":"#)?;
                output.serialize(&detail.type_name)?;
                output.write_all(br#","value":"#)?;
                output.serialize(&detail.value)?;
                if let Some(debug) = &detail.debug {
                    output.write_all(br#","debug":"#)?;
                    output.value(debug)?;
                }
                output.write_all(b"}")?;
            }
            output.write_all(b"]")?;
        }
        output.write_all(b"}")
    }

    #[cfg(any(feature = "unary", feature = "streaming"))]
    pub(crate) fn from_wire(body: &[u8], fallback: Code) -> Self {
        serde_json::from_slice::<WireStatus>(body)
            .map(|received| received.with_fallback(fallback))
            .unwrap_or_else(|_| Self::new(fallback))
    }
}

#[cfg(any(feature = "unary", feature = "streaming"))]
#[derive(Deserialize)]
pub(crate) struct WireStatus {
    code: Option<String>,
    message: Option<String>,
    #[serde(default)]
    details: Vec<ErrorDetail>,
}

#[cfg(any(feature = "unary", feature = "streaming"))]
impl WireStatus {
    pub(crate) fn with_fallback(self, fallback: Code) -> Status {
        let code = self
            .code
            .as_deref()
            .and_then(|name| {
                Code::deserialize(
                    serde::de::value::StrDeserializer::<serde::de::value::Error>::new(name),
                )
                .ok()
            })
            .unwrap_or(fallback);
        Status {
            code,
            message: self.message,
            details: self.details,
        }
    }
}

impl fmt::Display for Status {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", self.code)?;
        if let Some(message) = &self.message {
            write!(formatter, ": {message}")?;
        }
        Ok(())
    }
}

impl core::error::Error for Status {}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::ToString;

    #[test]
    fn connect_codes_map_in_both_directions() {
        for (code, status) in [
            (Code::Canceled, 499),
            (Code::Unknown, 500),
            (Code::InvalidArgument, 400),
            (Code::DeadlineExceeded, 504),
            (Code::NotFound, 404),
            (Code::AlreadyExists, 409),
            (Code::PermissionDenied, 403),
            (Code::ResourceExhausted, 429),
            (Code::FailedPrecondition, 400),
            (Code::Aborted, 409),
            (Code::OutOfRange, 400),
            (Code::Unimplemented, 501),
            (Code::Internal, 500),
            (Code::Unavailable, 503),
            (Code::DataLoss, 500),
            (Code::Unauthenticated, 401),
        ] {
            assert_eq!(code.http_status(), status);
        }
        for (status, code) in [
            (400, Code::Internal),
            (401, Code::Unauthenticated),
            (403, Code::PermissionDenied),
            (404, Code::Unimplemented),
            (429, Code::Unavailable),
            (502, Code::Unavailable),
            (503, Code::Unavailable),
            (504, Code::Unavailable),
            (500, Code::Unknown),
        ] {
            assert_eq!(Code::from_http_status(status), code);
        }
    }

    #[test]
    fn status_uses_connect_json_with_details() {
        let raw = br#"{"code":"unavailable","message":"retry","details":[{"type":"example.Info","value":"CgIIPA","debug":{"delay":"30s"}}]}"#;
        let status: Status = serde_json::from_slice(raw).unwrap();
        assert_eq!(status.details[0].type_name, "example.Info");
        assert_eq!(status.to_string(), "Unavailable: retry");
        assert_eq!(serde_json::to_vec(&status).unwrap(), raw);
        assert_eq!(
            serde_json::to_string(&Status::new(Code::Canceled)).unwrap(),
            r#"{"code":"canceled"}"#
        );
        assert!(serde_json::from_slice::<Status>(br#"{"code":null}"#).is_err());
        assert!(serde_json::from_slice::<Status>(b"{}").is_err());
    }

    #[cfg(feature = "unary")]
    #[test]
    fn http_fallback_preserves_json_error_information() {
        for body in [
            br#"{"message":"oops"}"#.as_slice(),
            br#"{"code":null,"message":"oops"}"#,
            br#"{"code":"future_error","message":"oops"}"#,
        ] {
            let status = Status::from_wire(body, Code::Unavailable);
            assert_eq!(status.code, Code::Unavailable);
            assert_eq!(status.message.as_deref(), Some("oops"));
        }
        assert_eq!(
            Status::from_wire(b"no JSON", Code::Unimplemented),
            Status::new(Code::Unimplemented)
        );
    }

    #[test]
    fn defaults_enforce_a_constrained_endpoint_profile() {
        let limits = crate::Limits::default();
        assert_eq!(limits.max_request_bytes, 8192);
        assert_eq!(limits.max_response_bytes, 8192);
        assert_eq!(limits.max_error_bytes, 4096);
        assert_eq!(limits.max_header_count, 32);
        assert_eq!(limits.max_header_bytes, 2048);
        assert_eq!(limits.decode.recursion_limit(), 32);
        assert_eq!(limits.decode.unknown_field_limit(), 128);
        assert_eq!(limits.decode.element_memory_limit(), 65536);
    }
}
