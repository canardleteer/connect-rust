//! Shared wire handling for native gRPC and gRPC-Web transports.

use alloc::string::{String, ToString};
use core::{str, time::Duration};

use percent_encoding::{AsciiSet, CONTROLS, percent_decode, utf8_percent_encode};

use crate::{
    Code, Header, Limits, Metadata, MetadataError, Status, Timeout,
    streaming::{EndStream, ProtocolError},
};

mod detail;

/// Terminal status field.
pub const STATUS: &str = "grpc-status";
const MESSAGE: &str = "grpc-message";
const DETAILS: &str = "grpc-status-details-bin";
/// Request deadline field.
pub const TIMEOUT: &str = "grpc-timeout";
const MESSAGE_ESCAPE: &AsciiSet = &CONTROLS.add(b'%');
const CODES: [Code; 16] = [
    Code::Canceled,
    Code::Unknown,
    Code::InvalidArgument,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::ResourceExhausted,
    Code::FailedPrecondition,
    Code::Aborted,
    Code::OutOfRange,
    Code::Unimplemented,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
];

/// A missing, ambiguous or invalid terminal status, or a metadata budget error.
#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    /// The peer supplied a malformed status.
    #[error("missing or invalid gRPC status")]
    Invalid,
    /// Metadata validation failed.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

impl From<MetadataError> for StatusError {
    fn from(error: MetadataError) -> Self {
        Self::Protocol(error.into())
    }
}

/// Return the unique value of a case-insensitive HTTP field.
#[allow(clippy::result_unit_err)]
pub fn single<'a>(fields: &[Header<'a>], name: &str) -> Result<Option<&'a [u8]>, ()> {
    let mut found = fields
        .iter()
        .filter(|field| field.name.eq_ignore_ascii_case(name));
    let value = found.next().map(|field| field.value);
    if found.next().is_some() {
        return Err(());
    }
    Ok(value)
}

pub fn reserved(name: &str) -> bool {
    ["grpc-", "connect-", "trailer-"].into_iter().any(|prefix| {
        name.get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    }) || [
        "content-type",
        "content-length",
        "content-encoding",
        "accept-encoding",
        "connection",
        "keep-alive",
        "proxy-connection",
        "host",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ]
    .into_iter()
    .any(|field| field.eq_ignore_ascii_case(name))
}

pub fn metadata(fields: &[Header<'_>], terminal: bool) -> Result<Metadata, ProtocolError> {
    let mut metadata = Metadata::default();
    for &Header { name, value } in fields {
        if !reserved(name) || (terminal && name.eq_ignore_ascii_case(DETAILS)) {
            let value = str::from_utf8(value).map_err(|_| MetadataError::Invalid)?;
            metadata.append(name, value)?;
        }
    }
    Ok(metadata)
}

#[allow(clippy::result_unit_err)]
pub fn timeout(value: &[u8]) -> Result<Timeout, ()> {
    let (unit, digits) = value.split_last().ok_or(())?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return Err(());
    }
    let count = digits
        .iter()
        .fold(0u64, |value, digit| value * 10 + u64::from(digit - b'0'));
    let duration = match unit {
        b'H' => Duration::from_secs(count * 3600),
        b'M' => Duration::from_secs(count * 60),
        b'S' => Duration::from_secs(count),
        b'm' => Duration::from_millis(count),
        b'u' => Duration::from_micros(count),
        b'n' => Duration::from_nanos(count),
        _ => return Err(()),
    };
    duration.try_into().map_err(|_| ())
}

pub fn format_timeout(timeout: Timeout) -> String {
    let ms = timeout.duration().as_millis();
    if ms <= 99_999_999 {
        alloc::format!("{ms}m")
    } else {
        alloc::format!("{}S", ms.div_ceil(1000))
    }
}

pub fn decode_status(fields: &[Header<'_>], limits: &Limits) -> Result<EndStream, StatusError> {
    let number = single(fields, STATUS)
        .map_err(|_| StatusError::Invalid)?
        .and_then(|value| str::from_utf8(value).ok())
        .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or(StatusError::Invalid)?;
    let message = single(fields, MESSAGE).map_err(|_| StatusError::Invalid)?;
    let details = single(fields, DETAILS).map_err(|_| StatusError::Invalid)?;
    if number == 0 && details.is_some() {
        return Err(StatusError::Invalid);
    }
    let mut error = number.checked_sub(1).map(|index| {
        let mut status = Status::new(CODES.get(index as usize).copied().unwrap_or(Code::Unknown));
        status.message =
            message.map(|value| percent_decode(value).decode_utf8_lossy().into_owned());
        status
    });
    if let (Some(status), Some(details)) = (&mut error, details) {
        status.details = detail::parse(details, limits)?;
    }
    Ok(EndStream {
        error,
        metadata: metadata(fields, true)?,
    })
}

/// Build the gRPC status fields, retaining repeated application metadata.
pub fn encode_status(end: &EndStream, limits: &Limits) -> Result<Metadata, StatusError> {
    let number = end.error.as_ref().map_or(0, |error| {
        CODES
            .iter()
            .position(|&code| code == error.code)
            .unwrap_or(1)
            + 1
    });
    let mut fields = Metadata::default();
    fields.append(STATUS, &number.to_string())?;
    if let Some(message) = end
        .error
        .as_ref()
        .and_then(|error| error.message.as_deref())
    {
        if message.len() > limits.max_header_bytes {
            return Err(MetadataError::Limit.into());
        }
        fields.append(
            MESSAGE,
            &utf8_percent_encode(message, MESSAGE_ESCAPE).to_string(),
        )?;
    }
    let custom = || {
        end.metadata
            .iter()
            .filter(|field| !reserved(field.name) || field.name.eq_ignore_ascii_case(DETAILS))
    };
    limits.check_headers(custom())?;
    let mut details = custom().filter(|field| field.name.eq_ignore_ascii_case(DETAILS));
    let explicit = details.next().map(|field| field.value);
    if details.next().is_some() {
        return Err(StatusError::Invalid);
    }
    match (&end.error, explicit) {
        (None, Some(_)) => return Err(StatusError::Invalid),
        (Some(_), Some(value)) => {
            detail::validate(value, limits)?;
            fields.append(
                DETAILS,
                str::from_utf8(value).map_err(|_| StatusError::Invalid)?,
            )?;
        }
        (Some(status), None) => {
            if let Some(value) = detail::encode(status, number as i32, limits)? {
                fields.append(DETAILS, &value)?;
            }
        }
        (None, None) => {}
    }
    for field in custom().filter(|field| !field.name.eq_ignore_ascii_case(DETAILS)) {
        fields.append(
            field.name,
            str::from_utf8(field.value).map_err(|_| MetadataError::Invalid)?,
        )?;
    }
    limits.check_headers(fields.iter())?;
    Ok(fields)
}
