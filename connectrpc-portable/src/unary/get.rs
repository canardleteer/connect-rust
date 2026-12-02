use alloc::{borrow::Cow, string::String, vec::Vec};

use base64::{
    DecodeSliceError, Engine,
    alphabet::URL_SAFE,
    decoded_len_estimate, encoded_len,
    engine::{DecodePaddingMode, GeneralPurpose, general_purpose::NO_PAD},
};

use super::{Codec, ProtocolError, RequestError};
use crate::compression::{CompressionConfig, CompressionError, Encoding, storage};

const QUERY_BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    NO_PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Endpoint-specific limits for a Connect GET.
#[derive(Clone, Copy, Debug)]
pub struct GetLimits {
    /// Maximum bytes in the procedure path and query together.
    pub max_target_bytes: usize,
    /// Maximum expanded message bytes, before protobuf or ProtoJSON decoding.
    pub max_message_bytes: usize,
}

/// Limits and compression preferences for an endpoint that accepts Connect GET.
#[derive(Clone, Copy)]
pub struct GetConfig<'a> {
    /// Bounds on the request target and its expanded message.
    pub limits: GetLimits,
    /// Registered codings, compression threshold, and per-direction wire budgets.
    pub compression: &'a CompressionConfig,
}

impl GetConfig<'_> {
    /// Configure GET with identity coding.
    pub const fn identity(limits: GetLimits) -> Self {
        Self {
            limits,
            compression: CompressionConfig::identity(),
        }
    }
}

/// Rejection of a cacheable unary GET.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum GetError {
    /// The procedure must explicitly declare unary and `NO_SIDE_EFFECTS`.
    #[error("Connect GET requires a unary method with no side effects")]
    Ineligible,
    /// The request target exceeds the configured limit.
    #[error("Connect GET target exceeds {limit} bytes")]
    TargetLimit {
        /// Maximum bytes in the request target.
        limit: usize,
    },
    /// The query contains invalid data or repeats or omits a required field.
    #[error("malformed Connect GET query")]
    Query,
    /// The HTTP request carries a body as well as a query.
    #[error("Connect GET must have an empty HTTP request body")]
    Body,
}

pub(super) fn encode_target(
    path: &str,
    codec: Codec,
    compression: Option<&str>,
    message: &[u8],
    limit: usize,
) -> Result<String, GetError> {
    const VERSION: &str = "?connect=v1";
    const BASE64: &str = "&base64=1";
    const COMPRESSION: &str = "&compression=";
    let codec_suffix = match codec {
        Codec::Proto => "&encoding=proto&message=",
        #[cfg(feature = "json")]
        Codec::Json => "&encoding=json&message=",
    };
    let use_base64 = codec == Codec::Proto || compression.is_some();
    let (base64_query, message_size) = if use_base64 {
        (
            BASE64,
            encoded_len(message.len(), false).unwrap_or(usize::MAX),
        )
    } else {
        ("", percent_encoded_len(message))
    };
    let compression_size = compression.map_or(0, |name| {
        COMPRESSION
            .len()
            .saturating_add(percent_encoded_len(name.as_bytes()))
    });
    let size = path
        .len()
        .saturating_add(VERSION.len() + base64_query.len() + codec_suffix.len())
        .saturating_add(compression_size)
        .saturating_add(message_size);
    if size > limit || size > isize::MAX as usize {
        return Err(GetError::TargetLimit { limit });
    }
    let mut target = String::with_capacity(size);
    target.push_str(path);
    target.push_str(VERSION);
    target.push_str(base64_query);
    if let Some(compression) = compression {
        target.push_str(COMPRESSION);
        percent_encode(compression.as_bytes(), &mut target);
    }
    target.push_str(codec_suffix);
    if use_base64 {
        QUERY_BASE64.encode_string(message, &mut target);
    } else {
        percent_encode(message, &mut target);
    }
    Ok(target)
}

fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"-._~".contains(&byte)
}

fn percent_encoded_len(bytes: &[u8]) -> usize {
    bytes.iter().fold(0usize, |size, &byte| {
        size.saturating_add(if unreserved(byte) { 1 } else { 3 })
    })
}

fn percent_encode(bytes: &[u8], target: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in bytes {
        if unreserved(byte) {
            target.push(char::from(byte));
        } else {
            target.push('%');
            target.push(char::from(HEX[usize::from(byte >> 4)]));
            target.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
}

pub(super) fn decode_target<'head, 'body>(
    target: &'head str,
    scratch: &'body mut [u8],
    config: GetConfig<'_>,
) -> Result<(&'head str, Codec, Encoding, &'body [u8]), RequestError> {
    let bounds = config.limits;
    if target.len() > bounds.max_target_bytes {
        return Err(GetError::TargetLimit {
            limit: bounds.max_target_bytes,
        }
        .into());
    }
    if !target
        .bytes()
        .all(|byte| byte.is_ascii_graphic() && byte != b'#')
    {
        return Err(GetError::Query.into());
    }
    let (path, query) = target.split_once('?').ok_or(GetError::Query)?;
    let mut version = None;
    let mut compression = None;
    let mut encoding = None;
    let mut base64 = None;
    let mut message = None;
    for part in query.split('&') {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        let value = form_decode(value)?;
        let slot = match form_decode(name)?.as_ref() {
            b"connect" => &mut version,
            b"compression" => &mut compression,
            b"encoding" => &mut encoding,
            b"base64" => &mut base64,
            b"message" => &mut message,
            _ => continue,
        };
        if slot.replace(value).is_some() {
            return Err(GetError::Query.into());
        }
    }
    if version.as_deref().is_some_and(|value| value != b"v1") {
        return Err(GetError::Query.into());
    }
    let coding = compression
        .as_deref()
        .map(core::str::from_utf8)
        .transpose()
        .map_err(|_| GetError::Query)?;
    let compression = config.compression.decode(coding, true)?;
    let codec = match encoding.as_deref().ok_or(GetError::Query)? {
        b"proto" => Codec::Proto,
        #[cfg(feature = "json")]
        b"json" => Codec::Json,
        _ => return Err(ProtocolError::ContentType.into()),
    };
    let message = message.ok_or(GetError::Query)?;
    let limit = scratch.len().min(bounds.max_message_bytes);
    let output = &mut scratch[..limit];
    let use_base64 = base64.as_deref() == Some(b"1");
    let length = if compression.name().is_some() {
        if message.is_empty() {
            0
        } else {
            if !use_base64 {
                return Err(GetError::Query.into());
            }
            let capacity = decoded_len_estimate(message.len()).min(compression.wire_limit);
            let mut wire = storage(capacity).map_err(|_| RequestError::BodyLimit)?;
            let length = decode_base64(&message, &mut wire)?;
            compression
                .expand(&wire[..length], output, limit)
                .map_err(|error| match error {
                    CompressionError::Limit => RequestError::BodyLimit,
                    CompressionError::Invalid => GetError::Query.into(),
                })?
        }
    } else if use_base64 {
        decode_base64(&message, output)?
    } else {
        core::str::from_utf8(&message).map_err(|_| GetError::Query)?;
        output
            .get_mut(..message.len())
            .ok_or(RequestError::BodyLimit)?
            .copy_from_slice(&message);
        message.len()
    };
    Ok((path, codec, compression, &output[..length]))
}

fn decode_base64(input: &[u8], output: &mut [u8]) -> Result<usize, RequestError> {
    QUERY_BASE64
        .decode_slice(input, output)
        .map_err(|error| match error {
            DecodeSliceError::DecodeError(_) => GetError::Query.into(),
            DecodeSliceError::OutputSliceTooSmall => RequestError::BodyLimit,
        })
}

fn form_decode(value: &str) -> Result<Cow<'_, [u8]>, GetError> {
    if !value.bytes().any(|byte| matches!(byte, b'%' | b'+')) {
        return Ok(Cow::Borrowed(value.as_bytes()));
    }
    let mut output = Vec::with_capacity(value.len());
    let mut input = value.bytes();
    while let Some(byte) = input.next() {
        output.push(match byte {
            b'%' => {
                let high = input.next().and_then(hex).ok_or(GetError::Query)?;
                let low = input.next().and_then(hex).ok_or(GetError::Query)?;
                high << 4 | low
            }
            b'+' => b' ',
            byte => byte,
        });
    }
    Ok(Cow::Owned(output))
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}
