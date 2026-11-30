use alloc::{borrow::Cow, string::String, vec::Vec};

use base64::{
    DecodeSliceError, Engine,
    alphabet::URL_SAFE,
    encoded_len,
    engine::{DecodePaddingMode, GeneralPurpose, general_purpose::NO_PAD},
};

use super::{Codec, ProtocolError, RequestError};

const QUERY_BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    NO_PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Endpoint-specific limits for a Connect GET.
#[derive(Clone, Copy, Debug)]
pub struct GetLimits {
    /// Maximum bytes in the procedure path and query together.
    pub max_target_bytes: usize,
    /// Maximum decoded message bytes, before protobuf or ProtoJSON decoding.
    pub max_message_bytes: usize,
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
    /// Invalid, missing, or repeated query data.
    #[error("malformed Connect GET query")]
    Query,
    /// The HTTP request carries a body as well as a query.
    #[error("Connect GET must have an empty HTTP request body")]
    Body,
}

pub(super) fn encode_target(
    path: &str,
    codec: Codec,
    message: &[u8],
    limit: usize,
) -> Result<String, GetError> {
    let (prefix, size) = match codec {
        Codec::Proto => (
            "?connect=v1&base64=1&encoding=proto&message=",
            encoded_len(message.len(), false).unwrap_or(usize::MAX),
        ),
        #[cfg(feature = "json")]
        Codec::Json => (
            "?connect=v1&encoding=json&message=",
            message.iter().fold(0usize, |size, byte| {
                size.saturating_add(if unreserved(*byte) { 1 } else { 3 })
            }),
        ),
    };
    let size = path.len().saturating_add(prefix.len()).saturating_add(size);
    if size > limit || size > isize::MAX as usize {
        return Err(GetError::TargetLimit { limit });
    }
    let mut target = String::with_capacity(size);
    target.push_str(path);
    target.push_str(prefix);
    match codec {
        Codec::Proto => QUERY_BASE64.encode_string(message, &mut target),
        #[cfg(feature = "json")]
        Codec::Json => {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            for &byte in message {
                if unreserved(byte) {
                    target.push(char::from(byte));
                } else {
                    target.push('%');
                    target.push(char::from(HEX[usize::from(byte >> 4)]));
                    target.push(char::from(HEX[usize::from(byte & 15)]));
                }
            }
        }
    }
    Ok(target)
}

#[cfg(feature = "json")]
fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"-._~".contains(&byte)
}

pub(super) fn decode_target<'head, 'body>(
    target: &'head str,
    scratch: &'body mut [u8],
    bounds: GetLimits,
) -> Result<(&'head str, Codec, &'body [u8]), RequestError> {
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
    if compression
        .as_deref()
        .is_some_and(|value| !value.eq_ignore_ascii_case(b"identity"))
    {
        return Err(ProtocolError::Encoding.into());
    }
    let codec = match encoding.as_deref().ok_or(GetError::Query)? {
        b"proto" => Codec::Proto,
        #[cfg(feature = "json")]
        b"json" => Codec::Json,
        _ => return Err(ProtocolError::ContentType.into()),
    };
    let message = message.ok_or(GetError::Query)?;
    let limit = scratch.len().min(bounds.max_message_bytes);
    let output = &mut scratch[..limit];
    let length = if base64.as_deref() == Some(b"1") {
        QUERY_BASE64
            .decode_slice(message, output)
            .map_err(|error| match error {
                DecodeSliceError::DecodeError(_) => RequestError::Get(GetError::Query),
                DecodeSliceError::OutputSliceTooSmall => RequestError::BodyLimit,
            })?
    } else {
        core::str::from_utf8(&message).map_err(|_| GetError::Query)?;
        output
            .get_mut(..message.len())
            .ok_or(RequestError::BodyLimit)?
            .copy_from_slice(&message);
        message.len()
    };
    Ok((path, codec, &output[..length]))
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
