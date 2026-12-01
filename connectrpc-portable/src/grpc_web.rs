//! Binary gRPC-Web over adapter-owned HTTP I/O.

use crate::compression::grpc_header;
use alloc::{string::String, vec::Vec};

use crate::{
    Code, Header, Limits, Metadata, MetadataError, Status, Timeout,
    codec::Codec,
    grpc_status::{self, StatusError},
    protocol::{ProtocolError, check_encoding, has_media, header},
    streaming::{CallError, EndStream},
};

mod server;
pub use server::{Exchange, Request, Response, ResponseSink};

#[cfg(feature = "unary")]
mod unary;
#[cfg(feature = "unary")]
pub use unary::{UnaryError, receive_unary, send_unary_request, unary_fault};

pub(crate) const TRAILER: u8 = 0x80;
const PROTO: &str = "application/grpc-web+proto";

#[cfg(feature = "json")]
const JSON: &str = "application/grpc-web+json";

fn content_type(codec: Codec) -> &'static str {
    match codec {
        Codec::Proto => PROTO,
        #[cfg(feature = "json")]
        Codec::Json => JSON,
    }
}

fn media(value: Option<&str>) -> Result<Codec, ProtocolError> {
    if has_media(value, PROTO) || has_media(value, "application/grpc-web") {
        return Ok(Codec::Proto);
    }
    #[cfg(feature = "json")]
    if has_media(value, JSON) {
        return Ok(Codec::Json);
    }
    Err(ProtocolError::ContentType)
}

fn check_identity(fields: &[Header<'_>]) -> Result<(), ProtocolError> {
    check_encoding(fields, "content-encoding")
}

/// Request headers for one binary gRPC-Web POST, for HTTP and Fetch adapters.
pub struct RequestHeaders<'a> {
    media: &'static str,
    timeout: Option<String>,
    fields: Vec<Header<'a>>,
}

impl<'a> RequestHeaders<'a> {
    /// Translate generated request fields to gRPC-Web.
    pub fn new(
        codec: Codec,
        timeout: Option<Timeout>,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Self {
        let mut fields: Vec<_> = fields
            .filter_map(|field| {
                grpc_header(field).or_else(|| (!grpc_status::reserved(field.name)).then_some(field))
            })
            .collect();
        if !fields
            .iter()
            .any(|field| field.name == "grpc-accept-encoding")
        {
            fields.push(Header::new("grpc-accept-encoding", b"identity"));
        }
        Self {
            media: content_type(codec),
            timeout: timeout.map(grpc_status::format_timeout),
            fields,
        }
    }

    /// The actual wire headers, including the translated deadline.
    pub fn iter(&self) -> impl Iterator<Item = Header<'_>> {
        [
            Header::new("content-type", self.media.as_bytes()),
            Header::new("x-grpc-web", b"1"),
        ]
        .into_iter()
        .chain(
            self.timeout
                .as_ref()
                .map(|value| Header::new(grpc_status::TIMEOUT, value.as_bytes())),
        )
        .chain(self.fields.iter().copied())
    }
}

pub(crate) struct ResponseHead {
    pub(crate) headers: Metadata,
    pub(crate) terminal: Option<Result<EndStream, StatusError>>,
}

pub(crate) fn response_head(
    status: u16,
    fields: &[Header<'_>],
    codec: Codec,
    limits: &Limits,
) -> Result<ResponseHead, ProtocolError> {
    limits.check_headers(fields.iter().copied())?;
    check_identity(fields)?;
    if status == 200 && media(header(fields, "content-type")?)? != codec {
        return Err(ProtocolError::UnexpectedCodec);
    }
    let headers = grpc_status::metadata(fields, false)?;
    let terminal = (status == 200
        && fields
            .iter()
            .any(|field| field.name.eq_ignore_ascii_case(grpc_status::STATUS)))
    .then(|| grpc_status::decode_status(fields, limits));
    Ok(ResponseHead { headers, terminal })
}

pub(crate) fn trailer_limit(limits: &Limits) -> usize {
    limits
        .max_header_bytes
        .saturating_add(limits.max_header_count.saturating_mul(4))
}

pub(crate) fn decode_trailer(payload: &[u8], limits: &Limits) -> Result<EndStream, StatusError> {
    let mut fields = Vec::new();
    for line in payload.split_inclusive(|byte| *byte == b'\n') {
        if fields.len() >= limits.max_header_count {
            return Err(MetadataError::Limit.into());
        }
        let line = line.strip_suffix(b"\r\n").unwrap_or(line);
        let colon = line
            .iter()
            .position(|&byte| byte == b':')
            .ok_or(StatusError::Invalid)?;
        let name = str::from_utf8(&line[..colon]).map_err(|_| StatusError::Invalid)?;
        let value = &line[colon + 1..];
        if name.is_empty()
            || !name.bytes().all(|byte| {
                byte.is_ascii_alphabetic()
                    || byte.is_ascii_digit()
                    || b"!#$%&'*+-.^_`|~".contains(&byte)
            })
            || !value
                .iter()
                .all(|&byte| byte == b'\t' || (b' '..=b'~').contains(&byte))
        {
            return Err(StatusError::Invalid);
        }
        fields.push(Header::new(name, value.trim_ascii()));
    }
    limits.check_headers(fields.iter().copied())?;
    grpc_status::decode_status(&fields, limits)
}

/// A request rejected before generated dispatch.
#[derive(Debug, thiserror::Error)]
#[error("gRPC-Web request rejected with HTTP {http_status}")]
pub struct Rejection {
    http_status: u16,
    codec: Codec,
    code: Option<Code>,
}

impl Rejection {
    fn media() -> Self {
        Self {
            http_status: 415,
            codec: Codec::Proto,
            code: None,
        }
    }

    fn status(codec: Codec, code: Code) -> Self {
        Self {
            http_status: 200,
            codec,
            code: Some(code),
        }
    }

    /// Send the wire rejection without invoking an RPC handler.
    pub async fn respond<W: ResponseSink>(
        self,
        output: W,
        limits: &Limits,
    ) -> Result<(), CallError<W::Error>> {
        let mut response = Response::new(output, self.codec);
        if let Some(code) = self.code {
            let end = EndStream {
                error: Some(Status::new(code)),
                ..EndStream::default()
            };
            response.end(&end, limits).await
        } else {
            response.empty(self.http_status).await
        }
    }
}

#[cfg(all(test, not(feature = "json")))]
#[path = "grpc_web/tests.rs"]
mod tests;
