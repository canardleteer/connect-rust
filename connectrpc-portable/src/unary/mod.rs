//! Transport-neutral unary Connect POSTs.

mod client;
mod server;

use core::marker::PhantomData;

use crate::{Header, MetadataError};

pub use client::{
    CallError, CallOptions, Client, ClientBuffers, ClientTransport, RemoteError, Reply,
    ResponseReceiver, WireRequest,
};
pub use server::{Request, RequestError, Response, ResponseError, WireResponse};

const PROTO: &str = "application/proto";
const JSON: &str = "application/json";

/// A generated procedure path and its request and response types.
pub struct Method<Request, Response> {
    path: &'static str,
    messages: PhantomData<fn(Request) -> Response>,
}

impl<Request, Response> Method<Request, Response> {
    /// Construct a descriptor with a case-sensitive HTTP procedure path.
    pub const fn new(path: &'static str) -> Self {
        Self {
            path,
            messages: PhantomData,
        }
    }

    /// The HTTP request path, including its leading slash.
    pub const fn path(&self) -> &'static str {
        self.path
    }
}

/// Invalid unary headers, procedure path, or adapter state.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProtocolError {
    /// The path is unsuitable for a Connect POST.
    #[error("invalid Connect procedure path")]
    Path,
    /// The message's content type is unsupported.
    #[error("unsupported Connect content type")]
    ContentType,
    /// The content encoding is unsupported.
    #[error("supported content encoding: identity")]
    Encoding,
    /// A singleton protocol header is malformed or repeated.
    #[error("invalid {0} header")]
    Header(&'static str),
    /// A metadata syntax or limit failure.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// The adapter supplied an incomplete response or supplied it out of order.
    #[error("expected exactly one unary response head followed by a complete body")]
    ResponseState,
}

fn check_path(path: &str) -> Result<(), ProtocolError> {
    if !path.starts_with('/')
        || !path
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'?' | b'#'))
    {
        return Err(ProtocolError::Path);
    }
    Ok(())
}

fn header<'a>(
    headers: &[Header<'a>],
    name: &'static str,
) -> Result<Option<&'a str>, ProtocolError> {
    let mut matches = headers
        .iter()
        .filter(|field| field.name.eq_ignore_ascii_case(name));
    let value = matches
        .next()
        .map(|field| core::str::from_utf8(field.value).map_err(|_| ProtocolError::Header(name)))
        .transpose()?;
    if matches.next().is_some() {
        return Err(ProtocolError::Header(name));
    }
    Ok(value.map(str::trim_ascii))
}

fn check_identity(headers: &[Header<'_>]) -> Result<(), ProtocolError> {
    if let Some(encoding) = header(headers, "content-encoding")?
        && !encoding.eq_ignore_ascii_case("identity")
    {
        return Err(ProtocolError::Encoding);
    }
    Ok(())
}

fn has_media(value: Option<&str>, media: &str) -> bool {
    value.is_some_and(|value| {
        let base = value.split(';').next().unwrap_or(value);
        base.trim_ascii().eq_ignore_ascii_case(media)
    })
}
