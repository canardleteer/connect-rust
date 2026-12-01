use core::marker::PhantomData;

#[cfg(feature = "json")]
use crate::codec::JsonCodec;
use crate::{Header, MetadataError, ReplyMetadata, Status, Timeout, codec::Codec};

pub(crate) const PROTO: &str = "application/proto";
pub(crate) const JSON: &str = "application/json";

/// Request metadata and an optional adapter deadline.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallOptions<'a> {
    /// Message codec used for the request and successful response.
    pub codec: Codec,
    /// Custom fields to send with the request.
    pub headers: &'a [Header<'a>],
    /// A finite budget for connecting, sending and receiving the response.
    pub timeout: Option<Timeout>,
}

/// An application result with leading and trailing metadata.
pub struct Response<M> {
    /// An owned reply or an error supplied by the handler.
    pub message: Result<M, Status>,
    /// Application metadata for either result.
    pub metadata: ReplyMetadata,
}

impl<M> Response<M> {
    /// Construct a success with empty metadata.
    pub fn ok(message: M) -> Self {
        Self {
            message: Ok(message),
            metadata: ReplyMetadata::default(),
        }
    }

    /// Construct a failure with empty metadata.
    pub fn error(status: Status) -> Self {
        Self {
            message: Err(status),
            metadata: ReplyMetadata::default(),
        }
    }
}

/// The number of request and response messages in a protobuf RPC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StreamType {
    /// One request and one response.
    Unary,
    /// A stream of requests and one response.
    ClientStream,
    /// One request and a stream of responses.
    ServerStream,
    /// A stream of requests and a stream of responses.
    BidiStream,
}

/// The idempotency contract declared by a protobuf method.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IdempotencyLevel {
    /// The method declares no recognized idempotency guarantee.
    #[default]
    Unknown,
    /// The method is read-only.
    NoSideEffects,
    /// Repeating the same request has the same intended effect.
    Idempotent,
}

/// A typed procedure path with optional protobuf method metadata.
pub struct Method<Request, Response> {
    path: &'static str,
    full_name: Option<&'static str>,
    stream_type: Option<StreamType>,
    idempotency_level: IdempotencyLevel,
    messages: PhantomData<fn(Request) -> Response>,
    #[cfg(feature = "json")]
    pub(crate) json_request: Option<JsonCodec<Request>>,
    #[cfg(feature = "json")]
    pub(crate) json_response: Option<JsonCodec<Response>>,
}

impl<Request, Response> Method<Request, Response> {
    /// Construct a descriptor with a case-sensitive HTTP procedure path.
    pub const fn new(path: &'static str) -> Self {
        Self {
            path,
            full_name: None,
            stream_type: None,
            idempotency_level: IdempotencyLevel::Unknown,
            messages: PhantomData,
            #[cfg(feature = "json")]
            json_request: None,
            #[cfg(feature = "json")]
            json_response: None,
        }
    }

    /// The HTTP request path, including its leading slash.
    pub const fn path(&self) -> &'static str {
        self.path
    }

    /// Attach the fully qualified protobuf method name and RPC shape.
    pub const fn with_descriptor(
        mut self,
        full_name: &'static str,
        stream_type: StreamType,
    ) -> Self {
        self.full_name = Some(full_name);
        self.stream_type = Some(stream_type);
        self
    }

    /// The protobuf method name, such as `example.v1.Echo.Ping`, when available.
    pub const fn full_name(&self) -> Option<&'static str> {
        self.full_name
    }

    /// The protobuf RPC shape, when available.
    pub const fn stream_type(&self) -> Option<StreamType> {
        self.stream_type
    }

    /// Attach the protobuf idempotency declaration to the descriptor.
    pub const fn with_idempotency_level(mut self, level: IdempotencyLevel) -> Self {
        self.idempotency_level = level;
        self
    }

    /// The declared idempotency level.
    pub const fn idempotency_level(&self) -> IdempotencyLevel {
        self.idempotency_level
    }

    /// Whether this descriptor explicitly declares a unary call with no side effects.
    #[cfg(feature = "unary")]
    pub const fn allows_get(&self) -> bool {
        matches!(self.stream_type, Some(StreamType::Unary))
            && matches!(self.idempotency_level, IdempotencyLevel::NoSideEffects)
    }
}

#[cfg(feature = "json")]
impl<Request, Response> Method<Request, Response>
where
    Request: serde::Serialize + serde::de::DeserializeOwned,
    Response: serde::Serialize + serde::de::DeserializeOwned,
{
    /// Attach the generated ProtoJSON codecs for this procedure.
    pub const fn with_json(mut self) -> Self {
        self.json_request = Some(JsonCodec::new());
        self.json_response = Some(JsonCodec::new());
        self
    }
}

/// Invalid Connect headers, procedure path, or adapter state.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProtocolError {
    /// The path is unsuitable for a Connect POST.
    #[error("invalid Connect procedure path")]
    Path,
    /// The message's content type is unsupported.
    #[error("unsupported Connect content type")]
    ContentType,
    /// The peer replied with a different supported codec.
    #[error("response codec differs from the request codec")]
    UnexpectedCodec,
    /// The content encoding is unsupported.
    #[error("supported content encoding: identity")]
    Encoding,
    /// A singleton protocol header is malformed or repeated.
    #[error("invalid {0} header")]
    Header(&'static str),
    /// A metadata syntax or limit failure.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// A gRPC-Web unary reply did not contain exactly one message.
    #[cfg(feature = "grpc-web")]
    #[error("unary gRPC-Web response requires exactly one message")]
    MessageCount,
    /// The adapter supplied an incomplete response or supplied it out of order.
    #[error("expected exactly one response head followed by its body")]
    ResponseState,
}

pub(crate) fn check_path(path: &str) -> Result<(), ProtocolError> {
    if !path.starts_with('/')
        || !path
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'?' | b'#'))
    {
        return Err(ProtocolError::Path);
    }
    Ok(())
}

pub(crate) fn header<'a>(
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

pub(crate) fn check_encoding(
    headers: &[Header<'_>],
    name: &'static str,
) -> Result<(), ProtocolError> {
    if let Some(encoding) = header(headers, name)?
        && !encoding.eq_ignore_ascii_case("identity")
    {
        return Err(ProtocolError::Encoding);
    }
    Ok(())
}

pub(crate) fn has_media(value: Option<&str>, media: &str) -> bool {
    value.is_some_and(|value| {
        let base = value.split(';').next().unwrap_or(value);
        base.trim_ascii().eq_ignore_ascii_case(media)
    })
}

pub(crate) fn request_timeout(headers: &[Header<'_>]) -> Result<Option<Timeout>, ProtocolError> {
    if header(headers, "connect-protocol-version")?.is_some_and(|value| value != "1") {
        return Err(ProtocolError::Header("connect-protocol-version"));
    }
    header(headers, "connect-timeout-ms")?
        .map(str::parse::<Timeout>)
        .transpose()
        .map_err(|_| ProtocolError::Header("connect-timeout-ms"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn method_descriptor_preserves_the_case_sensitive_path() {
        const ROUTE: &str = "/example.v1.Echo/Ping";
        let path_only = Method::<(), ()>::new(ROUTE);
        assert_eq!(path_only.path(), ROUTE);
        assert_eq!(path_only.full_name(), None);
        assert_eq!(path_only.stream_type(), None);
        assert_eq!(path_only.idempotency_level(), IdempotencyLevel::Unknown);

        let described = path_only
            .with_descriptor("example.v1.Echo.Ping", StreamType::ServerStream)
            .with_idempotency_level(IdempotencyLevel::Idempotent);
        assert_eq!(described.path(), ROUTE);
        assert_eq!(described.full_name(), Some("example.v1.Echo.Ping"));
        assert_eq!(described.stream_type(), Some(StreamType::ServerStream));
        assert_eq!(described.idempotency_level(), IdempotencyLevel::Idempotent);
    }
}
