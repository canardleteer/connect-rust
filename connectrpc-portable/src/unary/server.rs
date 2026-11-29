use alloc::string::ToString;
use core::future::Future;

use buffa::{DecodeError, HasMessageView, Message, SizeCache};

use super::{JSON, PROTO, ProtocolError, check_identity, check_path, has_media, header};
use crate::{
    Code, Header, Limits, Metadata, MetadataError, ReplyMetadata, Status, Timeout, binary,
    metadata::{reserved, validate_custom},
    transport::{BodyError, BodyRead, read_body},
};

/// Validated unary request headers and the deadline budget.
///
/// An adapter can prepare these fields before reading the body. Enforce the
/// finite budget across body I/O and the handler future using the adapter's
/// executor. If the request ends before HTTP end-of-body, the adapter owns
/// connection cleanup.
#[derive(Clone, Copy, Debug)]
pub struct Request<'a> {
    path: &'a str,
    headers: &'a [Header<'a>],
    limits: &'a Limits,
    timeout: Option<Timeout>,
}

impl<'a> Request<'a> {
    /// Validate the request before reading any message bytes.
    ///
    /// # Errors
    ///
    /// Rejects invalid protocol headers, exceeded metadata limits, methods
    /// other than POST, and already expired calls.
    pub fn prepare(
        method: &str,
        path: &'a str,
        headers: &'a [Header<'a>],
        limits: &'a Limits,
    ) -> Result<Self, RequestError> {
        if method != "POST" {
            return Err(RequestError::Method);
        }
        check_path(path)?;
        limits
            .check_headers(headers.iter().copied())
            .map_err(ProtocolError::from)?;
        let content_type = header(headers, "content-type")?;
        if !has_media(content_type, PROTO) {
            return Err(ProtocolError::ContentType.into());
        }
        check_identity(headers)?;
        if header(headers, "connect-protocol-version")?.is_some_and(|value| value != "1") {
            return Err(ProtocolError::Header("connect-protocol-version").into());
        }
        let timeout = header(headers, "connect-timeout-ms")?
            .map(str::parse::<Timeout>)
            .transpose()
            .map_err(|_| ProtocolError::Header("connect-timeout-ms"))?;
        if timeout.is_some_and(|duration| duration.duration().is_zero()) {
            return Err(RequestError::Deadline);
        }
        for field in headers
            .iter()
            .copied()
            .filter(|field| !reserved(field.name))
        {
            validate_custom(field).map_err(ProtocolError::from)?;
        }
        Ok(Self {
            path,
            headers,
            limits,
            timeout,
        })
    }

    /// Case-sensitive incoming procedure path.
    pub const fn path(&self) -> &'a str {
        self.path
    }

    /// The timeout to enforce, if the caller sent one.
    pub const fn timeout(&self) -> Option<Timeout> {
        self.timeout
    }

    /// The endpoint limits that were applied during preparation.
    pub const fn limits(&self) -> &'a Limits {
        self.limits
    }

    /// Iterate over the request's custom metadata.
    pub fn metadata(&self) -> impl Iterator<Item = Header<'a>> {
        self.headers
            .iter()
            .copied()
            .filter(|field| !reserved(field.name))
    }

    /// Read one request body into contiguous caller storage.
    ///
    /// # Errors
    ///
    /// Returns a storage, wire limit, or transport failure.
    pub async fn read<'body, R: BodyRead>(
        &self,
        reader: &mut R,
        output: &'body mut [u8],
    ) -> Result<&'body [u8], BodyError<R::Error>> {
        let length = read_body(reader, output, self.limits.max_request_bytes).await?;
        Ok(&output[..length])
    }

    /// Decode the complete request body as a view tied to its storage.
    ///
    /// # Errors
    ///
    /// Returns a wire limit or protobuf decode failure.
    pub fn decode<'body, M: HasMessageView>(
        &self,
        body: &'body [u8],
    ) -> Result<M::View<'body>, RequestError> {
        if body.len() > self.limits.max_request_bytes {
            return Err(RequestError::BodyLimit);
        }
        Ok(binary::decode::<M>(body, &self.limits.decode)?)
    }

    /// Invoke one typed handler and encode the response in caller storage.
    ///
    /// Drive this future under the adapter's deadline. The handler future
    /// may borrow state from the adapter's task.
    ///
    /// # Errors
    ///
    /// Returns a local failure encoding the result or its response headers.
    pub async fn handle<'body, 'out, In: HasMessageView, Out: Message, F>(
        &self,
        body: &'body [u8],
        output: &'out mut [u8],
        cache: &mut SizeCache,
        handler: impl FnOnce(In::View<'body>) -> F,
    ) -> Result<WireResponse<'out>, ResponseError>
    where
        F: Future<Output = Response<Out>>,
    {
        match self.decode::<In>(body) {
            Ok(message) => handler(message).await.encode(self.limits, output, cache),
            Err(error) => error.reply(self.limits, output),
        }
    }
}

/// A request that must be rejected before invoking its handler.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RequestError {
    /// The adapter received an unsupported HTTP verb.
    #[error("unary Connect requires POST")]
    Method,
    /// A request header or the path was invalid.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// The procedure is absent from the server's method table.
    #[error("Connect procedure is not implemented")]
    Procedure,
    /// The adapter or wire timeout expired before execution.
    #[error("call deadline elapsed")]
    Deadline,
    /// The incoming body exceeds the configured wire limit.
    #[error("request exceeds the configured wire limit")]
    BodyLimit,
    /// Buffa rejected the request message.
    #[error(transparent)]
    Decode(#[from] DecodeError),
}

impl RequestError {
    /// Encode the rejection as an HTTP response with Connect JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if the required headers exceed their limits.
    pub fn reply<'a>(
        &self,
        limits: &Limits,
        output: &'a mut [u8],
    ) -> Result<WireResponse<'a>, ResponseError> {
        let (code, http) = match self {
            Self::Method => (Code::Unimplemented, 405),
            Self::Protocol(ProtocolError::ContentType) => (Code::InvalidArgument, 415),
            Self::Procedure | Self::Protocol(ProtocolError::Encoding) => (Code::Unimplemented, 501),
            Self::Deadline => (Code::DeadlineExceeded, 504),
            Self::BodyLimit
            | Self::Protocol(ProtocolError::Metadata(MetadataError::Limit))
            | Self::Decode(
                DecodeError::MessageTooLarge
                | DecodeError::RecursionLimitExceeded
                | DecodeError::ElementMemoryLimitExceeded
                | DecodeError::UnknownFieldLimitExceeded,
            ) => (Code::ResourceExhausted, 429),
            Self::Protocol(_) | Self::Decode(_) => (Code::InvalidArgument, 400),
        };
        let mut status = Status::new(code);
        status.message = Some(self.to_string());
        let mut response = WireResponse::error(http, &status, limits, output, Metadata::default());
        response.allow_post = matches!(self, Self::Method);
        limits.check_headers(response.headers())?;
        Ok(response)
    }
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

impl<M: Message> Response<M> {
    /// Encode a result as an HTTP response.
    ///
    /// # Errors
    ///
    /// Returns a metadata or encoding failure before sending any bytes.
    pub fn encode<'a>(
        self,
        limits: &Limits,
        output: &'a mut [u8],
        cache: &mut SizeCache,
    ) -> Result<WireResponse<'a>, ResponseError> {
        let metadata = self.metadata.into_unary_headers();
        let response = match self.message {
            Ok(message) => {
                let mut response = WireResponse {
                    status: 200,
                    body: &[],
                    media: PROTO,
                    metadata,
                    allow_post: false,
                };
                limits.check_headers(response.headers())?;
                let written = binary::encode(&message, output, limits.max_response_bytes, cache)?;
                response.body = &output[..written];
                return Ok(response);
            }
            Err(status) => {
                WireResponse::error(status.code.http_status(), &status, limits, output, metadata)
            }
        };
        limits.check_headers(response.headers())?;
        Ok(response)
    }
}

/// Local failure while encoding a unary response.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ResponseError {
    /// The response does not fit the header budget.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// The response does not fit the body or caller storage budget.
    #[error(transparent)]
    Encode(#[from] binary::EncodeError),
}

/// An encoded response for the server adapter to send.
pub struct WireResponse<'a> {
    /// HTTP status.
    pub status: u16,
    /// Complete unary HTTP body.
    pub body: &'a [u8],
    media: &'static str,
    metadata: Metadata,
    allow_post: bool,
}

impl<'a> WireResponse<'a> {
    fn error(
        http: u16,
        status: &Status,
        limits: &Limits,
        output: &'a mut [u8],
        metadata: Metadata,
    ) -> Self {
        let budget = limits.max_error_bytes.min(output.len());
        let fits = |status: &Status| {
            serde_json::to_vec(status)
                .ok()
                .filter(|bytes| bytes.len() <= budget)
        };
        let mut length = 0;
        // Connect permits an omitted body when even the code-only JSON cannot fit.
        if let Some(bytes) = fits(status).or_else(|| fits(&Status::new(status.code))) {
            length = bytes.len();
            output[..length].copy_from_slice(&bytes);
        }
        Self {
            status: http,
            body: &output[..length],
            media: JSON,
            metadata,
            allow_post: false,
        }
    }

    /// HTTP fields to send, including prefixed trailing metadata.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        [
            Header::new("content-type", self.media.as_bytes()),
            Header::new("accept-encoding", b"identity"),
        ]
        .into_iter()
        .chain(self.allow_post.then_some(Header::new("allow", b"POST")))
        .chain(self.metadata.iter())
    }
}

#[cfg(test)]
mod tests {
    use alloc::{rc::Rc, vec::Vec};
    use core::cell::Cell;

    use buffa_types::google::protobuf::{Empty, StringValue};

    use super::*;
    use crate::transport::tests::{Fragmented, ready};

    const PATH: &str = "/demo.Echo/Call";
    const PROTO_HEADERS: &[Header<'_>] = &[Header::new("content-type", b"application/proto")];

    #[test]
    fn serves_borrowed_requests_and_emits_trailing_metadata() {
        let limits = Limits {
            max_request_bytes: 7,
            max_response_bytes: 7,
            ..Limits::default()
        };
        let headers = [
            Header::new("Content-Type", b"Application/Proto; ignored=x"),
            Header::new("Connect-Timeout-Ms", b"50"),
            Header::new("call-bin", b"AQI="),
        ];
        let request = Request::prepare("POST", PATH, &headers, &limits).unwrap();
        assert_eq!(request.path(), PATH);
        assert_eq!(request.timeout().unwrap().duration().as_millis(), 50);
        assert_eq!(
            request.metadata().collect::<Vec<_>>(),
            [Header::new("call-bin", b"AQI=")]
        );

        let mut incoming = [0; 7];
        let body = ready(request.read(&mut Fragmented(b"\x0a\x05hello"), &mut incoming)).unwrap();
        let state = Rc::new(Cell::new(0));
        let mut outgoing = [0; 7];
        let reply = ready(request.handle::<StringValue, StringValue, _>(
            body,
            &mut outgoing,
            &mut SizeCache::new(),
            async |view| {
                assert_eq!(view.value.as_ptr(), body[2..].as_ptr());
                state.set(state.get() + 1);
                let mut reply = Response::ok(StringValue {
                    value: view.value.into(),
                    ..Default::default()
                });
                reply
                    .metadata
                    .trailers
                    .append_binary("reply-bin", &[1, 2])
                    .unwrap();
                reply
            },
        ))
        .unwrap();
        assert_eq!(state.get(), 1);
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, body);
        assert_eq!(
            reply.headers().last(),
            Some(Header::new("trailer-reply-bin", b"AQI"))
        );
    }

    #[test]
    fn rejects_unsupported_headers_before_reading() {
        let limits = Limits::default();
        let mut out = [0; 256];
        for (method, path, extra, code, http) in [
            ("GET", PATH, None, Code::Unimplemented, 405),
            ("POST", "bad path", None, Code::InvalidArgument, 400),
            (
                "POST",
                PATH,
                Some(Header::new("content-encoding", b"gzip")),
                Code::Unimplemented,
                501,
            ),
            (
                "POST",
                PATH,
                Some(Header::new("connect-protocol-version", b"2")),
                Code::InvalidArgument,
                400,
            ),
            (
                "POST",
                PATH,
                Some(Header::new("connect-timeout-ms", b"0")),
                Code::DeadlineExceeded,
                504,
            ),
            (
                "POST",
                PATH,
                Some(Header::new("connect-timeout-ms", b"10000000000")),
                Code::InvalidArgument,
                400,
            ),
        ] {
            let headers = PROTO_HEADERS
                .iter()
                .copied()
                .chain(extra)
                .collect::<Vec<_>>();
            let error = Request::prepare(method, path, &headers, &limits).unwrap_err();
            let response = error.reply(&limits, &mut out).unwrap();
            assert_eq!(response.status, http);
            assert_eq!(
                serde_json::from_slice::<Status>(response.body)
                    .unwrap()
                    .code,
                code
            );
            assert_eq!(
                response.headers().next(),
                Some(Header::new("content-type", b"application/json"))
            );
        }
        let metadata = [Header::new("content-type", b"text/plain")];
        let err = Request::prepare("POST", PATH, &metadata, &limits).unwrap_err();
        assert_eq!(err.reply(&limits, &mut out).unwrap().status, 415);
    }

    #[test]
    fn rejects_overlarge_bodies_and_accepts_empty_messages() {
        let limits = Limits {
            max_request_bytes: 2,
            max_response_bytes: 0,
            ..Limits::default()
        };
        let request = Request::prepare("POST", PATH, PROTO_HEADERS, &limits).unwrap();
        assert!(matches!(
            request.decode::<Empty>(b"123"),
            Err(RequestError::BodyLimit)
        ));
        assert!(matches!(
            request.decode::<StringValue>(b"\x0a\xff"),
            Err(RequestError::Decode(_))
        ));
        let empty = ready(request.handle::<Empty, Empty, _>(
            b"",
            &mut [],
            &mut SizeCache::new(),
            async |_| Response::ok(Empty::default()),
        ))
        .unwrap();
        assert_eq!(empty.status, 200);
        assert!(empty.body.is_empty());

        let mut out = [0; 64];
        let response = Response::ok(StringValue {
            value: "x".into(),
            ..Default::default()
        });
        assert!(matches!(
            response.encode(&limits, &mut out, &mut SizeCache::new()),
            Err(ResponseError::Encode(binary::EncodeError::WireLimit {
                limit: 0,
                ..
            }))
        ));
    }

    #[test]
    fn retains_error_code_when_full_json_cannot_fit() {
        let mut out = [0; 64];
        let mut status = Status::new(Code::Unavailable);
        status.message = Some("long optional error message".into());
        let limits = Limits {
            max_error_bytes: 22,
            ..Limits::default()
        };
        let reply = Response::<Empty>::error(status)
            .encode(&limits, &mut out, &mut SizeCache::new())
            .unwrap();
        assert_eq!(reply.status, 503);
        assert_eq!(reply.body, br#"{"code":"unavailable"}"#);
        let reply = Response::<Empty>::error(Status::new(Code::Unavailable))
            .encode(&limits, &mut out[..21], &mut SizeCache::new())
            .unwrap();
        assert_eq!(reply.status, 503);
        assert!(reply.body.is_empty());
    }
}
