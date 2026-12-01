use alloc::{
    string::{String, ToString},
    vec::Vec,
};
use core::{future::Future, ops::AsyncFnOnce};

use buffa::{DecodeError, HasMessageView, Message, SizeCache, ViewEncode};

#[cfg(feature = "json")]
use super::JsonError;
use super::{Codec, Decoded, GetConfig, GetError, GetLimits, Method, ProtocolError, Response, get};
use crate::{
    Code, Header, Limits, Metadata, MetadataError, MiddlewareError, ReplyMetadata, RequestContext,
    Status, Timeout, binary,
    compression::{CompressionConfig, CompressionError, Encoding, IDENTITY},
    metadata::{reserved, validate_custom},
    protocol::{JSON, PROTO, check_encoding, check_path, header, request_timeout},
    transport::{BodyError, BodyRead},
};

/// Typed middleware around a generated unary handler.
#[allow(async_fn_in_trait)]
pub trait Interceptor {
    /// Inspect the decoded request, call the next handler, or return a failure.
    ///
    /// Pass a prepared request with updated context to `next` to lend typed
    /// application extensions to the downstream handler.
    async fn intercept<'body, In: HasMessageView, Out: Message>(
        &self,
        request: &Request<'_>,
        message: Decoded<'body, In>,
        next: impl AsyncFnOnce(
            &Request<'_>,
            Decoded<'body, In>,
        ) -> Result<Response<Out>, MiddlewareError>,
    ) -> Result<Response<Out>, MiddlewareError>;
}

/// The wire reply and any local failure from opt-in unary interception.
pub struct InterceptedResponse<'out> {
    /// Bounded reply ready to send to the peer.
    pub reply: WireResponse<'out>,
    /// Original cause when middleware supplied an error status.
    pub failure: Option<MiddlewareError>,
}

/// A unary reply that can reuse borrowed storage.
pub enum Payload<'a, M: HasMessageView> {
    /// Encode an owned message using the request's codec.
    Owned(M),
    /// Encode a protobuf view directly into response scratch.
    Borrowed(M::View<'a>),
    /// Copy an already encoded bare message into response scratch.
    ///
    /// The handler is responsible for supplying a valid encoding of `M`.
    PreEncoded {
        /// Codec of the supplied bytes. It must match the request's codec.
        codec: Codec,
        /// Encoded message bytes.
        bytes: &'a [u8],
    },
}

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
    codec: Codec,
    is_get: bool,
    decode: Encoding,
    encode: Encoding,
    context: Option<&'a RequestContext<'a>>,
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
        Self::prepare_with_compression(method, path, headers, limits, &IDENTITY)
    }

    /// Prepare a unary POST with the endpoint's compression configuration.
    pub fn prepare_with_compression(
        method: &str,
        path: &'a str,
        headers: &'a [Header<'a>],
        limits: &'a Limits,
        compression: &CompressionConfig,
    ) -> Result<Self, RequestError> {
        if method != "POST" {
            return Err(RequestError::Method);
        }
        let mut request = Self::prepare_fields(path, headers, limits, false, || {
            Codec::from_content_type(header(headers, "content-type")?)
        })?;
        (request.decode, request.encode) =
            compression.prepare(headers, "content-encoding", "accept-encoding")?;
        Ok(request)
    }

    /// Prepare a protobuf request with framing and wire headers handled by its adapter.
    ///
    /// # Errors
    /// Returns an invalid method, path, metadata, or expired timeout.
    pub fn prepare_framed(
        method: &str,
        path: &'a str,
        headers: &'a [Header<'a>],
        timeout: Option<Timeout>,
        limits: &'a Limits,
    ) -> Result<Self, RequestError> {
        if method != "POST" {
            return Err(RequestError::Method);
        }
        check_path(path)?;
        limits
            .check_headers(headers.iter().copied())
            .map_err(ProtocolError::from)?;
        Self::from_validated_head(path, headers, limits, false, Codec::Proto, timeout)
    }

    #[cfg(feature = "grpc-web")]
    pub(crate) fn prepare_framed_with_codec(
        path: &'a str,
        headers: &'a [Header<'a>],
        timeout: Option<Timeout>,
        limits: &'a Limits,
        codec: Codec,
    ) -> Result<Self, RequestError> {
        Self::from_validated_head(path, headers, limits, false, codec, timeout)
    }

    /// Prepare a cacheable GET and decode its query message into caller storage.
    ///
    /// Use [`Self::decode`] or generated dispatch to enforce the procedure's
    /// idempotency declaration after routing.
    ///
    /// # Errors
    ///
    /// Returns a request error for malformed query data, unsupported codecs,
    /// invalid metadata, an elapsed deadline, or an exceeded limit.
    pub fn prepare_get<'body>(
        target: &'a str,
        headers: &'a [Header<'a>],
        limits: &'a Limits,
        bounds: GetLimits,
        scratch: &'body mut [u8],
    ) -> Result<(Self, &'body [u8]), RequestError> {
        Self::prepare_get_with_config(
            target,
            headers,
            limits,
            GetConfig::identity(bounds),
            scratch,
        )
    }

    /// Prepare a GET with optional compression and expand its message into caller storage.
    ///
    /// # Errors
    ///
    /// Returns a request error for malformed query data, unsupported codecs,
    /// invalid metadata, an elapsed deadline, or an exceeded limit.
    pub fn prepare_get_with_config<'body>(
        target: &'a str,
        headers: &'a [Header<'a>],
        limits: &'a Limits,
        mut config: GetConfig<'_>,
        scratch: &'body mut [u8],
    ) -> Result<(Self, &'body [u8]), RequestError> {
        config.limits.max_message_bytes = config
            .limits
            .max_message_bytes
            .min(limits.max_request_bytes);
        let (path, codec, coding, body) = get::decode_target(target, scratch, config)?;
        let mut request = Self::prepare_fields(path, headers, limits, true, || Ok(codec))?;
        if config.compression.accept_encoding() != "identity" {
            request.encode = config
                .compression
                .negotiate(header(headers, "accept-encoding")?, coding);
        }
        Ok((request, body))
    }

    fn prepare_fields(
        path: &'a str,
        headers: &'a [Header<'a>],
        limits: &'a Limits,
        is_get: bool,
        codec: impl FnOnce() -> Result<Codec, ProtocolError>,
    ) -> Result<Self, RequestError> {
        check_path(path)?;
        limits
            .check_headers(headers.iter().copied())
            .map_err(ProtocolError::from)?;
        let codec = codec()?;
        if is_get {
            check_encoding(headers, "content-encoding")?;
        }
        let timeout = request_timeout(headers)?;
        Self::from_validated_head(path, headers, limits, is_get, codec, timeout)
    }

    fn from_validated_head(
        path: &'a str,
        headers: &'a [Header<'a>],
        limits: &'a Limits,
        is_get: bool,
        codec: Codec,
        timeout: Option<Timeout>,
    ) -> Result<Self, RequestError> {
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
            codec,
            is_get,
            context: None,
            decode: Encoding::IDENTITY,
            encode: Encoding::IDENTITY,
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

    /// Attach borrowed application context to this prepared request.
    #[must_use]
    pub const fn with_context(mut self, context: &'a RequestContext<'a>) -> Self {
        self.context = Some(context);
        self
    }

    /// The application context attached by the adapter, if any.
    pub const fn context(&self) -> Option<&'a RequestContext<'a>> {
        self.context
    }

    /// The endpoint limits that were applied during preparation.
    pub const fn limits(&self) -> &'a Limits {
        self.limits
    }

    /// Codec negotiated for the request and the successful response.
    pub const fn codec(&self) -> Codec {
        self.codec
    }

    /// Whether the request payload came from a Connect GET query.
    pub const fn is_get(&self) -> bool {
        self.is_get
    }

    /// The HTTP authority supplied by the adapter as the `Host` header.
    pub fn authority(&self) -> Option<&'a [u8]> {
        self.headers
            .iter()
            .find(|field| field.name.eq_ignore_ascii_case("host"))
            .map(|field| field.value)
    }

    /// Iterate over the request's custom metadata.
    pub fn metadata(&self) -> impl Iterator<Item = Header<'a>> {
        self.headers
            .iter()
            .copied()
            .filter(|field| !reserved(field.name))
    }

    /// Apply a head-only interceptor before reading the body.
    ///
    /// Send the returned response on rejection. Read and dispatch the request
    /// only when this returns `None`.
    ///
    /// # Errors
    /// Returns a local header budget failure when preparing the rejection.
    pub fn intercept_head<'out>(
        &self,
        intercept: impl FnOnce(&Self) -> Result<(), Status>,
        output: &'out mut [u8],
    ) -> Result<Option<WireResponse<'out>>, ResponseError> {
        let Err(status) = intercept(self) else {
            return Ok(None);
        };
        let response = WireResponse::error(
            status.code.http_status(),
            &status,
            self.limits,
            output,
            Metadata::default(),
        );
        self.limits.check_headers(response.headers())?;
        Ok(Some(response))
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
        let length = self
            .decode
            .read_bare(reader, output, self.limits.max_request_bytes)
            .await?;
        Ok(&output[..length])
    }

    /// Response coding negotiated from the request head.
    pub const fn response_encoding(&self) -> Encoding {
        self.encode
    }

    /// Decode the complete request body with the procedure's codec.
    ///
    /// # Errors
    ///
    /// Returns a wire limit, unavailable codec, or message decode failure.
    pub fn decode<'body, M: HasMessageView, Out>(
        &self,
        _method: &Method<M, Out>,
        body: &'body [u8],
    ) -> Result<Decoded<'body, M>, RequestError> {
        if self.is_get && !_method.allows_get() {
            return Err(GetError::Ineligible.into());
        }
        if body.len() > self.limits.max_request_bytes {
            return Err(RequestError::BodyLimit);
        }
        match self.codec {
            Codec::Proto => Ok(Decoded::Binary(binary::decode::<M>(
                body,
                &self.limits.decode,
            )?)),
            #[cfg(feature = "json")]
            Codec::Json => Ok(Decoded::Json(
                _method
                    .json_request
                    .as_ref()
                    .ok_or(JsonError::Unavailable)?
                    .decode(body)?,
            )),
        }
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
        method: &Method<In, Out>,
        body: &'body [u8],
        output: &'out mut [u8],
        cache: &mut SizeCache,
        handler: impl FnOnce(Decoded<'body, In>) -> F,
    ) -> Result<WireResponse<'out>, ResponseError>
    where
        F: Future<Output = Response<Out>>,
    {
        let message = match self.decode(method, body) {
            Ok(message) => message,
            Err(error) => return error.reply(self.limits, output),
        };
        self.encode_response(method, handler(message).await, output, cache)
    }

    /// Invoke a typed handler and prepare its response for a framing adapter.
    ///
    /// # Errors
    /// Returns a local encoding failure. Request decoding failures produce a typed status.
    pub async fn handle_prepared<'body, 'out, In: HasMessageView, Out: Message, F>(
        &self,
        method: &Method<In, Out>,
        body: &'body [u8],
        output: &'out mut [u8],
        cache: &mut SizeCache,
        handler: impl FnOnce(Decoded<'body, In>) -> F,
    ) -> Result<PreparedReply<'out>, ResponseError>
    where
        F: Future<Output = Response<Out>>,
    {
        let message = match self.decode(method, body) {
            Ok(message) => message,
            Err(error) => return Ok(PreparedReply::error(error.status())),
        };
        let response = handler(message).await;
        let message = match response.message {
            Ok(message) => {
                let length = self.encode_owned(method, &message, output, cache)?;
                Ok(&output[..length])
            }
            Err(status) => Err(status),
        };
        Ok(PreparedReply {
            message,
            metadata: response.metadata,
        })
    }

    /// Run a typed interceptor around the decoded handler and encode its reply.
    ///
    /// # Errors
    /// Returns a local failure encoding the result or its response headers.
    /// Middleware failures produce their public status and are returned alongside it.
    pub async fn handle_intercepted<'body, 'out, In: HasMessageView, Out: Message>(
        &self,
        method: &Method<In, Out>,
        body: &'body [u8],
        output: &'out mut [u8],
        cache: &mut SizeCache,
        interceptor: &impl Interceptor,
        handler: impl AsyncFnOnce(&Request<'_>, Decoded<'body, In>) -> Response<Out>,
    ) -> Result<InterceptedResponse<'out>, ResponseError> {
        let message = match self.decode(method, body) {
            Ok(message) => message,
            Err(error) => {
                return Ok(InterceptedResponse {
                    reply: error.reply(self.limits, output)?,
                    failure: None,
                });
            }
        };
        let (response, failure) = match interceptor
            .intercept(self, message, async |request, message| {
                Ok(handler(request, message).await)
            })
            .await
        {
            Ok(response) => (response, None),
            Err(error) => (Response::error(error.status().clone()), Some(error)),
        };
        Ok(InterceptedResponse {
            reply: self.encode_response(method, response, output, cache)?,
            failure,
        })
    }

    fn encode_response<'out, In, Out: Message>(
        &self,
        method: &Method<In, Out>,
        response: Response<Out>,
        output: &'out mut [u8],
        cache: &mut SizeCache,
    ) -> Result<WireResponse<'out>, ResponseError> {
        response.encode_with(
            self.limits,
            output,
            self.codec.content_type(),
            |message, output| self.encode_owned(method, message, output, cache),
        )
    }

    /// Invoke a handler that can return an owned, borrowed, or pre-encoded payload.
    ///
    /// A borrowed view requires protobuf. A pre-encoded payload must use the
    /// negotiated codec and fit both the wire limit and the supplied output.
    ///
    /// # Errors
    ///
    /// Returns a local encoding or header failure before producing a wire response.
    pub async fn handle_payload<'body, 'out, In: HasMessageView, Out: HasMessageView, F>(
        &self,
        method: &Method<In, Out>,
        body: &'body [u8],
        output: &'out mut [u8],
        cache: &mut SizeCache,
        handler: impl FnOnce(Decoded<'body, In>) -> F,
    ) -> Result<WireResponse<'out>, ResponseError>
    where
        F: Future<Output = Response<Payload<'body, Out>>>,
        Out::View<'body>: ViewEncode<'body>,
    {
        let message = match self.decode(method, body) {
            Ok(message) => message,
            Err(error) => return error.reply(self.limits, output),
        };
        handler(message).await.encode_with(
            self.limits,
            output,
            self.codec.content_type(),
            |payload, output| match payload {
                Payload::Owned(message) => self.encode_owned(method, message, output, cache),
                Payload::Borrowed(view) => {
                    self.check_payload_codec(Codec::Proto)?;
                    Ok(binary::encode_view(
                        view,
                        output,
                        self.limits.max_response_bytes,
                        cache,
                    )?)
                }
                Payload::PreEncoded { codec, bytes } => {
                    self.check_payload_codec(*codec)?;
                    let needed = bytes.len();
                    let limit = self.limits.max_response_bytes;
                    if needed > limit {
                        return Err(binary::EncodeError::WireLimit { needed, limit }.into());
                    }
                    let capacity = output.len();
                    output
                        .get_mut(..needed)
                        .ok_or(binary::EncodeError::OutputTooSmall { needed, capacity })?
                        .copy_from_slice(bytes);
                    Ok(needed)
                }
            },
        )
    }

    fn check_payload_codec(&self, actual: Codec) -> Result<(), ResponseError> {
        if self.codec != actual {
            return Err(ResponseError::PayloadCodec {
                expected: self.codec,
                actual,
            });
        }
        Ok(())
    }

    fn encode_owned<In, Out: Message>(
        &self,
        _method: &Method<In, Out>,
        message: &Out,
        output: &mut [u8],
        cache: &mut SizeCache,
    ) -> Result<usize, ResponseError> {
        match self.codec {
            Codec::Proto => Ok(binary::encode(
                message,
                output,
                self.limits.max_response_bytes,
                cache,
            )?),
            #[cfg(feature = "json")]
            Codec::Json => Ok(_method
                .json_response
                .as_ref()
                .ok_or(JsonError::Unavailable)?
                .encode(message, output, self.limits.max_response_bytes)?),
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
    /// A Connect GET request was rejected.
    #[error(transparent)]
    Get(#[from] GetError),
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
    /// A ProtoJSON codec or message decode failure.
    #[cfg(feature = "json")]
    #[error(transparent)]
    Json(#[from] JsonError),
}

impl RequestError {
    fn wire_code(&self) -> (Option<Code>, u16) {
        match self {
            Self::Method | Self::Get(GetError::Ineligible) => (None, 405),
            Self::Get(GetError::TargetLimit { .. }) => (None, 414),
            Self::Protocol(ProtocolError::ContentType) => (None, 415),
            Self::Procedure => (Some(Code::Unimplemented), 404),
            Self::Protocol(ProtocolError::Encoding) => (Some(Code::Unimplemented), 501),
            Self::Deadline => (Some(Code::DeadlineExceeded), 504),
            #[cfg(feature = "json")]
            Self::Json(JsonError::Unavailable) => (None, 415),
            #[cfg(feature = "json")]
            Self::Json(_) => (Some(Code::InvalidArgument), 400),
            Self::BodyLimit
            | Self::Protocol(ProtocolError::Metadata(MetadataError::Limit))
            | Self::Decode(
                DecodeError::MessageTooLarge
                | DecodeError::RecursionLimitExceeded
                | DecodeError::ElementMemoryLimitExceeded
                | DecodeError::UnknownFieldLimitExceeded,
            ) => (Some(Code::ResourceExhausted), 429),
            Self::Protocol(_) | Self::Decode(_) | Self::Get(_) => {
                (Some(Code::InvalidArgument), 400)
            }
        }
    }

    /// Represent the rejection as a typed status for a framed reply.
    pub fn status(&self) -> Status {
        let (code, _) = self.wire_code();
        let mut status = Status::new(code.unwrap_or(Code::InvalidArgument));
        status.message = Some(self.to_string());
        status
    }

    /// Encode the rejection as an HTTP response, with JSON for Connect errors.
    ///
    /// # Errors
    /// Returns an error if the required headers exceed their limits.
    pub fn reply<'a>(
        &self,
        limits: &Limits,
        output: &'a mut [u8],
    ) -> Result<WireResponse<'a>, ResponseError> {
        let (code, http) = self.wire_code();
        let response = if let Some(code) = code {
            let mut status = Status::new(code);
            status.message = Some(self.to_string());
            WireResponse::error(http, &status, limits, output, Metadata::default())
        } else {
            WireResponse {
                status: http,
                body: &[],
                media: None,
                metadata: Metadata::default(),
                allow_post: matches!(self, Self::Method | Self::Get(GetError::Ineligible)),
                compressed: None,
                accept_encoding: None,
            }
        };
        limits.check_headers(response.headers())?;
        Ok(response)
    }
}

/// A unary result with its encoded message or typed status and separate metadata.
pub struct PreparedReply<'a> {
    /// The bare encoded message or the handler's typed status.
    pub message: Result<&'a [u8], Status>,
    /// Leading and trailing response metadata.
    pub metadata: ReplyMetadata,
}

impl PreparedReply<'_> {
    /// Construct an error reply without application metadata.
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
        self.encode_with(limits, output, PROTO, |message, output| {
            Ok(binary::encode(
                message,
                output,
                limits.max_response_bytes,
                cache,
            )?)
        })
    }
}

impl<M> Response<M> {
    fn encode_with<'a>(
        self,
        limits: &Limits,
        output: &'a mut [u8],
        media: &'static str,
        encode: impl FnOnce(&M, &mut [u8]) -> Result<usize, ResponseError>,
    ) -> Result<WireResponse<'a>, ResponseError> {
        let metadata = self.metadata.into_unary_headers();
        let response = match self.message {
            Ok(message) => {
                let mut response = WireResponse {
                    status: 200,
                    body: &[],
                    media: Some(media),
                    metadata,
                    allow_post: false,
                    compressed: None,
                    accept_encoding: None,
                };
                limits.check_headers(response.headers())?;
                let written = encode(&message, output)?;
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
    /// The reply could not be compressed within its limit.
    #[error(transparent)]
    Compression(#[from] CompressionError),
    /// The response does not fit the header budget.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// The response does not fit the body or caller storage budget.
    #[error(transparent)]
    Encode(#[from] binary::EncodeError),
    /// The selected reply payload uses a codec different from the negotiated codec.
    #[error("reply payload uses {actual:?}, expected {expected:?}")]
    PayloadCodec {
        /// The negotiated codec.
        expected: Codec,
        /// The codec used by the handler's reply.
        actual: Codec,
    },
    /// The response could not be serialized as ProtoJSON within its limits.
    #[cfg(feature = "json")]
    #[error(transparent)]
    Json(#[from] JsonError),
}

/// An encoded response for the server adapter to send.
pub struct WireResponse<'a> {
    /// HTTP status.
    pub status: u16,
    /// Complete unary HTTP body.
    pub body: &'a [u8],
    media: Option<&'static str>,
    metadata: Metadata,
    allow_post: bool,
    compressed: Option<(&'static str, Vec<u8>)>,
    accept_encoding: Option<String>,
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
            media: (length != 0).then_some(JSON),
            metadata,
            allow_post: false,
            compressed: None,
            accept_encoding: None,
        }
    }

    /// The response's content type, if present.
    pub const fn content_type(&self) -> Option<&'static str> {
        self.media
    }

    /// Apply the negotiated coding before emitting the response head.
    pub fn compress(
        mut self,
        config: &CompressionConfig,
        encoding: Encoding,
        limits: &Limits,
    ) -> Result<Self, ResponseError> {
        if !self.body.is_empty()
            && let Some(bytes) = encoding.compress(self.body)?
        {
            self.compressed = encoding.name().map(|name| (name, bytes));
        }
        let accepted = config.accept_encoding();
        if accepted != "identity" {
            self.accept_encoding = Some(accepted.into());
        }
        limits.check_headers(self.headers())?;
        Ok(self)
    }

    /// Apply GET response coding and merge `Accept-Encoding` into `Vary`
    /// when the endpoint supports compression.
    ///
    /// # Errors
    ///
    /// Returns a compression or response header budget failure.
    pub fn compress_get(
        mut self,
        config: &CompressionConfig,
        encoding: Encoding,
        limits: &Limits,
    ) -> Result<Self, ResponseError> {
        if config.accept_encoding() != "identity" {
            self.metadata.vary_accept_encoding()?;
        }
        self.compress(config, encoding, limits)
    }

    /// HTTP body after the negotiated coding has been applied.
    pub fn wire_body(&self) -> &[u8] {
        self.compressed
            .as_ref()
            .map_or(self.body, |(_, bytes)| bytes)
    }

    /// HTTP fields to send, including prefixed trailing metadata.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        self.media
            .map(|media| Header::new("content-type", media.as_bytes()))
            .into_iter()
            .chain(core::iter::once(Header::new(
                "accept-encoding",
                self.accept_encoding
                    .as_deref()
                    .unwrap_or("identity")
                    .as_bytes(),
            )))
            .chain(
                self.compressed
                    .as_ref()
                    .map(|(name, _)| Header::new("content-encoding", name.as_bytes())),
            )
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
    const ECHO: Method<StringValue, StringValue> = Method::new(PATH);
    const EMPTY: Method<Empty, Empty> = Method::new(PATH);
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
        let reply = ready(request.handle(
            &ECHO,
            body,
            &mut outgoing,
            &mut SizeCache::new(),
            async |message| {
                let view = message.view().unwrap();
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
        let response = err.reply(&limits, &mut out).unwrap();
        assert_eq!(response.status, 415);
        assert!(response.body.is_empty());
        assert_eq!(response.content_type(), None);
        let err = Request::prepare("GET", PATH, PROTO_HEADERS, &limits).unwrap_err();
        let response = err.reply(&limits, &mut out).unwrap();
        assert_eq!(response.status, 405);
        assert!(response.body.is_empty());
        assert!(
            response
                .headers()
                .any(|header| header == Header::new("allow", b"POST"))
        );
        let response = RequestError::Procedure.reply(&limits, &mut out).unwrap();
        assert_eq!(response.status, 404);
        assert_eq!(
            serde_json::from_slice::<Status>(response.body)
                .unwrap()
                .code,
            Code::Unimplemented
        );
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
            request.decode(&EMPTY, b"123"),
            Err(RequestError::BodyLimit)
        ));
        assert!(matches!(
            request.decode(&ECHO, b"\x0a\xff"),
            Err(RequestError::Decode(_))
        ));
        let empty =
            ready(
                request.handle(&EMPTY, b"", &mut [], &mut SizeCache::new(), async |_| {
                    Response::ok(Empty::default())
                }),
            )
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
        assert_eq!(reply.content_type(), None);
    }
}
