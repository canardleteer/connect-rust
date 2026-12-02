use alloc::{string::String, string::ToString};
use core::ops::AsyncFnOnce;

use buffa::{DecodeError, HasMessageView, Message, SizeCache};

use super::{
    CallError, Codec, Decoded, Direction, EndStream, EnvelopeError, EnvelopeReader, EnvelopeWriter,
    Frame, MessageCodec, Method, ProtocolError, Response, State,
};
use crate::{
    Code, Header, Limits, Metadata, MetadataError, RequestContext, Status, Timeout,
    compression::{CompressionConfig, CompressionError, Encoding, IDENTITY},
    metadata::reserved,
    protocol::{JSON, check_encoding, check_path, header, request_timeout},
    transport::{BodyError, BodyRead, BodyWrite, TransportError, write_body},
};

/// A streaming POST with validated headers and an optional deadline.
pub struct Request<'a> {
    path: String,
    headers: Metadata,
    codec: Codec,
    timeout: Option<Timeout>,
    limits: &'a Limits,
    context: Option<&'a RequestContext<'a>>,
    message_flags_only: bool,
    decode: Encoding,
    encode: Encoding,
    accept_encoding: &'a str,
}

/// Typed middleware around generated streaming handlers.
///
/// Override the procedures the middleware handles. The defaults forward the
/// original readers and writers so calls retain their streaming behavior.
#[allow(async_fn_in_trait)]
pub trait Interceptor {
    /// Intercept a server-streaming call.
    async fn server_stream<'body, In: HasMessageView, Out: Message, T: ServerTransport>(
        &self,
        request: &Request<'_>,
        message: Decoded<'body, In>,
        responses: &mut ResponseWriter<'_, Out, T>,
        next: impl AsyncFnOnce(
            &Request<'_>,
            Decoded<'body, In>,
            &mut ResponseWriter<'_, Out, T>,
        ) -> Result<EndStream, CallError<<T as BodyRead>::Error>>,
    ) -> Result<EndStream, CallError<<T as BodyRead>::Error>> {
        next(request, message, responses).await
    }

    /// Intercept a client-streaming call.
    async fn client_stream<In: HasMessageView, Out: Message, T: ServerTransport>(
        &self,
        request: &Request<'_>,
        requests: &mut RequestStream<'_, In, T>,
        next: impl AsyncFnOnce(
            &Request<'_>,
            &mut RequestStream<'_, In, T>,
        ) -> Result<Response<Out>, CallError<<T as BodyRead>::Error>>,
    ) -> Result<Response<Out>, CallError<<T as BodyRead>::Error>> {
        next(request, requests).await
    }

    /// Intercept a bidirectional call.
    #[cfg(feature = "bidirectional")]
    async fn bidirectional<In: HasMessageView, Out: Message, R, W>(
        &self,
        request: &Request<'_>,
        requests: &mut RequestStream<'_, In, R>,
        responses: &mut ResponseWriter<'_, Out, W>,
        next: impl AsyncFnOnce(
            &Request<'_>,
            &mut RequestStream<'_, In, R>,
            &mut ResponseWriter<'_, Out, W>,
        ) -> Result<EndStream, CallError<R::Error>>,
    ) -> Result<EndStream, CallError<R::Error>>
    where
        R: BodyRead,
        W: ResponseTransport<Error = R::Error>,
    {
        next(request, requests, responses).await
    }
}

impl<'a> Request<'a> {
    /// Validate a streaming request head and retain its application metadata.
    ///
    /// # Errors
    ///
    /// Returns an HTTP method, media, metadata, timeout syntax, or other
    /// header failure before reading a message.
    pub fn prepare(
        method: &str,
        path: &str,
        headers: &[Header<'_>],
        limits: &'a Limits,
    ) -> Result<Self, RequestError> {
        Self::prepare_with_compression(method, path, headers, limits, &IDENTITY)
    }

    /// Validate a Connect streaming request and negotiate compression.
    pub fn prepare_with_compression(
        method: &str,
        path: &str,
        headers: &[Header<'_>],
        limits: &'a Limits,
        compression: &'a CompressionConfig,
    ) -> Result<Self, RequestError> {
        if method != "POST" {
            return Err(RequestError::Method);
        }
        check_path(path)?;
        limits
            .check_headers(headers.iter().copied())
            .map_err(ProtocolError::from)?;
        let codec = Codec::from_stream_content_type(header(headers, "content-type")?)?;
        check_encoding(headers, "content-encoding")?;
        let (decode, encode) = compression.prepare(
            headers,
            "connect-content-encoding",
            "connect-accept-encoding",
        )?;
        let timeout = request_timeout(headers)?;
        let mut metadata = Metadata::default();
        for field in headers.iter().filter(|field| !reserved(field.name)) {
            let value = core::str::from_utf8(field.value)
                .map_err(|_| ProtocolError::Metadata(MetadataError::Invalid))?;
            metadata
                .append(field.name, value)
                .map_err(ProtocolError::from)?;
        }
        Ok(Self {
            path: path.into(),
            headers: metadata,
            codec,
            timeout,
            limits,
            context: None,
            message_flags_only: false,
            decode,
            encode,
            accept_encoding: compression.accept_encoding(),
        })
    }

    /// Attach negotiated message compression to a framed request.
    #[must_use]
    pub fn with_framed_compression(
        mut self,
        decode: Encoding,
        encode: Encoding,
        config: &'a CompressionConfig,
    ) -> Self {
        self.decode = decode;
        self.encode = encode;
        self.accept_encoding = config.accept_encoding();
        self
    }

    /// Prepare a binary RPC using an adapter that carries status in HTTP trailers.
    ///
    /// The adapter validates the media type and encoding. It checks all header
    /// fields before passing the application metadata and parsed timeout here.
    ///
    /// # Errors
    /// Returns an invalid method or path, or a metadata budget violation.
    pub fn prepare_with_http_trailers(
        method: &str,
        path: &str,
        headers: Metadata,
        timeout: Option<Timeout>,
        limits: &'a Limits,
    ) -> Result<Self, RequestError> {
        if method != "POST" {
            return Err(RequestError::Method);
        }
        check_path(path)?;
        limits
            .check_headers(headers.iter())
            .map_err(ProtocolError::from)?;
        Ok(Self {
            path: path.into(),
            headers,
            codec: Codec::Proto,
            timeout,
            limits,
            context: None,
            message_flags_only: true,
            decode: Encoding::IDENTITY,
            encode: Encoding::IDENTITY,
            accept_encoding: "identity",
        })
    }

    #[cfg(feature = "grpc-web")]
    pub(crate) const fn from_framed(
        path: alloc::string::String,
        headers: Metadata,
        codec: Codec,
        timeout: Option<Timeout>,
        limits: &'a Limits,
    ) -> Self {
        Self {
            path,
            headers,
            codec,
            timeout,
            limits,
            context: None,
            message_flags_only: true,
            decode: Encoding::IDENTITY,
            encode: Encoding::IDENTITY,
            accept_encoding: "identity",
        }
    }

    /// The case-sensitive procedure path.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Custom request headers.
    pub const fn metadata(&self) -> &Metadata {
        &self.headers
    }

    /// The timeout budget the adapter applies to I/O and the handler.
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

    /// The codec of the request and successful response.
    pub const fn codec(&self) -> Codec {
        self.codec
    }

    /// The endpoint limits from request preparation.
    pub const fn limits(&self) -> &'a Limits {
        self.limits
    }

    /// Apply a head-only interceptor before reading the body.
    ///
    /// A rejection is sent immediately and returns `false`. Dispatch the
    /// request only when this returns `true`.
    ///
    /// # Errors
    /// Returns a local header budget or transport failure.
    pub async fn intercept_head<W: ResponseTransport>(
        &self,
        transport: &mut W,
        intercept: impl FnOnce(&Self) -> Result<(), Status>,
    ) -> Result<bool, CallError<W::Error>> {
        let Err(status) = intercept(self) else {
            return Ok(true);
        };
        send_rejection(
            transport,
            status.code.http_status(),
            Some(&status),
            self.limits,
        )
        .await?;
        Ok(false)
    }

    /// Read and dispatch one server-streaming request in the adapter's task.
    ///
    /// Each response is written and flushed when its handler sends it. The
    /// handler returns the terminal outcome and may borrow application state.
    ///
    /// # Errors
    ///
    /// Returns a local response, codec, or transport failure. Wire errors
    /// that can be reported to the peer are sent as terminal statuses.
    pub async fn handle<'body, In, Out, T>(
        &self,
        method: &Method<In, Out>,
        transport: &mut T,
        buffers: ServerBuffers<'_, 'body>,
        handler: impl AsyncFnOnce(
            Decoded<'body, In>,
            &mut ResponseWriter<'_, Out, T>,
        ) -> Result<EndStream, CallError<<T as BodyRead>::Error>>,
    ) -> Result<(), CallError<<T as BodyRead>::Error>>
    where
        In: HasMessageView,
        Out: Message,
        T: ServerTransport,
    {
        #[cfg(feature = "json")]
        if self.codec == Codec::Json && method.json_request.is_none() {
            return RequestError::Protocol(ProtocolError::ContentType)
                .respond(transport, self.limits)
                .await;
        }
        let deadline_elapsed = self
            .timeout
            .is_some_and(|timeout| timeout.duration().is_zero());
        let input = if deadline_elapsed {
            None
        } else {
            Some(self.read_one(method, transport, buffers.receive).await)
        };
        let mut response = self.responder(
            transport,
            buffers.send,
            buffers.size_cache,
            method.response_codec(self.codec),
            input.as_ref().is_some_and(Result::is_ok),
        );
        let result = match input {
            None => Ok(EndStream {
                error: Some(Status::new(Code::DeadlineExceeded)),
                ..EndStream::default()
            }),
            Some(Ok(message)) => handler(message, &mut response).await,
            Some(Err(error)) => {
                let Some(code) = request_failure_code(&error) else {
                    return Err(error);
                };
                let mut status = Status::new(code);
                status.message = Some(error.to_string());
                Ok(EndStream {
                    error: Some(status),
                    ..EndStream::default()
                })
            }
        };
        response.finish_handler(result).await
    }

    /// Dispatch a client-streaming request and send its single final response.
    ///
    /// The handler may finish before request EOF. The response head
    /// reports that fact to the adapter for connection cleanup.
    ///
    /// # Errors
    ///
    /// Returns a local response, codec, or transport failure.
    pub async fn handle_client_stream<In, Out, T>(
        &self,
        method: &Method<In, Out>,
        transport: &mut T,
        buffers: ServerBuffers<'_, '_>,
        handler: impl AsyncFnOnce(
            &mut RequestStream<'_, In, T>,
        ) -> Result<Response<Out>, CallError<<T as BodyRead>::Error>>,
    ) -> Result<(), CallError<<T as BodyRead>::Error>>
    where
        In: HasMessageView,
        Out: Message,
        T: ServerTransport,
    {
        #[cfg(feature = "json")]
        if self.codec == Codec::Json && method.json_request.is_none() {
            return RequestError::Protocol(ProtocolError::ContentType)
                .respond(transport, self.limits)
                .await;
        }
        let (result, request_complete) = {
            let mut inbound =
                self.request_stream(transport, method.request_codec(self.codec), buffers.receive);
            let result = if self.timeout.is_some_and(|time| time.duration().is_zero()) {
                Ok(Response::error(Status::new(Code::DeadlineExceeded)))
            } else {
                handler(&mut inbound).await
            };
            (result, inbound.is_half_closed())
        };
        let mut writer = self.responder(
            transport,
            buffers.send,
            buffers.size_cache,
            method.response_codec(self.codec),
            request_complete,
        );
        let response = match result {
            Ok(response) => response,
            Err(error @ CallError::Middleware(_)) => {
                return writer.finish_handler(Err(error)).await;
            }
            Err(error) => {
                let Some(code) = request_failure_code(&error) else {
                    return Err(error);
                };
                let mut status = Status::new(code);
                status.message = Some(error.to_string());
                Response::error(status)
            }
        };
        if response.message.is_ok()
            || !writer.transport.uses_http_trailers()
            || response.metadata.headers.iter().next().is_some()
        {
            writer.start(&response.metadata.headers).await?;
        }
        let error = match response.message {
            Ok(message) => {
                writer.send(&message).await?;
                None
            }
            Err(error) => Some(error),
        };
        writer
            .finish(&EndStream {
                error,
                metadata: response.metadata.trailers,
            })
            .await
    }

    /// Dispatch a bidirectional call using independently driven body halves.
    ///
    /// The handler can read and write concurrently and returns the response
    /// terminal envelope. The caller drives the deadline and disposes of the
    /// exchange if dispatch returns an I/O error or is dropped. An early
    /// response can finish while the request body is still open.
    ///
    /// # Errors
    ///
    /// Returns a local response, codec, or transport failure. Request errors
    /// that can be reported to the peer are sent as terminal statuses.
    #[cfg(feature = "bidirectional")]
    pub async fn handle_bidirectional<In, Out, R, W>(
        &self,
        method: &Method<In, Out>,
        bodies: (&mut R, &mut W),
        buffers: ServerBuffers<'_, '_>,
        handler: impl AsyncFnOnce(
            &mut RequestStream<'_, In, R>,
            &mut ResponseWriter<'_, Out, W>,
        ) -> Result<EndStream, CallError<R::Error>>,
    ) -> Result<(), CallError<R::Error>>
    where
        In: HasMessageView,
        Out: Message,
        R: BodyRead,
        W: ResponseTransport<Error = R::Error>,
    {
        let (reader, writer) = bodies;
        #[cfg(feature = "json")]
        if self.codec == Codec::Json && method.json_request.is_none() {
            return RequestError::Protocol(ProtocolError::ContentType)
                .respond(writer, self.limits)
                .await;
        }

        let mut requests =
            self.request_stream(reader, method.request_codec(self.codec), buffers.receive);
        let mut response = self.responder(
            writer,
            buffers.send,
            buffers.size_cache,
            method.response_codec(self.codec),
            false,
        );
        let result = if self.timeout.is_some_and(|time| time.duration().is_zero()) {
            Ok(EndStream {
                error: Some(Status::new(Code::DeadlineExceeded)),
                ..EndStream::default()
            })
        } else {
            match handler(&mut requests, &mut response).await {
                Err(error @ CallError::Middleware(_)) => Err(error),
                Err(error) if requests.state == State::Interrupted => {
                    let Some(code) = bidirectional_request_failure(&error) else {
                        return Err(error);
                    };
                    let mut status = Status::new(code);
                    status.message = Some(error.to_string());
                    Ok(EndStream {
                        error: Some(status),
                        ..EndStream::default()
                    })
                }
                result => result,
            }
        };
        response.request_complete = requests.is_half_closed();
        response.finish_handler(result).await
    }

    fn request_stream<'io, M, R>(
        &'io self,
        transport: &'io mut R,
        codec: MessageCodec<'io, M>,
        receive: &'io mut [u8],
    ) -> RequestStream<'io, M, R> {
        RequestStream {
            transport,
            limits: self.limits,
            codec,
            receive,
            framing: EnvelopeReader::new(Direction::Request)
                .with_message_flags_only(self.message_flags_only)
                .with_encoding(self.decode),
            state: State::Open,
        }
    }

    fn responder<'io, M, T>(
        &'io self,
        transport: &'io mut T,
        send: &'io mut [u8],
        cache: &'io mut SizeCache,
        codec: MessageCodec<'io, M>,
        request_complete: bool,
    ) -> ResponseWriter<'io, M, T> {
        ResponseWriter {
            transport,
            limits: self.limits,
            codec,
            send,
            cache,
            request_complete,
            head: HeadState::Unsent,
            writer: EnvelopeWriter::new(Direction::Response).with_encoding(self.encode),
            encoding: self.encode,
            accept_encoding: self.accept_encoding,
        }
    }

    async fn read_one<'body, In: HasMessageView, Out, R: BodyRead>(
        &self,
        method: &Method<In, Out>,
        reader: &mut R,
        storage: &'body mut [u8],
    ) -> Result<Decoded<'body, In>, CallError<R::Error>> {
        let mut envelope = EnvelopeReader::new(Direction::Request)
            .with_message_flags_only(self.message_flags_only)
            .with_encoding(self.decode);
        let Some(Frame::Message(payload)) = envelope.next(reader, storage, self.limits).await?
        else {
            return Err(CallError::RequestCount);
        };
        let trailing = reader.read(&mut [0]).await.map_err(BodyError::Transport)?;
        if trailing != 0 {
            return Err(CallError::RequestCount);
        }
        method
            .request_codec(self.codec)
            .decode(payload, self.limits)
    }
}

/// Lends one request message at a time to a streaming handler.
pub struct RequestStream<'a, M, R> {
    transport: &'a mut R,
    limits: &'a Limits,
    codec: MessageCodec<'a, M>,
    receive: &'a mut [u8],
    framing: EnvelopeReader,
    state: State,
}

impl<M, R> RequestStream<'_, M, R> {
    /// Whether HTTP end-of-body was observed.
    pub fn is_half_closed(&self) -> bool {
        self.state == State::Finished
    }
}

impl<M: HasMessageView, R: BodyRead> RequestStream<'_, M, R> {
    /// Receive the next message, borrowing the reusable request storage.
    ///
    /// # Errors
    ///
    /// Returns a frame, codec, or I/O failure. Dropping a pending read
    /// interrupts the sequence.
    pub async fn next(&mut self) -> Result<Option<Decoded<'_, M>>, CallError<R::Error>> {
        match self.state {
            State::Finished => return Ok(None),
            State::Interrupted => return Err(EnvelopeError::Closed.into()),
            State::Open => self.state = State::Interrupted,
        }
        match self
            .framing
            .next(self.transport, self.receive, self.limits)
            .await?
        {
            Some(Frame::Message(bytes)) => {
                let message = self.codec.decode(bytes, self.limits)?;
                self.state = State::Open;
                Ok(Some(message))
            }
            None => {
                self.state = State::Finished;
                Ok(None)
            }
            Some(Frame::End(_)) => Err(EnvelopeError::UnexpectedEnd.into()),
        }
    }
}

fn request_failure_code<E>(error: &CallError<E>) -> Option<Code> {
    match error {
        CallError::Envelope(EnvelopeError::Body(BodyError::Transport(_)))
        | CallError::Body(BodyError::Transport(_)) => None,
        CallError::Envelope(EnvelopeError::Body(
            BodyError::Limit(_)
            | BodyError::OutputTooSmall(_)
            | BodyError::Compression(CompressionError::Limit),
        ))
        | CallError::Decode(
            DecodeError::MessageTooLarge
            | DecodeError::RecursionLimitExceeded
            | DecodeError::ElementMemoryLimitExceeded
            | DecodeError::UnknownFieldLimitExceeded,
        ) => Some(Code::ResourceExhausted),
        CallError::RequestCount => Some(Code::Unimplemented),
        CallError::Envelope(EnvelopeError::Compression) => Some(Code::Internal),
        _ => Some(Code::InvalidArgument),
    }
}

#[cfg(feature = "bidirectional")]
fn bidirectional_request_failure<E>(error: &CallError<E>) -> Option<Code> {
    match error {
        CallError::Decode(_)
        | CallError::Envelope(
            EnvelopeError::Compression
            | EnvelopeError::UnexpectedEnd
            | EnvelopeError::Truncated
            | EnvelopeError::Body(_),
        ) => request_failure_code(error),
        #[cfg(feature = "json")]
        CallError::Json(super::JsonError::Decode(_)) => Some(Code::InvalidArgument),
        _ => None,
    }
}

/// Caller-owned request and response storage for a streaming handler.
pub struct ServerBuffers<'a, 'receive> {
    /// Storage for the request message view.
    pub receive: &'receive mut [u8],
    /// Reusable storage for each response message and the terminal JSON.
    pub send: &'a mut [u8],
    /// Reusable response sizing cache.
    pub size_cache: &'a mut SizeCache,
}

/// Rejection before a streaming procedure is dispatched.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RequestError {
    /// The HTTP method was unsupported.
    #[error("streaming Connect requires POST")]
    Method,
    /// The procedure path is unknown.
    #[error("Connect procedure is not implemented")]
    Procedure,
    /// The HTTP request head was invalid.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

impl RequestError {
    /// Send a pre-dispatch rejection and finish its HTTP response body.
    ///
    /// # Errors
    ///
    /// Returns a local header budget or transport failure.
    pub async fn respond<T: ResponseTransport>(
        &self,
        transport: &mut T,
        limits: &Limits,
    ) -> Result<(), CallError<T::Error>> {
        let (status, code) = match self {
            Self::Method => (405, None),
            Self::Procedure => (404, Some(Code::Unimplemented)),
            Self::Protocol(ProtocolError::ContentType) => (415, None),
            Self::Protocol(ProtocolError::Encoding) => (501, Some(Code::Unimplemented)),
            Self::Protocol(ProtocolError::Metadata(MetadataError::Limit)) => {
                (429, Some(Code::ResourceExhausted))
            }
            Self::Protocol(_) => (400, Some(Code::InvalidArgument)),
        };
        send_rejection(transport, status, code.map(Status::new).as_ref(), limits).await
    }
}

async fn send_rejection<T: ResponseTransport>(
    transport: &mut T,
    http_status: u16,
    status: Option<&Status>,
    limits: &Limits,
) -> Result<(), CallError<T::Error>> {
    if transport.uses_http_trailers() {
        let end = EndStream {
            error: Some(
                status
                    .cloned()
                    .unwrap_or_else(|| Status::new(Code::from_http_status(http_status))),
            ),
            ..EndStream::default()
        };
        return transport.finish_http_trailers(&end, limits).await;
    }
    let body = status
        .and_then(|status| serde_json::to_vec(status).ok())
        .filter(|body| body.len() <= limits.max_error_bytes)
        .unwrap_or_default();
    let metadata = Metadata::default();
    let head = ResponseHead {
        status: http_status,
        media: (!body.is_empty()).then_some(JSON),
        metadata: &metadata,
        request_complete: false,
        limits,
        encoding: Encoding::IDENTITY,
        accept_encoding: "identity",
    };
    limits
        .check_headers(head.headers())
        .map_err(ProtocolError::from)?;
    transport
        .start_response(head)
        .await
        .map_err(BodyError::Transport)?;
    Ok(write_body(transport, &body).await?)
}

/// HTTP response head for the adapter to send.
pub struct ResponseHead<'a> {
    /// HTTP status.
    pub status: u16,
    /// The runtime observed a complete request body.
    pub request_complete: bool,
    media: Option<&'static str>,
    metadata: &'a Metadata,
    limits: &'a Limits,
    encoding: Encoding,
    accept_encoding: &'a str,
}

impl ResponseHead<'_> {
    /// Header bounds for adapters that translate this head to another wire format.
    pub const fn limits(&self) -> &Limits {
        self.limits
    }

    /// All Connect and custom headers for this response.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        self.media
            .map(|media| Header::new("content-type", media.as_bytes()))
            .into_iter()
            .chain(core::iter::once(Header::new(
                "connect-accept-encoding",
                self.accept_encoding.as_bytes(),
            )))
            .chain(
                self.encoding
                    .name()
                    .map(|name| Header::new("connect-content-encoding", name.as_bytes())),
            )
            .chain((self.status == 405).then_some(Header::new("allow", b"POST")))
            .chain(self.metadata.iter())
    }
}

/// Adapter I/O for a streaming server call.
///
/// Implement read operations for the HTTP request and write operations
/// for the response. Apply the deadline and connection cleanup from
/// outside the call future. An early response may be started with
/// unread request bytes.
#[allow(async_fn_in_trait)]
pub trait ServerTransport: BodyRead + BodyWrite<Error = <Self as BodyRead>::Error> {
    /// Start the HTTP response, sending the supplied status and headers.
    async fn start(
        &mut self,
        head: ResponseHead<'_>,
    ) -> Result<(), TransportError<<Self as BodyRead>::Error>>;

    /// Whether this transport sends the terminal status in HTTP trailers.
    fn response_uses_http_trailers(&self) -> bool {
        false
    }

    /// Send terminal HTTP trailers for a response using native status.
    async fn finish_trailers(
        &mut self,
        _end: &EndStream,
        _limits: &Limits,
    ) -> Result<(), CallError<<Self as BodyRead>::Error>> {
        Err(EnvelopeError::Direction.into())
    }
}

/// Sends a streaming HTTP response independently of the request body.
#[allow(async_fn_in_trait)]
pub trait ResponseTransport: BodyWrite {
    /// Whether the adapter carries the terminal status in HTTP trailers.
    ///
    /// The adapter also validates the wire header bounds when starting the response.
    fn uses_http_trailers(&self) -> bool {
        false
    }

    /// Send the terminal status and metadata as HTTP trailers. If the response
    /// has not started, the adapter can send one terminal header block.
    async fn finish_http_trailers(
        &mut self,
        _end: &EndStream,
        _limits: &Limits,
    ) -> Result<(), CallError<Self::Error>> {
        Err(EnvelopeError::Direction.into())
    }

    /// Check whether the transport permits a message or a successful terminal.
    /// Half-duplex adapters can require request EOF while permitting an early
    /// terminal error. Full-duplex transports permit messages immediately.
    fn check_response_ready(&self) -> Result<(), TransportError<Self::Error>> {
        Ok(())
    }

    /// Start the HTTP response with the supplied status and headers.
    async fn start_response(
        &mut self,
        head: ResponseHead<'_>,
    ) -> Result<(), TransportError<Self::Error>>;
}

impl<T: ServerTransport> ResponseTransport for T {
    fn uses_http_trailers(&self) -> bool {
        self.response_uses_http_trailers()
    }

    async fn finish_http_trailers(
        &mut self,
        end: &EndStream,
        limits: &Limits,
    ) -> Result<(), CallError<<Self as BodyWrite>::Error>> {
        self.finish_trailers(end, limits).await
    }

    async fn start_response(
        &mut self,
        head: ResponseHead<'_>,
    ) -> Result<(), TransportError<<Self as BodyWrite>::Error>> {
        self.start(head).await
    }
}

enum HeadState {
    Unsent,
    Interrupted,
    Sent,
}

/// Sends a progressive response with caller-provided output storage.
pub struct ResponseWriter<'a, M, T> {
    transport: &'a mut T,
    limits: &'a Limits,
    codec: MessageCodec<'a, M>,
    send: &'a mut [u8],
    cache: &'a mut SizeCache,
    request_complete: bool,
    head: HeadState,
    writer: EnvelopeWriter,
    encoding: Encoding,
    accept_encoding: &'a str,
}

impl<M: Message, T: ResponseTransport> ResponseWriter<'_, M, T> {
    /// Send leading metadata before the first response message.
    ///
    /// # Errors
    ///
    /// Returns an error if the head has already started, is over budget,
    /// or cannot be sent.
    pub async fn start(&mut self, metadata: &Metadata) -> Result<(), CallError<T::Error>> {
        if !matches!(self.head, HeadState::Unsent) {
            return Err(ProtocolError::ResponseState.into());
        }
        let head = ResponseHead {
            status: 200,
            media: Some(self.codec.codec.stream_content_type()),
            metadata,
            request_complete: self.request_complete,
            limits: self.limits,
            encoding: self.encoding,
            accept_encoding: self.accept_encoding,
        };
        if !self.transport.uses_http_trailers() {
            self.limits
                .check_headers(head.headers())
                .map_err(ProtocolError::from)?;
        }
        self.head = HeadState::Interrupted;
        self.transport
            .start_response(head)
            .await
            .map_err(BodyError::Transport)?;
        self.head = HeadState::Sent;
        Ok(())
    }

    /// Encode, send and flush one message, waiting for adapter progress.
    ///
    /// # Errors
    ///
    /// Returns an error for a codec, wire limit, or I/O failure.
    pub async fn send(&mut self, message: &M) -> Result<(), CallError<T::Error>> {
        self.transport
            .check_response_ready()
            .map_err(BodyError::Transport)?;
        let written = self.codec.encode(
            message,
            self.send,
            self.limits.max_response_bytes.min(u32::MAX as usize),
            self.cache,
        )?;
        self.ensure_started().await?;
        Ok(self
            .writer
            .message(self.transport, &self.send[..written], self.limits)
            .await?)
    }

    async fn ensure_started(&mut self) -> Result<(), CallError<T::Error>> {
        match self.head {
            HeadState::Unsent => self.start(&Metadata::default()).await,
            HeadState::Interrupted => Err(ProtocolError::ResponseState.into()),
            HeadState::Sent => Ok(()),
        }
    }

    async fn finish(mut self, end: &EndStream) -> Result<(), CallError<T::Error>> {
        if end.error.is_none() {
            self.transport
                .check_response_ready()
                .map_err(BodyError::Transport)?;
        }
        if self.transport.uses_http_trailers() {
            if matches!(self.head, HeadState::Interrupted) {
                return Err(ProtocolError::ResponseState.into());
            }
            return self.transport.finish_http_trailers(end, self.limits).await;
        }
        self.ensure_started().await?;
        Ok(self
            .writer
            .finish_response(self.transport, end, self.send, self.limits)
            .await?)
    }

    async fn finish_handler(
        self,
        result: Result<EndStream, CallError<T::Error>>,
    ) -> Result<(), CallError<T::Error>> {
        match result {
            Ok(end) => self.finish(&end).await,
            Err(CallError::Middleware(error)) => {
                self.finish(&EndStream {
                    error: Some(error.status().clone()),
                    ..EndStream::default()
                })
                .await?;
                Err(CallError::Middleware(error))
            }
            Err(error) => Err(error),
        }
    }
}
