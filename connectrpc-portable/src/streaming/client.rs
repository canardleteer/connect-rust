use alloc::string::ToString;

use buffa::{HasMessageView, Message, SizeCache};

use super::{
    CallError, CallOptions, Codec, Decoded, Direction, EndStream, EnvelopeError, EnvelopeReader,
    Frame, MessageCodec, Method, ProtocolError, State,
};
use crate::{
    Code, Header, Limits, Metadata, ReplyMetadata, Status, Timeout,
    compression::{CompressionConfig, Encoding},
    metadata::{reserved, validate_custom},
    protocol::{JSON, check_encoding, check_path, has_media, header},
    transport::{BodyError, BodyRead, BodyWrite},
};

/// A streaming POST with exactly one encoded request message.
pub struct WireRequest<'a> {
    /// Request target relative to the adapter's authority.
    pub path: &'a str,
    /// Time budget for the adapter to enforce across the entire call.
    pub timeout: Option<Timeout>,
    payload: &'a [u8],
    limits: &'a Limits,
    encoding: Encoding,
    compression: &'a CompressionConfig,
    codec: Codec,
    timeout_text: Option<&'a str>,
    metadata: &'a [Header<'a>],
}

impl WireRequest<'_> {
    /// Connect headers and custom metadata for the POST.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        [
            Header::new("content-type", self.codec.stream_content_type().as_bytes()),
            Header::new(
                "connect-accept-encoding",
                self.compression.accept_encoding().as_bytes(),
            ),
            Header::new("connect-protocol-version", b"1"),
        ]
        .into_iter()
        .chain(
            self.timeout_text
                .map(|value| Header::new("connect-timeout-ms", value.as_bytes())),
        )
        .chain(
            self.encoding
                .name()
                .map(|name| Header::new("connect-content-encoding", name.as_bytes())),
        )
        .chain(self.metadata.iter().copied())
    }

    /// Codec of the encoded request message.
    pub const fn codec(&self) -> Codec {
        self.codec
    }

    /// The length of the enveloped request, for fixed-length HTTP bodies.
    pub const fn body_len(&self) -> u64 {
        self.payload.len() as u64 + super::HEADER_SIZE as u64
    }

    /// Write the one request envelope and close the HTTP request body.
    ///
    /// # Errors
    ///
    /// Returns a failure if the writer cannot complete the request.
    pub async fn send<W: BodyWrite>(&self, writer: &mut W) -> Result<(), EnvelopeError<W::Error>> {
        super::send_framed_request(writer, self.payload, self.encoding, self.limits).await
    }
}

impl<'a> WireRequest<'a> {
    pub(super) fn prepare(
        path: &'a str,
        options: CallOptions<'a>,
        timeout_text: Option<&'a str>,
        limits: &'a Limits,
        compression: &'a CompressionConfig,
    ) -> Result<Self, ProtocolError> {
        check_path(path)?;
        let request = Self {
            path,
            timeout: options.timeout,
            payload: &[],
            limits,
            encoding: compression.encode_request(),
            compression,
            codec: options.codec,
            timeout_text,
            metadata: options.headers,
        };
        limits.check_headers(request.headers())?;
        for field in options.headers {
            validate_custom(*field)?;
        }
        Ok(request)
    }
}

/// Supplies a streaming response body after sending one request.
///
/// The response body owns or borrows the underlying HTTP exchange. Apply
/// the call deadline while opening the exchange and while reading the body.
/// Dropping the body cancels any pending exchange through the adapter.
#[allow(async_fn_in_trait)]
pub trait ClientTransport {
    /// The adapter's I/O error.
    type Error;

    /// A reader for the successful or failed HTTP response.
    type Body<'a>: BodyRead<Error = Self::Error>
    where
        Self: 'a;

    /// Send the POST, report the response head, and return its body reader.
    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Self::Error>>;
}

struct ReceivedHead {
    status: u16,
    json_error: bool,
    headers: Metadata,
    http_trailers: bool,
    encoding: Encoding,
    #[cfg(feature = "grpc-web")]
    web: Option<WebResponse>,
}

#[cfg(feature = "grpc-web")]
struct WebResponse {
    terminal: Option<Result<EndStream, crate::grpc_status::StatusError>>,
    saw_message: bool,
}

/// Validates the HTTP response head supplied by a client adapter.
pub struct ResponseHead<'a> {
    limits: &'a Limits,
    expected_codec: Codec,
    compression: &'a CompressionConfig,
    received: Option<ReceivedHead>,
}

impl<'a> ResponseHead<'a> {
    pub(super) const fn new(
        limits: &'a Limits,
        expected_codec: Codec,
        compression: &'a CompressionConfig,
    ) -> Self {
        Self {
            limits,
            expected_codec,
            compression,
            received: None,
        }
    }

    /// Bounds for the HTTP response fields checked by the adapter.
    pub const fn limits(&self) -> &'a Limits {
        self.limits
    }

    /// Supply a binary response head from an adapter that handles HTTP trailers.
    ///
    /// The adapter checks the media type and encoding and enforces header limits
    /// before passing the response's application metadata.
    ///
    /// # Errors
    /// Returns an error when the head is already set or expects ProtoJSON.
    pub fn accept_with_http_trailers(
        &mut self,
        status: u16,
        headers: Metadata,
    ) -> Result<(), ProtocolError> {
        self.accept_with_grpc_encoding(status, headers, None)
    }

    /// Supply native gRPC metadata and the declared message coding.
    pub fn accept_with_grpc_encoding(
        &mut self,
        status: u16,
        headers: Metadata,
        encoding: Option<&str>,
    ) -> Result<(), ProtocolError> {
        if self.received.is_some() {
            return Err(ProtocolError::ResponseState);
        }
        if self.expected_codec != Codec::Proto {
            return Err(ProtocolError::UnexpectedCodec);
        }
        self.limits.check_headers(headers.iter())?;
        self.received = Some(ReceivedHead {
            status,
            json_error: false,
            headers,
            http_trailers: true,
            encoding: self.compression.decode(encoding, false)?,
            #[cfg(feature = "grpc-web")]
            web: None,
        });
        Ok(())
    }

    /// Accept binary gRPC-Web media and leading metadata from an HTTP adapter.
    #[cfg(feature = "grpc-web")]
    pub fn accept_grpc_web(
        &mut self,
        status: u16,
        fields: &[Header<'_>],
    ) -> Result<(), ProtocolError> {
        if self.received.is_some() {
            return Err(ProtocolError::ResponseState);
        }
        let head =
            crate::grpc_web::response_head(status, fields, self.expected_codec, self.limits)?;
        self.received = Some(ReceivedHead {
            status,
            json_error: false,
            headers: head.headers,
            http_trailers: false,
            encoding: self
                .compression
                .decode(header(fields, "grpc-encoding")?, false)?,
            web: Some(WebResponse {
                terminal: head.terminal,
                saw_message: false,
            }),
        });
        Ok(())
    }

    pub(super) fn into_stream<M, R>(
        self,
        codec: MessageCodec<'a, M>,
        body: R,
    ) -> Result<ServerStream<'a, M, R>, ProtocolError> {
        let head = self.received.ok_or(ProtocolError::ResponseState)?;
        let reader =
            EnvelopeReader::new(Direction::Response).with_message_flags_only(head.http_trailers);
        #[cfg(feature = "grpc-web")]
        let reader = if head.web.is_some() {
            EnvelopeReader::grpc_web()
        } else {
            reader
        };
        Ok(ServerStream {
            body,
            limits: self.limits,
            codec,
            reader: reader.with_encoding(head.encoding),
            head,
            trailers: None,
            state: State::Open,
        })
    }

    /// Supply the final response status and HTTP headers.
    ///
    /// # Errors
    ///
    /// Returns a header, codec, metadata, or adapter-state failure.
    pub fn accept(&mut self, status: u16, fields: &[Header<'_>]) -> Result<(), ProtocolError> {
        if self.received.is_some() {
            return Err(ProtocolError::ResponseState);
        }
        self.limits.check_headers(fields.iter().copied())?;
        let name = if status == 200 {
            check_encoding(fields, "content-encoding")?;
            "connect-content-encoding"
        } else {
            "content-encoding"
        };
        let encoding = self.compression.decode(header(fields, name)?, false)?;
        let content_type = header(fields, "content-type")?;
        if status == 200 && Codec::from_stream_content_type(content_type)? != self.expected_codec {
            return Err(ProtocolError::UnexpectedCodec);
        }
        let mut headers = Metadata::default();
        for field in fields.iter().filter(|field| !reserved(field.name)) {
            let value =
                core::str::from_utf8(field.value).map_err(|_| crate::MetadataError::Invalid)?;
            headers.append(field.name, value)?;
        }
        self.received = Some(ReceivedHead {
            status,
            json_error: has_media(content_type, JSON),
            encoding,
            headers,
            http_trailers: false,
            #[cfg(feature = "grpc-web")]
            web: None,
        });
        Ok(())
    }
}

/// Typed streaming calls over a portable HTTP adapter.
pub struct Client<T> {
    pub(super) transport: T,
    pub(super) limits: Limits,
    pub(super) compression: CompressionConfig,
}

impl<T> Client<T> {
    /// Construct a client with per-message limits.
    pub const fn new(transport: T, limits: Limits) -> Self {
        Self {
            transport,
            limits,
            compression: CompressionConfig::new(),
        }
    }

    /// Configure per-message compression for generated calls.
    #[must_use]
    pub fn with_compression(mut self, compression: CompressionConfig) -> Self {
        self.compression = compression;
        self
    }

    /// Recover the adapter.
    pub fn into_transport(self) -> T {
        self.transport
    }
}

impl<T: ClientTransport> Client<T> {
    /// Send a request and open a stream of typed responses.
    ///
    /// The returned reader borrows the adapter. Receive storage is
    /// supplied separately for each item.
    ///
    /// # Errors
    ///
    /// Returns a request encoding, header, or transport error. A remote
    /// RPC error is reported by the stream's next receive.
    pub async fn server_stream<'a, In: Message, Out: HasMessageView>(
        &'a mut self,
        method: &'a Method<In, Out>,
        message: &In,
        options: CallOptions<'_>,
        send: &mut [u8],
        cache: &mut SizeCache,
    ) -> Result<ServerStream<'a, Out, T::Body<'a>>, CallError<T::Error>> {
        let timeout_text = options.timeout.map(|timeout| timeout.to_string());
        let mut request = WireRequest::prepare(
            method.path(),
            options,
            timeout_text.as_deref(),
            &self.limits,
            &self.compression,
        )?;
        let length = method.request_codec(options.codec).encode(
            message,
            send,
            self.limits.max_request_bytes.min(u32::MAX as usize),
            cache,
        )?;
        let compressed = request
            .encoding
            .compress(&send[..length])
            .map_err(BodyError::from)?;
        request.payload = compressed.as_deref().unwrap_or(&send[..length]);
        if compressed.is_none() {
            request.encoding = Encoding::IDENTITY;
        }
        let mut head = ResponseHead::new(&self.limits, options.codec, &self.compression);
        let body = self.transport.exchange(request, &mut head).await?;
        Ok(head.into_stream(method.response_codec(options.codec), body)?)
    }
}

/// One streaming response. A received message borrows its receive slice.
pub struct ServerStream<'a, M, R> {
    body: R,
    head: ReceivedHead,
    limits: &'a Limits,
    codec: MessageCodec<'a, M>,
    reader: EnvelopeReader,
    trailers: Option<Metadata>,
    state: State,
}

impl<'a, M, R> ServerStream<'a, M, R> {
    #[cfg(feature = "bidirectional")]
    pub(super) fn expect_http_trailers(&mut self) {
        self.reader.message_flags_only = true;
        self.head.http_trailers = true;
    }

    /// Leading metadata from the HTTP response.
    pub const fn headers(&self) -> &Metadata {
        &self.head.headers
    }

    /// Trailing metadata after the terminal envelope was received.
    pub const fn trailers(&self) -> Option<&Metadata> {
        self.trailers.as_ref()
    }

    /// Recover the response body adapter to dispose of any HTTP framing.
    pub fn into_body(self) -> R {
        self.body
    }

    #[cfg(feature = "bidirectional")]
    pub(super) fn body_mut(&mut self) -> &mut R {
        &mut self.body
    }

    pub(super) fn into_parts(self) -> (R, u16, ReplyMetadata) {
        (
            self.body,
            self.head.status,
            ReplyMetadata {
                headers: self.head.headers,
                trailers: self.trailers.unwrap_or_default(),
            },
        )
    }
}

impl<M: HasMessageView, R: BodyRead> ServerStream<'_, M, R> {
    /// Receive the next message or report the call's terminal outcome.
    ///
    /// # Errors
    ///
    /// Returns a remote status or a frame, codec, or transport failure.
    /// After a failure or dropped pending read, retire the response.
    pub async fn next<'a>(
        &mut self,
        receive: &'a mut [u8],
    ) -> Result<Option<Decoded<'a, M>>, CallError<R::Error>> {
        match self.state {
            State::Finished => return Ok(None),
            State::Interrupted => return Err(EnvelopeError::Closed.into()),
            State::Open => self.state = State::Interrupted,
        }
        if self.head.status != 200 {
            let length = self
                .head
                .encoding
                .read_bare(&mut self.body, receive, self.limits.max_error_bytes)
                .await?;
            let fallback = Code::from_http_status(self.head.status);
            let status = if self.head.json_error {
                Status::from_wire(&receive[..length], fallback)
            } else {
                Status::new(fallback)
            };
            return Err(CallError::Remote {
                status,
                http_status: self.head.status,
            });
        }
        match self
            .reader
            .next(&mut self.body, receive, self.limits)
            .await?
        {
            Some(Frame::Message(payload)) => {
                #[cfg(feature = "grpc-web")]
                if let Some(web) = &mut self.head.web {
                    web.saw_message = true;
                    web.terminal = None;
                }
                let message = self.codec.decode(payload, self.limits)?;
                self.state = State::Open;
                Ok(Some(message))
            }
            Some(Frame::End(end)) => {
                self.record_end(end)?;
                Ok(None)
            }
            None if self.head.http_trailers => {
                let end = self.body.read_response_trailers(self.limits).await?;
                self.record_end(end)?;
                Ok(None)
            }
            None => {
                #[cfg(feature = "grpc-web")]
                if let Some(web) = &mut self.head.web
                    && !web.saw_message
                    && let Some(end) = web.terminal.take()
                {
                    let end = end.map_err(EnvelopeError::GrpcStatus)?;
                    self.head.headers = Metadata::default();
                    self.record_end(end)?;
                    return Ok(None);
                }
                Err(EnvelopeError::MissingEnd.into())
            }
        }
    }

    pub(super) async fn terminal(&mut self, scratch: &mut [u8]) -> Result<(), CallError<R::Error>> {
        if self.state != State::Open {
            return Err(EnvelopeError::Closed.into());
        }
        self.state = State::Interrupted;
        if self.head.http_trailers {
            if self
                .body
                .read(&mut [0])
                .await
                .map_err(BodyError::Transport)?
                != 0
            {
                return Err(CallError::ResponseCount);
            }
            let end = self.body.read_response_trailers(self.limits).await?;
            return self.record_end(end);
        }
        let end = match self
            .reader
            .terminal(&mut self.body, scratch, self.limits)
            .await
        {
            Ok(end) => end,
            Err(EnvelopeError::ExpectedEnd) => return Err(CallError::ResponseCount),
            Err(error) => return Err(error.into()),
        };
        self.record_end(end)
    }

    pub(super) fn record_end(&mut self, end: EndStream) -> Result<(), CallError<R::Error>> {
        self.trailers = Some(end.metadata);
        #[cfg(feature = "grpc-web")]
        let web = self.head.web.is_some();
        #[cfg(not(feature = "grpc-web"))]
        let web = false;
        if self.head.http_trailers || web || end.error.is_none() {
            self.state = State::Finished;
        }
        if let Some(status) = end.error {
            return Err(CallError::Remote {
                status,
                http_status: 200,
            });
        }
        Ok(())
    }
}
