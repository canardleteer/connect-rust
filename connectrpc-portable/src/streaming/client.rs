use alloc::string::ToString;

use buffa::{HasMessageView, Message, SizeCache};

use super::{
    CallError, CallOptions, Codec, Decoded, Direction, EnvelopeError, EnvelopeReader,
    EnvelopeWriter, Frame, MessageCodec, Method, ProtocolError, State,
};
use crate::{
    Code, Header, Limits, Metadata, Status, Timeout,
    metadata::{reserved, validate_custom},
    protocol::{JSON, check_encoding, check_path, has_media, header},
    transport::{BodyRead, BodyWrite, read_body},
};

/// A streaming POST with exactly one encoded request message.
pub struct WireRequest<'a> {
    /// Request target relative to the adapter's authority.
    pub path: &'a str,
    /// Time budget for the adapter to enforce across the entire call.
    pub timeout: Option<Timeout>,
    payload: &'a [u8],
    limits: &'a Limits,
    codec: Codec,
    timeout_text: Option<&'a str>,
    metadata: &'a [Header<'a>],
}

impl WireRequest<'_> {
    /// Connect headers and custom metadata for the POST.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        [
            Header::new("content-type", self.codec.stream_content_type().as_bytes()),
            Header::new("connect-accept-encoding", b"identity"),
            Header::new("connect-protocol-version", b"1"),
        ]
        .into_iter()
        .chain(
            self.timeout_text
                .map(|value| Header::new("connect-timeout-ms", value.as_bytes())),
        )
        .chain(self.metadata.iter().copied())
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
        let mut envelope = EnvelopeWriter::new(Direction::Request);
        envelope.message(writer, self.payload, self.limits).await?;
        envelope.finish_request(writer).await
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
}

/// Validates the HTTP response head supplied by a client adapter.
pub struct ResponseHead<'a> {
    limits: &'a Limits,
    expected_codec: Codec,
    received: Option<ReceivedHead>,
}

impl ResponseHead<'_> {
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
        check_encoding(fields, "content-encoding")?;
        let content_type = header(fields, "content-type")?;
        if status == 200 {
            check_encoding(fields, "connect-content-encoding")?;
            if Codec::from_stream_content_type(content_type)? != self.expected_codec {
                return Err(ProtocolError::UnexpectedCodec);
            }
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
            headers,
        });
        Ok(())
    }
}

/// Typed streaming calls over a portable HTTP adapter.
pub struct Client<T> {
    transport: T,
    limits: Limits,
}

impl<T> Client<T> {
    /// Construct a client with per-message limits.
    pub const fn new(transport: T, limits: Limits) -> Self {
        Self { transport, limits }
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
        check_path(method.path())?;
        let timeout_text = options.timeout.map(|timeout| timeout.to_string());
        let mut request = WireRequest {
            path: method.path(),
            timeout: options.timeout,
            payload: &[],
            limits: &self.limits,
            codec: options.codec,
            timeout_text: timeout_text.as_deref(),
            metadata: options.headers,
        };
        self.limits
            .check_headers(request.headers())
            .map_err(ProtocolError::from)?;
        for field in options.headers {
            validate_custom(*field).map_err(ProtocolError::from)?;
        }
        let length = method.request_codec(options.codec).encode(
            message,
            send,
            self.limits.max_request_bytes.min(u32::MAX as usize),
            cache,
        )?;
        request.payload = &send[..length];
        let mut head = ResponseHead {
            limits: &self.limits,
            expected_codec: options.codec,
            received: None,
        };
        let body = self.transport.exchange(request, &mut head).await?;
        let head = head.received.ok_or(ProtocolError::ResponseState)?;
        Ok(ServerStream {
            body,
            head,
            limits: &self.limits,
            codec: method.response_codec(options.codec),
            reader: EnvelopeReader::new(Direction::Response),
            trailers: None,
            state: State::Open,
        })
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

impl<M, R> ServerStream<'_, M, R> {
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
            let length = read_body(&mut self.body, receive, self.limits.max_error_bytes).await?;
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
                let message = self.codec.decode(payload, self.limits)?;
                self.state = State::Open;
                Ok(Some(message))
            }
            Some(Frame::End(end)) => {
                self.trailers = Some(end.metadata);
                if let Some(status) = end.error {
                    return Err(CallError::Remote {
                        status,
                        http_status: 200,
                    });
                }
                self.state = State::Finished;
                Ok(None)
            }
            None => Err(EnvelopeError::MissingEnd.into()),
        }
    }
}
