use alloc::string::ToString;

use buffa::{HasMessageView, Message, SizeCache};

use super::{
    CallError, CallOptions, Client, Decoded, Direction, EnvelopeError, EnvelopeWriter,
    MessageCodec, Method, ResponseHead, State, WireRequest,
};
use crate::{
    Header, Limits, ReplyMetadata, Status, Timeout,
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};

/// Produces request messages as the upload writer makes progress.
#[allow(async_fn_in_trait)]
pub trait RequestSource<M> {
    /// Produce one message or return `None` to half-close the request.
    ///
    /// The adapter can drop a pending call to this method on early peer
    /// completion or cancellation.
    async fn next(&mut self) -> Result<Option<M>, Status>;
}

/// The streaming POST head for a client-streaming or bidirectional request.
pub struct UploadRequest<'a>(pub(super) WireRequest<'a>);

impl UploadRequest<'_> {
    /// Codec used by the generated request source.
    pub const fn codec(&self) -> super::Codec {
        self.0.codec()
    }

    /// Request target relative to the adapter's authority.
    pub const fn path(&self) -> &str {
        self.0.path
    }

    /// Time budget for the entire call.
    pub const fn timeout(&self) -> Option<Timeout> {
        self.0.timeout
    }

    /// Connect fields and application metadata.
    pub fn headers(&self) -> impl Iterator<Item = Header<'_>> {
        self.0.headers()
    }
}

/// Sends the typed source's request body through an adapter writer.
#[allow(async_fn_in_trait)]
pub trait RequestBody<E> {
    /// Pump the source, flushing each envelope and half-closing at EOF.
    ///
    /// Poll alongside response-head I/O. If the response wins, drop this
    /// future and keep the received response.
    async fn send<W: BodyWrite<Error = E>>(&mut self, writer: &mut W) -> Result<(), CallError<E>>;
}

/// How the upload's request side ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestCompletion {
    /// The source ended and the HTTP request body was completed.
    HalfClosed,
    /// The peer replied before the request body was completed.
    PeerFinished,
}

/// The adapter's connection disposition after reading the terminal response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionDisposition {
    /// The adapter completed the exchange and kept a valid connection.
    Reusable,
    /// The adapter retired the connection.
    Retired,
}

/// A response body whose adapter can complete its HTTP exchange.
#[allow(async_fn_in_trait)]
pub trait UploadResponse: BodyRead {
    /// Dispose of any remaining HTTP framing within adapter limits and
    /// return the connection disposition.
    async fn complete(
        self,
        request: RequestCompletion,
    ) -> Result<ConnectionDisposition, TransportError<Self::Error>>;
}

/// Drives client-streaming request and response I/O.
///
/// Poll the source's body send and the peer's response head concurrently.
/// Early peer completion ends the send, including a blocked write. The
/// adapter applies deadlines and owns connection cleanup on drop or error.
#[allow(async_fn_in_trait)]
pub trait ClientStreamTransport {
    /// The adapter's I/O error.
    type Error;

    /// The final HTTP response body.
    type Body<'a>: UploadResponse<Error = Self::Error>
    where
        Self: 'a;

    /// Start the upload and return the final HTTP response body.
    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<Self::Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Self::Error>>;
}

/// Storage for a client-streaming call and its single response.
pub struct UploadBuffers<'a, 'receive> {
    /// Reusable request encoding and response terminal storage.
    pub send: &'a mut [u8],
    /// Contiguous storage for the response message or HTTP error.
    pub receive: &'receive mut [u8],
    /// Sizing cache reused across outgoing messages.
    pub size_cache: &'a mut SizeCache,
}

/// The final result and connection disposition of a client-streaming call.
pub struct UploadReply<'a, M: HasMessageView> {
    /// The single success message or the peer's Connect error.
    pub message: Result<Decoded<'a, M>, Status>,
    /// The HTTP response status.
    pub http_status: u16,
    /// Leading and trailing response metadata.
    pub metadata: ReplyMetadata,
    /// Whether the source finished before the response arrived.
    pub request: RequestCompletion,
    /// The adapter's disposition for this connection.
    pub connection: ConnectionDisposition,
}

struct Driver<'a, M, P> {
    source: P,
    codec: MessageCodec<'a, M>,
    limits: &'a Limits,
    scratch: &'a mut [u8],
    cache: &'a mut SizeCache,
    state: State,
    encoding: crate::compression::Encoding,
}

impl<M: Message, P: RequestSource<M>, E> RequestBody<E> for Driver<'_, M, P> {
    async fn send<W: BodyWrite<Error = E>>(&mut self, writer: &mut W) -> Result<(), CallError<E>> {
        if self.state != State::Open {
            return Err(EnvelopeError::Closed.into());
        }
        self.state = State::Interrupted;
        let mut frames = EnvelopeWriter::new(Direction::Request).with_encoding(self.encoding);
        while let Some(message) = self.source.next().await.map_err(CallError::Source)? {
            let size = self.codec.encode(
                &message,
                self.scratch,
                self.limits.max_request_bytes.min(u32::MAX as usize),
                self.cache,
            )?;
            frames
                .message(writer, &self.scratch[..size], self.limits)
                .await?;
        }
        frames.finish_request(writer).await?;
        self.state = State::Finished;
        Ok(())
    }
}

impl<T: ClientStreamTransport> Client<T> {
    /// Stream a typed source and read the single final response.
    ///
    /// # Errors
    ///
    /// Returns a local source, encode, protocol, or transport failure.
    /// A remote status and its metadata are in the returned reply.
    pub async fn client_stream<'receive, In, Out>(
        &mut self,
        method: &Method<In, Out>,
        source: impl RequestSource<In>,
        options: CallOptions<'_>,
        buffers: UploadBuffers<'_, 'receive>,
    ) -> Result<UploadReply<'receive, Out>, CallError<T::Error>>
    where
        In: Message,
        Out: HasMessageView,
    {
        let timeout_text = options.timeout.map(|timeout| timeout.to_string());
        let request = WireRequest::prepare(
            method.path(),
            options,
            timeout_text.as_deref(),
            &self.limits,
            &self.compression,
        )?;
        let mut response = ResponseHead::new(&self.limits, options.codec, &self.compression);
        let (body, completion) = {
            let mut driver = Driver {
                source,
                codec: method.request_codec(options.codec),
                limits: &self.limits,
                scratch: buffers.send,
                cache: buffers.size_cache,
                state: State::Open,
                encoding: self.compression.encode_request(),
            };
            let body = self
                .transport
                .upload(UploadRequest(request), &mut driver, &mut response)
                .await?;
            let completion = if driver.state == State::Finished {
                RequestCompletion::HalfClosed
            } else {
                RequestCompletion::PeerFinished
            };
            (body, completion)
        };
        let mut stream = response.into_stream(method.response_codec(options.codec), body)?;
        let message = match stream.next(buffers.receive).await {
            Ok(Some(message)) => match stream.terminal(buffers.send).await {
                Ok(()) => Ok(message),
                Err(CallError::Remote { status, .. }) => Err(status),
                Err(error) => return Err(error),
            },
            Ok(None) => return Err(CallError::ResponseCount),
            Err(CallError::Remote { status, .. }) => Err(status),
            Err(error) => return Err(error),
        };
        let (body, http_status, metadata) = stream.into_parts();
        let connection = body
            .complete(completion)
            .await
            .map_err(BodyError::Transport)?;
        Ok(UploadReply {
            message,
            http_status,
            metadata,
            request: completion,
            connection,
        })
    }
}
