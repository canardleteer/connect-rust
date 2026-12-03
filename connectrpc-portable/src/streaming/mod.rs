//! Incremental Connect envelope framing for identity-encoded HTTP bodies.
//!
//! HTTP adapters supply the body I/O, deadlines and connection disposition.
//! An envelope can span any number of HTTP chunks or DATA frames.

mod client;
mod end_stream;
mod server;
mod upload;

#[cfg(feature = "bidirectional")]
pub mod bidirectional;

#[cfg(feature = "json")]
pub use crate::codec::JsonError;
pub use crate::{
    codec::{Codec, Decoded},
    protocol::{CallOptions, Method, ProtocolError, Response},
};
pub use client::{Client, ClientTransport, ResponseHead, ServerStream, WireRequest};
pub use end_stream::{EndStream, EndStreamError};
pub use server::Interceptor;
pub use server::{
    Request, RequestError, RequestStream, ResponseHead as WireResponseHead, ResponseTransport,
    ResponseWriter, ServerBuffers, ServerTransport,
};
pub use upload::{
    ClientStreamTransport, ConnectionDisposition, RequestBody, RequestCompletion, RequestSource,
    UploadBuffers, UploadReply, UploadRequest, UploadResponse,
};

use buffa::{HasMessageView, Message, SizeCache};
use core::marker::PhantomData;

use crate::{
    Limits, Status, binary,
    transport::{BodyError, BodyRead, BodyWrite, write_all},
};

const HEADER_SIZE: usize = 5;
use crate::compression::{Encoding, storage};

const COMPRESSED: u8 = 0x01;
const END_STREAM: u8 = 0x02;

/// An unsuccessful streaming call.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CallError<E> {
    /// Middleware stopped the call. A server reports its status to the peer
    /// before returning this error to the adapter.
    #[error(transparent)]
    Middleware(#[from] crate::MiddlewareError),
    /// A Connect request or response head is invalid.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// A server-streaming request lacked its single message or had extra bytes.
    #[error("server streaming requires exactly one request message")]
    RequestCount,
    /// A successful client-streaming response must contain one message.
    #[error("client streaming requires exactly one response message")]
    ResponseCount,
    /// The caller's request source stopped with an application error.
    #[error("request source failed: {0}")]
    Source(Status),
    /// Envelope framing, body I/O, or terminal JSON failed.
    #[error(transparent)]
    Envelope(#[from] EnvelopeError<E>),
    /// The HTTP adapter failed outside the envelope sequence.
    #[error(transparent)]
    Body(#[from] BodyError<E>),
    /// The binary message could not be encoded.
    #[error(transparent)]
    Encode(#[from] binary::EncodeError),
    /// The incoming binary message is invalid or exceeds a decode budget.
    #[error(transparent)]
    Decode(#[from] buffa::DecodeError),
    /// A ProtoJSON codec, parse, or capacity error.
    #[cfg(feature = "json")]
    #[error(transparent)]
    Json(#[from] JsonError),
    /// The peer replied with a failure.
    #[error("{status}")]
    Remote {
        /// The HTTP response status.
        http_status: u16,
        /// The Connect error.
        status: Status,
    },
}

impl<E> CallError<E> {
    /// Borrow the underlying body failure, including the original transport error.
    pub fn body_error(&self) -> Option<&BodyError<E>> {
        match self {
            Self::Body(error) | Self::Envelope(EnvelopeError::Body(error)) => Some(error),
            _ => None,
        }
    }
}

struct MessageCodec<'a, M> {
    codec: Codec,
    message: PhantomData<&'a fn(M)>,
    #[cfg(feature = "json")]
    json: Option<&'a crate::codec::JsonCodec<M>>,
}

impl<In, Out> Method<In, Out> {
    fn request_codec(&self, codec: Codec) -> MessageCodec<'_, In> {
        MessageCodec {
            codec,
            message: PhantomData,
            #[cfg(feature = "json")]
            json: self.json_request.as_ref(),
        }
    }

    fn response_codec(&self, codec: Codec) -> MessageCodec<'_, Out> {
        MessageCodec {
            codec,
            message: PhantomData,
            #[cfg(feature = "json")]
            json: self.json_response.as_ref(),
        }
    }
}

impl<M: Message> MessageCodec<'_, M> {
    fn encode<E>(
        &self,
        value: &M,
        output: &mut [u8],
        limit: usize,
        cache: &mut SizeCache,
    ) -> Result<usize, CallError<E>> {
        match self.codec {
            Codec::Proto => Ok(binary::encode(value, output, limit, cache)?),
            #[cfg(feature = "json")]
            Codec::Json => Ok(self
                .json
                .ok_or(JsonError::Unavailable)?
                .encode(value, output, limit)?),
        }
    }
}

impl<M: HasMessageView> MessageCodec<'_, M> {
    fn decode<'a, E>(
        &self,
        input: &'a [u8],
        limits: &Limits,
    ) -> Result<Decoded<'a, M>, CallError<E>> {
        match self.codec {
            Codec::Proto => Ok(Decoded::Binary(binary::decode::<M>(input, &limits.decode)?)),
            #[cfg(feature = "json")]
            Codec::Json => Ok(Decoded::Json(
                self.json.ok_or(JsonError::Unavailable)?.decode(input)?,
            )),
        }
    }
}

/// The direction of a Connect envelope sequence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    /// A request sequence ends at the HTTP end-of-body.
    Request,
    /// A response sequence ends with a terminal JSON envelope.
    Response,
}

impl Direction {
    const fn message_limit(self, limits: &Limits) -> usize {
        match self {
            Self::Request => limits.max_request_bytes,
            Self::Response => limits.max_response_bytes,
        }
    }
}

/// Send one already encoded framed request and close its HTTP body.
pub async fn send_framed_request<W: BodyWrite>(
    body: &mut W,
    payload: &[u8],
    coding: Encoding,
    limits: &Limits,
) -> Result<(), EnvelopeError<W::Error>> {
    let mut writer = EnvelopeWriter::new(Direction::Request);
    if coding.name().is_some() {
        let _ = wire_length(payload.len(), coding.wire_limit)?;
        writer.write_message(body, payload, COMPRESSED).await?;
    } else {
        writer.message(body, payload, limits).await?;
    }
    writer.finish_request(body).await
}

/// One complete envelope from the peer.
#[derive(Debug)]
pub enum Frame<'a> {
    /// A message borrowing the caller's receive slice.
    Message(&'a [u8]),
    /// The final response envelope and its trailing metadata.
    End(EndStream),
}

/// Failure receiving or sending an envelope.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EnvelopeError<E> {
    /// The operation violated a body I/O or storage limit.
    #[error(transparent)]
    Body(#[from] BodyError<E>),
    /// The peer marked an envelope as compressed.
    #[error("compressed Connect envelopes require a negotiated compression codec")]
    Compression,
    /// A message on a trailer-terminated stream has nonzero reserved flags.
    #[error("invalid message flags on a trailer-terminated stream")]
    MessageFlags,
    /// The HTTP body ended in the middle of an envelope.
    #[error("incomplete Connect envelope")]
    Truncated,
    /// The response body ended before an end-stream envelope.
    #[error("missing Connect end-stream envelope")]
    MissingEnd,
    /// A request contained an end-stream envelope.
    #[error("unexpected Connect end-stream envelope in request")]
    UnexpectedEnd,
    /// A further data envelope arrived when the response terminal was expected.
    #[error("expected a Connect end-stream envelope after the response message")]
    ExpectedEnd,
    /// More HTTP body bytes followed the terminal response envelope.
    #[cfg(any(feature = "bidirectional", feature = "grpc-web"))]
    #[error("extra bytes after the Connect end-stream envelope")]
    AfterEnd,
    /// The gRPC-Web trailer frame had invalid status or metadata.
    #[cfg(feature = "grpc-web")]
    #[error(transparent)]
    GrpcStatus(#[from] crate::grpc_status::StatusError),
    /// The terminal response failed to encode or decode.
    #[error(transparent)]
    EndStream(#[from] EndStreamError),
    /// The finish operation does not apply to this direction.
    #[error("incorrect Connect finish operation for the stream direction")]
    Direction,
    /// An envelope operation failed, was canceled, or already finished.
    #[error("Connect envelope sequence is closed")]
    Closed,
}

#[derive(PartialEq, Eq)]
enum State {
    Open,
    Finished,
    Interrupted,
}

/// Reads one envelope at a time into supplied storage.
///
/// If reading fails or its future is dropped while pending, retire this
/// reader and let the adapter dispose of the remaining HTTP body.
pub struct EnvelopeReader {
    direction: Direction,
    state: State,
    message_flags_only: bool,
    coding: Encoding,
    #[cfg(feature = "grpc-web")]
    grpc_web: bool,
}

impl EnvelopeReader {
    /// Begin a request or response sequence.
    pub const fn new(direction: Direction) -> Self {
        Self {
            direction,
            state: State::Open,
            message_flags_only: false,
            coding: Encoding::IDENTITY,
            #[cfg(feature = "grpc-web")]
            grpc_web: false,
        }
    }

    /// Read uncompressed message frames from a body whose status is in HTTP trailers.
    /// End of body between complete messages returns `None`.
    pub const fn messages(direction: Direction) -> Self {
        Self {
            direction,
            state: State::Open,
            message_flags_only: true,
            coding: Encoding::IDENTITY,
            #[cfg(feature = "grpc-web")]
            grpc_web: false,
        }
    }

    #[cfg(feature = "grpc-web")]
    pub(crate) const fn grpc_web() -> Self {
        Self {
            grpc_web: true,
            ..Self::messages(Direction::Response)
        }
    }

    /// Decode frames that use the declared content coding.
    #[must_use]
    pub const fn with_encoding(mut self, coding: Encoding) -> Self {
        self.coding = coding;
        self
    }

    fn with_message_flags_only(mut self, enabled: bool) -> Self {
        self.message_flags_only = enabled;
        self
    }

    /// Read the next message or terminal response.
    ///
    /// A request returns `None` at HTTP end-of-body. A response returns the
    /// terminal frame once, then `None`. The adapter owns any remaining
    /// HTTP framing and decides whether the connection is reusable.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid envelopes, missing termination,
    /// input exceeding either budget, or a transport failure.
    pub async fn next<'a, R: BodyRead>(
        &mut self,
        body: &mut R,
        receive: &'a mut [u8],
        limits: &Limits,
    ) -> Result<Option<Frame<'a>>, EnvelopeError<R::Error>> {
        self.read_frame(body, receive, limits, false).await
    }

    pub(crate) async fn terminal<R: BodyRead>(
        &mut self,
        body: &mut R,
        receive: &mut [u8],
        limits: &Limits,
    ) -> Result<EndStream, EnvelopeError<R::Error>> {
        match self.read_frame(body, receive, limits, true).await? {
            Some(Frame::End(end)) => Ok(end),
            Some(Frame::Message(_)) => Err(EnvelopeError::ExpectedEnd),
            None => Err(EnvelopeError::MissingEnd),
        }
    }

    async fn read_frame<'a, R: BodyRead>(
        &mut self,
        body: &mut R,
        receive: &'a mut [u8],
        limits: &Limits,
        terminal_only: bool,
    ) -> Result<Option<Frame<'a>>, EnvelopeError<R::Error>> {
        match self.state {
            State::Finished => return Ok(None),
            State::Interrupted => return Err(EnvelopeError::Closed),
            State::Open => self.state = State::Interrupted,
        }
        let mut header = [0; HEADER_SIZE];
        if !fill(body, &mut header).await? {
            if self.direction == Direction::Response && !self.message_flags_only {
                return Err(EnvelopeError::MissingEnd);
            }
            self.state = State::Finished;
            return Ok(None);
        }
        let [flags, a, b, c, d] = header;
        let compressed = flags & COMPRESSED != 0;
        let flags = flags & !COMPRESSED;
        if compressed && self.coding.name().is_none() {
            return Err(EnvelopeError::Compression);
        }
        let length = u32::from_be_bytes([a, b, c, d]) as usize;
        #[cfg(feature = "grpc-web")]
        if self.grpc_web && flags == crate::grpc_web::TRAILER {
            let limit = crate::grpc_web::trailer_limit(limits);
            let mut payload = storage(if compressed { limit } else { length.min(limit) })
                .map_err(BodyError::from)?;
            let payload =
                read_payload(body, &mut payload, self.coding, compressed, length, limit).await?;
            if body.read(&mut [0]).await.map_err(BodyError::Transport)? != 0 {
                return Err(EnvelopeError::AfterEnd);
            }
            let end = crate::grpc_web::decode_trailer(payload, limits)?;
            self.state = State::Finished;
            return Ok(Some(Frame::End(end)));
        }
        if self.message_flags_only && flags != 0 {
            return Err(EnvelopeError::MessageFlags);
        }
        let terminal = flags & END_STREAM != 0;
        if terminal_only && !terminal {
            return Err(EnvelopeError::ExpectedEnd);
        }
        if terminal && self.direction == Direction::Request {
            return Err(EnvelopeError::UnexpectedEnd);
        }
        let limit = if terminal {
            limits.max_error_bytes
        } else {
            self.direction.message_limit(limits)
        };
        let payload = read_payload(body, receive, self.coding, compressed, length, limit).await?;
        if terminal {
            let end = EndStream::decode(payload, limits)?;
            self.state = State::Finished;
            Ok(Some(Frame::End(end)))
        } else {
            self.state = State::Open;
            Ok(Some(Frame::Message(payload)))
        }
    }
}

async fn read_payload<'a, R: BodyRead>(
    body: &mut R,
    receive: &'a mut [u8],
    coding: Encoding,
    compressed: bool,
    length: usize,
    limit: usize,
) -> Result<&'a [u8], EnvelopeError<R::Error>> {
    let wire_limit = if compressed { coding.wire_limit } else { limit };
    if length > wire_limit {
        return Err(BodyError::Limit(wire_limit).into());
    }
    if compressed && length != 0 {
        let mut wire = storage(length).map_err(BodyError::from)?;
        if !fill(body, &mut wire).await? {
            return Err(EnvelopeError::Truncated);
        }
        let expanded = coding
            .expand(&wire, receive, limit)
            .map_err(BodyError::from)?;
        return Ok(&receive[..expanded]);
    }
    let capacity = receive.len();
    let payload = receive
        .get_mut(..length)
        .ok_or(BodyError::OutputTooSmall(capacity))?;
    if !fill(body, payload).await? {
        return Err(EnvelopeError::Truncated);
    }
    Ok(payload)
}

async fn fill<R: BodyRead>(
    body: &mut R,
    output: &mut [u8],
) -> Result<bool, EnvelopeError<R::Error>> {
    let mut filled = 0;
    while filled < output.len() {
        let rest = &mut output[filled..];
        let count = body.read(rest).await.map_err(BodyError::Transport)?;
        if count == 0 {
            if filled == 0 {
                return Ok(false);
            }
            return Err(EnvelopeError::Truncated);
        }
        if count > rest.len() {
            return Err(BodyError::Progress.into());
        }
        filled += count;
    }
    Ok(true)
}

/// Writes an envelope sequence with no body-sized copy or internal queue.
///
/// A write that fails or is dropped while pending closes this writer.
/// The adapter decides how to retire the HTTP body or reset the stream.
pub struct EnvelopeWriter {
    direction: Direction,
    state: State,
    coding: Encoding,
}

impl EnvelopeWriter {
    /// Begin a request or response sequence.
    pub const fn new(direction: Direction) -> Self {
        Self {
            direction,
            state: State::Open,
            coding: Encoding::IDENTITY,
        }
    }

    /// Apply this coding to outgoing messages at the configured threshold.
    #[must_use]
    pub const fn with_encoding(mut self, coding: Encoding) -> Self {
        self.coding = coding;
        self
    }

    /// Write and flush one encoded message without finishing the HTTP body.
    ///
    /// # Errors
    ///
    /// Returns an error if the sequence is closed, the wire limit is
    /// exceeded, or the adapter cannot write or flush the envelope.
    pub async fn message<W: BodyWrite>(
        &mut self,
        body: &mut W,
        payload: &[u8],
        limits: &Limits,
    ) -> Result<(), EnvelopeError<W::Error>> {
        self.require_open()?;
        let _ = wire_length(payload.len(), self.direction.message_limit(limits))?;
        let compressed = self.coding.compress(payload).map_err(BodyError::from)?;
        let flags = if compressed.is_some() { COMPRESSED } else { 0 };
        self.write_message(body, compressed.as_deref().unwrap_or(payload), flags)
            .await
    }

    async fn write_message<W: BodyWrite>(
        &mut self,
        body: &mut W,
        payload: &[u8],
        flags: u8,
    ) -> Result<(), EnvelopeError<W::Error>> {
        let length = wire_length(payload.len(), u32::MAX as usize)?;
        self.state = State::Interrupted;
        write_frame(body, flags, length, payload).await?;
        body.flush().await.map_err(BodyError::Transport)?;
        self.state = State::Open;
        Ok(())
    }

    /// Half-close a request by completing its HTTP body.
    ///
    /// # Errors
    ///
    /// Returns an error if this writer cannot finish a request.
    pub async fn finish_request<W: BodyWrite>(
        &mut self,
        body: &mut W,
    ) -> Result<(), EnvelopeError<W::Error>> {
        self.require_open()?;
        if self.direction != Direction::Request {
            return Err(EnvelopeError::Direction);
        }
        self.finish(body).await
    }

    /// Write the terminal response and complete its HTTP body.
    ///
    /// # Errors
    ///
    /// Returns an error if this writer cannot finish a response, the end
    /// does not fit in the supplied scratch or budget, or I/O fails.
    pub async fn finish_response<W: BodyWrite>(
        &mut self,
        body: &mut W,
        end: &EndStream,
        scratch: &mut [u8],
        limits: &Limits,
    ) -> Result<(), EnvelopeError<W::Error>> {
        self.require_open()?;
        if self.direction != Direction::Response {
            return Err(EnvelopeError::Direction);
        }
        let size = end.encode(scratch, limits)?;
        let length = wire_length(size, limits.max_error_bytes)?;
        self.state = State::Interrupted;
        write_frame(body, END_STREAM, length, &scratch[..size]).await?;
        self.finish(body).await
    }

    fn require_open<E>(&self) -> Result<(), EnvelopeError<E>> {
        if self.state == State::Open {
            Ok(())
        } else {
            Err(EnvelopeError::Closed)
        }
    }

    async fn finish<W: BodyWrite>(&mut self, body: &mut W) -> Result<(), EnvelopeError<W::Error>> {
        self.state = State::Interrupted;
        body.finish().await.map_err(BodyError::Transport)?;
        self.state = State::Finished;
        Ok(())
    }
}

fn wire_length<E>(size: usize, limit: usize) -> Result<u32, BodyError<E>> {
    let limit = limit.min(u32::MAX as usize);
    if size > limit {
        return Err(BodyError::Limit(limit));
    }
    Ok(size as u32)
}

pub(crate) async fn write_frame<W: BodyWrite>(
    body: &mut W,
    flags: u8,
    length: u32,
    payload: &[u8],
) -> Result<(), BodyError<W::Error>> {
    let mut header = [flags; HEADER_SIZE];
    header[1..].copy_from_slice(&length.to_be_bytes());
    write_all(body, &header).await?;
    write_all(body, payload).await
}

#[cfg(test)]
mod rpc_tests;
#[cfg(test)]
mod tests;
