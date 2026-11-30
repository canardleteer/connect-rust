//! Split, typed bidirectional Connect calls over independently polled HTTP bodies.
//!
//! The adapter supplies HTTP framing, flow control and deadlines. On HTTP/1.1
//! a successful reply follows request half-close. HTTP/2 can interleave
//! requests and replies. Dropping a pending operation cancels the exchange.

use alloc::string::ToString;
use core::mem;

use buffa::{HasMessageView, Message, SizeCache};

use super::{
    CallError, CallOptions, Client, Decoded, Direction, EndStream, EnvelopeError, EnvelopeWriter,
    MessageCodec, Method, ResponseHead, ServerStream, UploadRequest, WireRequest,
};
use crate::{
    Limits, Metadata, ReplyMetadata,
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};

#[cfg(test)]
#[path = "bidirectional_tests.rs"]
mod tests;

/// Cancel one HTTP exchange and wake its other half.
pub trait ResetStream {
    /// Schedule a reset and discard unread or unsent data for this stream.
    /// Implementations must tolerate repeated calls from the two halves and
    /// preserve unrelated streams on the connection.
    fn reset(&mut self);
}

/// The HTTP response half of a bidirectional call.
#[allow(async_fn_in_trait)]
pub trait ResponseBody: BodyRead + ResetStream {
    /// Whether the terminal status follows the DATA as HTTP trailers.
    fn uses_http_trailers(&self) -> bool {
        false
    }

    /// Retrieve the terminal status and metadata after reading DATA to EOF.
    async fn receive_http_trailers(
        &mut self,
        _limits: &Limits,
    ) -> Result<EndStream, CallError<Self::Error>> {
        Err(EnvelopeError::MissingEnd.into())
    }

    /// Wait for the final response headers. The request half can make
    /// progress while this future is pending.
    async fn receive_head(
        &mut self,
        head: &mut ResponseHead<'_>,
    ) -> Result<(), CallError<Self::Error>>;
}

/// Opens streams with separately driven request and response halves.
///
/// Set the deadline during open and enforce it on subsequent operations.
/// Drop or clean up an open interrupted before both halves are returned.
/// Operations on one stream must allow other streams to make progress.
#[allow(async_fn_in_trait)]
pub trait ClientTransport {
    /// The adapter's I/O error.
    type Error;

    /// Writes the request body and half-closes it.
    type Send<'a>: BodyWrite<Error = Self::Error> + ResetStream
    where
        Self: 'a;

    /// Reads the response head and body.
    type Receive<'a>: ResponseBody<Error = Self::Error>
    where
        Self: 'a;

    /// Send the request head and return both halves before waiting for any
    /// response. The request body starts open.
    async fn open<'a>(
        &'a self,
        request: UploadRequest<'_>,
    ) -> Result<(Self::Send<'a>, Self::Receive<'a>), CallError<Self::Error>>;
}

/// Independently driven halves of a call opened through `T`.
pub type Halves<'a, In, Out, T> = (
    Sender<'a, In, <T as ClientTransport>::Send<'a>>,
    Receiver<'a, Out, <T as ClientTransport>::Receive<'a>>,
);

impl<T: ClientTransport> Client<T> {
    /// Open a typed request and response stream.
    ///
    /// The caller may send messages before waiting for response headers, and
    /// may poll either half concurrently with the other. The same client
    /// can open additional calls when its adapter supports multiplexing.
    ///
    /// # Errors
    ///
    /// Returns a request head or adapter failure.
    pub async fn bidirectional<'a, In, Out>(
        &'a self,
        method: &'a Method<In, Out>,
        options: CallOptions<'_>,
    ) -> Result<Halves<'a, In, Out, T>, CallError<T::Error>> {
        #[cfg(feature = "json")]
        if options.codec == super::Codec::Json
            && (method.json_request.is_none() || method.json_response.is_none())
        {
            return Err(super::JsonError::Unavailable.into());
        }
        let timeout_text = options.timeout.map(|timeout| timeout.to_string());
        let head = WireRequest::prepare(
            method.path(),
            options,
            timeout_text.as_deref(),
            &self.limits,
        )?;
        let (send, receive) = self.transport.open(UploadRequest(head)).await?;
        Ok((
            Sender {
                body: Some(ResetOnDrop::new(send)),
                limits: &self.limits,
                codec: method.request_codec(options.codec),
                writer: EnvelopeWriter::new(Direction::Request),
            },
            Receiver {
                state: Incoming::Head {
                    body: ResetOnDrop::new(receive),
                    head: ResponseHead::new(&self.limits, options.codec),
                    codec: method.response_codec(options.codec),
                },
            },
        ))
    }
}

/// The request half of a typed bidirectional call.
///
/// Dropping an open sender or an in-progress write resets the HTTP stream.
/// Call [`Self::half_close`] to finish just the request body.
pub struct Sender<'a, M, W: ResetStream> {
    body: Option<ResetOnDrop<W>>,
    limits: &'a Limits,
    codec: MessageCodec<'a, M>,
    writer: EnvelopeWriter,
}

impl<M: Message, W: BodyWrite + ResetStream> Sender<'_, M, W> {
    /// Encode, write, and flush one message, using the supplied storage.
    ///
    /// # Errors
    ///
    /// Returns a codec, limit, closed-stream, or transport failure.
    pub async fn send(
        &mut self,
        message: &M,
        output: &mut [u8],
        cache: &mut SizeCache,
    ) -> Result<(), CallError<W::Error>> {
        self.writer.require_open()?;
        let size = self.codec.encode(
            message,
            output,
            self.limits.max_request_bytes.min(u32::MAX as usize),
            cache,
        )?;
        let mut body = self.body.take().ok_or(EnvelopeError::Closed)?;
        self.writer
            .message(body.get(), &output[..size], self.limits)
            .await?;
        self.body = Some(body);
        Ok(())
    }

    /// End the HTTP request body. The response remains readable.
    ///
    /// # Errors
    ///
    /// Returns a closed-stream or transport failure.
    pub async fn half_close(mut self) -> Result<(), CallError<W::Error>> {
        let mut body = self.body.take().ok_or(EnvelopeError::Closed)?;
        self.writer.finish_request(body.get()).await?;
        body.complete();
        Ok(())
    }
}

/// The response half of a typed bidirectional call.
///
/// A response message can borrow the caller's receive slice. Dropping this
/// half or an in-progress read before HTTP end-of-body resets the stream.
pub struct Receiver<'a, M, R: ResetStream> {
    state: Incoming<'a, M, R>,
}

enum Incoming<'a, M, R: ResetStream> {
    Head {
        body: ResetOnDrop<R>,
        head: ResponseHead<'a>,
        codec: MessageCodec<'a, M>,
    },
    Body(ServerStream<'a, M, ResetOnDrop<R>>),
    Complete(ReplyMetadata),
    Interrupted,
}

impl<M, R: ResetStream> Receiver<'_, M, R> {
    /// Leading metadata once a response head has been received.
    pub fn headers(&self) -> Option<&Metadata> {
        match &self.state {
            Incoming::Body(stream) => Some(stream.headers()),
            Incoming::Complete(metadata) => Some(&metadata.headers),
            _ => None,
        }
    }

    /// Trailing metadata after a complete terminal response.
    pub fn trailers(&self) -> Option<&Metadata> {
        match &self.state {
            Incoming::Complete(metadata) => Some(&metadata.trailers),
            _ => None,
        }
    }
}

impl<M, R: ResponseBody> Receiver<'_, M, R> {
    /// Wait for the response head without consuming a message.
    ///
    /// # Errors
    ///
    /// Returns a header, closed-stream, or transport failure. A remote
    /// status is reported by [`Self::next`].
    pub async fn receive_head(&mut self) -> Result<(), CallError<R::Error>> {
        if matches!(&self.state, Incoming::Interrupted) {
            return Err(EnvelopeError::Closed.into());
        }
        if !matches!(&self.state, Incoming::Head { .. }) {
            return Ok(());
        }
        let Incoming::Head {
            mut body,
            mut head,
            codec,
        } = mem::replace(&mut self.state, Incoming::Interrupted)
        else {
            unreachable!()
        };
        body.get().receive_head(&mut head).await?;
        let http_trailers = body.get().uses_http_trailers();
        let mut stream = head.into_stream(codec, body)?;
        if http_trailers {
            stream.expect_http_trailers();
        }
        self.state = Incoming::Body(stream);
        Ok(())
    }
}

impl<M: HasMessageView, R: ResponseBody> Receiver<'_, M, R> {
    /// Read one message or the final outcome.
    ///
    /// A complete terminal envelope must be followed by HTTP end-of-body.
    /// Use [`Self::trailers`] after a terminal outcome, including a remote
    /// application error. After a terminal outcome, later calls return `None`.
    ///
    /// # Errors
    ///
    /// Returns a remote status or a codec, framing, or transport failure.
    pub async fn next<'receive>(
        &mut self,
        receive: &'receive mut [u8],
    ) -> Result<Option<Decoded<'receive, M>>, CallError<R::Error>> {
        self.receive_head().await?;
        let state = mem::replace(&mut self.state, Incoming::Interrupted);
        let mut stream = match state {
            Incoming::Body(stream) => stream,
            Incoming::Complete(metadata) => {
                self.state = Incoming::Complete(metadata);
                return Ok(None);
            }
            _ => unreachable!(),
        };

        let mut result = stream.next(receive).await;
        if matches!(result, Err(CallError::Envelope(EnvelopeError::MissingEnd)))
            && stream.body_mut().get().uses_http_trailers()
        {
            let limits = stream.limits();
            let end = stream
                .body_mut()
                .get()
                .receive_http_trailers(limits)
                .await?;
            result = stream.record_end(end).map(|()| None);
        }
        match &result {
            Ok(Some(_)) => self.state = Incoming::Body(stream),
            Ok(None) | Err(CallError::Remote { .. }) => {
                if stream.trailers().is_some()
                    && stream
                        .body_mut()
                        .read(&mut [0])
                        .await
                        .map_err(BodyError::Transport)?
                        != 0
                {
                    return Err(EnvelopeError::AfterEnd.into());
                }
                let (body, _, metadata) = stream.into_parts();
                body.complete();
                self.state = Incoming::Complete(metadata);
            }
            Err(_) => {}
        }
        result
    }
}

struct ResetOnDrop<T: ResetStream> {
    body: T,
    complete: bool,
}

impl<T: ResetStream> ResetOnDrop<T> {
    fn new(body: T) -> Self {
        Self {
            body,
            complete: false,
        }
    }

    fn get(&mut self) -> &mut T {
        &mut self.body
    }

    fn complete(mut self) {
        self.complete = true;
    }
}

impl<T: ResetStream> Drop for ResetOnDrop<T> {
    fn drop(&mut self) {
        if !self.complete {
            self.body.reset();
        }
    }
}

impl<T: BodyRead + ResetStream> BodyRead for ResetOnDrop<T> {
    type Error = T::Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<T::Error>> {
        self.body.read(output).await
    }
}
