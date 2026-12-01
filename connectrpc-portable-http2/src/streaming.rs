use connectrpc_portable::compression::CompressionConfig;
use core::{future::poll_fn, pin::pin, task::Poll};

use alloc::vec::Vec;

use connectrpc_portable::{
    Header, Limits,
    streaming::{
        CallError, ClientStreamTransport, ClientTransport, ConnectionDisposition, EnvelopeError,
        Request, RequestBody, RequestCompletion, RequestError, ResponseHead, ResponseTransport,
        ServerTransport, UploadRequest, UploadResponse, WireRequest, WireResponseHead,
        bidirectional::ResponseBody,
    },
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};
use h2_net::conn::{Client, Server};
use http_net::OwnedRequestHead;

use crate::{Dial, Endpoint, Error, Pool, RequestMethod, Rx, Tx};

impl Endpoint<Server> {
    /// Wait for a stream that can be passed to generated streaming dispatch.
    pub async fn accept_streaming(&self) -> Option<StreamingExchange> {
        let (head, input, output) = self.accept().await?;
        Some(StreamingExchange {
            head,
            input,
            output,
        })
    }
}

/// One accepted HTTP/2 streaming exchange.
///
/// Drive this exchange under the caller's deadline. Dropping it releases the
/// stream slot and resets any unfinished request or response.
pub struct StreamingExchange {
    head: OwnedRequestHead,
    input: Rx<Server>,
    output: Tx<Server>,
}

impl StreamingExchange {
    /// The incoming request target, available before request preparation.
    pub fn target(&self) -> &str {
        self.head.view().target()
    }

    /// Validate this exchange's request head for generated dispatch.
    ///
    /// # Errors
    ///
    /// Returns a rejection if the request fails Connect header validation.
    pub fn request<'limits>(
        &self,
        limits: &'limits Limits,
    ) -> Result<Request<'limits>, RequestError> {
        self.request_with_compression(limits, CompressionConfig::identity())
    }

    /// Validate the request with portable compression enabled.
    pub fn request_with_compression<'limits>(
        &self,
        limits: &'limits Limits,
        compression: &'limits CompressionConfig,
    ) -> Result<Request<'limits>, RequestError> {
        let head = self.head.view();
        let fields: Vec<_> = head
            .headers()
            .map(|(name, value)| Header::new(name, value))
            .collect();
        Request::prepare_with_compression(
            head.method_str(),
            head.target(),
            &fields,
            limits,
            compression,
        )
    }
}

impl BodyRead for StreamingExchange {
    type Error = Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Error>> {
        self.input.read(output).await
    }
}

impl BodyWrite for StreamingExchange {
    type Error = Error;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Error>> {
        self.output.write(input).await
    }

    async fn finish(&mut self) -> Result<(), TransportError<Error>> {
        self.output.finish().await
    }
}

impl ServerTransport for StreamingExchange {
    async fn start(&mut self, head: WireResponseHead<'_>) -> Result<(), TransportError<Error>> {
        self.output.start_response(head).await
    }
}

impl ClientTransport for Dial {
    type Error = Error;
    type Body<'a> = Rx<Client>;

    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path, request.headers())
            .map_err(BodyError::Transport)?;
        download(stream, request, head).await
    }
}

impl<const N: usize> ClientTransport for &Pool<N> {
    type Error = Error;
    type Body<'a>
        = Rx<Client>
    where
        Self: 'a;

    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path, request.headers())
            .map_err(BodyError::Transport)?;
        download(stream, request, head).await
    }
}

pub(crate) async fn download(
    (mut send, mut receive): (Tx<Client>, Rx<Client>),
    request: WireRequest<'_>,
    head: &mut ResponseHead<'_>,
) -> Result<Rx<Client>, CallError<Error>> {
    exchange_head(
        async { Ok(request.send(&mut send).await?) },
        receive.receive_head(head),
        stream_write_failed,
    )
    .await?;
    Ok(receive)
}

impl ClientStreamTransport for Dial {
    type Error = Error;
    type Body<'a> = Rx<Client>;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path(), request.headers())
            .map_err(BodyError::Transport)?;
        upload(stream, source, head).await
    }
}

impl<const N: usize> ClientStreamTransport for &Pool<N> {
    type Error = Error;
    type Body<'a>
        = Rx<Client>
    where
        Self: 'a;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path(), request.headers())
            .map_err(BodyError::Transport)?;
        upload(stream, source, head).await
    }
}

pub(crate) async fn upload(
    (mut send, mut receive): (Tx<Client>, Rx<Client>),
    source: &mut impl RequestBody<Error>,
    head: &mut ResponseHead<'_>,
) -> Result<Rx<Client>, CallError<Error>> {
    exchange_head(
        source.send(&mut send),
        receive.receive_head(head),
        stream_write_failed,
    )
    .await?;
    Ok(receive)
}

#[cfg(any(feature = "grpc", feature = "grpc-web"))]
impl Rx<Client> {
    pub(super) async fn wait_response_progress(
        &mut self,
        single_request: bool,
    ) -> Result<(), BodyError<Error>> {
        // Leading headers alone leave the request writer running.
        poll_fn(|cx| {
            let mut state = self.endpoint.state.borrow_mut();
            let slot = state.slot(self.id)?;
            slot.error()?;
            if slot.inbound_end || slot.queued.len != 0 || (single_request && slot.outbound_end) {
                return Poll::Ready(Ok(()));
            }
            super::watch(&mut slot.reader, cx);
            Poll::Pending
        })
        .await
        .map_err(BodyError::Transport)
    }
}

impl UploadResponse for Rx<Client> {
    async fn complete(
        self,
        _request: RequestCompletion,
    ) -> Result<ConnectionDisposition, TransportError<Error>> {
        // The envelope reader has consumed the response through HTTP end of
        // stream. Dropping this last half also resets an unfinished upload.
        let endpoint = self.endpoint.clone();
        drop(self);
        let state = endpoint.state.borrow();
        Ok(if state.ended || state.closing || state.engine.is_done() {
            ConnectionDisposition::Retired
        } else {
            ConnectionDisposition::Reusable
        })
    }
}

pub(super) fn stream_write_failed(error: &CallError<Error>) -> bool {
    match error {
        CallError::Body(body) | CallError::Envelope(EnvelopeError::Body(body)) => {
            body_write_failed(body)
        }
        _ => false,
    }
}

pub(super) fn body_write_failed(error: &BodyError<Error>) -> bool {
    matches!(
        error,
        BodyError::Transport(
            TransportError::Io(_) | TransportError::Truncated | TransportError::Canceled
        )
    )
}

enum First<T, E> {
    Head(Result<T, E>),
    Send(Result<(), E>),
}

pub(super) async fn exchange_head<T, E>(
    send: impl Future<Output = Result<(), E>>,
    head: impl Future<Output = Result<T, E>>,
    write_failed: impl FnOnce(&E) -> bool,
) -> Result<T, E> {
    // Poll the final head first and keep the same future if the writer
    // completes or fails while the driver is still assembling that head.
    let mut head = pin!(head);
    let first = {
        let mut send = pin!(send);
        poll_fn(|cx| {
            if let Poll::Ready(result) = head.as_mut().poll(cx) {
                return Poll::Ready(First::Head(result));
            }
            send.as_mut().poll(cx).map(First::Send)
        })
        .await
    };
    match first {
        First::Head(result) => result,
        First::Send(Ok(())) => head.await,
        First::Send(Err(error)) if write_failed(&error) => head.await.or(Err(error)),
        First::Send(Err(error)) => Err(error),
    }
}

#[cfg(test)]
#[path = "streaming_tests.rs"]
mod tests;
