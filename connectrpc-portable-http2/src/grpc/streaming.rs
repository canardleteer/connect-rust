use core::{future::poll_fn, task::Poll};

use connectrpc_portable::{
    Limits, Metadata,
    streaming::{
        CallError, ClientStreamTransport, ClientTransport, ConnectionDisposition, EndStream,
        ProtocolError, RequestBody, RequestCompletion, ResponseHead, ResponseTransport,
        ServerTransport, UploadRequest, UploadResponse, WireRequest, WireResponseHead,
    },
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};
use h2_net::conn::Server;

use super::{CONNECT_PROTO, GrpcDial, GrpcExchange, GrpcRx, GrpcTx};
use crate::{
    Error, Rx,
    streaming::{exchange_head, stream_write_failed},
    watch,
};

impl ClientTransport for GrpcDial {
    type Error = Error;
    type Body<'a> = GrpcRx;

    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        if !request
            .headers()
            .any(|field| field.name == "content-type" && field.value == CONNECT_PROTO)
        {
            return Err(ProtocolError::UnexpectedCodec.into());
        }
        let (mut send, mut receive) =
            self.open_call(request.path, request.timeout, request.headers())?;
        let (status, metadata) = exchange_head(
            async { Ok(request.send(&mut send).await?) },
            receive.read_exchange_head(head.limits(), HeadReady::RequestOrResponse),
            stream_write_failed,
        )
        .await?;
        head.accept_with_http_trailers(status, metadata)?;
        Ok(receive)
    }
}

impl ClientStreamTransport for GrpcDial {
    type Error = Error;
    type Body<'a> = GrpcRx;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        if !request
            .headers()
            .any(|field| field.name == "content-type" && field.value == CONNECT_PROTO)
        {
            return Err(ProtocolError::UnexpectedCodec.into());
        }
        let (mut send, mut receive) =
            self.open_call(request.path(), request.timeout(), request.headers())?;
        let (status, metadata) = exchange_head(
            source.send(&mut send),
            receive.read_exchange_head(head.limits(), HeadReady::Response),
            stream_write_failed,
        )
        .await?;
        head.accept_with_http_trailers(status, metadata)?;
        Ok(receive)
    }
}

#[derive(Clone, Copy)]
pub(super) enum HeadReady {
    RequestOrResponse,
    Response,
}

impl GrpcRx {
    pub(super) async fn read_exchange_head(
        &mut self,
        limits: &Limits,
        ready: HeadReady,
    ) -> Result<(u16, Metadata), CallError<Error>> {
        let head = self.read_grpc_head(limits).await?;
        if head.0 != 200 {
            return Ok(head);
        }
        // Leading metadata leaves the writer running. DATA or END_STREAM
        // allows it to stop early. Single-request calls can also yield the
        // head as soon as their writer finishes.
        poll_fn(|cx| {
            let mut state = self.receive.endpoint.state.borrow_mut();
            let slot = state.slot(self.receive.id)?;
            slot.error()?;
            if slot.inbound_end
                || slot.queued.len != 0
                || (matches!(ready, HeadReady::RequestOrResponse) && slot.outbound_end)
            {
                return Poll::Ready(Ok(()));
            }
            watch(&mut slot.reader, cx);
            Poll::Pending
        })
        .await
        .map_err(BodyError::Transport)?;
        Ok(head)
    }
}

impl UploadResponse for GrpcRx {
    async fn complete(
        self,
        request: RequestCompletion,
    ) -> Result<ConnectionDisposition, TransportError<Error>> {
        self.receive.complete(request).await
    }
}

impl GrpcExchange {
    /// Combine the HTTP/2 halves for generated streaming server dispatch.
    ///
    /// Prepare the request first with [`Self::request`]. Dropping the exchange
    /// releases only its stream.
    pub fn into_streaming(self) -> GrpcStreamingExchange {
        let (input, output) = self.into_bodies();
        GrpcStreamingExchange { input, output }
    }
}

/// One native gRPC stream implementing the generated streaming server's I/O.
pub struct GrpcStreamingExchange {
    input: Rx<Server>,
    output: GrpcTx,
}

impl BodyRead for GrpcStreamingExchange {
    type Error = Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Error>> {
        self.input.read(output).await
    }
}

impl BodyWrite for GrpcStreamingExchange {
    type Error = Error;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Error>> {
        self.output.write(input).await
    }

    async fn finish(&mut self) -> Result<(), TransportError<Error>> {
        self.output.finish().await
    }
}

impl ServerTransport for GrpcStreamingExchange {
    async fn start(&mut self, head: WireResponseHead<'_>) -> Result<(), TransportError<Error>> {
        self.output.start_response(head).await
    }

    fn response_uses_http_trailers(&self) -> bool {
        true
    }

    async fn finish_trailers(
        &mut self,
        end: &EndStream,
        limits: &Limits,
    ) -> Result<(), CallError<Error>> {
        self.output.finish_http_trailers(end, limits).await
    }
}
