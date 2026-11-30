use connectrpc_portable::{
    Limits,
    streaming::{
        CallError, ClientTransport, EndStream, ProtocolError, ResponseHead, ResponseTransport,
        ServerTransport, WireRequest, WireResponseHead, bidirectional::ResponseBody,
    },
    transport::{BodyRead, BodyWrite, TransportError},
};
use h2_net::conn::Server;

use super::{CONNECT_PROTO, GrpcDial, GrpcExchange, GrpcRx, GrpcTx};
use crate::{
    Error, Rx,
    streaming::{exchange_head, stream_write_failed},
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
        exchange_head(
            async { Ok(request.send(&mut send).await?) },
            receive.receive_head(head),
            stream_write_failed,
        )
        .await?;
        Ok(receive)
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
