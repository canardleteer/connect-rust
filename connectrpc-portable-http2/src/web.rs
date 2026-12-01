use alloc::{string::String, vec::Vec};
use connectrpc_portable::compression::CompressionConfig;

#[cfg(feature = "unary")]
use connectrpc_portable::unary;
use connectrpc_portable::{
    Header, Limits,
    grpc_web::{self, RequestHeaders, ResponseSink},
    streaming::{
        CallError, ClientStreamTransport, ClientTransport, ConnectionDisposition, RequestBody,
        RequestCompletion, ResponseHead, UploadRequest, UploadResponse, WireRequest, bidirectional,
    },
    transport::{BodyError, BodyRead, TransportError},
};
use h2_net::conn::{Client, Server};
use http_net::OwnedRequestHead;

use crate::{
    Endpoint, Error, Fields, RequestMethod, Rx, Tx, header_views,
    streaming::{exchange_head, stream_write_failed},
};

/// Client transport for binary gRPC-Web over a driven HTTP/2 connection.
pub struct GrpcWebDial {
    /// Endpoint to pass to the caller's HTTP/2 driver.
    pub endpoint: Endpoint<Client>,
    /// Authority sent on generated calls.
    pub authority: String,
}

impl GrpcWebDial {
    /// Open a client endpoint with the portable HTTP/2 bounds.
    pub fn new(authority: String) -> Self {
        Self {
            endpoint: Endpoint::client(),
            authority,
        }
    }

    fn open_call(
        &self,
        path: &str,
        fields: RequestHeaders<'_>,
    ) -> Result<(Tx<Client>, GrpcWebRx), CallError<Error>> {
        let (write, read) = self
            .endpoint
            .open_stream(&self.authority, RequestMethod::Post, path, fields.iter())
            .map_err(BodyError::Transport)?;
        Ok((write, GrpcWebRx(read)))
    }
}

impl bidirectional::ClientTransport for GrpcWebDial {
    type Error = Error;
    type Send<'a> = Tx<Client>;
    type Receive<'a> = GrpcWebRx;

    async fn open(
        &self,
        request: UploadRequest<'_>,
    ) -> Result<(Tx<Client>, GrpcWebRx), CallError<Error>> {
        self.open_call(
            request.path(),
            RequestHeaders::new(request.codec(), request.timeout(), request.headers()),
        )
    }
}

impl ClientTransport for GrpcWebDial {
    type Error = Error;
    type Body<'a> = GrpcWebRx;

    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let (mut send, mut read) = self.open_call(
            request.path,
            RequestHeaders::new(request.codec(), request.timeout, request.headers()),
        )?;
        let (status, fields) = exchange_head(
            async { Ok(request.send(&mut send).await?) },
            read.wait_for_response(true),
            stream_write_failed,
        )
        .await?;
        head.accept_grpc_web(status, &header_views(&fields))?;
        Ok(read)
    }
}

impl ClientStreamTransport for GrpcWebDial {
    type Error = Error;
    type Body<'a> = GrpcWebRx;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let (mut send, mut read) = bidirectional::ClientTransport::open(self, request).await?;
        let (status, fields) = exchange_head(
            source.send(&mut send),
            read.wait_for_response(false),
            stream_write_failed,
        )
        .await?;
        head.accept_grpc_web(status, &header_views(&fields))?;
        Ok(read)
    }
}

#[cfg(feature = "unary")]
impl unary::ClientTransport for GrpcWebDial {
    type Error = Error;

    async fn exchange(
        &mut self,
        request: unary::WireRequest<'_>,
        response: &mut unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), unary::CallError<Error>> {
        let (mut send, mut read) = self
            .open_call(
                request.path,
                RequestHeaders::new(request.codec(), request.timeout, request.headers()),
            )
            .map_err(grpc_web::unary_fault)?;
        let (limits, _) = response.framed_buffer();
        let (status, headers) = exchange_head(
            async {
                Ok(connectrpc_portable::streaming::send_framed_request(
                    &mut send,
                    request.body,
                    request.encoding(),
                    limits,
                )
                .await?)
            },
            read.wait_for_response(true),
            stream_write_failed,
        )
        .await
        .map_err(grpc_web::unary_fault)?;
        drop(send);
        grpc_web::receive_unary(
            &mut read,
            status,
            &header_views(&headers),
            request.codec(),
            response,
        )
        .await
    }
}

/// Response half of one gRPC-Web HTTP/2 stream.
pub struct GrpcWebRx(Rx<Client>);

impl GrpcWebRx {
    async fn wait_for_response(
        &mut self,
        single_request: bool,
    ) -> Result<(u16, Fields), CallError<Error>> {
        let head = self.0.take_head().await.map_err(BodyError::Transport)?;
        if head.0 == 200 {
            self.0.wait_response_progress(single_request).await?;
        }
        Ok(head)
    }
}

impl BodyRead for GrpcWebRx {
    type Error = Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Error>> {
        self.0.read(output).await
    }
}

impl bidirectional::ResetStream for GrpcWebRx {
    fn reset(&mut self) {
        bidirectional::ResetStream::reset(&mut self.0);
    }
}

impl bidirectional::ResponseBody for GrpcWebRx {
    async fn receive_head(&mut self, head: &mut ResponseHead<'_>) -> Result<(), CallError<Error>> {
        let (status, fields) = self.0.take_head().await.map_err(BodyError::Transport)?;
        Ok(head.accept_grpc_web(status, &header_views(&fields))?)
    }
}

impl UploadResponse for GrpcWebRx {
    async fn complete(
        self,
        request: RequestCompletion,
    ) -> Result<ConnectionDisposition, TransportError<Error>> {
        self.0.complete(request).await
    }
}

impl Endpoint<Server> {
    /// Accept the next request for binary gRPC-Web dispatch.
    pub async fn accept_grpc_web(&self) -> Option<GrpcWebExchange> {
        let (head, input, output) = self.accept().await?;
        Some(GrpcWebExchange {
            head,
            input,
            output,
        })
    }
}

/// One accepted HTTP/2 stream for gRPC-Web.
pub struct GrpcWebExchange {
    head: OwnedRequestHead,
    input: Rx<Server>,
    output: Tx<Server>,
}

impl GrpcWebExchange {
    /// Incoming target for routing before media negotiation.
    pub fn target(&self) -> &str {
        self.head.view().target()
    }

    /// Validate the request before generated dispatch.
    pub fn request<'a>(
        &self,
        limits: &'a Limits,
    ) -> Result<grpc_web::Request<'a>, grpc_web::Rejection> {
        self.request_with_compression(limits, CompressionConfig::identity())
    }

    /// Validate the request with portable compression enabled.
    pub fn request_with_compression<'a>(
        &self,
        limits: &'a Limits,
        compression: &'a CompressionConfig,
    ) -> Result<grpc_web::Request<'a>, grpc_web::Rejection> {
        let view = self.head.view();
        let fields: Vec<_> = view
            .headers()
            .map(|(name, value)| Header::new(name, value))
            .collect();
        grpc_web::Request::prepare_with_compression(
            view.method_str(),
            view.target(),
            &fields,
            limits,
            compression,
        )
    }

    /// Take the raw HTTP body adapters for unary dispatch or rejection.
    pub fn into_bodies(self) -> (Rx<Server>, Tx<Server>) {
        (self.input, self.output)
    }

    /// Combine the HTTP halves for generated streaming dispatch.
    pub fn into_streaming(
        self,
        codec: connectrpc_portable::streaming::Codec,
    ) -> grpc_web::Exchange<Rx<Server>, Tx<Server>> {
        grpc_web::Exchange::new(self.input, self.output, codec)
    }
}

impl ResponseSink for Tx<Server> {
    async fn start_http(
        &mut self,
        status: u16,
        fields: &[Header<'_>],
    ) -> Result<(), TransportError<Error>> {
        self.write_head(status, fields.iter().copied())
    }
}
