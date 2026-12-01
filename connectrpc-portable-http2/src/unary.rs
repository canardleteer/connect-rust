use alloc::vec::Vec;
use connectrpc_portable::{
    Header, Limits,
    compression::{CompressionConfig, Encoding},
    transport::{BodyError, write_body},
    unary::{
        self, CallError, ClientTransport, Request, RequestError, ResponseReceiver, WireRequest,
        WireResponse,
    },
};
use h2_net::conn::{Client, Server};
use http_net::OwnedRequestHead;

use crate::{
    Dial, Endpoint, Error, Pool, Rx, Tx, header_views,
    streaming::{body_write_failed, exchange_head},
};

/// Error preparing to send or writing a unary HTTP/2 response.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum UnaryError {
    /// Generated dispatch could not encode the reply.
    #[error(transparent)]
    Response(#[from] unary::ResponseError),
    /// Writing the response head or body failed.
    #[error(transparent)]
    Transport(#[from] BodyError<Error>),
}

impl Endpoint<Server> {
    /// Wait for an HTTP/2 unary call. Dispatch the returned stream separately
    /// to allow other calls on this connection to progress concurrently.
    pub async fn accept_unary(&self) -> Option<UnaryExchange> {
        let (head, input, output) = self.accept().await?;
        Some(UnaryExchange {
            head,
            input,
            output,
        })
    }
}

/// An accepted HTTP/2 unary exchange occupying one stream slot.
pub struct UnaryExchange {
    head: OwnedRequestHead,
    input: Rx<Server>,
    output: Tx<Server>,
}

impl UnaryExchange {
    /// The incoming request target, available before request preparation.
    pub fn target(&self) -> &str {
        self.head.view().target()
    }

    /// Lend the prepared request and its bare body to generated dispatch, then send its reply.
    ///
    /// The callback may respond to a preparation error without consuming the
    /// request. Drive the exchange under the caller's deadline. Dropping the
    /// exchange releases this stream and keeps the connection available.
    ///
    /// # Errors
    ///
    /// Returns a local reply encoding or stream error.
    pub async fn dispatch<'reply>(
        self,
        limits: &Limits,
        dispatch: impl AsyncFnOnce(
            Result<Request<'_>, RequestError>,
            &mut Rx<Server>,
        ) -> Result<WireResponse<'reply>, unary::ResponseError>,
    ) -> Result<(), UnaryError> {
        self.dispatch_with_compression(limits, CompressionConfig::identity(), dispatch)
            .await
    }

    /// Read and dispatch a unary POST with portable compression.
    pub async fn dispatch_with_compression<'reply>(
        mut self,
        limits: &Limits,
        compression: &CompressionConfig,
        dispatch: impl AsyncFnOnce(
            Result<Request<'_>, RequestError>,
            &mut Rx<Server>,
        ) -> Result<WireResponse<'reply>, unary::ResponseError>,
    ) -> Result<(), UnaryError> {
        let head = self.head.view();
        let fields: Vec<_> = head
            .headers()
            .map(|(name, value)| Header::new(name, value))
            .collect();
        let request = Request::prepare_with_compression(
            head.method_str(),
            head.target(),
            &fields,
            limits,
            compression,
        );
        let coding = request
            .as_ref()
            .map_or(Encoding::IDENTITY, Request::response_encoding);
        let reply =
            dispatch(request, &mut self.input)
                .await?
                .compress(compression, coding, limits)?;
        self.output
            .write_head(reply.status, reply.headers())
            .map_err(BodyError::Transport)?;
        write_body(&mut self.output, reply.wire_body()).await?;
        Ok(())
    }
}

impl ClientTransport for Dial {
    type Error = Error;

    async fn exchange(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Error>> {
        let stream = self
            .open_stream(request.path, request.headers())
            .map_err(BodyError::Transport)?;
        exchange(stream, request, response).await
    }
}

impl<const N: usize> ClientTransport for &Pool<N> {
    type Error = Error;

    async fn exchange(
        &mut self,
        request: WireRequest<'_>,
        response: &mut ResponseReceiver<'_, '_>,
    ) -> Result<(), CallError<Error>> {
        let stream = self
            .open_stream(request.path, request.headers())
            .map_err(BodyError::Transport)?;
        exchange(stream, request, response).await
    }
}

pub(crate) async fn exchange(
    (mut send, mut receive): (Tx<Client>, Rx<Client>),
    request: WireRequest<'_>,
    response: &mut ResponseReceiver<'_, '_>,
) -> Result<(), CallError<Error>> {
    let (status, fields) = exchange_head(
        write_body(&mut send, request.body),
        async { receive.take_head().await.map_err(BodyError::Transport) },
        body_write_failed,
    )
    .await?;
    drop(send);
    response.set_head(status, &header_views(&fields))?;
    response.read(&mut receive).await
}
