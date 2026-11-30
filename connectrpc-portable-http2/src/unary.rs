use core::{future::poll_fn, pin::pin, task::Poll};

use alloc::vec::Vec;
use connectrpc_portable::{
    Header, Limits,
    transport::{BodyError, TransportError, write_body},
    unary::{
        self, CallError, ClientTransport, Request, RequestError, ResponseReceiver, WireRequest,
        WireResponse,
    },
};
use h2_net::conn::Server;
use http_net::OwnedRequestHead;

use crate::{Dial, Endpoint, Error, Rx, Tx, header_views};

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
        mut self,
        limits: &Limits,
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
        let request = Request::prepare(head.method_str(), head.target(), &fields, limits);
        let reply = dispatch(request, &mut self.input).await?;
        self.output
            .write_head(reply.status, reply.headers())
            .map_err(BodyError::Transport)?;
        write_body(&mut self.output, reply.body).await?;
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
        let (mut send, mut receive) = self
            .open_stream(request.path, request.headers())
            .map_err(BodyError::Transport)?;
        let (status, fields) = exchange_head(
            write_body(&mut send, request.body),
            async { receive.take_head().await.map_err(BodyError::Transport) },
            |error| {
                matches!(
                    error,
                    BodyError::Transport(
                        TransportError::Io(_)
                            | TransportError::Truncated
                            | TransportError::Canceled
                    )
                )
            },
        )
        .await?;
        drop(send);
        response.set_head(status, &header_views(&fields))?;
        response.read(&mut receive).await
    }
}

enum First<T, E> {
    Head(Result<T, E>),
    Send(Result<(), E>),
}

async fn exchange_head<T, E>(
    send: impl Future<Output = Result<(), E>>,
    head: impl Future<Output = Result<T, E>>,
    write_failed: impl FnOnce(&E) -> bool,
) -> Result<T, E> {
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
