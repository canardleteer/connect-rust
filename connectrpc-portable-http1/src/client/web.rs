#[cfg(feature = "unary")]
use connectrpc_portable::grpc_web;
use connectrpc_portable::grpc_web::RequestHeaders;

use super::*;

/// One binary gRPC-Web call on an independently driven HTTP/1.1 socket.
pub struct GrpcWebClient<'a, R, W, T>(Client<'a, R, W, T>);

impl<'a, R, W, T> GrpcWebClient<'a, R, W, T> {
    /// Use the same socket halves, HTTP scratch, and deadline clock as Connect.
    pub fn new(authority: &'a str, read: R, write: W, scratch: &'a mut [u8], timer: T) -> Self {
        Self(Client::new(authority, read, write, scratch, timer))
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> bidirectional::ClientTransport
    for GrpcWebClient<'_, R, W, T>
{
    type Error = Error<R::Error>;
    type Send<'a>
        = Send<'a, W, T>
    where
        Self: 'a;
    type Receive<'a>
        = GrpcWebReceive<'a, R, W, T>
    where
        Self: 'a;

    async fn open<'a>(
        &'a self,
        request: UploadRequest<'_>,
    ) -> Result<(Self::Send<'a>, Self::Receive<'a>), CallError<Self::Error>> {
        let headers = RequestHeaders::new(request.codec(), request.timeout(), request.headers());
        let (send, receive) = self
            .0
            .start(
                b"POST",
                request.path(),
                request.timeout(),
                headers.iter(),
                None,
            )
            .await?;
        Ok((send, GrpcWebReceive::new(receive)))
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> streaming::ClientTransport
    for GrpcWebClient<'_, R, W, T>
{
    type Error = Error<R::Error>;
    type Body<'a>
        = GrpcWebReceive<'a, R, W, T>
    where
        Self: 'a;

    async fn exchange<'a>(
        &'a mut self,
        request: streaming::WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Self::Error>> {
        let headers = RequestHeaders::new(request.codec(), request.timeout, request.headers());
        let (mut send, receive) = self
            .0
            .start(
                b"POST",
                request.path,
                request.timeout,
                headers.iter(),
                Some(request.body_len()),
            )
            .await?;
        request.send(&mut send).await?;
        let mut receive = GrpcWebReceive::new(receive);
        bidirectional::ResponseBody::receive_head(&mut receive, head).await?;
        Ok(receive)
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> streaming::ClientStreamTransport
    for GrpcWebClient<'_, R, W, T>
{
    type Error = Error<R::Error>;
    type Body<'a>
        = GrpcWebReceive<'a, R, W, T>
    where
        Self: 'a;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl streaming::RequestBody<Self::Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Self::Error>> {
        let (mut send, mut receive) = bidirectional::ClientTransport::open(self, request).await?;
        {
            let mut incoming = pin!(receive.receive_upload_head(head));
            match select(incoming.as_mut(), source.send(&mut send)).await {
                Either::First(result) => result?,
                Either::Second(Ok(())) => incoming.await?,
                Either::Second(Err(error)) if upload_write_failed(&error) => {
                    incoming.await.or(Err(error))?
                }
                Either::Second(Err(error)) => return Err(error),
            }
        }
        Ok(receive)
    }
}

#[cfg(feature = "unary")]
impl<R: Read, W: Write<Error = R::Error>, T: Timer> unary::ClientTransport
    for GrpcWebClient<'_, R, W, T>
{
    type Error = Error<R::Error>;

    async fn exchange(
        &mut self,
        request: unary::WireRequest<'_>,
        response: &mut unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), unary::CallError<Self::Error>> {
        let headers = RequestHeaders::new(request.codec(), request.timeout, request.headers());
        let length = request.body.len() as u64 + 5;
        let (mut send, mut receive) = self
            .0
            .start(
                b"POST",
                request.path,
                request.timeout,
                headers.iter(),
                Some(length),
            )
            .await?;
        let (limits, _) = response.framed_buffer();
        connectrpc_portable::streaming::send_framed_request(
            &mut send,
            request.body,
            request.encoding(),
            limits,
        )
        .await
        .map_err(connectrpc_portable::streaming::CallError::from)
        .map_err(grpc_web::unary_fault)?;
        let (status, owned) = receive
            .read_head::<unary::CallError<_>, _>(|status, fields| {
                limits
                    .check_headers(fields.iter().copied())
                    .map_err(ProtocolError::from)?;
                Ok((
                    status,
                    fields
                        .iter()
                        .map(|field| {
                            (
                                alloc::string::String::from(field.name),
                                field.value.to_vec(),
                            )
                        })
                        .collect::<Vec<_>>(),
                ))
            })
            .await?;
        let fields: Vec<_> = owned
            .iter()
            .map(|(name, value)| Header::new(name, value))
            .collect();
        grpc_web::receive_unary(&mut receive, status, &fields, request.codec(), response).await
    }
}

/// Read half of a gRPC-Web HTTP/1.1 exchange.
pub struct GrpcWebReceive<'a, R, W, T: Timer> {
    raw: Receive<'a, R, W, T>,
    prefix: Option<u8>,
}

impl<'a, R, W, T: Timer> GrpcWebReceive<'a, R, W, T> {
    fn new(raw: Receive<'a, R, W, T>) -> Self {
        Self { raw, prefix: None }
    }
}

impl<R: Read, W, T: Timer> GrpcWebReceive<'_, R, W, T> {
    async fn receive_upload_head(
        &mut self,
        head: &mut ResponseHead<'_>,
    ) -> Result<(), CallError<Error<R::Error>>> {
        let status = self
            .raw
            .read_head::<CallError<_>, _>(|status, fields| {
                head.accept_grpc_web(status, fields)?;
                Ok(status)
            })
            .await?;
        if status == 200 {
            // A leading header is not an indication that the server stopped
            // reading the upload. Wait for body progress before dropping it.
            let mut first = [0];
            if self
                .raw
                .read(&mut first)
                .await
                .map_err(BodyError::Transport)?
                != 0
            {
                self.prefix = Some(first[0]);
            }
        }
        Ok(())
    }
}

impl<R, W, T: Timer> bidirectional::ResetStream for GrpcWebReceive<'_, R, W, T> {
    fn reset(&mut self) {
        self.raw.reset();
    }
}

impl<R: Read, W, T: Timer> BodyRead for GrpcWebReceive<'_, R, W, T> {
    type Error = Error<R::Error>;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        if let Some(byte) = output.first_mut()
            && let Some(prefix) = self.prefix.take()
        {
            *byte = prefix;
            return Ok(1);
        }
        self.raw.read(output).await
    }
}

impl<R: Read, W, T: Timer> bidirectional::ResponseBody for GrpcWebReceive<'_, R, W, T> {
    async fn receive_head(
        &mut self,
        head: &mut ResponseHead<'_>,
    ) -> Result<(), CallError<Self::Error>> {
        self.raw
            .read_head(|status, fields| head.accept_grpc_web(status, fields))
            .await
    }
}

impl<R: Read, W, T: Timer> streaming::UploadResponse for GrpcWebReceive<'_, R, W, T> {
    async fn complete(
        self,
        request: streaming::RequestCompletion,
    ) -> Result<streaming::ConnectionDisposition, TransportError<Self::Error>> {
        self.raw.complete(request).await
    }
}
