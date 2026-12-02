use alloc::{string::ToString, vec::Vec};
use core::cell::Cell;

use connectrpc_portable::{
    Header, Limits,
    compression::CompressionConfig,
    streaming::{
        ConnectionDisposition, Request, RequestError, ResponseTransport, ServerTransport,
        WireResponseHead,
    },
    transport::{BodyRead, BodyWrite, TransportError},
};
#[cfg(feature = "unary")]
use connectrpc_portable::{compression::Encoding, unary};
use edge_http::{BodyType, RequestHeaders, io::SendBody};
use embedded_io_async::{ErrorType, Read, Write};

use crate::{Error, FIELDS, Input, MAX_CHUNK, fields, framing, wire};

#[cfg(feature = "grpc-web")]
use connectrpc_portable::grpc_web;

/// Accept one binary gRPC-Web request and its reusable HTTP body adapters.
#[cfg(feature = "grpc-web")]
pub async fn accept_grpc_web<'io, 'limits, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &'limits Limits,
) -> Result<
    (
        Result<grpc_web::Request<'limits>, grpc_web::Rejection>,
        Server<'io, R, W>,
    ),
    Error<R::Error>,
> {
    accept_grpc_web_with_compression(read, write, scratch, limits, CompressionConfig::identity())
        .await
}

#[cfg(feature = "grpc-web")]
/// Accept the request with portable message compression.
pub async fn accept_grpc_web_with_compression<'io, 'limits, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &'limits Limits,
    compression: &'limits CompressionConfig,
) -> Result<
    (
        Result<grpc_web::Request<'limits>, grpc_web::Rejection>,
        Server<'io, R, W>,
    ),
    Error<R::Error>,
> {
    let (http, server) = receive_request(read, write, scratch).await?;
    let fields: Vec<_> = request_fields(&http).collect();
    let head = grpc_web::Request::prepare_with_compression(
        &http.method.to_string(),
        http.path,
        &fields,
        limits,
        compression,
    );
    Ok((head, server))
}

/// Read one HTTP/1.1 request head. Supply fixed header/read-ahead storage and
/// run this future under a header deadline. Dispatch the validated request
/// through the generated server, or use the returned rejection's `respond`.
pub async fn accept<'io, 'limits, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &'limits Limits,
) -> Result<(Result<Request<'limits>, RequestError>, Server<'io, R, W>), Error<R::Error>> {
    accept_with_compression(read, write, scratch, limits, CompressionConfig::identity()).await
}

/// Accept the request with portable message compression.
pub async fn accept_with_compression<'io, 'limits, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &'limits Limits,
    compression: &'limits CompressionConfig,
) -> Result<(Result<Request<'limits>, RequestError>, Server<'io, R, W>), Error<R::Error>> {
    let (http, server) = receive_request(read, write, scratch).await?;
    let fields: Vec<_> = request_fields(&http).collect();
    let request = Request::prepare_with_compression(
        &http.method.to_string(),
        http.path,
        &fields,
        limits,
        compression,
    );
    Ok((request, server))
}

#[cfg(feature = "unary")]
/// Failure reading or sending a unary HTTP exchange.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum UnaryError<E> {
    /// HTTP framing or socket I/O failed.
    #[error(transparent)]
    Http(#[from] Error<E>),
    /// Generated dispatch could not encode the reply.
    #[error(transparent)]
    Response(#[from] unary::ResponseError),
}

#[cfg(feature = "unary")]
/// Accept one unary POST, lend its prepared request and body reader to
/// dispatch, and send the encoded reply with a fixed content length.
///
/// The callback reads the request into caller-provided storage before
/// invoking generated dispatch. It can answer a prepared rejection without
/// reading the body. Apply the caller’s deadlines to header reads, dispatch,
/// and reply writes. Use [Server::retire] under a short cleanup deadline.
///
/// # Errors
///
/// Returns [UnaryError::Http] for HTTP framing and socket failures or
/// [UnaryError::Response] if dispatch cannot encode a reply.
pub async fn accept_unary<'io, 'reply, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &Limits,
    dispatch: impl AsyncFnOnce(
        Result<unary::Request<'_>, unary::RequestError>,
        &mut RequestBody<'_, 'io, R>,
    ) -> Result<unary::WireResponse<'reply>, unary::ResponseError>,
) -> Result<Server<'io, R, W>, UnaryError<R::Error>> {
    accept_unary_with_compression(
        read,
        write,
        scratch,
        limits,
        CompressionConfig::identity(),
        dispatch,
    )
    .await
}

#[cfg(feature = "unary")]
/// Accept one unary POST with portable compression.
pub async fn accept_unary_with_compression<'io, 'reply, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &Limits,
    compression: &CompressionConfig,
    dispatch: impl AsyncFnOnce(
        Result<unary::Request<'_>, unary::RequestError>,
        &mut RequestBody<'_, 'io, R>,
    ) -> Result<unary::WireResponse<'reply>, unary::ResponseError>,
) -> Result<Server<'io, R, W>, UnaryError<R::Error>> {
    let (http, mut server) = receive_request(read, write, scratch).await?;
    let fields: Vec<_> = request_fields(&http).collect();
    let request = unary::Request::prepare_with_compression(
        &http.method.to_string(),
        http.path,
        &fields,
        limits,
        compression,
    );
    let coding = request
        .as_ref()
        .map_or(Encoding::IDENTITY, unary::Request::response_encoding);
    let (mut input, _) = server.bodies();
    let reply = dispatch(request, &mut input)
        .await?
        .compress(compression, coding, limits)?;
    send_unary(&mut server, reply).await?;
    Ok(server)
}

#[cfg(feature = "unary")]
/// Accept a unary POST or an explicit cacheable GET. Decode the bounded GET
/// query into `decoded` before dispatch. Generated dispatch enforces the
/// method's `NO_SIDE_EFFECTS` declaration.
///
/// # Errors
///
/// Returns the same errors as [accept_unary].
pub async fn accept_unary_with_get<'io, 'reply, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &Limits,
    bounds: unary::GetLimits,
    decoded: &mut [u8],
    dispatch: impl AsyncFnOnce(
        Result<unary::Request<'_>, unary::RequestError>,
        &mut UnaryBody<'_, 'io, R>,
    ) -> Result<unary::WireResponse<'reply>, unary::ResponseError>,
) -> Result<Server<'io, R, W>, UnaryError<R::Error>> {
    accept_unary_with_get_config(
        read,
        write,
        scratch,
        limits,
        unary::GetConfig::identity(bounds),
        decoded,
        dispatch,
    )
    .await
}

#[cfg(feature = "unary")]
/// Accept a unary POST or cacheable GET using the endpoint's compression
/// configuration. For GET, the query carries the request coding and the
/// response varies by `Accept-Encoding`.
///
/// # Errors
///
/// Returns the errors described by [accept_unary]. Response compression
/// failures also return [UnaryError::Response].
pub async fn accept_unary_with_get_config<'io, 'reply, R: Read, W: Write<Error = R::Error>>(
    read: R,
    write: W,
    scratch: &'io mut [u8],
    limits: &Limits,
    get: unary::GetConfig<'_>,
    decoded: &mut [u8],
    dispatch: impl AsyncFnOnce(
        Result<unary::Request<'_>, unary::RequestError>,
        &mut UnaryBody<'_, 'io, R>,
    ) -> Result<unary::WireResponse<'reply>, unary::ResponseError>,
) -> Result<Server<'io, R, W>, UnaryError<R::Error>> {
    let (http, mut server) = receive_request(read, write, scratch).await?;
    let fields: Vec<_> = request_fields(&http).collect();
    let reply = if http.method == edge_http::Method::Get {
        let empty = matches!(
            framing(fields.iter().copied(), BodyType::ContentLen(0))?,
            BodyType::ContentLen(0)
        );
        let prepared = if empty {
            server.eof.set(true);
            unary::Request::prepare_get_with_config(http.path, &fields, limits, get, decoded)
        } else {
            Err(unary::GetError::Body.into())
        };
        let (request, bytes) = match prepared {
            Ok((request, bytes)) => (Ok(request), bytes),
            Err(error) => (Err(error), &[][..]),
        };
        let coding = request
            .as_ref()
            .map_or(Encoding::IDENTITY, unary::Request::response_encoding);
        dispatch(request, &mut UnaryBody::Get(bytes))
            .await?
            .compress_get(get.compression, coding, limits)?
    } else {
        let request = unary::Request::prepare_with_compression(
            &http.method.to_string(),
            http.path,
            &fields,
            limits,
            get.compression,
        );
        let coding = request
            .as_ref()
            .map_or(Encoding::IDENTITY, unary::Request::response_encoding);
        let (input, _) = server.bodies();
        dispatch(request, &mut UnaryBody::Post(input))
            .await?
            .compress(get.compression, coding, limits)?
    };
    send_unary(&mut server, reply).await?;
    Ok(server)
}

#[cfg(feature = "unary")]
/// The request message source supplied by [`accept_unary_with_get`].
pub enum UnaryBody<'a, 'io, R> {
    /// Read a bare unary POST from the connection.
    Post(RequestBody<'a, 'io, R>),
    /// The already decoded bytes of a GET query message.
    Get(&'a [u8]),
}

#[cfg(feature = "unary")]
impl<R: Read> BodyRead for UnaryBody<'_, '_, R> {
    type Error = Error<R::Error>;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        match self {
            Self::Post(body) => body.read(output).await,
            Self::Get(bytes) => {
                let count = output.len().min(bytes.len());
                output[..count].copy_from_slice(&bytes[..count]);
                *bytes = &bytes[count..];
                Ok(count)
            }
        }
    }
}

#[cfg(feature = "unary")]
async fn send_unary<R: Read, W: Write<Error = R::Error>>(
    server: &mut Server<'_, R, W>,
    reply: unary::WireResponse<'_>,
) -> Result<(), Error<R::Error>> {
    let writer = server.output.as_raw_writer();
    async {
        response_head(
            writer,
            reply.status,
            reply.headers(),
            Some(reply.wire_body().len() as u64),
        )
        .await?;
        writer.write_all(reply.wire_body()).await?;
        writer.flush().await
    }
    .await
    .map_err(Error::Io)
}

fn request_fields<'a>(http: &'a RequestHeaders<'_, FIELDS>) -> impl Iterator<Item = Header<'a>> {
    http.headers.iter_raw().map(|(k, v)| Header::new(k, v))
}

async fn receive_request<'io, R: Read, W: Write<Error = R::Error>>(
    mut read: R,
    write: W,
    scratch: &'io mut [u8],
) -> Result<(RequestHeaders<'io, FIELDS>, Server<'io, R, W>), Error<R::Error>> {
    let mut http = RequestHeaders::<FIELDS>::new();
    let (buf, n) = http.receive(scratch, &mut read, false).await?;
    if !http.http11 {
        return Err(Error::InvalidHeaders);
    }
    let kind = framing(request_fields(&http), BodyType::ContentLen(0))?;
    Ok((
        http,
        Server {
            input: Input::new(kind, buf, n, read)?,
            output: SendBody::new(
                BodyType::Chunked,
                Buffered {
                    io: write,
                    buf: [0; 512],
                    used: 0,
                },
            ),
            eof: Cell::new(false),
            started: false,
        },
    ))
}

async fn response_head<'a, W: Write>(
    writer: &mut W,
    status: u16,
    headers: impl Iterator<Item = Header<'a>>,
    length: Option<u64>,
) -> Result<(), W::Error> {
    writer.write_all(b"HTTP/1.1 ").await?;
    writer.write_all(status.to_string().as_bytes()).await?;
    writer.write_all(b" \r\n").await?;
    fields(writer, headers, length).await
}

// Coalesce a short early rejection with its response head. A peer may stop
// writing as soon as it sees headers, while the request is still in flight.
struct Buffered<W> {
    io: W,
    buf: [u8; 512],
    used: usize,
}

impl<W: ErrorType> ErrorType for Buffered<W> {
    type Error = W::Error;
}

impl<W: Write> Write for Buffered<W> {
    async fn write(&mut self, input: &[u8]) -> Result<usize, W::Error> {
        if self.used == self.buf.len() {
            self.flush().await?;
        }
        if self.used == 0 && input.len() >= self.buf.len() {
            return self.io.write(input).await;
        }
        let n = input.len().min(self.buf.len() - self.used);
        self.buf[self.used..self.used + n].copy_from_slice(&input[..n]);
        self.used += n;
        Ok(n)
    }

    async fn flush(&mut self) -> Result<(), W::Error> {
        self.io.write_all(&self.buf[..self.used]).await?;
        self.used = 0;
        self.io.flush().await
    }
}

/// One accepted HTTP exchange. Dispatch its bodies under the caller's
/// absolute call deadline. Dropping the exchange retires both supplied halves.
pub struct Server<'io, R, W> {
    input: Input<'io, R>,
    output: SendBody<Buffered<W>>,
    eof: Cell<bool>,
    started: bool,
}

impl<'io, R: Read, W: Write<Error = R::Error>> Server<'io, R, W> {
    /// Borrow the two bodies for the generated server's dispatch method.
    pub fn bodies(&mut self) -> (RequestBody<'_, 'io, R>, ResponseBody<'_, W>) {
        (
            RequestBody {
                input: &mut self.input,
                eof: &self.eof,
            },
            ResponseBody {
                output: &mut self.output,
                eof: &self.eof,
                started: &mut self.started,
            },
        )
    }

    /// Whether the handler observed request end-of-body.
    pub fn request_complete(&self) -> bool {
        self.eof.get()
    }

    /// Half-close the socket and discard up to the supplied number of unread
    /// network bytes. Run under a short cleanup deadline; dropping this future
    /// also retires the connection. A new call uses a fresh socket.
    pub async fn retire(
        self,
        shutdown_write: impl AsyncFnOnce(&mut W) -> Result<(), W::Error>,
        discard_limit: usize,
    ) -> Result<ConnectionDisposition, W::Error> {
        let mut write = self.output.release().io;
        shutdown_write(&mut write).await?;
        if !self.eof.get() {
            let mut read = self.input.body.release().io;
            let mut remaining = discard_limit;
            let mut discard = [0; 128];
            while remaining > 0 {
                let cap = remaining.min(discard.len());
                let n = read.read(&mut discard[..cap]).await?;
                if n == 0 {
                    break;
                }
                remaining -= n;
            }
        }
        Ok(ConnectionDisposition::Retired)
    }
}

impl<R: Read, W: Write<Error = R::Error>> BodyRead for Server<'_, R, W> {
    type Error = Error<R::Error>;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        self.bodies().0.read(output).await
    }
}

impl<R: Read, W: Write<Error = R::Error>> BodyWrite for Server<'_, R, W> {
    type Error = Error<R::Error>;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Self::Error>> {
        self.bodies().1.write(input).await
    }

    async fn flush(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.bodies().1.flush().await
    }

    async fn finish(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.bodies().1.finish().await
    }
}

impl<R: Read, W: Write<Error = R::Error>> ServerTransport for Server<'_, R, W> {
    async fn start(
        &mut self,
        head: WireResponseHead<'_>,
    ) -> Result<(), TransportError<Error<R::Error>>> {
        let complete = head.request_complete;
        let (_, mut output) = self.bodies();
        output.start_response(head).await?;
        if complete {
            output.flush().await?;
        }
        Ok(())
    }
}

/// Incremental HTTP request body for generated handlers.
pub struct RequestBody<'a, 'io, R> {
    input: &'a mut Input<'io, R>,
    eof: &'a Cell<bool>,
}

impl<R: Read> BodyRead for RequestBody<'_, '_, R> {
    type Error = Error<R::Error>;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        let n = self.input.read(output).await.map_err(wire)?;
        if n == 0 && !output.is_empty() {
            self.eof.set(true);
        }
        Ok(n)
    }
}

/// Chunked responder. An application message requires request EOF. An early
/// terminal status can be sent while an upload is still in progress.
pub struct ResponseBody<'a, W> {
    output: &'a mut SendBody<Buffered<W>>,
    eof: &'a Cell<bool>,
    started: &'a mut bool,
}

impl<W: Write> ResponseBody<'_, W> {
    async fn start_http<'a>(
        &mut self,
        status: u16,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(), TransportError<Error<W::Error>>> {
        if core::mem::replace(self.started, true) {
            return Err(wire(Error::InvalidState));
        }
        response_head(self.output.as_raw_writer(), status, fields, None)
            .await
            .map_err(|error| wire(Error::Io(error)))
    }
}

#[cfg(feature = "grpc-web")]
impl<W: Write> grpc_web::ResponseSink for ResponseBody<'_, W> {
    fn check_ready(&self) -> Result<(), TransportError<Self::Error>> {
        self.check_response_ready()
    }

    async fn start_http(
        &mut self,
        status: u16,
        fields: &[Header<'_>],
    ) -> Result<(), TransportError<Self::Error>> {
        self.start_http(status, fields.iter().copied()).await
    }
}

impl<W: Write> ResponseTransport for ResponseBody<'_, W> {
    fn check_response_ready(&self) -> Result<(), TransportError<Self::Error>> {
        if self.eof.get() {
            Ok(())
        } else {
            Err(wire(Error::InvalidState))
        }
    }

    async fn start_response(
        &mut self,
        head: WireResponseHead<'_>,
    ) -> Result<(), TransportError<Self::Error>> {
        self.start_http(head.status, head.headers()).await
    }
}

impl<W: Write> BodyWrite for ResponseBody<'_, W> {
    type Error = Error<W::Error>;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Self::Error>> {
        if !*self.started {
            return Err(wire(Error::InvalidState));
        }
        self.output
            .write(&input[..input.len().min(MAX_CHUNK)])
            .await
            .map_err(wire)
    }

    async fn flush(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.output.flush().await.map_err(wire)
    }

    async fn finish(&mut self) -> Result<(), TransportError<Self::Error>> {
        if !*self.started {
            return Err(wire(Error::InvalidState));
        }
        self.output.finish().await.map_err(wire)
    }
}
