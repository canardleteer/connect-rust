use alloc::vec::Vec;
use core::{
    cell::{Cell, RefCell},
    future::{Future, poll_fn},
    pin::pin,
    task::{Poll, Waker},
};

use connectrpc_portable::{
    Header, Timeout,
    streaming::{self, CallError, ProtocolError, ResponseHead, UploadRequest, bidirectional},
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};
#[cfg(feature = "unary")]
use connectrpc_portable::{transport::write_body, unary};
use edge_http::{BodyType, ResponseHeaders, io::SendBody};
use embassy_futures::select::{Either, select};
use embedded_io_async::{ErrorType, Read, Write};

use crate::{Error, FIELDS, Input, MAX_CHUNK, Timer, fields, framing, wire};

#[cfg(feature = "grpc-web")]
mod web;
#[cfg(feature = "grpc-web")]
pub use web::{GrpcWebClient, GrpcWebReceive};

#[derive(Default)]
struct Stop {
    stopped: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl Stop {
    fn stop(&self) {
        self.stopped.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    async fn run<T, E, C: Timer>(
        &self,
        work: impl Future<Output = Result<T, Error<E>>>,
        clock: &Deadline<'_, C>,
    ) -> Result<T, TransportError<Error<E>>> {
        let cancel = poll_fn(|cx| {
            if self.stopped.get() {
                Poll::Ready(())
            } else {
                self.waker.replace(Some(cx.waker().clone()));
                Poll::Pending
            }
        });
        let result = select(cancel, clock.0.until(clock.1, work)).await;
        self.waker.take();
        match result {
            Either::First(()) => Err(TransportError::Canceled),
            Either::Second(result) => result.map_err(|_| TransportError::Deadline)?.map_err(wire),
        }
    }
}

struct Deadline<'a, T: Timer>(&'a T, T::Deadline);

struct Socket<'a, R, W> {
    read: R,
    write: W,
    scratch: &'a mut [u8],
}

/// Transport for one HTTP/1.1 exchange on an already connected socket.
/// Create a fresh transport for a subsequent call. Poll the receiver alongside
/// a potentially blocked sender to observe a peer's early rejection.
pub struct Client<'a, R, W, T> {
    socket: Cell<Option<Socket<'a, R, W>>>,
    authority: &'a str,
    writer: Cell<Option<SendBody<W>>>,
    timer: T,
    tx: Stop,
    rx: Stop,
}

impl<'a, R, W, T> Client<'a, R, W, T> {
    /// Supply the Host authority, independent I/O halves, scratch large enough
    /// for a full response head, and a clock. The body decoder reuses the scratch.
    pub fn new(authority: &'a str, read: R, write: W, scratch: &'a mut [u8], timer: T) -> Self {
        Self {
            socket: Cell::new(Some(Socket {
                read,
                write,
                scratch,
            })),
            authority,
            writer: Cell::new(None),
            timer,
            tx: Stop::default(),
            rx: Stop::default(),
        }
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> Client<'_, R, W, T> {
    async fn start<'a, 'head>(
        &'a self,
        method: &[u8],
        path: &str,
        timeout: Option<Timeout>,
        headers: impl Iterator<Item = Header<'head>>,
        length: Option<u64>,
    ) -> Result<(Send<'a, W, T>, Receive<'a, R, W, T>), BodyError<Error<R::Error>>>
    where
        'a: 'head,
    {
        if self.authority.is_empty()
            || !self
                .authority
                .bytes()
                .all(|b| b.is_ascii_graphic() && !b"/?#@".contains(&b))
        {
            return Err(BodyError::Transport(wire(Error::InvalidHeaders)));
        }
        let Socket {
            read,
            mut write,
            scratch,
        } = self
            .socket
            .take()
            .ok_or(BodyError::Transport(wire(Error::InvalidState)))?;
        let end = self.timer.deadline(timeout);
        self.timer
            .until(end, async {
                write.write_all(method).await?;
                write.write_all(b" ").await?;
                write.write_all(path.as_bytes()).await?;
                write.write_all(b" HTTP/1.1\r\n").await?;
                fields(
                    &mut write,
                    headers.chain([Header::new("host", self.authority.as_bytes())]),
                    length,
                )
                .await?;
                write.flush().await
            })
            .await
            .map_err(|_| BodyError::Transport(TransportError::Deadline))?
            .map_err(|e| BodyError::Transport(wire(Error::Io(e))))?;
        let kind = length.map_or(BodyType::Chunked, BodyType::ContentLen);
        self.writer.set(Some(SendBody::new(kind, write)));
        Ok((
            Send {
                clock: Deadline(&self.timer, end),
                tx: &self.tx,
                rx: &self.rx,
                writer: &self.writer,
            },
            Receive {
                head: Some((scratch, read)),
                body: None,
                clock: Deadline(&self.timer, end),
                tx: &self.tx,
                rx: &self.rx,
                writer: &self.writer,
            },
        ))
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> bidirectional::ClientTransport
    for Client<'_, R, W, T>
{
    type Error = Error<R::Error>;
    type Send<'a>
        = Send<'a, W, T>
    where
        Self: 'a;
    type Receive<'a>
        = Receive<'a, R, W, T>
    where
        Self: 'a;

    async fn open<'a>(
        &'a self,
        request: UploadRequest<'_>,
    ) -> Result<(Self::Send<'a>, Self::Receive<'a>), CallError<Self::Error>> {
        Ok(self
            .start(
                b"POST",
                request.path(),
                request.timeout(),
                request.headers(),
                None,
            )
            .await?)
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> streaming::ClientTransport
    for Client<'_, R, W, T>
{
    type Error = Error<R::Error>;
    type Body<'a>
        = Receive<'a, R, W, T>
    where
        Self: 'a;

    async fn exchange<'a>(
        &'a mut self,
        request: streaming::WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Self::Error>> {
        let (mut send, mut receive) = self
            .start(
                b"POST",
                request.path,
                request.timeout,
                request.headers(),
                Some(request.body_len()),
            )
            .await?;
        request.send(&mut send).await?;
        bidirectional::ResponseBody::receive_head(&mut receive, head).await?;
        Ok(receive)
    }
}

impl<R: Read, W: Write<Error = R::Error>, T: Timer> streaming::ClientStreamTransport
    for Client<'_, R, W, T>
{
    type Error = Error<R::Error>;
    type Body<'a>
        = Receive<'a, R, W, T>
    where
        Self: 'a;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl streaming::RequestBody<Self::Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Self::Error>> {
        let (mut send, mut receive) = self
            .start(
                b"POST",
                request.path(),
                request.timeout(),
                request.headers(),
                None,
            )
            .await?;
        {
            // Keep the in-progress head reader if the source finishes first.
            let mut response = pin!(bidirectional::ResponseBody::receive_head(
                &mut receive,
                head
            ));
            match select(response.as_mut(), source.send(&mut send)).await {
                Either::First(result) => result?,
                Either::Second(Ok(())) => response.await?,
                // The peer can finish and close the socket while a write is pending.
                Either::Second(Err(error)) if upload_write_failed(&error) => {
                    response.await.or(Err(error))?;
                }
                Either::Second(Err(error)) => return Err(error),
            }
        }
        Ok(receive)
    }
}

fn upload_write_failed<E>(error: &CallError<E>) -> bool {
    let body = match error {
        CallError::Body(body) | CallError::Envelope(streaming::EnvelopeError::Body(body)) => body,
        _ => return false,
    };
    matches!(
        body,
        BodyError::Transport(TransportError::Io(_) | TransportError::Truncated)
    )
}

#[cfg(feature = "unary")]
impl<R: Read, W: Write<Error = R::Error>, T: Timer> unary::ClientTransport for Client<'_, R, W, T> {
    type Error = Error<R::Error>;

    async fn exchange(
        &mut self,
        request: unary::WireRequest<'_>,
        response: &mut unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), unary::CallError<Self::Error>> {
        self.exchange_unary(b"POST", request, response).await
    }
}

#[cfg(feature = "unary")]
impl<R: Read, W: Write<Error = R::Error>, T: Timer> unary::GetTransport for Client<'_, R, W, T> {
    async fn exchange_get(
        &mut self,
        request: unary::WireRequest<'_>,
        response: &mut unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), unary::CallError<Self::Error>> {
        self.exchange_unary(b"GET", request, response).await
    }
}

#[cfg(feature = "unary")]
impl<R: Read, W: Write<Error = R::Error>, T: Timer> Client<'_, R, W, T> {
    async fn exchange_unary(
        &self,
        method: &[u8],
        request: unary::WireRequest<'_>,
        response: &mut unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), unary::CallError<Error<R::Error>>> {
        let (mut send, mut receive) = self
            .start(
                method,
                request.path,
                request.timeout,
                request.headers(),
                Some(request.body.len() as u64),
            )
            .await?;
        write_body(&mut send, request.body).await?;
        receive
            .read_head::<unary::CallError<_>, _>(|status, fields| response.set_head(status, fields))
            .await?;
        response.read(&mut receive).await
    }
}

/// HTTP request body used by the typed Connect sender.
pub struct Send<'a, W, T: Timer> {
    clock: Deadline<'a, T>,
    tx: &'a Stop,
    rx: &'a Stop,
    writer: &'a Cell<Option<SendBody<W>>>,
}

// Keep the write handle in the exchange between operations. A socket whose
// writer sends FIN on drop must stay open after the HTTP zero chunk. The
// receiver can also retire an idle writer immediately on cancellation.
impl<W: Write, T: Timer> Send<'_, W, T> {
    async fn drive<V>(
        &self,
        operation: impl AsyncFnOnce(&mut SendBody<W>) -> Result<V, Error<W::Error>>,
    ) -> Result<V, TransportError<Error<W::Error>>> {
        let mut body = self.writer.take().ok_or(TransportError::Canceled)?;
        let result = self.tx.run(operation(&mut body), &self.clock).await;
        if !self.rx.stopped.get() {
            self.writer.set(Some(body));
        }
        // A broken pipe can race an already available remote status.
        if matches!(
            &result,
            Err(TransportError::Io(_) | TransportError::Truncated)
        ) {
            self.tx.stop();
        }
        result
    }
}

impl<W: Write, T: Timer> BodyWrite for Send<'_, W, T> {
    type Error = Error<W::Error>;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Self::Error>> {
        let part = &input[..input.len().min(MAX_CHUNK)];
        self.drive(async |body| body.write(part).await).await
    }

    async fn flush(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.drive(async |body| body.flush().await).await
    }

    async fn finish(&mut self) -> Result<(), TransportError<Self::Error>> {
        self.drive(async |body| body.finish().await).await
    }
}

impl<W, T: Timer> bidirectional::ResetStream for Send<'_, W, T> {
    fn reset(&mut self) {
        if !self.tx.stopped.get() {
            self.rx.stop();
            self.tx.stop();
            self.writer.take();
        }
    }
}

// Read response heads exactly, including interim 1xx heads, without a socket
// operation for every header byte. Any prefetched body belongs to this reader.
struct ReadAhead<R> {
    io: R,
    bytes: [u8; 256],
    unread: core::ops::Range<usize>,
}

impl<R: ErrorType> ErrorType for ReadAhead<R> {
    type Error = R::Error;
}

impl<R: Read> Read for ReadAhead<R> {
    async fn read(&mut self, out: &mut [u8]) -> Result<usize, R::Error> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.unread.is_empty() {
            if out.len() >= self.bytes.len() {
                return self.io.read(out).await;
            }
            self.unread = 0..self.io.read(&mut self.bytes).await?;
        }
        let start = self.unread.start;
        let n = self.unread.len().min(out.len());
        self.unread.start += n;
        out[..n].copy_from_slice(&self.bytes[start..start + n]);
        Ok(n)
    }
}

/// HTTP response reader used by the typed Connect receiver.
pub struct Receive<'a, R, W, T: Timer> {
    head: Option<(&'a mut [u8], R)>,
    body: Option<Input<'a, ReadAhead<R>>>,
    clock: Deadline<'a, T>,
    tx: &'a Stop,
    rx: &'a Stop,
    writer: &'a Cell<Option<SendBody<W>>>,
}

impl<R, W, T: Timer> Drop for Receive<'_, R, W, T> {
    fn drop(&mut self) {
        self.rx.stop();
        self.tx.stop();
        self.writer.take();
    }
}

impl<R, W, T: Timer> bidirectional::ResetStream for Receive<'_, R, W, T> {
    fn reset(&mut self) {
        self.rx.stop();
        self.tx.stop();
    }
}

impl<R: Read, W, T: Timer> BodyRead for Receive<'_, R, W, T> {
    type Error = Error<R::Error>;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Self::Error>> {
        let body = self
            .body
            .as_mut()
            .ok_or_else(|| wire(Error::InvalidState))?;
        let n = self.rx.run(body.read(output), &self.clock).await?;
        if !output.is_empty() {
            self.tx.stop();
        }
        Ok(n)
    }
}

impl<R: Read, W, T: Timer> Receive<'_, R, W, T> {
    async fn read_head<E, H>(
        &mut self,
        accept: impl FnOnce(u16, &[Header<'_>]) -> Result<H, ProtocolError>,
    ) -> Result<H, E>
    where
        E: From<BodyError<Error<R::Error>>> + From<ProtocolError>,
    {
        let (scratch, io) = self
            .head
            .take()
            .ok_or(BodyError::Transport(wire(Error::InvalidState)))?;
        let mut reader = ReadAhead {
            io,
            bytes: [0; 256],
            unread: 0..0,
        };
        let (kind, accepted) = loop {
            let mut http = ResponseHeaders::<FIELDS>::new();
            self.rx
                .run(http.receive(scratch, &mut reader, true), &self.clock)
                .await
                .map_err(BodyError::Transport)?;
            if !http.http11 || http.code == 101 || http.code < 100 {
                return Err(BodyError::Transport(wire(Error::InvalidHeaders)).into());
            }
            if http.code < 200 {
                continue;
            }
            let fields: Vec<_> = http
                .headers
                .iter_raw()
                .map(|(k, v)| Header::new(k, v))
                .collect();
            let kind = framing(fields.iter().copied(), BodyType::Raw)
                .map_err(|e| BodyError::Transport(wire(e)))?;
            let accepted = accept(http.code, &fields)?;
            if http.code != 200 {
                self.tx.stop();
            }
            break (kind, accepted);
        };
        self.body =
            Some(Input::new(kind, scratch, 0, reader).map_err(|e| BodyError::Transport(wire(e)))?);
        Ok(accepted)
    }
}

impl<R: Read, W, T: Timer> bidirectional::ResponseBody for Receive<'_, R, W, T> {
    async fn receive_head(
        &mut self,
        head: &mut ResponseHead<'_>,
    ) -> Result<(), CallError<Self::Error>> {
        self.read_head(|status, fields| head.accept(status, fields))
            .await
    }
}

impl<R: Read, W, T: Timer> streaming::UploadResponse for Receive<'_, R, W, T> {
    async fn complete(
        self,
        _request: streaming::RequestCompletion,
    ) -> Result<streaming::ConnectionDisposition, TransportError<Self::Error>> {
        Ok(streaming::ConnectionDisposition::Retired)
    }
}
