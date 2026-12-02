use core::{
    future::{Future, poll_fn},
    pin::pin,
    task::{Context, Poll},
};

use connectrpc_portable::{
    Elapsed, Timer,
    connection::{Connected, EstablishError, establish_until},
};
use h2_net::conn::{Client, Role, Server};

use crate::{Dial, Endpoint, Error, MAX_OUTPUT};

/// A caller-provided socket for the portable HTTP/2 driver.
///
/// Register a waker on `Pending`. Reads and writes report the transferred
/// count. Buffered transports, including TLS, must implement `poll_flush`.
/// Methods must not re-enter the endpoint.
pub trait Socket {
    /// The platform socket error.
    type Error;

    /// Read available bytes. Zero on a nonempty buffer marks EOF.
    fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        output: &mut [u8],
    ) -> Poll<Result<usize, Self::Error>>;

    /// Write available bytes. Zero on a nonempty buffer is a write failure.
    fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<Result<usize, Self::Error>>;

    /// Flush previously accepted writes. Unbuffered sockets are always ready.
    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
}

/// An HTTP/2 socket or protocol failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DriverError<E> {
    /// The socket read failed.
    #[error("HTTP/2 socket read failed")]
    Read(#[source] E),
    /// The socket write or flush failed.
    #[error("HTTP/2 socket write failed")]
    Write(#[source] E),
    /// The HTTP/2 engine rejected the exchange.
    #[error(transparent)]
    Protocol(#[from] Error),
    /// The socket reported more bytes than it was offered.
    #[error("invalid byte count from the HTTP/2 socket")]
    Progress,
    /// The socket reported a zero-byte write despite having output.
    #[error("HTTP/2 socket wrote zero bytes")]
    WriteZero,
    /// The connection ended before setup or active streams could finish.
    #[error("HTTP/2 connection closed before the exchange completed")]
    Closed,
    /// The absolute deadline elapsed before graceful shutdown completed.
    #[error("HTTP/2 shutdown deadline elapsed")]
    ShutdownDeadline(#[source] Elapsed),
}

/// A failure during HTTP/2 connection establishment.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SetupError<C, E> {
    /// Resolution or socket establishment failed.
    #[error("HTTP/2 socket establishment failed")]
    Connect(#[source] C),
    /// The connected socket failed during the HTTP/2 preface exchange.
    #[error("HTTP/2 handshake failed")]
    Handshake(#[source] DriverError<E>),
}

/// Owns an HTTP/2 socket. Drive it on the same executor thread as
/// its endpoint. Dropping the driver releases the socket and notifies calls.
pub struct Driver<S, R: Role = Client> {
    socket: S,
    needs_flush: bool,
    read_eof: bool,
    // Fields drop in declaration order: release the socket before marking
    // the endpoint closed and waking calls that can now reserve a slot.
    retire: Retire<R>,
}

struct Retire<R: Role>(Endpoint<R>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Drive {
    Establish,
    Run,
    Shutdown,
}

impl Dial {
    /// Complete routing and the HTTP/2 handshake under one absolute deadline.
    /// The `connect` future supplies the connected socket and its HTTP
    /// authority, including the scheme. Complete any TLS handshake and
    /// certificate verification before returning the socket.
    /// Readiness requires valid peer SETTINGS, the peer's acknowledgment of
    /// our SETTINGS, and transmission of the client's handshake output.
    /// Poll the returned driver alongside generated calls.
    pub async fn establish<'a, T: Timer, S: Socket, E>(
        timer: &T,
        deadline: T::Deadline,
        connect: impl Future<Output = Result<Connected<'a, S>, E>>,
    ) -> Result<(Self, Driver<S>), EstablishError<SetupError<E, S::Error>>> {
        establish_until(timer, deadline, async {
            let Connected { authority, socket } = connect.await.map_err(SetupError::Connect)?;
            let dial = Self::with_authority(authority);
            let mut driver = Driver::new(socket, dial.endpoint.clone());
            poll_fn(|cx| driver.poll_io(cx, Drive::Establish))
                .await
                .map_err(SetupError::Handshake)?;
            Ok((dial, driver))
        })
        .await
    }
}

impl<S: Socket> Driver<S, Server> {
    /// Pair an accepted socket with a server endpoint.
    /// Drive the socket alongside calls accepted from the endpoint.
    pub fn server(socket: S) -> (Endpoint<Server>, Self) {
        let endpoint = Endpoint::server();
        let driver = Self::new(socket, endpoint.clone());
        (endpoint, driver)
    }
}

impl<S: Socket, R: Role> Driver<S, R> {
    fn new(socket: S, endpoint: Endpoint<R>) -> Self {
        Self {
            socket,
            needs_flush: false,
            read_eof: false,
            retire: Retire(endpoint),
        }
    }

    /// Inspect the endpoint or retain a shared handle before driving it.
    pub fn endpoint(&self) -> &Endpoint<R> {
        &self.retire.0
    }

    /// Drive the connection until it ends. Cancellation drops the socket.
    pub async fn run(mut self) -> Result<(), DriverError<S::Error>> {
        poll_fn(|cx| self.poll_io(cx, Drive::Run)).await
    }

    /// Drive the socket until it ends or the signal supplies an absolute
    /// shutdown deadline. When signaled, stop admission and flush the
    /// engine's graceful shutdown exchange while accepted calls finish.
    /// At expiry, release the socket and wake unfinished calls.
    pub async fn run_until_shutdown<T: Timer>(
        mut self,
        timer: &T,
        signal: impl Future<Output = T::Deadline>,
    ) -> Result<(), DriverError<S::Error>> {
        let deadline = {
            let mut signal = pin!(signal);
            poll_fn(|cx| {
                if let Poll::Ready(deadline) = signal.as_mut().poll(cx) {
                    return Poll::Ready(Ok(Some(deadline)));
                }
                self.poll_io(cx, Drive::Run)
                    .map(|result| result.map(|()| None))
            })
            .await?
        };
        if let Some(deadline) = deadline {
            self.retire.0.shutdown();
            timer
                .until(deadline, poll_fn(|cx| self.poll_io(cx, Drive::Shutdown)))
                .await
                .map_err(DriverError::ShutdownDeadline)??;
        }
        Ok(())
    }

    fn poll_io(
        &mut self,
        cx: &mut Context<'_>,
        phase: Drive,
    ) -> Poll<Result<(), DriverError<S::Error>>> {
        let endpoint = &self.retire.0;
        endpoint.watch_driver(cx);
        let mut input = [0; 512];
        for _ in 0..32 {
            let written = endpoint.output(|bytes| match self.socket.poll_write(cx, bytes) {
                Poll::Pending => Ok(0),
                Poll::Ready(Ok(0)) => Err(DriverError::WriteZero),
                Poll::Ready(Ok(count)) if count <= bytes.len() => Ok(count),
                Poll::Ready(Ok(_)) => Err(DriverError::Progress),
                Poll::Ready(Err(error)) => Err(DriverError::Write(error)),
            })?;
            self.needs_flush |= written != 0;
            let output_len = endpoint.output_len();
            // A buffered writer may need a flush to accept further bytes.
            let flushed = if self.needs_flush
                && (output_len == 0 || written == 0)
                && let Poll::Ready(result) = self.socket.poll_flush(cx)
            {
                result.map_err(DriverError::Write)?;
                self.needs_flush = false;
                true
            } else {
                false
            };
            let done = endpoint.is_done();
            if !self.needs_flush && (done || self.read_eof) {
                return if phase == Drive::Establish || (phase == Drive::Shutdown && !done) {
                    Poll::Ready(Err(DriverError::Closed))
                } else {
                    Poll::Ready(Ok(()))
                };
            }
            if phase == Drive::Establish
                && !self.needs_flush
                && output_len == 0
                && endpoint.is_ready()
            {
                return Poll::Ready(Ok(()));
            }
            if !self.read_eof && output_len < MAX_OUTPUT as usize {
                match self.socket.poll_read(cx, &mut input) {
                    Poll::Ready(Ok(0))
                        if !done && (phase != Drive::Run || endpoint.active().1 != 0) =>
                    {
                        return Poll::Ready(Err(DriverError::Closed));
                    }
                    Poll::Ready(Ok(0)) if !self.needs_flush => return Poll::Ready(Ok(())),
                    Poll::Ready(Ok(0)) => self.read_eof = true,
                    Poll::Ready(Ok(count)) => {
                        let bytes = input.get(..count).ok_or(DriverError::Progress)?;
                        endpoint.input(bytes)?;
                        continue;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(DriverError::Read(error))),
                    Poll::Pending => {}
                }
            }
            if written == 0 && !flushed {
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<R: Role> Drop for Retire<R> {
    fn drop(&mut self) {
        self.0.disconnected();
    }
}

#[cfg(test)]
mod tests {
    use core::task::Waker;

    use super::*;

    struct Buffered {
        flush: Poll<Result<(), u8>>,
        writes: usize,
        reads: usize,
    }

    impl Socket for Buffered {
        type Error = u8;

        fn poll_read(&mut self, _: &mut Context<'_>, _: &mut [u8]) -> Poll<Result<usize, u8>> {
            self.reads += 1;
            Poll::Ready(Ok(0))
        }

        fn poll_write(&mut self, _: &mut Context<'_>, input: &[u8]) -> Poll<Result<usize, u8>> {
            self.writes += 1;
            Poll::Ready(Ok(input.len().min(7)))
        }

        fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<Result<(), u8>> {
            self.flush
        }
    }

    #[test]
    fn read_eof_preserves_pending_writes_and_flush_errors() {
        let mut cx = Context::from_waker(Waker::noop());
        for result in [Ok(()), Err(17)] {
            let mut driver = Driver::new(
                Buffered {
                    flush: Poll::Pending,
                    writes: 0,
                    reads: 0,
                },
                Endpoint::client(),
            );
            assert!(driver.poll_io(&mut cx, Drive::Run).is_pending());
            assert!(driver.socket.writes > 1);
            assert_eq!(driver.socket.reads, 1);
            driver.socket.flush = Poll::Ready(result);
            let completion = driver.poll_io(&mut cx, Drive::Run);
            match result {
                Ok(()) => assert!(matches!(completion, Poll::Ready(Ok(())))),
                Err(code) => assert!(
                    matches!(completion, Poll::Ready(Err(DriverError::Write(actual))) if actual == code)
                ),
            }
        }
    }
}
