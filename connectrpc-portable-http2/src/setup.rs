use core::{
    future::{Future, poll_fn},
    pin::pin,
    task::{Context, Poll},
    time::Duration,
};

use connectrpc_portable::{
    Elapsed, Timeout, Timer,
    connection::{Connected, EstablishError, establish_until},
};
use h2_net::conn::{Client, Role, Server};

use crate::{Dial, Endpoint, Error, Lifecycle, MAX_OUTPUT};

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

/// Caller-selected HTTP/2 keepalive timing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Keepalive {
    interval: Timeout,
    timeout: Timeout,
}

/// A zero or unrepresentable keepalive duration.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("HTTP/2 keepalive durations must be positive and fit in ten decimal milliseconds")]
pub struct InvalidKeepalive;

impl Keepalive {
    /// Set the delay before each probe and the budget for completing it.
    /// Partial milliseconds round up to the next millisecond.
    ///
    /// # Errors
    ///
    /// Both durations must be positive and representable by [`Timeout`].
    pub fn new(interval: Duration, timeout: Duration) -> Result<Self, InvalidKeepalive> {
        if interval.is_zero() || timeout.is_zero() {
            return Err(InvalidKeepalive);
        }
        Ok(Self {
            interval: interval.try_into().map_err(|_| InvalidKeepalive)?,
            timeout: timeout.try_into().map_err(|_| InvalidKeepalive)?,
        })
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
    /// The absolute deadline elapsed before the probe was flushed and acknowledged.
    #[error("HTTP/2 keepalive deadline elapsed")]
    KeepaliveTimeout(#[source] Elapsed),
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

enum Drive<'a> {
    Establish,
    Run,
    Shutdown,
    WaitForSetup,
    WaitForProbe,
    Probe(&'a mut Probe),
}

enum Progress {
    Finished,
    Ready,
    Draining,
    Acknowledged,
}

struct Probe {
    payload: [u8; 8],
    remaining: Option<usize>,
    flushed: bool,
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
        self.drive().await
    }

    /// Drive the connection with periodic PING probes after HTTP/2 setup.
    ///
    /// Each probe has one deadline covering output capacity, writes, flush
    /// and its matching acknowledgment. Timeout retires the connection.
    /// Probing stops when either endpoint starts draining the connection.
    ///
    /// # Errors
    ///
    /// Returns a driver error on I/O, protocol failure, or keepalive expiry.
    pub async fn run_with_keepalive<T: Timer>(
        mut self,
        timer: &T,
        keepalive: Keepalive,
    ) -> Result<(), DriverError<S::Error>> {
        self.drive_keepalive(timer, keepalive).await
    }

    /// Drive the socket until it ends or the signal supplies an absolute
    /// shutdown deadline. When signaled, stop admission and flush the
    /// engine's graceful shutdown exchange while accepted calls finish.
    /// At expiry, release the socket and wake unfinished calls.
    pub async fn run_until_shutdown<T: Timer>(
        self,
        timer: &T,
        signal: impl Future<Output = T::Deadline>,
    ) -> Result<(), DriverError<S::Error>> {
        self.drive_until_shutdown(timer, signal, None).await
    }

    /// Drive periodic keepalive until the connection ends or shutdown begins.
    /// The signal supplies the absolute deadline for graceful shutdown.
    ///
    /// # Errors
    ///
    /// Returns a driver error on I/O, protocol failure, keepalive expiry,
    /// or expiration of the graceful shutdown deadline.
    pub async fn run_with_keepalive_until_shutdown<T: Timer>(
        self,
        timer: &T,
        keepalive: Keepalive,
        signal: impl Future<Output = T::Deadline>,
    ) -> Result<(), DriverError<S::Error>> {
        self.drive_until_shutdown(timer, signal, Some(keepalive))
            .await
    }

    async fn drive_until_shutdown<T: Timer>(
        mut self,
        timer: &T,
        signal: impl Future<Output = T::Deadline>,
        keepalive: Option<Keepalive>,
    ) -> Result<(), DriverError<S::Error>> {
        let deadline = {
            let mut signal = pin!(signal);
            let mut driving = pin!(async {
                match keepalive {
                    Some(keepalive) => self.drive_keepalive(timer, keepalive).await,
                    None => self.drive().await,
                }
            });
            poll_fn(|cx| {
                if let Poll::Ready(deadline) = signal.as_mut().poll(cx) {
                    return Poll::Ready(Ok(Some(deadline)));
                }
                driving
                    .as_mut()
                    .poll(cx)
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

    async fn drive(&mut self) -> Result<(), DriverError<S::Error>> {
        poll_fn(|cx| self.poll_io(cx, Drive::Run)).await?;
        Ok(())
    }

    async fn drive_keepalive<T: Timer>(
        &mut self,
        timer: &T,
        keepalive: Keepalive,
    ) -> Result<(), DriverError<S::Error>> {
        let mut progress = poll_fn(|cx| self.poll_io(cx, Drive::WaitForSetup)).await?;
        // Keep the high bit set so these payloads cannot equal the engine's
        // reserved ASCII shutdown payload.
        let mut sequence = 1_u64 << 63;
        while matches!(progress, Progress::Ready | Progress::Acknowledged) {
            let interval = timer.deadline(Some(keepalive.interval));
            if let Ok(result) = timer
                .until(
                    interval,
                    poll_fn(|cx| self.poll_io(cx, Drive::WaitForProbe)),
                )
                .await
            {
                progress = result?;
                break;
            }

            let deadline = timer.deadline(Some(keepalive.timeout));
            let mut probe = Probe {
                payload: sequence.to_be_bytes(),
                remaining: None,
                flushed: false,
            };
            let result = timer
                .until(
                    deadline,
                    poll_fn(|cx| self.poll_io(cx, Drive::Probe(&mut probe))),
                )
                .await;
            progress = match result {
                Ok(result) => result?,
                Err(_) if self.retire.0.lifecycle() == Lifecycle::Draining => Progress::Draining,
                Err(elapsed) => return Err(DriverError::KeepaliveTimeout(elapsed)),
            };
            sequence = sequence.wrapping_add(1) | (1_u64 << 63);
        }
        if matches!(progress, Progress::Draining) {
            self.drive().await?;
        }
        Ok(())
    }

    fn poll_io(
        &mut self,
        cx: &mut Context<'_>,
        mut phase: Drive<'_>,
    ) -> Poll<Result<Progress, DriverError<S::Error>>> {
        let endpoint = &self.retire.0;
        endpoint.watch_driver(cx);
        let mut input = [0; 512];
        for _ in 0..32 {
            match &mut phase {
                Drive::WaitForSetup | Drive::WaitForProbe | Drive::Probe(_)
                    if endpoint.lifecycle() == Lifecycle::Draining =>
                {
                    return Poll::Ready(Ok(Progress::Draining));
                }
                Drive::Probe(probe) => {
                    if probe.flushed && endpoint.ping_acked(probe.payload) {
                        return Poll::Ready(Ok(Progress::Acknowledged));
                    }
                    if probe.remaining.is_none() && !self.read_eof {
                        probe.remaining = endpoint.submit_ping(probe.payload);
                    }
                }
                _ => {}
            }

            let force_flush = |phase: &Drive<'_>| matches!(phase, Drive::Probe(probe) if probe.remaining == Some(0) && !probe.flushed);
            let written = if force_flush(&phase) {
                0
            } else {
                endpoint.output(|bytes| match self.socket.poll_write(cx, bytes) {
                    Poll::Pending => Ok(0),
                    Poll::Ready(Ok(0)) => Err(DriverError::WriteZero),
                    Poll::Ready(Ok(count)) if count <= bytes.len() => Ok(count),
                    Poll::Ready(Ok(_)) => Err(DriverError::Progress),
                    Poll::Ready(Err(error)) => Err(DriverError::Write(error)),
                })?
            };
            if let Drive::Probe(probe) = &mut phase
                && let Some(remaining) = &mut probe.remaining
            {
                *remaining = remaining.saturating_sub(written);
            }
            self.needs_flush |= written != 0;
            let output_len = endpoint.output_len();
            // A buffered writer may need a flush to accept further bytes.
            let flushed = if self.needs_flush
                && (output_len == 0 || written == 0 || force_flush(&phase))
                && let Poll::Ready(result) = self.socket.poll_flush(cx)
            {
                result.map_err(DriverError::Write)?;
                self.needs_flush = false;
                if let Drive::Probe(probe) = &mut phase
                    && probe.remaining == Some(0)
                {
                    probe.flushed = true;
                    if endpoint.ping_acked(probe.payload) {
                        return Poll::Ready(Ok(Progress::Acknowledged));
                    }
                }
                true
            } else {
                false
            };
            let done = endpoint.is_done();
            if !self.needs_flush && (done || self.read_eof) {
                return if matches!(phase, Drive::Establish)
                    || (matches!(phase, Drive::Shutdown) && !done)
                {
                    Poll::Ready(Err(DriverError::Closed))
                } else {
                    Poll::Ready(Ok(Progress::Finished))
                };
            }
            if matches!(phase, Drive::Establish | Drive::WaitForSetup)
                && !self.needs_flush
                && output_len == 0
                && endpoint.is_ready()
            {
                return Poll::Ready(Ok(Progress::Ready));
            }
            if !self.read_eof && output_len < MAX_OUTPUT as usize {
                match self.socket.poll_read(cx, &mut input) {
                    Poll::Ready(Ok(0))
                        if !done
                            && (matches!(
                                phase,
                                Drive::Establish | Drive::Shutdown | Drive::WaitForSetup
                            ) || endpoint.active().1 != 0) =>
                    {
                        return Poll::Ready(Err(DriverError::Closed));
                    }
                    Poll::Ready(Ok(0)) if !self.needs_flush => {
                        return Poll::Ready(Ok(Progress::Finished));
                    }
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
                Ok(()) => assert!(matches!(completion, Poll::Ready(Ok(Progress::Finished)))),
                Err(code) => assert!(
                    matches!(completion, Poll::Ready(Err(DriverError::Write(actual))) if actual == code)
                ),
            }
        }
    }
}
