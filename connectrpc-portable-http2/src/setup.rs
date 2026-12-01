use core::{
    future::{Future, poll_fn},
    task::{Context, Poll},
};

use connectrpc_portable::{
    Timer,
    connection::{Connected, EstablishError, establish_until},
};
use h2_net::conn::Client;

use crate::{Dial, Endpoint, Error, MAX_OUTPUT};

/// A caller-provided cleartext socket for the portable HTTP/2 driver.
///
/// Register a waker on `Pending`. Reads and writes report the transferred
/// count. A successful write makes its bytes available to the peer without
/// a separate flush. Methods must not re-enter the endpoint.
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
}

/// An HTTP/2 socket or protocol failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DriverError<E> {
    /// The socket read failed.
    #[error("HTTP/2 socket read failed")]
    Read(#[source] E),
    /// The socket write failed.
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

/// Owns the socket of an established cleartext HTTP/2 client.
///
/// Drive [`Self::run`] on the same executor thread as its [`Dial`]. Dropping
/// the driver also closes the socket and notifies active calls.
pub struct Driver<S> {
    endpoint: Endpoint<Client>,
    socket: S,
}

impl Dial {
    /// Complete routing and the HTTP/2 handshake under one absolute deadline.
    /// `connect` supplies the logical authority and the connected socket.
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
            let dial = Self::new(authority.as_str().into());
            let mut driver = Driver {
                endpoint: dial.endpoint.clone(),
                socket,
            };
            poll_fn(|cx| driver.poll_io(cx, true))
                .await
                .map_err(SetupError::Handshake)?;
            Ok((dial, driver))
        })
        .await
    }
}

impl Endpoint<Client> {
    /// Whether the handshake finished and the connection can accept calls.
    /// Individual streams are still subject to local and peer limits.
    pub fn is_ready(&self) -> bool {
        let state = self.state.borrow();
        // h2-net requires non-ACK SETTINGS as the first server frame and
        // validates it before processing the ACK for our initial SETTINGS.
        state.engine.settings_acked() && !state.ended && !state.closing
    }
}

impl<S: Socket> Driver<S> {
    /// Drive the connection until it ends. Cancellation drops the socket.
    pub async fn run(mut self) -> Result<(), DriverError<S::Error>> {
        poll_fn(|cx| self.poll_io(cx, false)).await
    }

    fn poll_io(
        &mut self,
        cx: &mut Context<'_>,
        establishing: bool,
    ) -> Poll<Result<(), DriverError<S::Error>>> {
        self.endpoint.watch_driver(cx);
        let mut input = [0; 512];
        for _ in 0..32 {
            let written =
                self.endpoint
                    .output(|bytes| match self.socket.poll_write(cx, bytes) {
                        Poll::Pending => Ok(0),
                        Poll::Ready(Ok(0)) => Err(DriverError::WriteZero),
                        Poll::Ready(Ok(count)) if count <= bytes.len() => Ok(count),
                        Poll::Ready(Ok(_)) => Err(DriverError::Progress),
                        Poll::Ready(Err(error)) => Err(DriverError::Write(error)),
                    })?;
            if self.endpoint.is_done() {
                return if establishing {
                    Poll::Ready(Err(DriverError::Closed))
                } else {
                    Poll::Ready(Ok(()))
                };
            }
            let output_len = self.endpoint.output_len();
            if establishing && output_len == 0 && self.endpoint.is_ready() {
                return Poll::Ready(Ok(()));
            }
            if output_len < MAX_OUTPUT as usize {
                match self.socket.poll_read(cx, &mut input) {
                    Poll::Ready(Ok(0)) if establishing || self.endpoint.active().1 != 0 => {
                        return Poll::Ready(Err(DriverError::Closed));
                    }
                    Poll::Ready(Ok(0)) => return Poll::Ready(Ok(())),
                    Poll::Ready(Ok(count)) => {
                        let bytes = input.get(..count).ok_or(DriverError::Progress)?;
                        self.endpoint.input(bytes)?;
                        continue;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(DriverError::Read(error))),
                    Poll::Pending => {}
                }
            }
            if written == 0 {
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<S> Drop for Driver<S> {
    fn drop(&mut self) {
        self.endpoint.disconnected();
    }
}
