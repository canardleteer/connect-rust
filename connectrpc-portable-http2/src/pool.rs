use alloc::rc::Rc;
use alloc::{string::String, vec::Vec};
use core::cell::RefCell;

use connectrpc_portable::{
    Header,
    connection::{Authority, Scheme},
    streaming::{CallError, UploadRequest, bidirectional::ClientTransport},
    transport::{BodyError, TransportError},
};
use h2_net::conn::{Client, SendError};

use crate::{Dial, Endpoint, Error, RequestMethod, Rx, Tx};

/// A bounded pool of established connections to one scheme and HTTP authority.
///
/// Supply a separate caller-driven socket for each registered endpoint. Pass
/// `&Pool` to generated Connect clients. Shared references allow simultaneous
/// calls on the same executor thread. Connections are tried in registration
/// order. Saturation is immediate and a started stream stays on its connection.
pub struct Pool<const N: usize> {
    authority: String,
    scheme: Scheme,
    connections: RefCell<Connections<N>>,
}

struct Connections<const N: usize> {
    endpoints: [Option<Endpoint<Client>>; N],
    reserved: bool,
    closed: bool,
}

impl<const N: usize> Connections<N> {
    fn reclaim(&mut self) {
        let mut retained = 0;
        for index in 0..N {
            if let Some(endpoint) = self.endpoints[index].take()
                && !endpoint.is_retired()
            {
                self.endpoints[retained] = Some(endpoint);
                retained += 1;
            }
        }
    }

    fn count(&self) -> usize {
        self.endpoints.iter().flatten().count()
    }

    fn check_admission(&self) -> Result<(), RegistrationError> {
        if self.closed {
            return Err(RegistrationError::Closed);
        }
        Ok(())
    }

    fn insert(&mut self, dial: &Dial, capacity: usize) -> Result<(), RegistrationError> {
        self.check_admission()?;
        if !dial.endpoint.is_ready() {
            return Err(RegistrationError::NotReady);
        }
        if self
            .endpoints
            .iter()
            .flatten()
            .any(|endpoint| Rc::ptr_eq(&endpoint.state, &dial.endpoint.state))
        {
            return Err(RegistrationError::Duplicate);
        }
        let index = self.count();
        if index >= capacity {
            return Err(RegistrationError::Full);
        }
        self.endpoints[index] = Some(dial.endpoint.clone());
        Ok(())
    }
}

/// A connection could not be registered in the pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum RegistrationError {
    /// The dial uses a different HTTP authority.
    #[error("HTTP/2 pool authority mismatch")]
    Authority,
    /// The dial uses a different HTTP scheme.
    #[error("HTTP/2 pool scheme mismatch")]
    Scheme,
    /// The endpoint is still handshaking or no longer usable.
    #[error("HTTP/2 endpoint is not ready")]
    NotReady,
    /// This endpoint is already registered.
    #[error("HTTP/2 endpoint is already registered")]
    Duplicate,
    /// All pool connection slots are occupied.
    #[error("HTTP/2 pool has reached its connection capacity")]
    Full,
    /// A connection setup already holds the pool's one reservation.
    #[error("HTTP/2 pool connection setup is already in progress")]
    SetupInProgress,
    /// The caller permanently closed pool admission.
    #[error("HTTP/2 pool admission is closed")]
    Closed,
}

/// A connection slot held while the caller establishes one new socket.
///
/// Acquire it before starting resolution or dialing. Dropping it, including
/// when setup fails or is canceled, releases the slot.
#[must_use = "hold the reservation until the connection is installed or setup ends"]
pub struct Reservation<'a, const N: usize> {
    pool: &'a Pool<N>,
}

impl<const N: usize> Reservation<'_, N> {
    /// Consume the reservation and append the ready dial in registration order.
    /// The caller owns and drives the socket returned by [`Dial::establish`].
    pub fn install(self, dial: &Dial) -> Result<(), RegistrationError> {
        self.pool.check_authority(dial)?;
        self.pool.connections.borrow_mut().insert(dial, N)
    }
}

impl<const N: usize> Drop for Reservation<'_, N> {
    fn drop(&mut self) {
        self.pool.connections.borrow_mut().reserved = false;
    }
}

impl<const N: usize> Pool<N> {
    /// Create a pool for at most `N` connections to `authority`.
    pub fn new(authority: Authority<'_>) -> Self {
        Self {
            authority: authority.as_str().into(),
            scheme: authority.scheme(),
            connections: RefCell::new(Connections {
                endpoints: [const { None }; N],
                reserved: false,
                closed: false,
            }),
        }
    }

    /// Register an already established dial for the same scheme and authority.
    /// Use [`Self::reserve`] before dialing to bound the number of live sockets
    /// during setup as well as after registration.
    pub fn register(&mut self, dial: &Dial) -> Result<(), RegistrationError> {
        self.check_authority(dial)?;
        let connections = self.connections.get_mut();
        connections.reclaim();
        connections.insert(dial, N - usize::from(connections.reserved))
    }

    /// Reserve one slot for a caller-managed connection attempt. Ready and
    /// draining sockets count until the driver has released its socket and
    /// the application has dropped both halves of every assigned stream.
    pub fn reserve(&self) -> Result<Reservation<'_, N>, RegistrationError> {
        let mut connections = self.connections.borrow_mut();
        connections.check_admission()?;
        if connections.reserved {
            return Err(RegistrationError::SetupInProgress);
        }
        connections.reclaim();
        if connections.count() == N {
            return Err(RegistrationError::Full);
        }
        connections.reserved = true;
        Ok(Reservation { pool: self })
    }

    /// Permanently stop new calls, setup reservations, and registration.
    /// Existing calls can finish while the caller signals each socket
    /// driver with its shutdown deadline.
    pub fn close_admission(&self) {
        self.connections.borrow_mut().closed = true;
    }

    #[cfg(feature = "auto-reconnect")]
    pub(crate) fn admission_closed(&self) -> bool {
        self.connections.borrow().closed
    }

    #[cfg(feature = "auto-reconnect")]
    pub(crate) fn authority(&self) -> Authority<'_> {
        Authority::parse_with_scheme(&self.authority, self.scheme)
            .expect("pool constructed with a valid HTTP authority")
    }

    fn check_authority(&self, dial: &Dial) -> Result<(), RegistrationError> {
        if self.authority != dial.authority {
            return Err(RegistrationError::Authority);
        }
        if self.scheme != dial.scheme() {
            return Err(RegistrationError::Scheme);
        }
        Ok(())
    }

    pub(crate) fn open_stream<'a>(
        &self,
        method: RequestMethod,
        path: &str,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(Tx<Client>, Rx<Client>), TransportError<Error>> {
        let fields: Vec<_> = fields.map(|field| (field.name, field.value)).collect();
        self.open_stream_fields(method, path, &fields)
    }

    pub(crate) fn open_stream_fields(
        &self,
        method: RequestMethod,
        path: &str,
        fields: &[(&str, &[u8])],
    ) -> Result<(Tx<Client>, Rx<Client>), TransportError<Error>> {
        let connections = self.connections.borrow();
        if connections.closed {
            return Err(TransportError::Io(Error::NoConnection));
        }
        let mut unavailable = Error::NoConnection;
        for endpoint in connections.endpoints.iter().flatten() {
            if !endpoint.is_ready() {
                continue;
            }
            match endpoint.open_stream_fields(&self.authority, method, path, fields) {
                Ok(stream) => return Ok(stream),
                Err(TransportError::Io(Error::Capacity | Error::Engine(SendError::Busy))) => {
                    unavailable = Error::Capacity;
                }
                Err(TransportError::Io(
                    Error::Engine(SendError::Closed | SendError::GoingAway) | Error::NoConnection,
                )) => {}
                Err(error) => return Err(error),
            }
        }
        Err(TransportError::Io(unavailable))
    }
}

impl<const N: usize> ClientTransport for &Pool<N> {
    type Error = Error;
    type Send<'a>
        = Tx<Client>
    where
        Self: 'a;
    type Receive<'a>
        = Rx<Client>
    where
        Self: 'a;

    async fn open(
        &self,
        request: UploadRequest<'_>,
    ) -> Result<(Tx<Client>, Rx<Client>), CallError<Error>> {
        Ok(self
            .open_stream(RequestMethod::Post, request.path(), request.headers())
            .map_err(BodyError::Transport)?)
    }
}
