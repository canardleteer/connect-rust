use alloc::rc::Rc;
use alloc::{string::String, vec::Vec};

use connectrpc_portable::{
    Header,
    connection::Authority,
    streaming::{CallError, UploadRequest, bidirectional::ClientTransport},
    transport::{BodyError, TransportError},
};
use h2_net::conn::{Client, SendError};

use crate::{Dial, Endpoint, Error, Rx, Tx};

/// A bounded pool of established cleartext connections to one HTTP authority.
///
/// Supply a separate caller-driven socket for each registered endpoint. Pass
/// `&Pool` to generated Connect clients. Shared references allow simultaneous
/// calls on the same executor thread. Connections are tried in registration
/// order. Saturation is immediate and a started stream stays on its connection.
pub struct Pool<const N: usize> {
    authority: String,
    endpoints: [Option<Endpoint<Client>>; N],
}

/// A connection could not be registered in the pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum RegistrationError {
    /// The dial uses a different HTTP authority.
    #[error("HTTP/2 pool authority mismatch")]
    Authority,
    /// The endpoint is still handshaking or no longer usable.
    #[error("HTTP/2 endpoint is not ready")]
    NotReady,
    /// This endpoint is already registered.
    #[error("HTTP/2 endpoint is already registered")]
    Duplicate,
    /// All pool connection slots are occupied.
    #[error("HTTP/2 pool has reached its connection capacity")]
    Full,
}

impl<const N: usize> Pool<N> {
    /// Create a pool for at most `N` connections to `authority`.
    pub fn new(authority: Authority<'_>) -> Self {
        Self {
            authority: authority.as_str().into(),
            endpoints: [const { None }; N],
        }
    }

    /// Register a ready dial. The pool shares the endpoint, and the caller
    /// continues driving its socket. The authority must match byte for byte.
    pub fn register(&mut self, dial: &Dial) -> Result<(), RegistrationError> {
        if self.authority != dial.authority {
            return Err(RegistrationError::Authority);
        }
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
        let vacant = self
            .endpoints
            .iter_mut()
            .find(|slot| slot.is_none())
            .ok_or(RegistrationError::Full)?;
        *vacant = Some(dial.endpoint.clone());
        Ok(())
    }

    pub(crate) fn open_stream<'a>(
        &self,
        path: &str,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(Tx<Client>, Rx<Client>), TransportError<Error>> {
        let fields: Vec<_> = fields.map(|field| (field.name, field.value)).collect();
        let mut unavailable = Error::NoConnection;
        for endpoint in self.endpoints.iter().flatten() {
            if !endpoint.is_ready() {
                continue;
            }
            match endpoint.open_stream_fields(&self.authority, path, &fields) {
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
            .open_stream(request.path(), request.headers())
            .map_err(BodyError::Transport)?)
    }
}
