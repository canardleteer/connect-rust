//! Runtime-independent address resolution and socket establishment.

use core::{
    convert::Infallible,
    future::Future,
    net::{IpAddr, Ipv6Addr, SocketAddr},
};

use crate::{Elapsed, Timer};

/// A cleartext HTTP authority and its routing information.
///
/// The original spelling, including any explicit port and IPv6 brackets,
/// is available for the HTTP `Host` or `:authority` field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Authority<'a> {
    value: &'a str,
    host: &'a str,
    port: u16,
    literal: Option<IpAddr>,
}

/// An invalid hostname, address literal, or port in an HTTP authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid cleartext HTTP authority")]
pub struct InvalidAuthority;

impl<'a> Authority<'a> {
    /// Parse a DNS name, IPv4 address, or bracketed IPv6 address with an
    /// optional decimal port. Cleartext HTTP defaults to port 80.
    pub fn parse(value: &'a str) -> Result<Self, InvalidAuthority> {
        let (host, port, literal) = if let Some(bracketed) = value.strip_prefix('[') {
            let (host, suffix) = bracketed.split_once(']').ok_or(InvalidAuthority)?;
            let port = if suffix.is_empty() {
                None
            } else {
                Some(suffix.strip_prefix(':').ok_or(InvalidAuthority)?)
            };
            let ip = host.parse::<Ipv6Addr>().map_err(|_| InvalidAuthority)?;
            (host, port, Some(IpAddr::V6(ip)))
        } else {
            let (host, port) = match value.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (value, None),
            };
            if host.is_empty()
                || !host
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b".-_".contains(&byte))
            {
                return Err(InvalidAuthority);
            }
            (host, port, host.parse().ok())
        };
        let port = match port {
            Some(port) if port.bytes().all(|byte| byte.is_ascii_digit()) => {
                port.parse().map_err(|_| InvalidAuthority)?
            }
            Some(_) => return Err(InvalidAuthority),
            None => 80,
        };
        Ok(Self {
            value,
            host,
            port,
            literal,
        })
    }

    /// The original HTTP authority, independent of the selected route.
    pub const fn as_str(self) -> &'a str {
        self.value
    }
}

/// A platform resolver that writes addresses into caller-owned storage.
#[allow(async_fn_in_trait)]
pub trait Resolver {
    /// The platform lookup failure.
    type Error;

    /// Fill the leading entries in resolver order and return their count.
    /// The returned count must fit in `addresses`. Return zero for no results.
    /// Dropping the future cancels this lookup.
    async fn resolve(&self, host: &str, addresses: &mut [IpAddr]) -> Result<usize, Self::Error>;
}

/// An application-supplied route and socket implementation.
#[allow(async_fn_in_trait)]
pub trait Connector {
    /// The connected socket handed to the HTTP adapter.
    type Socket;
    /// The underlying connection failure.
    type Error;

    /// Open a socket for `authority`. A resolved address identifies the
    /// current DNS candidate. With `None`, the connector selects the route.
    /// Dropping the future must cancel pending work and release any socket
    /// it has opened but has yet to return.
    async fn connect(
        &self,
        authority: Authority<'_>,
        address: Option<SocketAddr>,
    ) -> Result<Self::Socket, Self::Error>;
}

/// The established socket and the authority to use for HTTP requests on it.
#[derive(Debug)]
pub struct Connected<'a, S> {
    /// The logical HTTP authority supplied for setup.
    pub authority: Authority<'a>,
    /// The socket returned by the successful dial.
    pub socket: S,
}

/// Failure before a socket was established.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConnectError<R, D> {
    /// The resolver failed.
    #[error("address lookup failed")]
    Resolve(#[source] R),
    /// The resolver returned a count larger than the supplied slice.
    #[error("resolver returned {count} addresses for {capacity} slots")]
    AddressCount { count: usize, capacity: usize },
    /// The resolver supplied no addresses.
    #[error("address lookup returned no addresses")]
    NoAddresses,
    /// The last address attempted failed.
    #[error("socket dial failed for {address}")]
    Dial {
        /// The address of the failed dial.
        address: SocketAddr,
        /// The underlying dial error.
        #[source]
        source: D,
    },
    /// The connector failed to establish a route it selected itself.
    #[error("direct socket dial failed")]
    Direct(#[source] D),
}

/// Open a socket, trying DNS results in order until the first success.
///
/// An IP literal goes straight to `dial` and can use an empty address slice.
/// A name uses only the addresses written by `resolver` into `addresses`.
/// Keep the returned authority when building the HTTP client.
pub async fn connect<'a, R: Resolver, S, D>(
    authority: Authority<'a>,
    resolver: &R,
    addresses: &mut [IpAddr],
    mut dial: impl AsyncFnMut(SocketAddr) -> Result<S, D>,
) -> Result<Connected<'a, S>, ConnectError<R::Error, D>> {
    let addresses = if authority.literal.is_some() {
        authority.literal.as_slice()
    } else {
        let count = resolver
            .resolve(authority.host, addresses)
            .await
            .map_err(ConnectError::Resolve)?;
        addresses.get(..count).ok_or(ConnectError::AddressCount {
            count,
            capacity: addresses.len(),
        })?
    };
    let mut failure = ConnectError::NoAddresses;
    for &ip in addresses {
        let address = SocketAddr::new(ip, authority.port);
        match dial(address).await {
            Ok(socket) => return Ok(Connected { authority, socket }),
            Err(source) => failure = ConnectError::Dial { address, source },
        }
    }
    Err(failure)
}

/// Try each resolved route with an application-supplied connector.
pub async fn connect_with<'a, R: Resolver, C: Connector>(
    authority: Authority<'a>,
    resolver: &R,
    addresses: &mut [IpAddr],
    connector: &C,
) -> Result<Connected<'a, C::Socket>, ConnectError<R::Error, C::Error>> {
    connect(authority, resolver, addresses, async |address| {
        connector.connect(authority, Some(address)).await
    })
    .await
}

/// Open a socket using the route chosen by the application-supplied connector.
pub async fn connect_direct<'a, C: Connector>(
    authority: Authority<'a>,
    connector: &C,
) -> Result<Connected<'a, C::Socket>, ConnectError<Infallible, C::Error>> {
    let socket = connector
        .connect(authority, None)
        .await
        .map_err(ConnectError::Direct)?;
    Ok(Connected { authority, socket })
}

/// A timed establishment attempt failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EstablishError<E> {
    /// The caller's absolute establishment deadline elapsed.
    #[error(transparent)]
    Deadline(#[from] Elapsed),
    /// Setup failed before the deadline.
    #[error("connection establishment failed")]
    Setup(#[source] E),
}

/// Run socket establishment under a single absolute deadline in `timer`'s
/// clock domain. Pass [`connect`], [`connect_with`], or [`connect_direct`] as
/// `setup`. The same budget covers lookup and every dial attempt together.
pub async fn establish_until<T: Timer, S, E>(
    timer: &T,
    deadline: T::Deadline,
    setup: impl Future<Output = Result<S, E>>,
) -> Result<S, EstablishError<E>> {
    timer
        .until(deadline, setup)
        .await?
        .map_err(EstablishError::Setup)
}
