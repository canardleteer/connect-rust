//! Runtime-independent address resolution and socket establishment.

use core::{
    convert::Infallible,
    future::Future,
    net::{IpAddr, Ipv6Addr, SocketAddr},
};

use crate::{Elapsed, Timer};

/// The scheme used for HTTP routing and requests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scheme {
    /// HTTP with a default port of 80.
    Http,
    /// HTTPS with a default port of 443. The caller supplies the TLS transport.
    Https,
}

/// An HTTP authority and its routing information.
///
/// The original spelling, including any explicit port and IPv6 brackets,
/// is available for the HTTP `Host` or `:authority` field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Authority<'a> {
    value: &'a str,
    host: &'a str,
    port: u16,
    literal: Option<IpAddr>,
    scheme: Scheme,
}

/// An invalid hostname, address literal, or port in an HTTP authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid HTTP authority")]
pub struct InvalidAuthority;

impl<'a> Authority<'a> {
    /// Parse a DNS name, IPv4 address, or bracketed IPv6 address with an
    /// optional decimal port. Cleartext HTTP defaults to port 80.
    pub fn parse(value: &'a str) -> Result<Self, InvalidAuthority> {
        Self::parse_with_scheme(value, Scheme::Http)
    }

    /// Parse an authority using the given scheme's default port.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidAuthority`] for an invalid host or port.
    pub fn parse_with_scheme(value: &'a str, scheme: Scheme) -> Result<Self, InvalidAuthority> {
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
            None => match scheme {
                Scheme::Http => 80,
                Scheme::Https => 443,
            },
        };
        Ok(Self {
            value,
            host,
            port,
            literal,
            scheme,
        })
    }

    /// The original HTTP authority, independent of the selected route.
    pub const fn as_str(self) -> &'a str {
        self.value
    }

    /// The host for resolution or certificate verification, without brackets or port.
    pub const fn host(self) -> &'a str {
        self.host
    }

    /// The scheme for routing and HTTP requests.
    pub const fn scheme(self) -> Scheme {
        self.scheme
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
    /// The connector can use the authority's scheme to establish TLS and its
    /// host to verify the server certificate before returning the socket.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheme_defaults_and_explicit_authorities() {
        let http = Authority::parse("Example.test").unwrap();
        assert_eq!(http.scheme(), Scheme::Http);
        assert_eq!(http.host(), "Example.test");
        assert_eq!(http.port, 80);

        let https = Authority::parse_with_scheme("Example.test", Scheme::Https).unwrap();
        assert_eq!(https.scheme(), Scheme::Https);
        assert_eq!(https.host(), "Example.test");
        assert_eq!(https.port, 443);

        for scheme in [Scheme::Http, Scheme::Https] {
            let value = "[2001:0DB8::1]:08443";
            let explicit = Authority::parse_with_scheme(value, scheme).unwrap();
            assert_eq!(explicit.as_str(), value);
            assert_eq!(explicit.host(), "2001:0DB8::1");
            assert_eq!(explicit.port, 8443);
            assert_eq!(explicit.literal, Some("2001:db8::1".parse().unwrap()));
            assert!(Authority::parse_with_scheme("Example.test:", scheme).is_err());
        }
    }
}
