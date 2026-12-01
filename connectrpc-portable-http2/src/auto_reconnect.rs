//! Demand-driven connection setup for generated Connect transports.

use alloc::vec::Vec;
use core::{
    cell::{Cell, RefCell},
    convert::Infallible,
    future::{Future, poll_fn},
    pin::pin,
    task::{Poll, Waker},
};

use connectrpc_portable::{
    Header, Timeout, Timer,
    connection::{ConnectError, Connector, EstablishError, connect_direct},
    streaming::{
        self, CallError, RequestBody, ResponseHead, UploadRequest, WireRequest, bidirectional,
    },
    transport::{BodyError, TransportError},
};
use h2_net::conn::Client;

use crate::{
    Dial, Driver, Error, Pool, RegistrationError, RequestMethod, Reservation, Rx, SetupError,
    Socket, Tx,
};

/// How a generated call requests a replacement when the pool has no ready
/// connection. A saturated connection still returns the usual capacity error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconnectPolicy {
    /// The first call waits for one bounded attempt, then opens its stream.
    /// Competing calls return `Error::NoConnection` immediately.
    WaitForOneAttempt,
    /// Calls return `Error::NoConnection` immediately and signal the
    /// caller's [`AutoPool::run_reconnect`] future.
    ReturnImmediately,
}

/// A failure during automatic connection replacement.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReconnectError<C, S, H> {
    /// The connector or the handshake failed, or the setup budget elapsed.
    #[error("automatic HTTP/2 setup failed")]
    Setup(#[source] EstablishError<SetupError<ConnectError<Infallible, C>, S>>),
    /// The application could not schedule the driver.
    #[error("automatic HTTP/2 driver handoff failed")]
    Handoff(#[source] H),
    /// The endpoint could not be installed after the handoff.
    #[error("automatic HTTP/2 connection registration failed")]
    Registration(#[source] RegistrationError),
}

/// Receives ready drivers and typed reconnect failures on the pool's executor.
pub trait ReconnectHandler<S: Socket, C> {
    /// The application's handoff failure.
    type Error;

    /// Schedule the driver without blocking. On failure release the driver
    /// before returning the error. The callbacks must not re-enter this pool.
    fn handoff(&self, driver: Driver<S>) -> Result<(), Self::Error>;

    /// Receive the cause of a failed attempt under either policy.
    fn failed(&self, error: ReconnectError<C, S::Error, Self::Error>);
}

/// Opt-in HTTP/2 pool with caller-owned dialing, setup timing, and driver
/// scheduling. Pass a shared reference to generated Connect clients.
/// An existing manually populated pool can provide initial connections.
pub struct AutoPool<const N: usize, C, T, H> {
    pool: Pool<N>,
    connector: C,
    timer: T,
    handler: H,
    policy: ReconnectPolicy,
    setup_budget: Timeout,
    demand: Cell<bool>,
    worker_running: Cell<bool>,
    waiter: RefCell<Option<Waker>>,
}

struct ClearWaiter<'a>(&'a RefCell<Option<Waker>>);

impl Drop for ClearWaiter<'_> {
    fn drop(&mut self) {
        self.0.take();
    }
}

struct ReleaseWorker<'a>(&'a Cell<bool>);

impl Drop for ReleaseWorker<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

impl<const N: usize, C, T, H> AutoPool<N, C, T, H>
where
    C: Connector,
    C::Socket: Socket,
    T: Timer,
    H: ReconnectHandler<C::Socket, C::Error>,
{
    /// Configure the policy and finite budget used for every attempt. The
    /// connector selects the route for the pool's logical HTTP authority.
    pub fn new(
        pool: Pool<N>,
        policy: ReconnectPolicy,
        setup_budget: Timeout,
        connector: C,
        timer: T,
        handler: H,
    ) -> Self {
        Self {
            pool,
            connector,
            timer,
            handler,
            policy,
            setup_budget,
            demand: Cell::new(false),
            worker_running: Cell::new(false),
            waiter: RefCell::new(None),
        }
    }

    /// Close pool admission, cancel an in-progress automatic attempt, and
    /// clear demand. Signal already handed-off drivers separately.
    pub fn close_admission(&self) {
        self.pool.close_admission();
        self.demand.set(false);
        self.wake_waiter();
    }

    /// Drive immediate-return reconnects until admission closes. Poll this
    /// future on the same executor as the generated calls. A second worker
    /// or a worker for the wait policy returns immediately. Canceling the
    /// worker releases its pending socket and setup reservation.
    pub async fn run_reconnect(&self) {
        if self.policy != ReconnectPolicy::ReturnImmediately || self.worker_running.replace(true) {
            return;
        }
        let _worker = ReleaseWorker(&self.worker_running);
        while self
            .unless_closed(poll_fn(|_| {
                if self.demand.replace(false) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
            .await
            .is_some()
        {
            if let Ok(reservation) = self.pool.reserve() {
                self.attempt(reservation).await;
            }
        }
    }

    fn wake_waiter(&self) {
        let waker = self.waiter.take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    async fn unless_closed<F: Future>(&self, work: F) -> Option<F::Output> {
        let _waiter = ClearWaiter(&self.waiter);
        let mut work = pin!(work);
        poll_fn(|cx| {
            if self.pool.admission_closed() {
                return Poll::Ready(None);
            }
            crate::watch(&mut self.waiter.borrow_mut(), cx);
            work.as_mut().poll(cx).map(Some)
        })
        .await
    }

    async fn attempt(&self, reservation: Reservation<'_, N>) {
        let deadline = self.timer.deadline(Some(self.setup_budget));
        let setup = Dial::establish(
            &self.timer,
            deadline,
            connect_direct(self.pool.authority(), &self.connector),
        );
        let Some(result) = self.unless_closed(setup).await else {
            return;
        };
        let error = match result {
            Err(error) => ReconnectError::Setup(error),
            Ok((dial, driver)) => match self.handler.handoff(driver) {
                Err(error) => ReconnectError::Handoff(error),
                Ok(()) => {
                    if let Err(error) = reservation.install(&dial) {
                        dial.endpoint.shutdown();
                        self.handler.failed(ReconnectError::Registration(error));
                    }
                    return;
                }
            },
        };
        drop(reservation);
        self.handler.failed(error);
    }

    async fn open_stream<'a>(
        &self,
        method: RequestMethod,
        path: &str,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(Tx<Client>, Rx<Client>), BodyError<Error>> {
        let fields: Vec<_> = fields.map(|field| (field.name, field.value)).collect();
        match self.pool.open_stream_fields(method, path, &fields) {
            Err(TransportError::Io(Error::NoConnection)) => {}
            result => return result.map_err(BodyError::Transport),
        }
        let no_connection = BodyError::Transport(TransportError::Io(Error::NoConnection));
        let Ok(reservation) = self.pool.reserve() else {
            return Err(no_connection);
        };
        match self.policy {
            ReconnectPolicy::ReturnImmediately => {
                drop(reservation);
                if !self.demand.replace(true) {
                    self.wake_waiter();
                }
                Err(no_connection)
            }
            ReconnectPolicy::WaitForOneAttempt => {
                self.attempt(reservation).await;
                self.pool
                    .open_stream_fields(method, path, &fields)
                    .map_err(BodyError::Transport)
            }
        }
    }
}

impl<const N: usize, C, T, H> bidirectional::ClientTransport for &AutoPool<N, C, T, H>
where
    C: Connector,
    C::Socket: Socket,
    T: Timer,
    H: ReconnectHandler<C::Socket, C::Error>,
{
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
            .await?)
    }
}

impl<const N: usize, C, T, H> streaming::ClientTransport for &AutoPool<N, C, T, H>
where
    C: Connector,
    C::Socket: Socket,
    T: Timer,
    H: ReconnectHandler<C::Socket, C::Error>,
{
    type Error = Error;
    type Body<'a>
        = Rx<Client>
    where
        Self: 'a;

    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path, request.headers())
            .await?;
        crate::streaming::download(stream, request, head).await
    }
}

impl<const N: usize, C, T, H> streaming::ClientStreamTransport for &AutoPool<N, C, T, H>
where
    C: Connector,
    C::Socket: Socket,
    T: Timer,
    H: ReconnectHandler<C::Socket, C::Error>,
{
    type Error = Error;
    type Body<'a>
        = Rx<Client>
    where
        Self: 'a;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<Error>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path(), request.headers())
            .await?;
        crate::streaming::upload(stream, source, head).await
    }
}

#[cfg(feature = "unary")]
impl<const N: usize, C, T, H> connectrpc_portable::unary::ClientTransport for &AutoPool<N, C, T, H>
where
    C: Connector,
    C::Socket: Socket,
    T: Timer,
    H: ReconnectHandler<C::Socket, C::Error>,
{
    type Error = Error;

    async fn exchange(
        &mut self,
        request: connectrpc_portable::unary::WireRequest<'_>,
        response: &mut connectrpc_portable::unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), connectrpc_portable::unary::CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Post, request.path, request.headers())
            .await?;
        crate::unary::exchange(stream, Some(request.body), response).await
    }
}

#[cfg(feature = "unary")]
impl<const N: usize, C, T, H> connectrpc_portable::unary::GetTransport for &AutoPool<N, C, T, H>
where
    C: Connector,
    C::Socket: Socket,
    T: Timer,
    H: ReconnectHandler<C::Socket, C::Error>,
{
    async fn exchange_get(
        &mut self,
        request: connectrpc_portable::unary::WireRequest<'_>,
        response: &mut connectrpc_portable::unary::ResponseReceiver<'_, '_>,
    ) -> Result<(), connectrpc_portable::unary::CallError<Error>> {
        let stream = self
            .open_stream(RequestMethod::Get, request.path, request.headers())
            .await?;
        crate::unary::exchange(stream, None, response).await
    }
}
