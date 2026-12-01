use core::{fmt, future::Future, str::FromStr, time::Duration};

/// A caller-provided clock for operation deadlines.
pub trait Timer {
    /// An absolute deadline in the caller's clock domain.
    type Deadline: Copy;

    /// Translate a Connect timeout once, at call open. Implementations may
    /// impose a local limit when the peer specifies none.
    fn deadline(&self, timeout: Option<Timeout>) -> Self::Deadline;

    /// Drive work until it completes or the absolute deadline elapses.
    /// On expiry, release the unfinished work before returning.
    fn until<F: Future>(
        &self,
        deadline: Self::Deadline,
        work: F,
    ) -> impl Future<Output = Result<F::Output, Elapsed>>;
}

/// The caller's absolute deadline elapsed.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("the absolute deadline elapsed")]
pub struct Elapsed;

/// A finite Connect timeout representable by `connect-timeout-ms`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Timeout(u64);

/// A malformed or unrepresentable Connect timeout.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("Connect timeout must fit in ten unsigned decimal milliseconds")]
pub struct InvalidTimeout;

/// Server limits for resolving an absolute call deadline in the adapter's clock.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DeadlinePolicy {
    /// Relative budget when the request carries no wire timeout.
    pub default_timeout: Option<Duration>,
    /// Maximum relative budget, including when the request carries no timeout.
    pub max_timeout: Option<Duration>,
}

impl DeadlinePolicy {
    /// Select the earliest applicable deadline.
    ///
    /// `after` converts a relative budget from the current clock instant at
    /// request preparation. It is called at most once. Keep the selected
    /// deadline for the entire call, including reads, writes, and dispatch.
    pub fn resolve<D: Ord>(
        self,
        caller: Option<D>,
        wire: Option<Timeout>,
        after: impl FnOnce(Duration) -> D,
    ) -> Option<D> {
        let requested = wire.map(Timeout::duration).or(self.default_timeout);
        let budget = match (requested, self.max_timeout) {
            (Some(requested), Some(cap)) => Some(requested.min(cap)),
            (requested, cap) => requested.or(cap),
        };
        caller.into_iter().chain(budget.map(after)).min()
    }
}

impl Timeout {
    /// Maximum permitted timeout in milliseconds.
    pub const MAX_MILLIS: u64 = 9_999_999_999;

    /// The time budget to hand to the adapter's deadline implementation.
    pub const fn duration(self) -> Duration {
        Duration::from_millis(self.0)
    }
}

impl TryFrom<Duration> for Timeout {
    type Error = InvalidTimeout;

    /// Round a duration up to a wire millisecond.
    ///
    /// # Errors
    ///
    /// Returns an error if the rounded duration exceeds the wire limit.
    fn try_from(duration: Duration) -> Result<Self, Self::Error> {
        let remainder = duration.subsec_nanos() % 1_000_000;
        let millis = duration.as_millis() + u128::from(remainder != 0);
        if millis > Self::MAX_MILLIS.into() {
            return Err(InvalidTimeout);
        }
        Ok(Self(millis as u64))
    }
}

impl FromStr for Timeout {
    type Err = InvalidTimeout;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty() || value.len() > 10 || !value.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(InvalidTimeout);
        }
        value.parse::<u64>().map(Self).map_err(|_| InvalidTimeout)
    }
}

impl fmt::Display for Timeout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::ToString;

    use super::*;

    #[test]
    fn accepts_only_wire_decimal_timeouts() {
        assert_eq!("0".parse::<Timeout>().unwrap().duration(), Duration::ZERO);
        assert_eq!("0000000005".parse::<Timeout>().unwrap().to_string(), "5");
        assert_eq!(
            "9999999999".parse::<Timeout>(),
            Ok(Timeout(Timeout::MAX_MILLIS))
        );
        for invalid in ["", "10000000000", "-1", "+1", "1.1", " 1", "１"] {
            assert_eq!(invalid.parse::<Timeout>(), Err(InvalidTimeout));
        }
    }

    #[test]
    fn duration_conversion_checks_the_limit_after_rounding() {
        assert_eq!(Timeout::try_from(Duration::from_nanos(1)), Ok(Timeout(1)));
        let max = Duration::from_millis(Timeout::MAX_MILLIS);
        assert_eq!(Timeout::try_from(max), Ok(Timeout(Timeout::MAX_MILLIS)));
        assert_eq!(
            Timeout::try_from(max + Duration::from_nanos(1)),
            Err(InvalidTimeout)
        );
        assert_eq!(Timeout::try_from(Duration::MAX), Err(InvalidTimeout));
    }
}
