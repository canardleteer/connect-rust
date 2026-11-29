use core::{fmt, str::FromStr, time::Duration};

/// A finite Connect timeout representable by `connect-timeout-ms`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Timeout(u64);

/// A malformed or unrepresentable Connect timeout.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("Connect timeout must fit in ten unsigned decimal milliseconds")]
pub struct InvalidTimeout;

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
