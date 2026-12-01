use crate::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};

/// Nonnegative exact decimal with 8 fractional places. The wire string is
/// always fixed-width fractional decimal (never f64/exponent/display rounding).
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct Fixed(i128);

impl Fixed {
    pub const SCALE: i128 = 100_000_000;
    pub const ZERO: Self = Self(0);

    pub fn from_units(units: i128) -> Result<Self, Error> {
        if units < 0 {
            return Err(Error::InvalidDecimal);
        }
        Ok(Self(units))
    }

    pub fn units(self) -> i128 {
        self.0
    }
}

impl fmt::Display for Fixed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{:08}", self.0 / Self::SCALE, self.0 % Self::SCALE)
    }
}

impl FromStr for Fixed {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        // Bound the work before parsing untrusted strings, including zeros.
        if text.is_empty() || text.len() > 48 {
            return Err(Error::InvalidDecimal);
        }
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let fraction_digits = fraction.len() as u32;
        if whole.is_empty()
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || fraction.len() > 8
            || !fraction.bytes().all(|b| b.is_ascii_digit())
            || (text.contains('.') && fraction.is_empty())
        {
            return Err(Error::InvalidDecimal);
        }
        let whole: i128 = whole.parse().map_err(|_| Error::InvalidDecimal)?;
        let fraction: i128 = if fraction.is_empty() {
            0
        } else {
            fraction.parse().map_err(|_| Error::InvalidDecimal)?
        };
        let units = whole
            .checked_mul(Self::SCALE)
            .and_then(|n| {
                fraction
                    .checked_mul(10_i128.pow(8 - fraction_digits))
                    .and_then(|fraction| n.checked_add(fraction))
            })
            .ok_or(Error::ArithmeticOverflow)?;
        Self::from_units(units)
    }
}

impl Serialize for Fixed {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Fixed {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// Checked nonnegative division rounded to nearest, ties to even. Comparing
/// remainder with denominator-remainder avoids overflowing 2*remainder.
pub(crate) fn divide_even(numerator: i128, denominator: i128) -> Result<i128, Error> {
    if numerator < 0 || denominator <= 0 {
        return Err(Error::ArithmeticOverflow);
    }
    let quotient = numerator / denominator;
    let remainder = numerator % denominator;
    if remainder > denominator - remainder
        || (remainder == denominator - remainder && quotient % 2 != 0)
    {
        quotient.checked_add(1).ok_or(Error::ArithmeticOverflow)
    } else {
        Ok(quotient)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn division_ties_are_even_without_intermediate_overflow() {
        for (n, d, expected) in [(1, 2, 0), (3, 2, 2), (5, 2, 2), (7, 2, 4), (8, 3, 3)] {
            assert_eq!(divide_even(n, d), Ok(expected));
        }
        assert_eq!(divide_even(i128::MAX, i128::MAX), Ok(1));
    }
}
