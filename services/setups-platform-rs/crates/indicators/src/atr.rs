use crate::{Error, Fixed, GapReason, Identity, MAX_WINDOW, Quality, checkpoint};
use serde::{Deserialize, Serialize};

/// Causal Wilder ATR. Values use the same eight-place grid as the input prices.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AtrState {
    period: u32,
    count: u32,
    previous: Option<Fixed>,
    sum_or_average: Fixed,
    missing: bool,
}

impl AtrState {
    pub(crate) fn new(period: u32) -> Result<Self, Error> {
        if !(1..=MAX_WINDOW).contains(&period) {
            return Err(Error::InvalidParams);
        }
        Ok(Self {
            period,
            count: 0,
            previous: None,
            sum_or_average: Fixed::ZERO,
            missing: false,
        })
    }
    pub(crate) fn valid(&self, period: u32) -> bool {
        self.period == period
            && self.count <= period
            && (self.count == 0) == self.previous.is_none()
            && (self.count != 0 || self.sum_or_average == Fixed::ZERO)
            && (!self.missing || self.count == 0)
    }
    pub(crate) fn quality(&self) -> Quality {
        if self.missing {
            Quality::Unavailable(GapReason::Missing)
        } else if self.count < self.period {
            Quality::Warmup {
                observed: self.count,
                required: self.period,
            }
        } else {
            Quality::Ready
        }
    }
    pub(crate) fn update(
        &mut self,
        hlc: Option<(Fixed, Fixed, Fixed)>,
    ) -> Result<Option<Fixed>, Error> {
        let Some((high, low, close)) = hlc else {
            *self = Self::new(self.period)?;
            self.missing = true;
            return Ok(None);
        };
        if low == Fixed::ZERO || close < low || close > high {
            return Err(Error::InvalidPrice);
        }
        let prev = self.previous.unwrap_or(close);
        let tr = high.max(prev).units() - low.min(prev).units();
        let n = i128::from(self.period);
        let count = (self.count + 1).min(self.period);
        let weight = if self.count == self.period { n - 1 } else { 1 };
        let sum = self
            .sum_or_average
            .units()
            .checked_mul(weight)
            .and_then(|v| v.checked_add(tr))
            .ok_or(Error::ArithmeticOverflow)?;
        let value = Fixed::from_units(if count == self.period {
            sum / n + i128::from(sum % n * 2 >= n)
        } else {
            sum
        })?;
        self.previous = Some(close);
        self.count = count;
        self.sum_or_average = value;
        self.missing = false;
        Ok((count == self.period).then_some(value))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Stored {
    identity: Identity,
    cursor: crate::Cursor,
    state: AtrState,
}

#[derive(Debug, Clone)]
pub struct AtrWilder(Stored);
impl AtrWilder {
    pub fn new(identity: Identity, period: u32) -> Result<Self, Error> {
        identity.validate()?;
        Ok(Self(Stored {
            cursor: crate::Cursor::new(&identity),
            identity: identity.bound_allocations(),
            state: AtrState::new(period)?,
        }))
    }
    pub fn step(
        &mut self,
        open_at: i64,
        close_at: i64,
        hlc: Option<(Fixed, Fixed, Fixed)>,
    ) -> Result<Option<Fixed>, Error> {
        let cursor = self
            .0
            .cursor
            .advance(open_at, close_at, self.0.identity.timeframe)?;
        let result = self.0.state.update(hlc)?;
        self.0.cursor = cursor;
        Ok(result)
    }
    pub fn quality(&self) -> Quality {
        self.0.state.quality()
    }
    pub fn cursor(&self) -> crate::Cursor {
        self.0.cursor
    }
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        checkpoint::encode("atr-wilder", &self.0)
    }
    pub fn from_checkpoint(bytes: &[u8], identity: &Identity, period: u32) -> Result<Self, Error> {
        let stored: Stored = checkpoint::decode(bytes, "atr-wilder")?;
        if &stored.identity != identity || stored.state.period != period {
            return Err(Error::IncompatibleCheckpoint);
        }
        identity.validate()?;
        stored.cursor.validate(identity)?;
        if !(1..=MAX_WINDOW).contains(&period)
            || !stored.state.valid(period)
            || u64::from(stored.state.count) > stored.cursor.inputs
        {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(Self(stored))
    }
}
