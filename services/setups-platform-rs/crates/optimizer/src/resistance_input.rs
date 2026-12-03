//! Additive exact-HLC input, never reconstructed from analytics f64 or the
//! legacy close/turnover prefix. The study owns these vectors until cleanup.
use super::{StudyError, StudyInstrument};
use serde::{Deserialize, Serialize};
use setups_analytics::OhlcCandle;
use setups_domain::decimal::{Decimal, compare_scaled};
use std::{cmp::Ordering, mem::size_of};

pub const RESISTANCE_FROZEN_INPUT_VERSION: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResistanceFrozenInputKind {
    #[serde(rename = "resistance_hlc_1m")]
    ResistanceHlc1m,
}

/// A guarded full-prefix source, not a viewport or a close/turnover identity.
/// `canonical_start_unix` is earliest_stored_open_time_unix, not listing time.
/// The API captures the origin under a read guard and validates the whole
/// available prefix before freezing; stored token fields alone are not proof.
/// If through_unix <= canonical_start_unix, the prefix is empty, not ready.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceSourceDescriptor {
    pub instrument: StudyInstrument,
    pub instrument_id: i64,
    pub source: String,
    pub canonical_start_unix: i64,
    /// Exclusive end on the minute-open axis. Missing real minutes remain gaps.
    pub through_unix: i64,
    pub observation_cutoff: i64,
    pub read_epoch: String,
    pub read_revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceInputBar {
    pub open_time_unix: i64,
    /// Original exact decimal lexemes. No rounding, f64 conversion or scale cap
    /// borrowed from percentage parameters. Core precision is checked by its adapter.
    pub high: String,
    pub low: String,
    pub close: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResistanceInstrumentInput {
    pub source: ResistanceSourceDescriptor,
    pub bars: Vec<ResistanceInputBar>,
    /// Independent frozen analytics input; never used to reconstruct `bars`.
    pub candles: Vec<OhlcCandle>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResistanceStudyInput {
    pub instruments: Vec<ResistanceInstrumentInput>,
    pub snapshot_hash: String,
    pub captured_at: String,
}

pub(crate) fn invalid(message: &str) -> StudyError {
    StudyError::InvalidInput(format!("resistance frozen input: {message}"))
}
fn name(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}
pub(crate) fn header_valid(hash: &str, captured: &str) -> Result<(), StudyError> {
    if !name(hash, 256) || !name(captured, 64) {
        return Err(invalid("invalid snapshot identity"));
    }
    Ok(())
}
fn minute(at: i64) -> bool {
    at >= 0 && at % 60 == 0
}
impl ResistanceSourceDescriptor {
    pub fn validate(&self) -> Result<(), StudyError> {
        if self.instrument_id <= 0
            || ![
                &self.instrument.exchange,
                &self.instrument.category,
                &self.instrument.symbol,
                &self.source,
                &self.read_epoch,
            ]
            .into_iter()
            .all(|s| name(s, 128))
            || self.read_revision.is_empty()
            || self.read_revision.len() > 19
            || !self.read_revision.bytes().all(|b| b.is_ascii_digit())
            || self.read_revision.parse::<i64>().is_err()
            || !minute(self.canonical_start_unix)
            || !minute(self.through_unix)
            || !minute(self.observation_cutoff)
            || self.through_unix > self.observation_cutoff
        {
            return Err(invalid("invalid source/origin/read identity"));
        }
        Ok(())
    }
    pub(crate) fn strings(&self) -> [&String; 6] {
        [
            &self.instrument.exchange,
            &self.instrument.category,
            &self.instrument.symbol,
            &self.source,
            &self.read_epoch,
            &self.read_revision,
        ]
    }
    pub(crate) fn compact(&mut self) {
        for value in [
            &mut self.instrument.exchange,
            &mut self.instrument.category,
            &mut self.instrument.symbol,
            &mut self.source,
            &mut self.read_epoch,
            &mut self.read_revision,
        ] {
            value.shrink_to_fit();
        }
    }
}
fn price(raw: &str) -> Result<Decimal, StudyError> {
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    if raw.is_empty()
        || raw.len() > 64
        || whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (raw.contains('.') && fraction.is_empty())
    {
        return Err(invalid("invalid exact price"));
    }
    let value = Decimal::parse(raw).map_err(|_| invalid("invalid exact price"))?;
    if value.int <= 0 {
        return Err(invalid("nonpositive exact price"));
    }
    Ok(value)
}
impl ResistanceInputBar {
    /// Validate against an already validated source. Exact comparison may fail
    /// closed outside the domain decimal arithmetic range; it never rounds.
    pub fn validate(&self, source: &ResistanceSourceDescriptor) -> Result<(), StudyError> {
        if !minute(self.open_time_unix)
            || self.open_time_unix < source.canonical_start_unix
            || self
                .open_time_unix
                .checked_add(60)
                .is_none_or(|t| t > source.through_unix)
        {
            return Err(invalid("bar outside closed source prefix"));
        }
        let high = price(&self.high)?;
        let low = price(&self.low)?;
        let close = price(&self.close)?;
        if compare_scaled(low, 1, close, 1).map_err(|_| invalid("decimal comparison range"))?
            == Ordering::Greater
            || compare_scaled(close, 1, high, 1).map_err(|_| invalid("decimal comparison range"))?
                == Ordering::Greater
        {
            return Err(invalid("invalid high/low/close ordering"));
        }
        Ok(())
    }
    pub(crate) fn owned_bytes(&self) -> usize {
        self.high
            .capacity()
            .saturating_add(self.low.capacity())
            .saturating_add(self.close.capacity())
    }
}
pub(crate) fn candle_valid(
    candle: &OhlcCandle,
    source: &ResistanceSourceDescriptor,
) -> Result<(), StudyError> {
    if !minute(candle.open_time_unix)
        || candle.open_time_unix < source.canonical_start_unix
        || candle
            .open_time_unix
            .checked_add(60)
            .is_none_or(|t| t > source.observation_cutoff)
        || ![candle.open, candle.high, candle.low, candle.close]
            .iter()
            .all(|p| p.is_finite())
    {
        return Err(invalid("invalid closed analytics candle"));
    }
    Ok(())
}
impl ResistanceInstrumentInput {
    pub(crate) fn prefix_valid(&self) -> Result<(), StudyError> {
        if self.source.through_unix > self.source.canonical_start_unix
            && self.bars.first().map(|b| b.open_time_unix) != Some(self.source.canonical_start_unix)
        {
            return Err(invalid("missing canonical first real minute"));
        }
        Ok(())
    }
    pub fn validate(&self) -> Result<(), StudyError> {
        self.source.validate()?;
        self.prefix_valid()?;
        let mut previous = None;
        for bar in &self.bars {
            bar.validate(&self.source)?;
            if previous.is_some_and(|at| at >= bar.open_time_unix) {
                return Err(invalid("HLC row order"));
            }
            previous = Some(bar.open_time_unix);
        }
        previous = None;
        for candle in &self.candles {
            candle_valid(candle, &self.source)?;
            if previous.is_some_and(|at| at >= candle.open_time_unix) {
                return Err(invalid("analytics row order"));
            }
            previous = Some(candle.open_time_unix);
        }
        Ok(())
    }
}
impl ResistanceStudyInput {
    pub fn validate(&self) -> Result<(), StudyError> {
        header_valid(&self.snapshot_hash, &self.captured_at)?;
        if self.instruments.len() > 1000 {
            return Err(invalid("too many instruments"));
        }
        for (index, data) in self.instruments.iter().enumerate() {
            if self.instruments[..index].iter().any(|old| {
                old.source.instrument == data.source.instrument
                    || old.source.instrument_id == data.source.instrument_id
            }) {
                return Err(invalid("duplicate instrument identity"));
            }
            data.validate()?;
        }
        Ok(())
    }
}

/// Retained study allocation only. Callers also reserve the bounded codec frame
/// (<=4096 bytes) and one parsed record; no full snapshot clone or cache exists.
pub fn resistance_snapshot_bytes(input: &ResistanceStudyInput) -> usize {
    let mut bytes = size_of::<ResistanceStudyInput>()
        .saturating_add(input.snapshot_hash.capacity())
        .saturating_add(input.captured_at.capacity())
        .saturating_add(
            input
                .instruments
                .capacity()
                .saturating_mul(size_of::<ResistanceInstrumentInput>()),
        );
    for data in &input.instruments {
        for value in data.source.strings() {
            bytes = bytes.saturating_add(value.capacity());
        }
        bytes = bytes
            .saturating_add(
                data.bars
                    .capacity()
                    .saturating_mul(size_of::<ResistanceInputBar>()),
            )
            .saturating_add(
                data.candles
                    .capacity()
                    .saturating_mul(size_of::<OhlcCandle>()),
            );
        for bar in &data.bars {
            bytes = bytes.saturating_add(bar.owned_bytes());
        }
    }
    bytes
}
