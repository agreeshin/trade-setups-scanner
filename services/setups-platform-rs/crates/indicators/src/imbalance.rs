use crate::{
    Direction, Error, Fixed, GapReason, IMBALANCE_DEFINITION, Quality, Timeframe, checkpoint,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::mem::size_of;

const LABELS: [&str; 7] = ["15m", "30m", "1h", "2h", "4h", "1d", "1w"];
const SECONDS: [i64; 7] = [900, 1800, 3600, 7200, 14_400, 86_400, 604_800];

/// A price/time rectangle, available from startAt (C's close). Open remainders
/// have endAt=null, limited to the engine's known horizon, never infinity.
/// Splitting creates deterministic new piece IDs; original bounds/startAt
/// retain parent-zone geometry. The caller namespaces IDs by instrument/source
/// because the requested new() interface does not accept a source identity.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ImbalanceSegment {
    pub id: String,
    pub timeframe: String,
    pub direction: Direction,
    pub lower: Fixed,
    pub upper: Fixed,
    pub original_lower: Fixed,
    pub original_upper: Fixed,
    pub start_at: i64,
    pub end_at: Option<i64>,
}

/// Active fixed-size pieces are never silently evicted on resource pressure.
/// Seven aggregation slots retain only a partial bucket and two closed bars.
/// Emitted closed pieces belong to the caller, not to the run.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImbalanceLimits {
    pub max_active_segments: usize,
    pub max_active_bytes: usize,
}

impl Default for ImbalanceLimits {
    fn default() -> Self {
        Self {
            max_active_segments: 16_384,
            max_active_bytes: 4 * 1024 * 1024,
        }
    }
}

impl ImbalanceLimits {
    pub const HARD_MAX_SEGMENTS: usize = 65_536;
    pub const HARD_MAX_BYTES: usize = 16 * 1024 * 1024;

    pub fn capacity(self) -> Result<usize, Error> {
        if self.max_active_segments == 0
            || self.max_active_segments > Self::HARD_MAX_SEGMENTS
            || self.max_active_bytes < size_of::<Piece>()
            || self.max_active_bytes > Self::HARD_MAX_BYTES
        {
            return Err(Error::InvalidParams);
        }
        Ok(self
            .max_active_segments
            .min(self.max_active_bytes / size_of::<Piece>()))
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Aggregate {
    open_at: i64,
    close_at: i64,
    high: Fixed,
    low: Fixed,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    open_at: i64,
    close_at: i64,
    range: Option<(Fixed, Fixed)>,
    minutes: u32,
    complete: bool,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Aggregator {
    pending: Option<Pending>,
    previous: [Option<Aggregate>; 2],
    consecutive: u8,
}

fn bucket_open(index: usize, open_at: i64) -> Result<i64, Error> {
    let offset = if index == 6 { 4 * 86_400 } else { 0 };
    let relative = i128::from(open_at) - offset;
    let boundary =
        relative.div_euclid(i128::from(SECONDS[index])) * i128::from(SECONDS[index]) + offset;
    i64::try_from(boundary).map_err(|_| Error::TimestampOverflow)
}

fn timeframe(index: usize) -> Timeframe {
    if index == 6 {
        Timeframe::MONDAY_WEEK
    } else {
        Timeframe::Fixed {
            seconds: SECONDS[index] as u32,
            alignment_offset_seconds: 0,
        }
    }
}

fn valid_range(high: Fixed, low: Fixed) -> Result<(), Error> {
    if low == Fixed::ZERO || high < low {
        return Err(Error::InvalidPrice);
    }
    Ok(())
}

fn width_passes(lower: Fixed, upper: Fixed, percent: Fixed) -> Result<bool, Error> {
    if percent == Fixed::ZERO {
        return Ok(true);
    }
    // Exact cross multiplication, never a rounded threshold comparison.
    let left = (upper.units() - lower.units())
        .checked_mul(100 * Fixed::SCALE)
        .ok_or(Error::ArithmeticOverflow)?;
    let right = lower
        .units()
        .checked_mul(percent.units())
        .ok_or(Error::ArithmeticOverflow)?;
    Ok(left >= right)
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Piece {
    root: [u8; 32],
    timeframe: u8,
    direction: Direction,
    lower: Fixed,
    upper: Fixed,
    original_lower: Fixed,
    original_upper: Fixed,
    start_at: i64,
}

fn root_id(
    index: usize,
    direction: Direction,
    lower: Fixed,
    upper: Fixed,
    start_at: i64,
    percent: Fixed,
) -> [u8; 32] {
    let bytes = serde_json::to_vec(&(
        IMBALANCE_DEFINITION,
        crate::COMPUTE_VERSION,
        LABELS[index],
        direction,
        lower,
        upper,
        start_at,
        percent,
    ))
    .expect("fixed imbalance identity is serializable");
    Sha256::digest(bytes).into()
}

impl Piece {
    fn new(
        index: usize,
        direction: Direction,
        lower: Fixed,
        upper: Fixed,
        at: i64,
        percent: Fixed,
    ) -> Self {
        Self {
            root: root_id(index, direction, lower, upper, at, percent),
            timeframe: index as u8,
            direction,
            lower,
            upper,
            original_lower: lower,
            original_upper: upper,
            start_at: at,
        }
    }

    fn overlap(self, high: Fixed, low: Fixed) -> Option<(Fixed, Fixed)> {
        let lower = self.lower.max(low);
        let upper = self.upper.min(high);
        (lower < upper).then_some((lower, upper))
    }

    fn segment(self, end_at: Option<i64>) -> ImbalanceSegment {
        let mut hash = Sha256::new();
        hash.update(self.root);
        hash.update(self.lower.units().to_be_bytes());
        hash.update(self.upper.units().to_be_bytes());
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut id = String::with_capacity(64);
        for byte in hash.finalize() {
            id.push(HEX[(byte >> 4) as usize] as char);
            id.push(HEX[(byte & 15) as usize] as char);
        }
        ImbalanceSegment {
            id,
            timeframe: LABELS[self.timeframe as usize].into(),
            direction: self.direction,
            lower: self.lower,
            upper: self.upper,
            original_lower: self.original_lower,
            original_upper: self.original_upper,
            start_at: self.start_at,
            end_at,
        }
    }
}

impl Aggregator {
    fn advance(
        &mut self,
        index: usize,
        open_at: i64,
        close_at: i64,
        input: Option<(Fixed, Fixed)>,
        percent: Fixed,
    ) -> Result<Option<Piece>, Error> {
        if input.is_none() {
            self.previous = [None; 2];
            self.consecutive = 0;
        }
        let mut pending = match self.pending {
            Some(pending) => pending,
            None => {
                let bucket = bucket_open(index, open_at)?;
                Pending {
                    open_at: bucket,
                    close_at: timeframe(index).boundary_after(bucket, 1)?,
                    range: None,
                    minutes: 0,
                    complete: open_at == bucket,
                }
            }
        };
        pending.minutes += 1;
        match input {
            None => pending.complete = false,
            Some((high, low)) => {
                pending.range = Some(match pending.range {
                    Some((old_high, old_low)) => (old_high.max(high), old_low.min(low)),
                    None => (high, low),
                })
            }
        }
        if close_at < pending.close_at {
            self.pending = Some(pending);
            return Ok(None);
        }
        self.pending = None;
        if !pending.complete || pending.minutes != (SECONDS[index] / 60) as u32 {
            self.previous = [None; 2];
            self.consecutive = 0;
            return Ok(None);
        }
        let (high, low) = pending
            .range
            .expect("a complete bucket has every real minute");
        let current = Aggregate {
            open_at: pending.open_at,
            close_at: pending.close_at,
            high,
            low,
        };
        let zone = if let [Some(a), Some(_b)] = self.previous {
            let bounds = if a.high < current.low {
                Some((Direction::Bullish, a.high, current.low))
            } else if a.low > current.high {
                Some((Direction::Bearish, current.high, a.low))
            } else {
                None
            };
            match bounds {
                Some((direction, lower, upper)) if width_passes(lower, upper, percent)? => Some(
                    Piece::new(index, direction, lower, upper, close_at, percent),
                ),
                _ => None,
            }
        } else {
            None
        };
        self.previous = [self.previous[1], Some(current)];
        self.consecutive = (self.consecutive + 1).min(3);
        Ok(zone)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct ImbalanceEngine {
    states: [Option<Aggregator>; 7],
    min_width_percent: Fixed,
    limits: ImbalanceLimits,
    first_open: Option<i64>,
    next_open: Option<i64>,
    inputs: u64,
    last_gap: Option<i64>,
    active: Vec<Piece>,
}

impl Clone for ImbalanceEngine {
    fn clone(&self) -> Self {
        let mut active = Vec::with_capacity(self.limits.capacity().expect("validated run limits"));
        active.extend(self.active.iter().copied());
        Self {
            states: self.states,
            min_width_percent: self.min_width_percent,
            limits: self.limits,
            first_open: self.first_open,
            next_open: self.next_open,
            inputs: self.inputs,
            last_gap: self.last_gap,
            active,
        }
    }
}

impl ImbalanceEngine {
    pub fn new(timeframes: Vec<String>, min_width_percent: Fixed) -> Result<Self, Error> {
        Self::with_limits(timeframes, min_width_percent, ImbalanceLimits::default())
    }

    pub fn with_limits(
        timeframes: Vec<String>,
        min_width_percent: Fixed,
        limits: ImbalanceLimits,
    ) -> Result<Self, Error> {
        let capacity = limits.capacity()?;
        if timeframes.is_empty() || timeframes.len() > LABELS.len() {
            return Err(Error::InvalidParams);
        }
        let mut states = [None; 7];
        for label in timeframes {
            let index = LABELS
                .iter()
                .position(|&supported| supported == label)
                .ok_or(Error::InvalidParams)?;
            if states[index].is_some() {
                return Err(Error::InvalidParams);
            }
            states[index] = Some(Aggregator::default());
        }
        Ok(Self {
            states,
            min_width_percent,
            limits,
            first_open: None,
            next_open: None,
            inputs: 0,
            last_gap: None,
            active: Vec::with_capacity(capacity),
        })
    }

    /// Ordered closed 1m input, tuple order (high, low). The first minute fixes
    /// canonical origin; starting midway through an aggregate never makes it
    /// complete. Missing minutes must be explicit None, not omitted timestamps.
    /// None invalidates unknown remainders WITHOUT reporting them as filled.
    /// Callers must retain unavailable coverage separately from filled pieces.
    pub fn step(
        &mut self,
        open_at: i64,
        input: Option<(Fixed, Fixed)>,
    ) -> Result<Vec<ImbalanceSegment>, Error> {
        let close_at = open_at.checked_add(60).ok_or(Error::TimestampOverflow)?;
        crate::validate_interval(open_at, close_at, Timeframe::MINUTE)?;
        if let Some(expected) = self.next_open {
            if open_at != expected {
                return Err(Error::NonContiguous {
                    expected,
                    actual: open_at,
                });
            }
        }
        if let Some((high, low)) = input {
            valid_range(high, low)?;
        }
        let inputs = self
            .inputs
            .checked_add(1)
            .ok_or(Error::ArithmeticOverflow)?;
        // Seven fixed-size preview slots, not a clone of the active set.
        let mut states = self.states;
        let mut created = [None; 7];
        for (index, state) in states.iter_mut().enumerate() {
            if let Some(state) = state {
                created[index] =
                    state.advance(index, open_at, close_at, input, self.min_width_percent)?;
            }
        }
        let mut required = created.iter().flatten().count();
        let mut closed_count = 0;
        if let Some((high, low)) = input {
            for piece in &self.active {
                if let Some((lower, upper)) = piece.overlap(high, low) {
                    required += usize::from(piece.lower < lower) + usize::from(upper < piece.upper);
                    closed_count += 1;
                } else {
                    required += 1;
                }
            }
        }
        let allowed = self.limits.capacity()?;
        if required > allowed {
            return Err(Error::ActiveLimit { required, allowed });
        }

        let mut closed = Vec::with_capacity(closed_count);
        if let Some((high, low)) = input {
            for piece in &self.active {
                if let Some((lower, upper)) = piece.overlap(high, low) {
                    closed.push(
                        Piece {
                            lower,
                            upper,
                            ..*piece
                        }
                        .segment(Some(close_at)),
                    );
                }
            }
            // Remove full fills first so a transient split cannot exceed the
            // checked final capacity or grow the allocation budget.
            self.active
                .retain(|piece| piece.overlap(high, low) != Some((piece.lower, piece.upper)));
            for index in (0..self.active.len()).rev() {
                let piece = self.active[index];
                if let Some((lower, upper)) = piece.overlap(high, low) {
                    if lower == piece.lower {
                        self.active[index].lower = upper;
                    } else if upper == piece.upper {
                        self.active[index].upper = lower;
                    } else {
                        self.active[index].upper = lower;
                        self.active.push(Piece {
                            lower: upper,
                            ..piece
                        });
                    }
                }
            }
        } else {
            self.active.clear();
            self.last_gap = Some(open_at);
        }
        self.active.extend(created.into_iter().flatten());
        self.states = states;
        self.first_open.get_or_insert(open_at);
        self.next_open = Some(close_at);
        self.inputs = inputs;
        Ok(closed)
    }

    pub fn active(&self) -> Vec<ImbalanceSegment> {
        self.active
            .iter()
            .map(|piece| piece.segment(None))
            .collect()
    }

    /// Internal consumers can filter geometry before allocating segment IDs and
    /// TF strings. Chart callers retain the complete owned `active()` snapshot.
    pub(crate) fn active_filtered<'a>(
        &'a self,
        mut keep: impl FnMut(Direction, Fixed, Fixed) -> Result<bool, Error> + 'a,
    ) -> impl Iterator<Item = Result<ImbalanceSegment, Error>> + 'a {
        self.active.iter().filter_map(move |piece| {
            match keep(piece.direction, piece.lower, piece.upper) {
                Ok(true) => Some(Ok(piece.segment(None))),
                Ok(false) => None,
                Err(error) => Some(Err(error)),
            }
        })
    }

    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    pub fn through_at(&self) -> Option<i64> {
        self.next_open
    }

    pub(crate) fn first_open_at(&self) -> Option<i64> {
        self.first_open
    }

    /// Readiness of all selected periods. Warmed shorter TFs can already
    /// produce valid zones while a longer selected TF is still warming.
    pub fn quality(&self) -> Quality {
        if self
            .last_gap
            .is_some_and(|gap| gap.checked_add(60) == self.next_open)
        {
            return Quality::Unavailable(GapReason::Missing);
        }
        let observed = self
            .states
            .iter()
            .flatten()
            .map(|state| u32::from(state.consecutive))
            .min()
            .unwrap_or(0);
        if observed == 3 {
            Quality::Ready
        } else {
            Quality::Warmup {
                observed,
                required: 3,
            }
        }
    }

    pub fn retained_capacity_bytes(&self) -> usize {
        size_of::<Self>() + self.active.capacity() * size_of::<Piece>()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    states: [Option<Aggregator>; 7],
    min_width_percent: Fixed,
    limits: ImbalanceLimits,
    first_open: Option<i64>,
    next_open: Option<i64>,
    inputs: u64,
    last_gap: Option<i64>,
    active: Vec<Piece>,
}

impl ImbalanceEngine {
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        checkpoint::encode(
            IMBALANCE_DEFINITION,
            Stored {
                states: self.states,
                min_width_percent: self.min_width_percent,
                limits: self.limits,
                first_open: self.first_open,
                next_open: self.next_open,
                inputs: self.inputs,
                last_gap: self.last_gap,
                active: self.active.clone(),
            },
        )
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        timeframes: Vec<String>,
        min_width_percent: Fixed,
        limits: ImbalanceLimits,
    ) -> Result<Self, Error> {
        let stored: Stored = checkpoint::decode(bytes, IMBALANCE_DEFINITION)?;
        let mut run = Self::with_limits(timeframes, min_width_percent, limits)?;
        if stored.min_width_percent != min_width_percent
            || stored.limits != limits
            || stored
                .states
                .iter()
                .map(Option::is_some)
                .ne(run.states.iter().map(Option::is_some))
        {
            return Err(Error::IncompatibleCheckpoint);
        }
        stored.validate()?;
        run.states = stored.states;
        run.first_open = stored.first_open;
        run.next_open = stored.next_open;
        run.inputs = stored.inputs;
        run.last_gap = stored.last_gap;
        run.active.extend(stored.active);
        Ok(run)
    }
}

impl Stored {
    fn validate(&self) -> Result<(), Error> {
        if self.active.len() > self.limits.capacity()? {
            return Err(Error::InvalidCheckpoint);
        }
        let (first, next) = match (self.first_open, self.next_open) {
            (None, None)
                if self.inputs == 0
                    && self.active.is_empty()
                    && self.last_gap.is_none()
                    && self
                        .states
                        .iter()
                        .flatten()
                        .all(|state| *state == Aggregator::default()) =>
            {
                return Ok(());
            }
            (Some(first), Some(next)) if self.inputs != 0 && first % 60 == 0 => (first, next),
            _ => return Err(Error::InvalidCheckpoint),
        };
        if i128::from(first) + i128::from(self.inputs) * 60 != i128::from(next)
            || self
                .last_gap
                .is_some_and(|gap| gap % 60 != 0 || gap < first || gap >= next)
        {
            return Err(Error::InvalidCheckpoint);
        }
        let last = next.checked_sub(60).ok_or(Error::InvalidCheckpoint)?;
        for (index, state) in self.states.iter().enumerate() {
            if let Some(state) = state {
                state.validate(index, first, next, self.last_gap)?;
            }
        }
        for piece in &self.active {
            let index = piece.timeframe as usize;
            if index >= LABELS.len()
                || self.states[index].is_none()
                || piece.original_lower == Fixed::ZERO
                || piece.original_lower >= piece.original_upper
                || piece.lower < piece.original_lower
                || piece.upper > piece.original_upper
                || piece.lower >= piece.upper
                || piece.start_at > next
                || i128::from(piece.start_at) < i128::from(first) + 3 * i128::from(SECONDS[index])
                || self.last_gap.is_some_and(|gap| {
                    i128::from(piece.start_at)
                        < i128::from(gap) + 60 + 3 * i128::from(SECONDS[index])
                })
                || timeframe(index).boundary_after(piece.start_at, 0).is_err()
                || piece.root
                    != root_id(
                        index,
                        piece.direction,
                        piece.original_lower,
                        piece.original_upper,
                        piece.start_at,
                        self.min_width_percent,
                    )
                || !width_passes(
                    piece.original_lower,
                    piece.original_upper,
                    self.min_width_percent,
                )
                .map_err(|_| Error::InvalidCheckpoint)?
            {
                return Err(Error::InvalidCheckpoint);
            }
        }
        // Bounded sorting catches duplicate/overlapping remainders without
        // quadratic validation or changing the saved iteration order.
        let mut pieces: Vec<_> = self.active.iter().collect();
        pieces.sort_unstable_by_key(|piece| (piece.root, piece.lower));
        if pieces
            .windows(2)
            .any(|pair| pair[0].root == pair[1].root && pair[0].upper > pair[1].lower)
        {
            return Err(Error::InvalidCheckpoint);
        }
        if self.last_gap == Some(last) && !self.active.is_empty() {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(())
    }
}

impl Aggregator {
    fn validate(
        &self,
        index: usize,
        first: i64,
        next: i64,
        last_gap: Option<i64>,
    ) -> Result<(), Error> {
        if self.consecutive > 3 {
            return Err(Error::InvalidCheckpoint);
        }
        let expected_previous = usize::from(self.consecutive).min(2);
        if self.previous.iter().flatten().count() != expected_previous
            || (expected_previous == 1 && self.previous[0].is_some())
        {
            return Err(Error::InvalidCheckpoint);
        }
        let bucket = bucket_open(index, next.checked_sub(60).ok_or(Error::InvalidCheckpoint)?)
            .map_err(|_| Error::InvalidCheckpoint)?;
        let boundary = timeframe(index)
            .boundary_after(bucket, 1)
            .map_err(|_| Error::InvalidCheckpoint)?;
        let completed_through = if next == boundary {
            if self.pending.is_some() {
                return Err(Error::InvalidCheckpoint);
            }
            next
        } else {
            let pending = self.pending.ok_or(Error::InvalidCheckpoint)?;
            let start = first.max(bucket);
            let complete = first <= bucket && !last_gap.is_some_and(|gap| gap >= bucket);
            if pending.open_at != bucket
                || pending.close_at != boundary
                || pending.complete != complete
                || i128::from(pending.minutes) * 60 != i128::from(next) - i128::from(start)
            {
                return Err(Error::InvalidCheckpoint);
            }
            if let Some((high, low)) = pending.range {
                valid_range(high, low).map_err(|_| Error::InvalidCheckpoint)?;
            } else if pending.complete || last_gap.and_then(|gap| gap.checked_add(60)) != Some(next)
            {
                return Err(Error::InvalidCheckpoint);
            }
            bucket
        };
        for aggregate in self.previous.iter().flatten() {
            valid_range(aggregate.high, aggregate.low).map_err(|_| Error::InvalidCheckpoint)?;
            if aggregate.open_at < first
                || last_gap.is_some_and(|gap| aggregate.open_at <= gap)
                || aggregate.close_at > completed_through
                || timeframe(index).boundary_after(aggregate.open_at, 1).ok()
                    != Some(aggregate.close_at)
            {
                return Err(Error::InvalidCheckpoint);
            }
        }
        if let Some(last) = self.previous[1] {
            if last.close_at != completed_through {
                return Err(Error::InvalidCheckpoint);
            }
        }
        if let [Some(a), Some(b)] = self.previous {
            if a.close_at != b.open_at {
                return Err(Error::InvalidCheckpoint);
            }
        }
        if last_gap.is_some_and(|gap| gap >= bucket) && self.consecutive != 0 {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(())
    }
}

#[cfg(test)]
mod filtered_active_tests {
    use super::*;

    fn price(value: i128) -> Fixed {
        Fixed::from_units(value * Fixed::SCALE).unwrap()
    }

    #[test]
    fn lazy_filtered_segments_preserve_ids_order_root_fragments_and_state() {
        let mut engine = ImbalanceEngine::new(vec!["15m".into()], Fixed::ZERO).unwrap();
        let root = Piece::new(
            0,
            Direction::Bearish,
            price(100),
            price(120),
            2700,
            Fixed::ZERO,
        );
        engine.active.extend([
            Piece::new(
                0,
                Direction::Bullish,
                price(100),
                price(110),
                2700,
                Fixed::ZERO,
            ),
            Piece {
                upper: price(105),
                ..root
            },
            Piece::new(
                0,
                Direction::Bearish,
                price(200),
                price(210),
                3600,
                Fixed::ZERO,
            ),
            Piece {
                lower: price(115),
                ..root
            },
        ]);
        let expected = engine
            .active()
            .into_iter()
            .filter(|segment| segment.direction == Direction::Bearish && segment.lower < price(150))
            .collect::<Vec<_>>();
        let before = engine.encode_checkpoint().unwrap();
        let calls = std::cell::Cell::new(0);
        let mut filtered = engine.active_filtered(|direction, lower, _| {
            calls.set(calls.get() + 1);
            Ok(direction == Direction::Bearish && lower < price(150))
        });
        assert_eq!(calls.get(), 0, "constructing the iterator performs no work");
        assert_eq!(filtered.next().unwrap().unwrap(), expected[0]);
        assert_eq!(calls.get(), 2, "unrequested tail is not materialized");
        assert_eq!(
            filtered.collect::<Result<Vec<_>, _>>().unwrap(),
            expected[1..]
        );
        assert_eq!(calls.get(), 4);
        assert_eq!(engine.encode_checkpoint().unwrap(), before);
        assert_eq!(expected[0].original_lower, expected[1].original_lower);
        assert_eq!(expected[0].original_upper, expected[1].original_upper);
        assert_ne!(expected[0].id, expected[1].id);
    }

    #[test]
    fn filtered_geometry_error_is_returned_without_changing_active_pieces() {
        let mut engine = ImbalanceEngine::new(vec!["15m".into()], Fixed::ZERO).unwrap();
        engine.active.push(Piece::new(
            0,
            Direction::Bearish,
            price(100),
            price(120),
            2700,
            Fixed::ZERO,
        ));
        let before = engine.active();
        let result = engine
            .active_filtered(|_, _, _| Err(Error::ArithmeticOverflow))
            .collect::<Result<Vec<_>, _>>();
        assert_eq!(result, Err(Error::ArithmeticOverflow));
        assert_eq!(engine.active(), before);
    }
}
