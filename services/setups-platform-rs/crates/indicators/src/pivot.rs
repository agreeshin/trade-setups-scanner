use crate::{Bar, Cursor, Error, Fixed, Identity, MAX_WINDOW, Quality, Timeframe};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, mem::size_of};

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PivotParams {
    pub left_minutes: u32,
    pub right_minutes: u32,
}

impl Default for PivotParams {
    fn default() -> Self {
        Self {
            left_minutes: 720,
            right_minutes: 720,
        }
    }
}

impl PivotParams {
    pub(crate) fn window(self) -> Result<usize, Error> {
        if !(1..=MAX_WINDOW).contains(&self.left_minutes)
            || !(1..=MAX_WINDOW).contains(&self.right_minutes)
        {
            return Err(Error::InvalidParams);
        }
        Ok((self.left_minutes + self.right_minutes + 1) as usize)
    }
}

/// Hard limits cover retained fixed-size active objects, including allocation
/// capacity (not just len). No ray is silently evicted. Pending bars are bounded
/// separately by the validated full window, at most 20,161 bars.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PivotLimits {
    pub max_active_rays: usize,
    pub max_active_bytes: usize,
}

impl Default for PivotLimits {
    fn default() -> Self {
        Self {
            max_active_rays: 4096,
            max_active_bytes: 512 * 1024,
        }
    }
}

impl PivotLimits {
    pub const HARD_MAX_RAYS: usize = 65_536;
    pub const HARD_MAX_BYTES: usize = 8 * 1024 * 1024;

    pub fn capacity(self) -> Result<usize, Error> {
        if self.max_active_rays == 0
            || self.max_active_rays > Self::HARD_MAX_RAYS
            || self.max_active_bytes < size_of::<Ray>()
            || self.max_active_bytes > Self::HARD_MAX_BYTES
        {
            return Err(Error::InvalidParams);
        }
        Ok(self
            .max_active_rays
            .min(self.max_active_bytes / size_of::<Ray>()))
    }
}

/// SHA-256 of definition/version, full source/computation identity, effective
/// parameters and anchor identity. Independent of allocation, chunking or run ID.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct RayId(pub [u8; 32]);

pub(crate) fn ray_id(identity: &Identity, params: PivotParams, anchor_at: i64) -> RayId {
    let bytes = serde_json::to_vec(&(
        crate::PIVOT_DEFINITION,
        crate::COMPUTE_VERSION,
        identity,
        params,
        anchor_at,
    ))
    .expect("fixed typed computation identity is serializable");
    RayId(Sha256::digest(bytes).into())
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ray {
    pub id: RayId,
    pub anchor_at: i64,
    pub available_at: i64,
    pub price: Fixed,
    /// Open time of the first touching candle. The end is only KNOWABLE at
    /// RayEvent::Ended.available_at (that candle's close), not at its open.
    pub ended_at: Option<i64>,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum RayEvent {
    Confirmed(Ray),
    Ended { ray: Ray, available_at: i64 },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct PivotFrame {
    pub available_at: i64,
    pub quality: Quality,
    /// Ends in anchor order, followed by the optional new confirmation.
    pub events: Vec<RayEvent>,
    pub active_count: usize,
}

#[derive(Debug, Eq, PartialEq)]
pub struct PivotHighRay {
    pub(crate) identity: Identity,
    pub(crate) params: PivotParams,
    pub(crate) limits: PivotLimits,
    pub(crate) cursor: Cursor,
    pub(crate) quality: Quality,
    pub(crate) bars: VecDeque<Bar>,
    // Nonincreasing high queue. Equal highs are retained to disqualify ties.
    // Each bar is inserted/removed once: amortized O(1) pivot-window work.
    pub(crate) maxima: VecDeque<Bar>,
    pub(crate) active: Vec<Ray>,
}

impl Clone for PivotHighRay {
    fn clone(&self) -> Self {
        // Standard Vec/VecDeque clone can shrink capacity, allowing a later
        // geometric growth to overshoot a non-power-of-two resource budget.
        let mut run = Self::new(self.identity.clone(), self.params, self.limits)
            .expect("a live run has validated configuration");
        run.bars.extend(self.bars.iter().copied());
        run.maxima.extend(self.maxima.iter().copied());
        run.active.extend(self.active.iter().copied());
        run.cursor = self.cursor;
        run.quality = self.quality;
        run
    }
}

impl PivotHighRay {
    pub fn new(
        identity: Identity,
        params: PivotParams,
        limits: PivotLimits,
    ) -> Result<Self, Error> {
        identity.validate()?;
        if identity.timeframe != Timeframe::MINUTE {
            return Err(Error::InvalidIdentity);
        }
        let identity = identity.bound_allocations();
        let window = params.window()?;
        let capacity = limits.capacity()?;
        Ok(Self {
            cursor: Cursor::new(&identity),
            identity,
            params,
            limits,
            quality: Quality::Warmup {
                observed: 0,
                required: window as u32,
            },
            bars: VecDeque::with_capacity(window),
            maxima: VecDeque::with_capacity(window),
            active: Vec::with_capacity(capacity),
        })
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub fn cursor(&self) -> Cursor {
        self.cursor
    }

    pub fn quality(&self) -> Quality {
        self.quality
    }

    pub fn active_rays(&self) -> &[Ray] {
        &self.active
    }

    pub fn pending_bars(&self) -> usize {
        self.bars.len()
    }

    pub fn max_queue_len(&self) -> usize {
        self.maxima.len()
    }

    pub fn retained_capacity_bytes(&self) -> usize {
        (self.bars.capacity() + self.maxima.capacity()) * size_of::<Bar>()
            + self.active.capacity() * size_of::<Ray>()
    }

    /// All validation and budget checks precede mutation. A rejected bar can be
    /// retried; even ends caused by that bar have not partially taken effect.
    pub fn step(&mut self, bar: Bar) -> Result<PivotFrame, Error> {
        bar.validate(Timeframe::MINUTE)?;
        let cursor = self
            .cursor
            .advance(bar.open_at, bar.close_at, Timeframe::MINUTE)?;
        let window = self.params.window()?;
        let skip = usize::from(self.bars.len() == window);
        let length = self.bars.len() + 1 - skip;
        let candidate = if length == window {
            // Preview the queue after expiry without mutation, so a resource
            // failure below still leaves both queues exactly unchanged.
            let expired_maximum = usize::from(
                skip != 0
                    && self.maxima.front().map(|b| b.open_at)
                        == self.bars.front().map(|b| b.open_at),
            );
            let candidate = self.bars[self.params.left_minutes as usize + skip];
            let strict = self
                .maxima
                .get(expired_maximum)
                .is_some_and(|maximum| maximum.open_at == candidate.open_at)
                && self
                    .maxima
                    .get(expired_maximum + 1)
                    .is_none_or(|next| next.high < candidate.high)
                && bar.high < candidate.high;
            strict.then(|| Ray {
                id: ray_id(&self.identity, self.params, candidate.open_at),
                anchor_at: candidate.open_at,
                available_at: bar.close_at,
                price: candidate.high,
                ended_at: None,
            })
        } else {
            None
        };
        // Surviving rays have strictly decreasing prices in anchor order: any
        // later >= high would already have ended an earlier lower ray. Ends
        // therefore form a suffix; no full active scan is needed on quiet bars.
        let survivors = self.active.partition_point(|ray| bar.high < ray.price);
        let required = survivors + usize::from(candidate.is_some());
        let allowed = self.limits.capacity()?;
        if required > allowed {
            return Err(Error::ActiveLimit { required, allowed });
        }

        let mut events =
            Vec::with_capacity(self.active.len() - survivors + usize::from(candidate.is_some()));
        for ray in self.active.drain(survivors..) {
            events.push(RayEvent::Ended {
                ray: Ray {
                    ended_at: Some(bar.open_at),
                    ..ray
                },
                available_at: bar.close_at,
            });
        }
        if let Some(ray) = candidate {
            self.active.push(ray);
            events.push(RayEvent::Confirmed(ray));
        }
        if skip != 0 {
            let expired = self.bars.pop_front().expect("full window");
            if self
                .maxima
                .front()
                .is_some_and(|maximum| maximum.open_at == expired.open_at)
            {
                self.maxima.pop_front();
            }
        }
        while self
            .maxima
            .back()
            .is_some_and(|previous| previous.high < bar.high)
        {
            self.maxima.pop_back();
        }
        self.maxima.push_back(bar);
        self.bars.push_back(bar);
        self.cursor = cursor;
        self.quality = if length == window {
            Quality::Ready
        } else {
            Quality::Warmup {
                observed: length as u32,
                required: window as u32,
            }
        };
        Ok(PivotFrame {
            available_at: bar.close_at,
            quality: self.quality,
            events,
            active_count: self.active.len(),
        })
    }
}

/// V2 keeps the exact minute peak criterion and minute invalidation, but publishes
/// only surviving candidates at UTC cadence boundaries. All consumers use this
/// same step, including when replaying a historical prefix.
#[derive(Debug, Eq, PartialEq)]
pub struct ScheduledPivotHighRay {
    inner: PivotHighRay,
    confirmation_minutes: u32,
    pending: Vec<Ray>,
    active: Vec<Ray>,
}

impl Clone for ScheduledPivotHighRay {
    fn clone(&self) -> Self {
        let capacity = self.inner.limits.capacity().expect("validated pivot limits");
        let mut pending = Vec::with_capacity(capacity);
        let mut active = Vec::with_capacity(capacity);
        pending.extend(self.pending.iter().copied());
        active.extend(self.active.iter().copied());
        Self { inner: self.inner.clone(), confirmation_minutes: self.confirmation_minutes, pending, active }
    }
}

fn scheduled_id(minutes: u32, id: RayId) -> RayId {
    RayId(Sha256::digest(serde_json::to_vec(&(2u16, minutes, id)).expect("typed ray identity")).into())
}

impl ScheduledPivotHighRay {
    pub fn new(identity: Identity, params: PivotParams, limits: PivotLimits, confirmation_minutes: u32) -> Result<Self, Error> {
        if !(1..=1440).contains(&confirmation_minutes) {
            return Err(Error::InvalidParams);
        }
        let capacity = limits.capacity()?;
        Ok(Self { inner: PivotHighRay::new(identity, params, limits)?, confirmation_minutes,
            pending: Vec::with_capacity(capacity), active: Vec::with_capacity(capacity) })
    }

    pub fn active_rays(&self) -> &[Ray] { &self.active }

    pub fn quality(&self) -> Quality { self.inner.quality() }

    pub fn cursor(&self) -> Cursor { self.inner.cursor() }

    pub fn retained_capacity_bytes(&self) -> usize {
        self.inner.retained_capacity_bytes()
            + (self.pending.capacity() + self.active.capacity()) * size_of::<Ray>()
    }

    pub fn step(&mut self, bar: Bar) -> Result<PivotFrame, Error> {
        let mut frame = self.inner.step(bar)?;
        let mut events = Vec::new();
        for event in frame.events.drain(..) {
            let (mut ray, end) = match event {
                RayEvent::Confirmed(ray) => (ray, None),
                RayEvent::Ended { ray, available_at } => (ray, Some(available_at)),
            };
            ray.id = scheduled_id(self.confirmation_minutes, ray.id);
            if let Some(available_at) = end {
                if let Some(index) = self.pending.iter().position(|item| item.id == ray.id) {
                    self.pending.remove(index);
                } else if let Some(index) = self.active.iter().position(|item| item.id == ray.id) {
                    let previous = self.active.remove(index);
                    events.push(RayEvent::Ended { ray: Ray { ended_at: ray.ended_at, ..previous }, available_at });
                }
            } else {
                self.pending.push(ray);
            }
        }
        if bar.close_at % (i64::from(self.confirmation_minutes) * 60) == 0 {
            for mut ray in self.pending.drain(..) {
                ray.available_at = bar.close_at;
                self.active.push(ray);
                events.push(RayEvent::Confirmed(ray));
            }
        }
        frame.events = events;
        frame.active_count = self.active.len();
        Ok(frame)
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        self.encode_checkpoint_with::<false>()
    }

    pub(crate) fn encode_checkpoint_with<const COMPACT: bool>(&self) -> Result<Vec<u8>, Error> {
        crate::checkpoint::encode_version("pivot-high-ray/scheduled-v2", ScheduledState::<COMPACT> {
            confirmation_minutes: self.confirmation_minutes,
            inner: crate::checkpoint::PivotBytes(self.inner.encode_checkpoint()?), pending: self.pending.clone(), active: self.active.clone(),
        }, crate::checkpoint::pivot_format::<COMPACT>())
    }

    pub fn from_checkpoint(bytes: &[u8], identity: &Identity, params: PivotParams,
        limits: PivotLimits, confirmation_minutes: u32) -> Result<Self, Error> {
        Self::from_checkpoint_with::<false>(bytes, identity, params, limits, confirmation_minutes)
    }

    pub(crate) fn from_checkpoint_with<const COMPACT: bool>(bytes: &[u8], identity: &Identity, params: PivotParams,
        limits: PivotLimits, confirmation_minutes: u32) -> Result<Self, Error> {
        let state: ScheduledState<COMPACT> = crate::checkpoint::decode_version(bytes, "pivot-high-ray/scheduled-v2", crate::checkpoint::pivot_format::<COMPACT>())?;
        if state.confirmation_minutes != confirmation_minutes { return Err(Error::IncompatibleCheckpoint); }
        let mut run = Self::new(identity.clone(), params, limits, confirmation_minutes)?;
        run.inner = PivotHighRay::from_checkpoint(&state.inner.0, identity, params, limits)?;
        let cadence = i128::from(confirmation_minutes) * 60;
        for &raw in run.inner.active_rays() {
            let scheduled = (i128::from(raw.available_at) + cadence - 1).div_euclid(cadence) * cadence;
            let mut ray = Ray { id: scheduled_id(confirmation_minutes, raw.id), ..raw };
            if scheduled <= i128::from(run.cursor().next_open_at) {
                ray.available_at = i64::try_from(scheduled).map_err(|_| Error::InvalidCheckpoint)?;
                run.active.push(ray);
            } else { run.pending.push(ray); }
        }
        if state.pending != run.pending || state.active != run.active { return Err(Error::InvalidCheckpoint); }
        Ok(run)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduledState<const COMPACT: bool> {
    confirmation_minutes: u32,
    inner: crate::checkpoint::PivotBytes<COMPACT>,
    pending: Vec<Ray>,
    active: Vec<Ray>,
}
