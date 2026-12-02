//! Canonical typed JSON payload inside a versioned SHA-256 envelope. The digest
//! covers payload bytes (not itself). This detects accidental corruption, NOT
//! source authenticity: a persistence adapter must authorize its checkpoint.
//! No raw run implements Deserialize: restore always checks compatibility and
//! state invariants, including both pivot queues, before returning a new run.

use crate::{
    Bar, CHECKPOINT_VERSION, COMPUTE_VERSION, Cursor, Error, Fixed, Identity, PIVOT_DEFINITION,
    PivotHighRay, PivotLimits, PivotParams, Quality, RSI_DEFINITION, Ray, RsiParams, RsiWilder,
    Timeframe,
    pivot::ray_id,
    rsi::{Averages, rsi_value},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

/// Bound before parsing; decoded vectors/strings are additionally validated
/// against run limits. There is no process-wide checkpoint retention.
pub const MAX_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    format_version: u16,
    checksum: [u8; 32],
    payload: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload<T> {
    definition: String,
    compute_version: u16,
    state: T,
}

// Fields are deliberately ordered structs, not maps: compact serde JSON is
// the v2 canonical byte representation. Prices always serialize as strings.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredPivot {
    identity: Identity,
    params: PivotParams,
    limits: PivotLimits,
    cursor: Cursor,
    quality: Quality,
    bars: VecDeque<Bar>,
    maxima: VecDeque<Bar>,
    active: Vec<Ray>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRsi {
    identity: Identity,
    params: RsiParams,
    cursor: Cursor,
    quality: Quality,
    previous_close: Option<Fixed>,
    seed_count: u32,
    gain_sum: Fixed,
    loss_sum: Fixed,
    smoothed: Option<(Fixed, Fixed)>,
}

pub(crate) fn encode<T: Serialize>(definition: &str, state: T) -> Result<Vec<u8>, Error> {
    let payload = serde_json::to_string(&Payload {
        definition: definition.to_owned(),
        compute_version: COMPUTE_VERSION,
        state,
    })
    .map_err(|_| Error::InvalidCheckpoint)?;
    let envelope = Envelope {
        format_version: CHECKPOINT_VERSION,
        checksum: Sha256::digest(payload.as_bytes()).into(),
        payload,
    };
    let bytes = serde_json::to_vec(&envelope).map_err(|_| Error::InvalidCheckpoint)?;
    if bytes.len() > MAX_CHECKPOINT_BYTES {
        return Err(Error::CheckpointTooLarge);
    }
    Ok(bytes)
}

pub(crate) fn decode<T: for<'de> Deserialize<'de> + Serialize>(
    bytes: &[u8],
    definition: &str,
) -> Result<T, Error> {
    if bytes.len() > MAX_CHECKPOINT_BYTES {
        return Err(Error::CheckpointTooLarge);
    }
    let envelope: Envelope = serde_json::from_slice(bytes).map_err(|_| Error::InvalidCheckpoint)?;
    if envelope.format_version != CHECKPOINT_VERSION {
        return Err(Error::IncompatibleCheckpoint);
    }
    let checksum: [u8; 32] = Sha256::digest(envelope.payload.as_bytes()).into();
    if checksum != envelope.checksum {
        return Err(Error::ChecksumMismatch);
    }
    let payload: Payload<T> =
        serde_json::from_str(&envelope.payload).map_err(|_| Error::InvalidCheckpoint)?;
    if payload.definition != definition || payload.compute_version != COMPUTE_VERSION {
        return Err(Error::IncompatibleCheckpoint);
    }
    if serde_json::to_string(&payload).map_err(|_| Error::InvalidCheckpoint)? != envelope.payload {
        return Err(Error::InvalidCheckpoint);
    }
    Ok(payload.state)
}

impl PivotHighRay {
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        encode(
            PIVOT_DEFINITION,
            StoredPivot {
                identity: self.identity.clone(),
                params: self.params,
                limits: self.limits,
                cursor: self.cursor,
                quality: self.quality,
                bars: self.bars.clone(),
                maxima: self.maxima.clone(),
                active: self.active.clone(),
            },
        )
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &Identity,
        params: PivotParams,
        limits: PivotLimits,
    ) -> Result<Self, Error> {
        let state: StoredPivot = decode(bytes, PIVOT_DEFINITION)?;
        if state.identity != *identity || state.params != params || state.limits != limits {
            return Err(Error::IncompatibleCheckpoint);
        }
        let mut run = Self::new(identity.clone(), params, limits)?;
        state.cursor.validate(identity)?;
        let window = params.window()?;
        let length = state.cursor.inputs.min(window as u64) as usize;
        let quality = if length == window {
            Quality::Ready
        } else {
            Quality::Warmup {
                observed: length as u32,
                required: window as u32,
            }
        };
        if state.bars.len() != length
            || state.quality != quality
            || state.active.len() > limits.capacity()?
        {
            return Err(Error::InvalidCheckpoint);
        }
        let first_open = state
            .cursor
            .next_open_at
            .checked_sub(length as i64 * 60)
            .ok_or(Error::InvalidCheckpoint)?;
        let mut maxima = VecDeque::<Bar>::with_capacity(window);
        for (index, bar) in state.bars.iter().enumerate() {
            bar.validate(Timeframe::MINUTE)
                .map_err(|_| Error::InvalidCheckpoint)?;
            if bar.open_at != first_open + index as i64 * 60 {
                return Err(Error::InvalidCheckpoint);
            }
            while maxima
                .back()
                .is_some_and(|previous| previous.high < bar.high)
            {
                maxima.pop_back();
            }
            maxima.push_back(*bar);
        }
        if state.maxima != maxima {
            return Err(Error::InvalidCheckpoint);
        }

        // One linear suffix-max pass checks surviving rays against the pending
        // window, without an active_count * window scan during restore.
        let mut suffix = vec![Fixed::ZERO; length + 1];
        for index in (0..length).rev() {
            suffix[index] = suffix[index + 1].max(state.bars[index].high);
        }
        let earliest_anchor =
            i128::from(identity.canonical_start) + i128::from(params.left_minutes) * 60;
        let mut previous: Option<Ray> = None;
        for ray in &state.active {
            let expected_available =
                i128::from(ray.anchor_at) + i128::from(params.right_minutes + 1) * 60;
            let suffix_index = ((i128::from(ray.anchor_at) - i128::from(first_open)) / 60 + 1)
                .clamp(0, length as i128) as usize;
            if ray.ended_at.is_some()
                || ray.price == Fixed::ZERO
                || ray.anchor_at % 60 != 0
                || i128::from(ray.anchor_at) < earliest_anchor
                || expected_available != i128::from(ray.available_at)
                || ray.available_at > state.cursor.next_open_at
                || ray.id != ray_id(identity, params, ray.anchor_at)
                || previous
                    .is_some_and(|old| old.anchor_at >= ray.anchor_at || old.price <= ray.price)
                || suffix[suffix_index] >= ray.price
            {
                return Err(Error::InvalidCheckpoint);
            }
            if ray.anchor_at >= first_open {
                let index = ((ray.anchor_at - first_open) / 60) as usize;
                if state
                    .bars
                    .get(index)
                    .is_none_or(|bar| bar.high != ray.price)
                {
                    return Err(Error::InvalidCheckpoint);
                }
            }
            previous = Some(*ray);
        }
        // Preserve bounded allocation capacity after deserialize/clone.
        run.bars.extend(state.bars);
        run.maxima.extend(maxima);
        run.active.extend(state.active);
        run.cursor = state.cursor;
        run.quality = state.quality;
        Ok(run)
    }
}

impl RsiWilder {
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        let state = self.averages;
        encode(
            RSI_DEFINITION,
            StoredRsi {
                identity: self.identity.clone(),
                params: self.params,
                cursor: self.cursor,
                quality: self.quality,
                previous_close: state.previous_close,
                seed_count: state.seed_count,
                gain_sum: Fixed::from_units(state.gain_sum)?,
                loss_sum: Fixed::from_units(state.loss_sum)?,
                smoothed: state
                    .smoothed
                    .map(|(gain, loss)| Ok((Fixed::from_units(gain)?, Fixed::from_units(loss)?)))
                    .transpose()?,
            },
        )
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &Identity,
        params: RsiParams,
    ) -> Result<Self, Error> {
        let state: StoredRsi = decode(bytes, RSI_DEFINITION)?;
        if state.identity != *identity || state.params != params {
            return Err(Error::IncompatibleCheckpoint);
        }
        let mut run = Self::new(identity.clone(), params)?;
        state.cursor.validate(identity)?;
        let averages = Averages {
            previous_close: state.previous_close,
            seed_count: state.seed_count,
            gain_sum: state.gain_sum.units(),
            loss_sum: state.loss_sum.units(),
            smoothed: state
                .smoothed
                .map(|(gain, loss)| (gain.units(), loss.units())),
        };
        let valid = match averages.previous_close {
            None => {
                averages == Averages::default()
                    && if state.cursor.inputs == 0 {
                        state.quality
                            == Quality::Warmup {
                                observed: 0,
                                required: params.length + 1,
                            }
                    } else {
                        matches!(state.quality, Quality::Unavailable(_))
                    }
            }
            Some(close) => {
                close != Fixed::ZERO
                    && u64::from(averages.seed_count) < state.cursor.inputs
                    && if let Some((gain, loss)) = averages.smoothed {
                        averages.seed_count == params.length
                            && averages.gain_sum == 0
                            && averages.loss_sum == 0
                            && state.quality == Quality::Ready
                            && rsi_value(gain, loss).is_ok()
                    } else {
                        averages.seed_count < params.length
                            && (averages.seed_count != 0
                                || (averages.gain_sum == 0 && averages.loss_sum == 0))
                            && state.quality
                                == Quality::Warmup {
                                    observed: averages.seed_count + 1,
                                    required: params.length + 1,
                                }
                    }
            }
        };
        if !valid {
            return Err(Error::InvalidCheckpoint);
        }
        run.averages = averages;
        run.cursor = state.cursor;
        run.quality = state.quality;
        Ok(run)
    }
}
