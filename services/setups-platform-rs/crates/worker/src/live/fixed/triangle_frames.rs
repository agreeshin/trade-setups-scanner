//! Incremental fixed live for directional triangle v1/v2 over saved closed frames.
//! The durable row owns generation, original emission floor and detector state.
use crate::WorkerError;
use crate::live::{FixedMemory as Memory, FixedReserve as Reserve};
use crate::triangle_frames::{
    TriangleFrameSnapshot, load_versioned_frames, validate_versioned_frames,
};
use futures::{StreamExt, future::join_all, stream::FuturesUnordered};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::{settings_get, settings_set};
use setups_detector::triangles::{TriangleFrameDetector, TriangleSetup};
use setups_domain::triangles::VersionedTrianglesParams;
use setups_indicators::{Identity, Timeframe};
use setups_mdclient::{CatalogInstrument, MarketDataClient};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};

const FORMAT: &str = "triangle-saved-frames-v2";
const LEGACY_JSON_FORMAT: &str = "triangle-frame-v1";
const STATUS_POLL: Duration = Duration::from_secs(2);
const CATALOG_TTL: Duration = Duration::from_secs(30);
const WINDOW: usize = 32;
const REBUILD_INTERVAL: Duration = Duration::from_secs(60);
const REBUILD_MAX_INTERVAL: Duration = Duration::from_secs(300);
const SCRATCH_BYTES: u64 = 1 << 20;
const MAX_RECENT: usize = 4096;
const LATE_DEDUP_SECONDS: i64 = 24 * 60 * 60;

fn invalid(message: impl Into<String>) -> WorkerError {
    WorkerError::Source(message.into())
}
fn detector_error(error: impl std::fmt::Display) -> WorkerError {
    invalid(error.to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyJsonMarker {
    format: String,
    config_hash: String,
    emit_from_open: i64,
    last_target: i64,
    ready: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PendingReplay {
    from_close: i64,
    expires_at: i64,
    source: Identity,
    detector_hex: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecentSetup {
    fingerprint: String,
    expires_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrameState {
    format: String,
    config_hash: String,
    source: Identity,
    detector_hex: String,
    emit_from_open: i64,
    next_close: i64,
    ready: bool,
    pending: Option<PendingReplay>,
    recent: Vec<RecentSetup>,
}

#[derive(Debug)]
struct Claim {
    profile_id: i64,
    generation: i64,
    next_open: i64,
    bytes: Vec<u8>,
    emit_from: i64,
    stored: Value,
}

#[derive(Debug, Clone)]
struct ProcessOutcome {
    ready: bool,
    waiting_frames: Vec<String>,
    ready_frames: Vec<String>,
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 15) as usize] as char);
    }
    output
}

fn unhex(value: &str) -> Result<Vec<u8>, WorkerError> {
    if value.len() % 2 != 0 {
        return Err(invalid("invalid triangle detector checkpoint hex"));
    }
    fn nibble(value: u8) -> Option<u8> {
        match value {
            b'0'..=b'9' => Some(value - b'0'),
            b'a'..=b'f' => Some(value - b'a' + 10),
            _ => None,
        }
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            Ok((nibble(pair[0])
                .ok_or_else(|| invalid("invalid triangle detector checkpoint hex"))?
                << 4)
                | nibble(pair[1])
                    .ok_or_else(|| invalid("invalid triangle detector checkpoint hex"))?)
        })
        .collect()
}

fn config_hash<const B: bool>(params: &VersionedTrianglesParams<B>) -> Result<String, WorkerError> {
    let value = serde_json::to_vec(&json!([
        params.identity().algorithm_id,
        params.identity().version,
        params
    ]))
    .map_err(|error| WorkerError::Json(error.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(value)))
}

pub(super) fn fixed_version(stored: &Value) -> Result<&str, WorkerError> {
    match stored.get("algorithmVersion") {
        None => Ok("1"),
        Some(value) => value
            .as_str()
            .ok_or_else(|| invalid("invalid fixed triangle version")),
    }
}

pub(super) fn decode_params<const B: bool>(
    stored: &Value,
) -> Result<Option<VersionedTrianglesParams<B>>, WorkerError> {
    if stored.get("enabled").and_then(Value::as_bool) != Some(true) {
        return Ok(None);
    }
    let id = setups_domain::triangles::DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
    let version = fixed_version(stored)?;
    let Some(value) = stored.get("params").filter(|value| value.is_object()) else {
        return Err(invalid("invalid fixed triangle settings"));
    };
    VersionedTrianglesParams::decode(id, version, value.clone())
        .map(Some)
        .map_err(|error| WorkerError::Json(error.to_string()))
}

async fn load_triangle_profiles(pool: &PgPool, algorithm_id: &str) -> Result<Vec<(i64, Value)>, WorkerError> {
    // Compare the entire direction, including additions, but not cosmetic label changes.
    Ok(sqlx::query_as("select id,jsonb_build_object('enabled',true,'algorithmVersion',algorithm_version,
            'params',params,'fixedAnalytics',fixed_analytics,'triangleEpoch',triangle_epoch) from fixed_live_profiles
        where owner_id='admin' and algorithm_id=$1 and enabled and not delete_requested
          and exists(select from settings where key='live' and value->'enabled'='true'::jsonb)
        order by id").bind(algorithm_id).fetch_all(pool).await?)
}

async fn lock_settings<const B: bool>(
    tx: &mut Transaction<'_, Postgres>,
    instrument: &CatalogInstrument,
    profile_id: i64,
    expected: &VersionedTrianglesParams<B>,
    expected_stored: Option<&Value>,
) -> Result<Value, WorkerError> {
    if let Some(reason) = super::live_rejection(tx, instrument).await? {
        return Err(invalid(reason));
    }
    let id = expected.identity();
    let current: Option<Value> =
        sqlx::query_scalar("select jsonb_build_object('enabled',true,'algorithmVersion',algorithm_version,
                'params',params,'fixedAnalytics',fixed_analytics,'triangleEpoch',triangle_epoch) from fixed_live_profiles
            where id=$1 and algorithm_id=$2 and owner_id='admin' and enabled and not delete_requested for share")
            .bind(profile_id).bind(id.algorithm_id)
            .fetch_optional(&mut **tx)
            .await?;
    let current = current.ok_or_else(|| invalid("fixed triangle settings disappeared"))?;
    // Analytics is sampled at commit, not part of the detector claim.
    if expected_stored.is_some_and(|stored| *stored != super::super::detector_settings(current.clone()))
        || decode_params::<B>(&current)?.as_ref() != Some(expected)
        || fixed_version(&current)? != id.version
    {
        return Err(invalid("fixed triangle enabled/version/settings changed"));
    }
    Ok(current)
}

fn bootstrap_marker(hash: &str, floor: i64, target: i64) -> Result<Vec<u8>, WorkerError> {
    serde_json::to_vec(&LegacyJsonMarker {
        format: LEGACY_JSON_FORMAT.into(),
        config_hash: hash.into(),
        emit_from_open: floor,
        last_target: target,
        ready: false,
    })
    .map_err(|error| WorkerError::Json(error.to_string()))
}

async fn claim<const B: bool>(
    pool: &PgPool,
    instrument: &CatalogInstrument,
    (profile_id, epoch): (i64, i64),
    params: &VersionedTrianglesParams<B>,
    hash: &str,
    target: i64,
) -> Result<Claim, WorkerError> {
    let id = params.identity();
    let key = format!("{}:{}", instrument.category, instrument.symbol);
    let mut tx = pool.begin().await?;
    let stored = super::super::detector_settings(lock_settings(&mut tx, instrument, profile_id, params, None).await?);
    if stored["triangleEpoch"] != epoch {
        return Err(invalid("triangle profile epoch changed"));
    }
    let row = sqlx::query(
        "select generation,next_open,checkpoint,emit_from_open from triangle_fixed_profile_checkpoints \
        where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4 and profile_id=$5 for update",
    )
    .bind(id.algorithm_id)
    .bind(id.version)
    .bind(&instrument.exchange)
    .bind(&key)
    .bind(profile_id)
    .fetch_optional(&mut *tx)
    .await?;
    let (generation, next_open, bytes, emit_from) = if let Some(row) = row {
        let floor: Option<i64> = row.try_get("emit_from_open")?;
        let floor =
            floor.ok_or_else(|| invalid("legacy triangle checkpoint has no proven emit floor"))?;
        if floor < 0 || floor % 60 != 0 {
            return Err(invalid("invalid fixed triangle emit floor"));
        }
        let generation: i64 = row.try_get("generation")?;
        let next: i64 = row.try_get("next_open")?;
        let bytes: Vec<u8> = row.try_get("checkpoint")?;
        let claimed: i64 = sqlx::query_scalar("update triangle_fixed_profile_checkpoints set generation=generation+1 \
            where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4 \
            and generation=$5 and next_open=$6 and checkpoint=$7 and emit_from_open=$8 and profile_id=$9 returning generation")
            .bind(id.algorithm_id).bind(id.version).bind(&instrument.exchange).bind(&key)
            .bind(generation).bind(next).bind(&bytes).bind(floor).bind(profile_id).fetch_one(&mut *tx).await?;
        (claimed, next, bytes, floor)
    } else {
        let floor = target;
        let bytes = bootstrap_marker(hash, floor, target)?;
        let generation: i64 = sqlx::query_scalar("insert into triangle_fixed_profile_checkpoints \
            (algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open,profile_id) \
            values($1,$2,$3,$4,1,$5,$6,$5,$7) returning generation")
            .bind(id.algorithm_id).bind(id.version).bind(&instrument.exchange).bind(&key)
            .bind(target).bind(&bytes).bind(profile_id).fetch_one(&mut *tx).await?;
        (generation, target, bytes, floor)
    };
    tx.commit().await?;
    Ok(Claim {
        profile_id,
        generation,
        next_open,
        bytes,
        emit_from,
        stored,
    })
}

fn source_identity(
    instrument: &CatalogInstrument,
    snapshot: &TriangleFrameSnapshot,
    floor: i64,
) -> Result<Identity, WorkerError> {
    let mut epochs = snapshot
        .snapshot_tokens
        .iter()
        .map(|token| token.epoch.as_str())
        .collect::<Vec<_>>();
    epochs.sort_unstable();
    epochs.dedup();
    let snapshot_id = format!("{:x}", Sha256::digest(epochs.join("\n")));
    Ok(Identity {
        venue: instrument.exchange.clone(),
        instrument: format!("{}:{}", instrument.category, instrument.symbol),
        source: "saved-triangle-frames".into(),
        snapshot: snapshot_id,
        timeframe: Timeframe::MINUTE,
        canonical_start: floor,
    })
}

fn setup_fingerprint<const B: bool>(
    params: &VersionedTrianglesParams<B>,
    setup: &TriangleSetup,
) -> Result<String, WorkerError> {
    let bytes = serde_json::to_vec(&json!([
        params.identity().algorithm_id,
        params.identity().version,
        setup.open_time_unix,
        setup.figure.id
    ]))
    .map_err(|error| WorkerError::Json(error.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(super) fn notification_ttl(value: Option<&Value>) -> i64 {
    value
        .and_then(|value| value.get("maxAgeSeconds"))
        .and_then(Value::as_i64)
        .filter(|value| (1..=86400).contains(value))
        .unwrap_or(60)
}

fn pending_expiry(close_at: i64, ttl: i64, replay_expiry: Option<i64>) -> i64 {
    replay_expiry.unwrap_or_else(|| close_at.saturating_add(ttl))
}

fn decode_state(bytes: &[u8], floor: i64, hash: &str) -> Result<Option<FrameState>, WorkerError> {
    if let Ok(state) = serde_json::from_slice::<FrameState>(bytes) {
        if state.format != FORMAT || state.emit_from_open != floor || state.next_close % 60 != 0 {
            return Err(invalid("invalid fixed triangle saved-frame checkpoint"));
        }
        return Ok((state.config_hash == hash).then_some(state));
    }
    // Both old JSON markers and opaque FTv1 are incompatible detector states.
    // Their row and original floor survive; bounded state replaces bytes only on
    // the successful atomic publication below, never in a migration DELETE.
    if let Ok(marker) = serde_json::from_slice::<LegacyJsonMarker>(bytes)
        && (marker.format != LEGACY_JSON_FORMAT || marker.emit_from_open != floor)
    {
        return Err(invalid("invalid legacy fixed triangle marker"));
    }
    Ok(None)
}

fn groups(snapshot: &TriangleFrameSnapshot) -> Vec<(i64, Vec<usize>)> {
    let mut grouped = BTreeMap::<i64, Vec<usize>>::new();
    for (index, event) in snapshot.events.iter().enumerate() {
        grouped.entry(event.close_at).or_default().push(index);
    }
    grouped.into_iter().collect()
}

struct Evaluated {
    state: FrameState,
    setups: Vec<TriangleSetup>,
    waiting_frames: Vec<String>,
}

fn evaluate<const B: bool>(
    mut detector: TriangleFrameDetector,
    snapshot: &TriangleFrameSnapshot,
    instrument: &CatalogInstrument,
    params: &VersionedTrianglesParams<B>,
    hash: &str,
    floor: i64,
    target: i64,
    ttl: i64,
    previous: Option<&FrameState>,
    replay: Option<&PendingReplay>,
    suppress_initial_signals: bool,
    full_window: bool,
) -> Result<Evaluated, WorkerError> {
    let current_source = source_identity(instrument, snapshot, floor)?;
    let mut recent = previous
        .map(|state| state.recent.clone())
        .unwrap_or_default();
    recent.retain(|entry| entry.expires_at >= target);
    let mut known: HashSet<String> = recent
        .iter()
        .map(|entry| entry.fingerprint.clone())
        .collect();
    // A replay starts at the saved pre-gap detector. Rebuild the pending anchor
    // from this attempt: a filled late frame clears it, while a still-missing
    // frame retains the same causal boundary without extending its expiry.
    let replay_expiry = replay.map(|pending| pending.expires_at);
    let mut pending = None;
    let mut setups = Vec::new();
    if full_window {
        let available: Vec<u32> = snapshot
            .readiness
            .iter()
            .map(|frame| frame.available_bars)
            .collect();
        detector.set_readiness_override(&available);
    }
    for (close_at, indices) in groups(snapshot) {
        // The extra pre-gap history primes the detector only. It must not
        // move the pending anchor backwards or publish older setups.
        let priming = replay.is_some_and(|p| close_at <= p.from_close);
        let missing = indices
            .iter()
            .any(|index| snapshot.events[*index].bar.is_none());
        if !priming && missing && pending.is_none() && close_at >= floor {
            let bytes = detector
                .encode_checkpoint(&current_source)
                .map_err(detector_error)?;
            pending = Some(PendingReplay {
                from_close: close_at.saturating_sub(60),
                expires_at: pending_expiry(
                    close_at,
                    ttl,
                    replay_expiry.filter(|_| replay.is_some_and(|p| p.from_close == close_at - 60)),
                ),
                source: current_source.clone(),
                detector_hex: hex(&bytes),
            });
        }
        let input = indices
            .iter()
            .map(|index| {
                let event = &snapshot.events[*index];
                (event.timeframe.as_str(), event.bar, event.extrema)
            })
            .collect::<Vec<_>>();
        for setup in detector
            .step_group(close_at, &input)
            .map_err(detector_error)?
        {
            if priming
                || suppress_initial_signals
                || setup.open_time_unix < floor
                || setup.close_time_unix > target
            {
                continue;
            }
            let fingerprint = setup_fingerprint(params, &setup)?;
            if known.insert(fingerprint.clone()) {
                recent.push(RecentSetup {
                    fingerprint,
                    expires_at: setup.close_time_unix.max(target).saturating_add(LATE_DEDUP_SECONDS),
                });
                setups.push(setup);
            }
        }
    }
    if recent.len() > MAX_RECENT {
        recent.drain(..recent.len() - MAX_RECENT);
    }
    let waiting_frames = if full_window {
        snapshot
            .readiness
            .iter()
            .filter(|frame| frame.available_bars < frame.required_bars)
            .map(|frame| frame.timeframe.clone())
            .collect::<Vec<_>>()
    } else {
        detector.waiting_frames()
    };
    let ready = waiting_frames.is_empty();
    let detector_hex = hex(&detector
        .encode_checkpoint(&current_source)
        .map_err(detector_error)?);
    Ok(Evaluated {
        state: FrameState {
            format: FORMAT.into(),
            config_hash: hash.into(),
            source: current_source,
            detector_hex,
            emit_from_open: floor,
            next_close: target,
            ready,
            pending,
            recent,
        },
        setups,
        waiting_frames,
    })
}

async fn publish<const B: bool>(
    pool: &PgPool,
    instrument: &CatalogInstrument,
    params: &VersionedTrianglesParams<B>,
    claim: &Claim,
    evaluated: &Evaluated,
    stopped: &AtomicBool,
) -> Result<bool, WorkerError> {
    if stopped.load(Ordering::SeqCst) {
        return Err(invalid("fixed triangle frame live stopped"));
    }
    let id = params.identity();
    let key = format!("{}:{}", instrument.category, instrument.symbol);
    let bytes = serde_json::to_vec(&evaluated.state)
        .map_err(|error| WorkerError::Json(error.to_string()))?;
    let params_value =
        serde_json::to_value(params).map_err(|error| WorkerError::Json(error.to_string()))?;
    let mut tx = pool.begin().await?;
    let current = lock_settings(&mut tx, instrument, claim.profile_id, params, Some(&claim.stored)).await?;
    let fixed = setups_domain::parameter_metadata::fixed_analytics(id.algorithm_id, current.get("fixedAnalytics").filter(|v| !v.is_null()))
        .map_err(invalid)?;
    let updated = sqlx::query(
        "update triangle_fixed_profile_checkpoints set generation=generation+1,next_open=$7,checkpoint=$8 \
        where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4 \
        and generation=$5 and checkpoint=$6 and emit_from_open=$9 and next_open=$10 and profile_id=$11",
    )
    .bind(id.algorithm_id)
    .bind(id.version)
    .bind(&instrument.exchange)
    .bind(&key)
    .bind(claim.generation)
    .bind(&claim.bytes)
    .bind(evaluated.state.next_close)
    .bind(&bytes)
    .bind(claim.emit_from)
    .bind(claim.next_open)
    .bind(claim.profile_id)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    for setup in &evaluated.setups {
        if stopped.load(Ordering::SeqCst) {
            tx.rollback().await?;
            return Err(invalid("fixed triangle frame live stopped"));
        }
        let setup_id: Option<i32> = sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version, \
            params,open_time,close_time,close_price,details,fixed_recommendation,fixed_profile_id) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) \
            on conflict (exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,fixed_profile_id,coalesce(details#>>'{figure,id}','')) \
            where adaptive_slot_id is null and fixed_profile_id is not null and algorithm_id in ('triangles_bullish','triangles_bearish') do nothing returning id")
            .bind(&instrument.exchange).bind(&instrument.category).bind(&instrument.symbol)
            .bind(id.algorithm_id).bind(id.version).bind(&params_value)
            .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.open_time_unix,0).ok_or_else(|| invalid("invalid triangle open time"))?)
            .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.close_time_unix,0).ok_or_else(|| invalid("invalid triangle close time"))?)
            .bind(setup.close_price.to_string()).bind(sqlx::types::Json(setup)).bind(&fixed).bind(claim.profile_id).fetch_optional(&mut *tx).await?;
        let Some(setup_id) = setup_id else {
            continue;
        };
        setups_db::telegram::fixed_triangle(
            &mut tx,
            setup_id,
            id.algorithm_id,
            id.version,
            &params_value,
            setup.close_time_unix,
            serde_json::json!(setup),
            Some(claim.profile_id),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

fn bootstrap_retry_from(claim: &Claim, hash: &str, target: i64) -> Result<Option<i64>, WorkerError> {
    // Only the unchanged admission marker proves that no setup has committed.
    if claim.next_open != claim.emit_from
        || target <= claim.emit_from
        || claim.bytes != bootstrap_marker(hash, claim.emit_from, claim.emit_from)?
    {
        return Ok(None);
    }
    Ok(Some(claim.emit_from))
}

#[allow(clippy::too_many_arguments)]
async fn process_item<const B: bool>(
    pool: &PgPool,
    market: &MarketDataClient,
    instrument: &CatalogInstrument,
    profile: (i64, i64),
    params: &VersionedTrianglesParams<B>,
    hash: &str,
    target: i64,
    ttl: i64,
    reserve: &Reserve,
    stopped: &AtomicBool,
    force_warmup: bool,
    warmup_jobs: &Arc<Semaphore>,
) -> Result<ProcessOutcome, WorkerError> {
    if stopped.load(Ordering::SeqCst) {
        return Err(invalid("fixed triangle frame live stopped"));
    }
    let claim = claim(pool, instrument, profile, params, hash, target).await?;
    let state = decode_state(&claim.bytes, claim.emit_from, hash)?;
    let replay = state.as_ref().and_then(|state| state.pending.as_ref());
    let retry_bootstrap = if state.is_none() {
        bootstrap_retry_from(&claim, hash, target)?
    } else {
        None
    };
    let rebuild = force_warmup
        && state
            .as_ref()
            .is_some_and(|state| state.pending.is_none() || !state.ready);
    let (from, warmup) = if let Some(pending) = replay {
        (pending.from_close, rebuild)
    } else if rebuild {
        // A bounded rebuild re-reads the whole warmup window from saved
        // aggregates. Late materialisation must not leave the detector stuck
        // with the state captured at activation.
        (target, true)
    } else if let Some(state) = state.as_ref() {
        (state.next_close, false)
    } else if let Some(from) = retry_bootstrap {
        (from, true)
    } else {
        (target, true)
    };
    if from > target || claim.next_open > target {
        return Err(invalid("future triangle checkpoint"));
    }
    if from == target && !warmup && replay.is_none() {
        let state = state
            .as_ref()
            .ok_or_else(|| invalid("missing triangle state"))?;
        let detector = TriangleFrameDetector::from_checkpoint::<B>(
            &unhex(&state.detector_hex)?,
            &state.source,
            params,
        )
        .map_err(detector_error)?;
        let waiting_frames = detector.waiting_frames();
        let ready_frames = ready_frames::<B>(params, &waiting_frames);
        // The stored flag can be stale after a reserve miss or an earlier gap.
        // The detector's current readiness is authoritative on this path.
        let ready = waiting_frames.is_empty();
        return Ok(ProcessOutcome {
            ready,
            waiting_frames,
            ready_frames,
        });
    }
    let snapshot =
        load_versioned_frames(market, instrument.id, params, from, target, warmup).await?;
    validate_versioned_frames(market, instrument.id, params, &snapshot).await?;
    if warmup {
        request_warmup_jobs(market, instrument, params, &snapshot, target, warmup_jobs).await;
    }
    let bytes_source = replay
        .map(|pending| (&pending.detector_hex, &pending.source))
        .or_else(|| {
            state
                .as_ref()
                .map(|state| (&state.detector_hex, &state.source))
        });
    let detector = if rebuild {
        TriangleFrameDetector::new_versioned::<B>(params).map_err(detector_error)?
    } else if let Some((bytes, source)) = bytes_source {
        TriangleFrameDetector::from_checkpoint::<B>(&unhex(bytes)?, source, params)
            .map_err(detector_error)?
    } else {
        TriangleFrameDetector::new_versioned::<B>(params).map_err(detector_error)?
    };
    let retained = snapshot.retained_bytes as u64 + SCRATCH_BYTES;
    let Some(memory): Option<Memory> = reserve(retained) else {
        return Ok(ProcessOutcome {
            ready: false,
            waiting_frames: Vec::new(),
            ready_frames: Vec::new(),
        });
    };
    let Some(_cpu) = memory() else {
        return Ok(ProcessOutcome {
            ready: false,
            waiting_frames: Vec::new(),
            ready_frames: Vec::new(),
        });
    };
    let evaluated = evaluate(
        detector,
        &snapshot,
        instrument,
        params,
        hash,
        claim.emit_from,
        target,
        ttl,
        state.as_ref(),
        replay,
        warmup && !rebuild && retry_bootstrap.is_none(),
        // On replay the window ends before the gap. Advance readiness with
        // each replayed close instead of freezing it at the pre-gap count.
        warmup && replay.is_none(),
    )?;
    drop(_cpu);
    let published = publish(pool, instrument, params, &claim, &evaluated, stopped).await?;
    let ready_frames = ready_frames::<B>(params, &evaluated.waiting_frames);
    Ok(ProcessOutcome {
        ready: evaluated.state.ready && published,
        waiting_frames: evaluated.waiting_frames,
        ready_frames,
    })
}

fn ready_frames<const B: bool>(
    params: &VersionedTrianglesParams<B>,
    waiting: &[String],
) -> Vec<String> {
    params
        .indicator_params()
        .timeframes
        .iter()
        .filter(|timeframe| !waiting.contains(timeframe))
        .cloned()
        .collect()
}

async fn request_warmup_jobs<const B: bool>(
    market: &MarketDataClient,
    instrument: &CatalogInstrument,
    params: &VersionedTrianglesParams<B>,
    snapshot: &TriangleFrameSnapshot,
    target: i64,
    warmup_jobs: &Arc<Semaphore>,
) {
    let id = params.identity();
    for frame in &snapshot.warmup {
        let Some(readiness) = snapshot
            .readiness
            .iter()
            .find(|state| state.timeframe == frame.timeframe)
        else {
            continue;
        };
        if readiness.available_bars >= readiness.required_bars {
            continue;
        }
        let from = frame.start_unix;
        let to = target;
        if to <= from || to - from > 1830 * 86400 {
            continue;
        }
        let key = format!(
            "live-warmup:{}:{}:{}:{}",
            id.algorithm_id, instrument.id, frame.timeframe, from
        );
        let timeframes = vec![frame.timeframe.clone()];
        // Admission is best-effort: a full queue or a transient API error must
        // not fail the live evaluation. The next bounded rebuild retries.
        let Ok(_permit) = warmup_jobs.acquire().await else {
            return;
        };
        let _ = market
            .create_aggregation_job(
                instrument.id,
                &timeframes,
                from,
                to,
                &key,
                Duration::from_secs(5),
            )
            .await;
    }
}

async fn run_side<const B: bool>(
    pool: PgPool,
    market: Arc<MarketDataClient>,
    reserve: Reserve,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    market_data: Option<PgPool>,
) {
    let algorithm_id =
        setups_domain::triangles::DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
    let status_key = format!("live-directional-status:{algorithm_id}");
    while !stopped.load(Ordering::SeqCst) {
        if let Err(error) = setups_db::fixed_profiles::purge_deleted(&pool, "admin").await {
            eprintln!("triangle profile purge failed: {error}");
        }
        let result: Result<(), WorkerError> = async {
            let plan = load_triangle_profiles(&pool, algorithm_id).await?;
            if plan.is_empty() {
                let enabled = settings_get(&pool, "live").await?.is_some_and(|v| v["enabled"] == true);
                settings_set(&pool, &status_key, &json!({"running":false,
                    "state":if enabled {"disabled"} else {"live_disabled"},
                    "lastScanAt":chrono::Utc::now().to_rfc3339()})).await?;
            }
            let mut profiles = Vec::new();
            for (id, stored) in &plan {
                let params = match decode_params::<B>(stored) {
                    Ok(Some(params)) => params,
                    _ => {
                        setups_db::fixed_profiles::set_status(&pool, *id, "error", 0, 0, 0, 1,
                            Some(&json!({"lastError":"invalid_triangle_params"}))).await?;
                        continue;
                    }
                };
                profiles.push(super::triangle_window::ProfileSpec {
                    profile_id: Some(*id), version: params.identity().version.into(),
                    epoch: stored["triangleEpoch"].as_i64().ok_or_else(|| invalid("missing triangle epoch"))?,
                    params, fixed_analytics: stored["fixedAnalytics"].clone(),
                });
            }
            // Let groups finish their current transactions before replacing the plan.
            let plan_stop = Arc::new(AtomicBool::new(false));
            let mut groups = FuturesUnordered::new();
            for group in super::triangle_window::group_by_frame(profiles) {
                let params = &group[0].params;
                let batch = super::triangle_window::batch_supported(params);
                let waiting = if batch && market_data.is_none() {
                    Some("market_data_sql_unavailable")
                } else if !batch && group.len() > 1 {
                    Some("shared_http_window_unavailable")
                } else { None };
                if let Some(reason) = waiting {
                    let status = json!({"state":"waiting","running":false,"waitingReason":reason,
                        "algorithmVersion":params.identity().version});
                    for profile in group {
                        setups_db::fixed_profiles::set_status(&pool, profile.profile_id.unwrap(),
                            "waiting", 0, 0, 0, 0, Some(&status)).await?;
                    }
                    settings_set(&pool, &status_key, &status).await?;
                    continue;
                }
                let pool = pool.clone();
                let market = market.clone();
                let stopped = plan_stop.clone();
                let notify = notify.clone();
                let reserve = reserve.clone();
                let md = market_data.clone();
                groups.push(async move {
                    if batch {
                        super::triangle_window::run_side_batched(pool, md.unwrap(), market,
                            stopped, notify, group, &reserve).await?;
                    } else {
                        let profile = group.into_iter().next().unwrap();
                        run_http(pool, market, reserve, stopped, notify, (profile.profile_id.unwrap(), profile.epoch), profile.params).await?;
                    }
                    Ok::<_, WorkerError>(())
                });
            }
            let idle = groups.is_empty();
            // A plan read can wait for a connection held by a group. Keep polling
            // the groups while waiting, including when the pool has a single slot.
            let watch = async {
                while !stopped.load(Ordering::SeqCst) {
                    tokio::select! {
                        _ = tokio::time::sleep(STATUS_POLL) => {},
                        _ = notify.notified() => {},
                    }
                    if idle || stopped.load(Ordering::SeqCst)
                        || load_triangle_profiles(&pool, algorithm_id).await? != plan {
                        break;
                    }
                }
                Ok(())
            };
            let mut result = tokio::select! {
                Some(result) = groups.next(), if !idle => result,
                result = watch => result,
            };
            plan_stop.store(true, Ordering::SeqCst);
            if !groups.is_empty() {
                notify.notify_waiters();
            }
            while let Some(done) = groups.next().await {
                result = result.and(done);
            }
            result
        }.await;
        if let Err(error) = result {
            eprintln!("triangle live {algorithm_id} failed: {error}");
            if let Err(error) = settings_set(&pool, &status_key, &json!({"state":"error",
                "running":false,"lastError":"triangle_profile_plan"})).await {
                eprintln!("triangle status {algorithm_id} failed: {error}");
            }
            tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
        }
    }
}

async fn run_http<const B: bool>(
    pool: PgPool,
    market: Arc<MarketDataClient>,
    reserve: Reserve,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    (profile_id, epoch): (i64, i64),
    params: VersionedTrianglesParams<B>,
) -> Result<(), WorkerError> {
    let status_key = format!("live-directional-status:{}", params.identity().algorithm_id);
    let hash = config_hash(&params)?;
    let mut catalog: Option<(Instant, Vec<CatalogInstrument>)> = None;
    let mut retry = HashSet::<i64>::new();
    let mut last_rebuild = HashMap::<i64, (Instant, u32)>::new();
    let mut outcomes = HashMap::<i64, ProcessOutcome>::new();
    let mut last_errors = 0usize;
    let warmup_jobs = Arc::new(Semaphore::new(8));
    loop {
        if stopped.load(Ordering::SeqCst) {
            break;
        }
        let now = chrono::Utc::now().timestamp();
        #[cfg(test)]
        let now = ROUTE_TIME.try_with(|t| t.load(Ordering::SeqCst)).unwrap_or(now);
        let target = now.div_euclid(60) * 60;
        let changed = catalog.is_none();
        {
            let identity = params.identity();
            let boundary = params
                .indicator_params()
                .warmup_frames(target)
                .ok()
                .is_some_and(|frames| {
                    frames.iter().any(|frame| {
                        frame
                            .boundaries_until(target)
                            .is_ok_and(|values| values.last() == Some(&target))
                    })
                });
            if changed || boundary || !retry.is_empty() {
                if catalog
                    .as_ref()
                    .is_none_or(|(at, _)| at.elapsed() >= CATALOG_TTL)
                {
                    catalog = Some((Instant::now(), market.chart_instruments().await.map_err(detector_error)?));
                }
                let items = catalog
                    .as_ref()
                    .map(|(_, items)| items.as_slice())
                    .unwrap_or_default();
                let configured = settings_get(&pool, "instrument-list:live")
                    .await?
                    .is_some_and(|value| value["configured"] == json!(true));
                let names: HashSet<_> = if configured {
                    setups_db::controls::instrument_list_by_kind(&pool, "live")
                        .await?
                        .into_iter()
                        .map(|row| (row.exchange_code, row.category, row.symbol))
                        .collect()
                } else {
                    HashSet::new()
                };
                let selected = items
                    .iter()
                    .filter(|item| {
                        item.status == "active"
                            && (!configured
                                || names.contains(&(
                                    item.exchange.clone(),
                                    item.category.clone(),
                                    item.symbol.clone(),
                                )))
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let ids: HashSet<_> = selected.iter().map(|item| item.id).collect();
                retry.retain(|id| ids.contains(id));
                last_rebuild.retain(|id, _| ids.contains(id));
                outcomes.retain(|id, _| ids.contains(id));
                let now_instant = Instant::now();
                let work: Vec<CatalogInstrument> = if changed || boundary {
                    selected.clone()
                } else {
                    selected
                        .iter()
                        .filter(|item| {
                            retry.contains(&item.id)
                                && rebuild_due(&last_rebuild, item.id, now_instant)
                        })
                        .cloned()
                        .collect()
                };
                if !work.is_empty() {
                    let ttl = notification_ttl(settings_get(&pool, "notifications").await?.as_ref());
                    let mut errors = 0usize;
                    for batch in work.chunks(WINDOW) {
                        if stopped.load(Ordering::SeqCst) { return Ok(()); }
                        let forced: Vec<bool> = batch
                            .iter()
                            .map(|item| {
                                changed
                                    || (retry.contains(&item.id)
                                        && rebuild_due(&last_rebuild, item.id, now_instant))
                            })
                            .collect();
                        let futures = batch.iter().zip(&forced).map(|(instrument, force)| {
                            process_item(
                                &pool,
                                &market,
                                instrument,
                                (profile_id, epoch),
                                &params,
                                &hash,
                                target,
                                ttl,
                                &reserve,
                                &stopped,
                                *force,
                                &warmup_jobs,
                            )
                        });
                        for ((id, force), result) in batch
                            .iter()
                            .map(|item| item.id)
                            .zip(forced.iter())
                            .zip(join_all(futures).await)
                        {
                            match result {
                                Ok(outcome) => {
                                    if outcome.ready {
                                        retry.remove(&id);
                                        if *force {
                                            last_rebuild.insert(id, (now_instant, 0));
                                        }
                                    } else {
                                        retry.insert(id);
                                        if *force {
                                            let failures = last_rebuild
                                                .get(&id)
                                                .map(|(_, count)| (*count + 1).min(3))
                                                .unwrap_or(0);
                                            last_rebuild.insert(id, (now_instant, failures));
                                        }
                                    }
                                    outcomes.insert(id, outcome);
                                }
                                Err(error) => {
                                    retry.insert(id);
                                    errors += 1;
                                    eprintln!("triangle live instrument {id} failed: {error}");
                                    if *force {
                                        let failures = last_rebuild
                                            .get(&id)
                                            .map(|(_, count)| (*count + 1).min(3))
                                            .unwrap_or(0);
                                        last_rebuild.insert(id, (now_instant, failures));
                                    }
                                }
                            }
                        }
                    }
                    last_errors = errors;
                }
                let status = scan_status(
                    identity.version,
                    target,
                    selected.len(),
                    &selected,
                    &outcomes,
                    last_errors,
                );
                if let Err(error) = setups_db::fixed_profiles::set_status(&pool, profile_id,
                    status["state"].as_str().unwrap(), status["ready"].as_i64().unwrap() as i32,
                    selected.len() as i32, status["waiting"].as_i64().unwrap() as i32,
                    last_errors as i32, Some(&status)).await {
                    eprintln!("triangle profile status {profile_id} failed: {error}");
                }
                if let Err(error) = settings_set(&pool, &status_key, &status).await {
                    eprintln!("triangle directional status failed: {error}");
                }
            }
        }
        tokio::select! { _=notify.notified()=>{}, _=tokio::time::sleep(STATUS_POLL)=>{} }
    }
    Ok(())
}

fn rebuild_interval(failures: u32) -> Duration {
    (REBUILD_INTERVAL * (1u32 << failures.min(3))).min(REBUILD_MAX_INTERVAL)
}

fn rebuild_due(last: &HashMap<i64, (Instant, u32)>, id: i64, now: Instant) -> bool {
    match last.get(&id) {
        None => true,
        Some((at, failures)) => now.duration_since(*at) >= rebuild_interval(*failures),
    }
}

fn scan_status(
    version: &str,
    target: i64,
    total: usize,
    selected: &[CatalogInstrument],
    outcomes: &HashMap<i64, ProcessOutcome>,
    errors: usize,
) -> Value {
    let mut ready = 0usize;
    let mut waiting = 0usize;
    let mut waiting_frames = BTreeMap::<String, usize>::new();
    let mut ready_frames = BTreeMap::<String, usize>::new();
    for item in selected {
        match outcomes.get(&item.id) {
            Some(outcome) if outcome.ready => {
                ready += 1;
                for frame in &outcome.ready_frames {
                    *ready_frames.entry(frame.clone()).or_default() += 1;
                }
            }
            Some(outcome) => {
                waiting += 1;
                for frame in &outcome.waiting_frames {
                    *waiting_frames.entry(frame.clone()).or_default() += 1;
                }
                for frame in &outcome.ready_frames {
                    *ready_frames.entry(frame.clone()).or_default() += 1;
                }
            }
            None => waiting += 1,
        }
    }
    let state = if errors > 0 {
        if ready == 0 && waiting == 0 {
            "error"
        } else {
            "warming"
        }
    } else if waiting > 0 {
        "warming"
    } else {
        "ready"
    };
    json!({"state":state,"running":true,"algorithmVersion":version,"total":total,
        "ready":ready,"waiting":waiting,"waitingFrames":waiting_frames,"readyFrames":ready_frames,
        "deferred":waiting,"errors":errors,"targetUnix":target,
        "lastScanAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)})
}

pub(crate) async fn run(
    pool: PgPool,
    market: MarketDataClient,
    reserve: Reserve,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    market_data: Option<PgPool>,
) {
    let market = Arc::new(market);
    tokio::join!(
        run_side::<true>(
            pool.clone(),
            market.clone(),
            reserve.clone(),
            stopped.clone(),
            notify.clone(),
            market_data.clone()
        ),
        run_side::<false>(pool, market, reserve, stopped, notify,market_data)
    );
}

#[cfg(test)]
tokio::task_local! { pub(super) static ROUTE_TIME: Arc<std::sync::atomic::AtomicI64>; }

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::triangle_window::publication_tests::Market848;

    async fn start_profile(pool: &PgPool, algorithm: &str, stored: &Value) -> i64 {
        sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,fixed_analytics,enabled)
            values('admin',$1,$2,$3,$4,true) returning id")
            .bind(algorithm).bind(fixed_version(stored).unwrap()).bind(&stored["params"])
            .bind(stored.get("fixedAnalytics")).fetch_one(pool).await.unwrap()
    }

    #[tokio::test]
    #[ignore = "isolated PostgreSQL 16 and loopback catalog"]
    async fn profile_membership_controls_both_directions_without_legacy_fallback() {
        use axum::{Json, Router, routing::get};
        let url = std::env::var("TEST_DATABASE_URL").unwrap();
        let db = super::super::tests::Database::create(url.parse().unwrap()).await;
        let pool = &db.pool;
        settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
        sqlx::raw_sql("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1;
            update telegram_registry set channels='[{\"id\":\"fixture\",\"name\":\"Fixture\"}]' where owner_id='admin';
            insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode)
            select 'admin',id,array['fixture'],'immediate' from unnest(array['triangles_bullish','triangles_bearish']) id")
            .execute(pool).await.unwrap();
        let app = Router::new().route("/v1/instruments", get(|| async {
            let mut item = late_fixture().1;
            item.id = 201;
            Json(json!({"instruments":[item]}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
        let verify = async {
            membership::<true>(pool, market.clone()).await;
            membership::<false>(pool, market).await;
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(50), verify) => result.unwrap(),
            result = axum::serve(listener, app) => panic!("fixture stopped: {result:?}"),
        }
        db.close().await;
    }

    async fn membership<const B: bool>(pool: &PgPool, market: Arc<MarketDataClient>) {
        let end = chrono::Utc::now().timestamp().div_euclid(300) * 300 + 600;
        let (mut batch, _) = super::super::triangle_window::publication_tests::route_figure::<B>(pool, end).await;
        let id = setups_domain::triangles::DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
        let status = format!("live-directional-status:{id}");
        let key = format!("algorithm:{id}");
        assert!(settings_get(pool, &key).await.unwrap().is_none());
        let a = start_profile(pool, id, &batch).await;
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(end-180));
        let stop = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(Notify::new());
        let reserve: Reserve = Arc::new(|_| Some(Box::new(|| Some(Box::new(())))));
        let wait_status = async |field: &str, value: Value| {
            let started = Instant::now();
            loop {
                let current = settings_get(pool, &status).await.unwrap().unwrap_or_default();
                if current[field] == value { break; }
                assert!(started.elapsed() < Duration::from_secs(7), "{id} {field}={value}: {current}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let heads = async || sqlx::query_as::<_, (i64,i64,i64)>("select profile_id,generation,next_open
            from triangle_fixed_profile_checkpoints where algorithm_id=$1 order by profile_id")
            .bind(id).fetch_all(pool).await.unwrap();
        let output = async || sqlx::query_as::<_, (i64,i64)>("select s.fixed_profile_id,o.fixed_profile_id
            from live_setups s full join telegram_delivery_outbox o on o.setup_id=s.id
            where coalesce(s.algorithm_id,o.algorithm_id)=$1").bind(id).fetch_all(pool).await.unwrap();
        let drive = async {
            wait_status("targetUnix", json!(end-180)).await;
            assert_eq!(heads().await, [(a,1,end-180)]);
            // No wake or edit to A: the periodic full-direction read must discover B.
            batch["fixedAnalytics"] = json!({"direction":if B {"long"} else {"short"},"tpPct":4.0,"slPct":2.0});
            let b = start_profile(pool, id, &batch).await;
            tokio::time::timeout(Duration::from_secs(7), async {
                while heads().await.len() != 2 { tokio::time::sleep(Duration::from_millis(20)).await; }
            }).await.unwrap();
            settings_set(pool, &key, &batch).await.unwrap();
            setups_db::fixed_profiles::set_enabled(pool, "admin", a, false).await.unwrap();
            let frozen = heads().await[0];
            clock.store(end, Ordering::SeqCst);
            wake.notify_waiters();
            wait_status("targetUnix", json!(end)).await;
            assert_eq!(heads().await[0], frozen);
            assert_eq!(output().await, [(b,b)]);
            setups_db::fixed_profiles::set_enabled(pool, "admin", b, false).await.unwrap();
            let frozen = heads().await;
            clock.store(end+300, Ordering::SeqCst);
            wake.notify_waiters();
            wait_status("state", json!("disabled")).await;
            sqlx::query("alter table fixed_live_profiles rename to unavailable_profiles").execute(pool).await.unwrap();
            wake.notify_waiters();
            wait_status("lastError", json!("triangle_profile_plan")).await;
            sqlx::query("alter table unavailable_profiles rename to fixed_live_profiles").execute(pool).await.unwrap();
            wake.notify_waiters();
            wait_status("state", json!("disabled")).await;
            assert_eq!(heads().await, frozen);
            assert_eq!(output().await, [(b,b)]);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_fixed_checkpoints").fetch_one(pool).await.unwrap(), 0);
            stop.store(true, Ordering::SeqCst);
            wake.notify_waiters();
        };
        tokio::join!(ROUTE_TIME.scope(clock.clone(), run_side::<B>(pool.clone(), market.clone(), reserve.clone(),
            stop.clone(), wake.clone(), Some(pool.clone()))), drive);
        setups_db::fixed_profiles::set_enabled(pool, "admin", a, true).await.unwrap();
        stop.store(false, Ordering::SeqCst);
        let waiting = async {
            wait_status("waitingReason", json!("market_data_sql_unavailable")).await;
            assert_eq!(sqlx::query_scalar::<_,String>("select state from fixed_live_profile_status where profile_id=$1")
                .bind(a).fetch_one(pool).await.unwrap(), "waiting");
            let frozen = heads().await;
            sqlx::query("update fixed_live_profiles set enabled=true,params=jsonb_set(params,'{timeframes}','[\"1m\"]') where algorithm_id=$1")
                .bind(id).execute(pool).await.unwrap();
            wake.notify_waiters();
            wait_status("waitingReason", json!("shared_http_window_unavailable")).await;
            assert_eq!(heads().await, frozen);
            assert_eq!(output().await.len(), 1);
            stop.store(true, Ordering::SeqCst);
            wake.notify_waiters();
        };
        tokio::join!(run_side::<B>(pool.clone(), market, reserve, stop.clone(), wake.clone(), None), waiting);
    }

    #[tokio::test]
    #[ignore = "isolated PostgreSQL 16 and loopback HTTP, 848 instruments"]
    async fn shared_market_848_http_live() {
        use axum::{Json, Router, extract::Query, routing::get};
        use std::sync::atomic::AtomicUsize;
        let url = std::env::var("TEST_DATABASE_URL").unwrap();
        let db = super::super::tests::Database::create(url.parse().unwrap()).await;
        settings_set(&db.pool, "live", &json!({"enabled":true})).await.unwrap();
        let input = Arc::new(Market848::new());
        let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let data = input.clone();
        let requests = counts.clone();
        let app = Router::new().route("/v1/aggregates/candles", get(move |Query(q): Query<HashMap<String,String>>| {
            let id = q["instrumentId"].parse::<usize>().unwrap();
            let from = q["fromUnix"].parse::<i64>().unwrap();
            let to = q["toUnix"].parse::<i64>().unwrap();
            let limit = q["limit"].parse::<usize>().unwrap();
            let proof = q.contains_key("snapshotRevision");
            requests[usize::from(proof)].fetch_add(1, Ordering::Relaxed);
            assert_eq!(q["timeframe"], "5m");
            if proof { assert_eq!(q["snapshotRevision"], "1"); }
            let rows = data.groups[(id-1)%4].iter().filter(|e| e.open_at >= from && e.close_at <= to)
                .take(limit).map(|e| {
                    let b = e.bar.unwrap();
                    json!({"instrumentId":id,"timeframe":"5m","openTimeUnix":e.open_at,"endTimeUnix":e.close_at,
                        "highTimeUnix":e.open_at,"lowTimeUnix":e.open_at,"timeClosed":true,"realComplete":true,
                        "current":false,"quality":{},"candle":{"open":b.open.to_string(),"high":b.high.to_string(),
                        "low":b.low.to_string(),"close":b.close.to_string(),"volume":b.volume.to_string(),"quoteTurnover":"100"}})
                }).collect::<Vec<_>>();
            if !proof { assert_eq!(rows.len(), if to == data.end { 1 } else { data.groups[0].len()-1 }); }
            async move { Json(json!({"candles":rows,"heads":[],"snapshot":{"epoch":"fixture","revision":"1"},"checkedAt":"fixture"})) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for bullish in [true, false] {
            if bullish { http_side::<true>(&db.pool, &market, &input, &counts).await; }
            else { http_side::<false>(&db.pool, &market, &input, &counts).await; }
            let [reads, proofs] = counts.each_ref().map(|n| n.swap(0, Ordering::Relaxed));
            eprintln!("bullish={bullish} reads={reads} proofs={proofs} total={}", reads + proofs);
            assert_eq!([reads, proofs], [2 * input.items.len(); 2]);
        }
        server.abort();
        db.close().await;
    }

    async fn http_side<const B: bool>(pool: &PgPool, market: &MarketDataClient, input: &Market848,
                                      counts: &[std::sync::atomic::AtomicUsize; 2]) {
        let params = decode_params::<B>(&input.stored).unwrap().unwrap();
        let id = params.identity().algorithm_id;
        let profile_id = start_profile(pool, id, &input.stored).await;
        let end = input.end;
        let floor = end - 60;
        let hash = config_hash(&params).unwrap();
        let reserve = setups_api::resources::ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
        let stop = AtomicBool::new(false);
        let jobs = Arc::new(Semaphore::new(1));
        let warmup = params.indicator_params().warmup_frames(end).unwrap();
        for at in [floor, end] {
            let mut outcomes = Vec::with_capacity(input.items.len());
            let before = counts.each_ref().map(|n| n.load(Ordering::Relaxed));
            let started = Instant::now();
            for item in &input.items {
                outcomes.push(process_item(pool, market, item, (profile_id, 0), &params, &hash, at, 120, &reserve, &stop, false, &jobs).await.unwrap());
            }
            let elapsed = started.elapsed();
            let [reads, proofs] = std::array::from_fn(|i| counts[i].load(Ordering::Relaxed) - before[i]);
            eprintln!("{id} at={at} elapsed={elapsed:?} reads={reads} proofs={proofs}");
            assert_eq!([reads, proofs], [input.items.len(); 2]);
            for (item, result) in input.items.iter().zip(outcomes) {
                assert!(result.ready && result.waiting_frames.is_empty(), "{id} {} at {at}", item.symbol);
                assert_eq!(result.ready_frames, ["5m"]);
            }
            if at == floor {
                assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups where algorithm_id=$1")
                    .bind(id).fetch_one(pool).await.unwrap(), 0);
                assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from triangle_fixed_profile_checkpoints where algorithm_id=$1
                    and algorithm_version='2' and emit_from_open=$2 and next_open=$2")
                    .bind(id).bind(floor).fetch_one(pool).await.unwrap(), 848);
            }
        }
        let mut expected = Vec::new();
        for (index, item) in input.items.iter().enumerate() {
            let snapshot = TriangleFrameSnapshot {
                instrument_id: item.id, target_unix: end, warmup_target_unix: end, warmup: warmup.clone(),
                readiness: vec![], events: input.groups[index % 4].iter().cloned().collect(),
                snapshot_tokens: vec![], ranges: vec![], retained_bytes: 0,
            };
            let replay = crate::triangle_frames::replay_versioned_frames(&snapshot, &params, floor, end, 100, || false).unwrap();
            assert_eq!(replay.len(), usize::from(index % 4 == usize::from(!B)));
            for setup in replay { expected.push((item.symbol.clone(), end, json!(setup))); }
        }
        let committed: i64 = sqlx::query_scalar("select count(*) from triangle_fixed_profile_checkpoints where algorithm_id=$1
            and algorithm_version='2' and emit_from_open=$2 and next_open=$3")
            .bind(id).bind(floor).bind(end).fetch_one(pool).await.unwrap();
        assert_eq!(committed, 848);
        let mut rows = sqlx::query_as::<_, (String,i64,Value)>("select symbol,extract(epoch from close_time)::bigint,details
            from live_setups where algorithm_id=$1").bind(id).fetch_all(pool).await.unwrap();
        assert_eq!(rows.len(), 212);
        rows.sort_by(|a,b| a.0.cmp(&b.0));
        expected.sort_by(|a,b| a.0.cmp(&b.0));
        for (row, reference) in rows.iter().zip(&expected) { assert_eq!(row, reference); }
        eprintln!("{id} committed={committed} signals={}", rows.len());
    }

    #[tokio::test]
    #[ignore = "isolated PostgreSQL 16 and loopback catalog"]
    async fn route_switches_without_restart() {
        use axum::{Json, Router, routing::get};
        let url = std::env::var("TEST_DATABASE_URL").unwrap();
        let db = super::super::tests::Database::create(url.parse().unwrap()).await;
        settings_set(&db.pool, "live", &json!({"enabled":true})).await.unwrap();
        let app = Router::new().route("/v1/instruments", get(|| async {
            let mut item = late_fixture().1;
            item.id = 201;
            Json(json!({"instruments":[item]}))
        })).route("/v1/candles", get(|axum::extract::Query(q): axum::extract::Query<HashMap<String,i64>>| async move {
            let rows = (q["fromUnix"]..q["toUnix"]).step_by(60).map(|t| json!({
                "openTimeUnix":t,"open":"100","high":"101","low":"99","close":"100","volume":"1","quoteTurnover":"100"
            })).collect::<Vec<_>>();
            Json(json!({"candles":rows}))
        })).route("/v1/candles/tail-batch", axum::routing::post(|Json(body):Json<Value>| async move {
            Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":201,"status":"known","candles":[],
                "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        tokio::join!(switch::<true>(&db.pool, market.clone()), switch::<false>(&db.pool, market.clone()));
        tokio::time::timeout(Duration::from_secs(30), async {
            signal_after_return::<true>(&db.pool, market.clone()).await;
            signal_after_return::<false>(&db.pool, market).await;
        }).await.unwrap();
        server.abort();
        db.close().await;
    }

    async fn signal_after_return<const B: bool>(pool: &PgPool, market: Arc<MarketDataClient>) {
        let end = chrono::Utc::now().timestamp().div_euclid(300) * 300 + 600;
        let (batch, expected) = super::super::triangle_window::publication_tests::route_figure::<B>(pool, end).await;
        let id = setups_domain::triangles::DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
        let status = format!("live-directional-status:{id}");
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(end-180));
        let stop = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(Notify::new());
        let reserve: Reserve = Arc::new(|_| Some(Box::new(|| Some(Box::new(())))));
        let profile = start_profile(pool, id, &batch).await;
        let worker_pool = sqlx::postgres::PgPoolOptions::new().max_connections(1)
            .connect_with((*pool.connect_options()).clone()).await.unwrap();
        let task = tokio::spawn(ROUTE_TIME.scope(clock.clone(), run_side::<B>(
            worker_pool.clone(), market, reserve, stop.clone(), wake.clone(), Some(worker_pool.clone()),
        )));
        for (offset, http) in [(180,false), (120,true), (60,false), (0,false), (-60,false)] {
            let mut config = batch.clone();
            if http { config["params"]["timeframes"] = json!(["1m"]); }
            if offset == 120 || offset == 60 {
                sqlx::query("update fixed_live_profiles set params=$2 where id=$1")
                    .bind(profile).bind(&config["params"]).execute(pool).await.unwrap();
            }
            clock.store(end-offset, Ordering::SeqCst);
            wake.notify_waiters();
            let started = Instant::now();
            loop {
                let current = settings_get(pool, &status).await.unwrap();
                assert!(started.elapsed() < Duration::from_secs(8), "{id} offset={offset} end={end}: {current:?}");
                if let Some(s) = current
                    && s["targetUnix"] == end-offset && s["algorithmVersion"] == "2"
                    && s.get("sqlRequests").is_none() == http {
                    assert_eq!(s["errors"], 0, "{id} {offset}: {s}");
                    assert_eq!(s["total"], 1);
                    break;
                }
                if offset < 0 { tokio::time::sleep(STATUS_POLL + Duration::from_millis(100)).await; break; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let rows = sqlx::query_as::<_, (i64, Value, i64)>("select extract(epoch from close_time)::bigint,details,fixed_profile_id from live_setups where algorithm_id=$1")
                .bind(id).fetch_all(pool).await.unwrap();
            if offset > 0 { assert!(rows.is_empty()); }
            else { assert_eq!(rows, vec![(end, expected.clone(), profile)]); }
        }
        stop.store(true, Ordering::SeqCst);
        wake.notify_waiters();
        task.await.unwrap();
        worker_pool.close().await;
    }

    async fn switch<const B: bool>(pool: &PgPool, market: Arc<MarketDataClient>) {
        use tokio::sync::mpsc;
        struct Lease(mpsc::UnboundedSender<&'static str>, &'static str);
        impl Drop for Lease {
            fn drop(&mut self) { let _ = self.0.send(self.1); }
        }
        let (tx, mut rx) = mpsc::unbounded_channel();
        let reserve: Reserve = Arc::new(move |_| {
            tx.send("acquired").unwrap();
            let memory = Lease(tx.clone(), "memory released");
            Some(Box::new(move || {
                let _ = &memory;
                Some(Box::new(()))
            }))
        });
        let id = setups_domain::triangles::DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
        let stopped = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let task = tokio::spawn(run_side::<B>(pool.clone(), market, reserve, stopped.clone(), notify.clone(), Some(pool.clone())));
        let mut active = false;
        let mut previous = None;
        for (version, tf, enabled, batch) in [
            ("1", "5m", true, true), ("2", "5m", true, true),
            ("2", if B { "1m" } else { "1M" }, true, false),
            ("1", "5m", true, true), ("1", if B { "1M" } else { "1m" }, true, false),
            ("2", "5m", true, true), ("2", "5m", false, false), ("1", "5m", true, true),
        ] {
            let mut params=json!({"timeframes":[tf]});
            if version=="2" {
                params=json!({"timeframes":[tf],"signalMode":"recognition","multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0});
            }
            if let Some(profile) = previous.take() {
                sqlx::query("delete from fixed_live_profiles where id=$1").bind(profile).execute(pool).await.unwrap();
            }
            if enabled {
                previous = Some(start_profile(pool, id, &json!({"algorithmVersion":version,"params":params})).await);
            }
            notify.notify_waiters();
            if active {
                assert_eq!(tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap(), Some("memory released"));
            }
            if batch {
                assert_eq!(tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap(), Some("acquired"));
            }
            active = batch;
        }
        stopped.store(true, Ordering::SeqCst);
        notify.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap();
        assert_eq!(rx.recv().await, Some("memory released"));
        assert_eq!(rx.recv().await, None);
        sqlx::query("delete from fixed_live_profiles where id=$1").bind(previous.unwrap()).execute(pool).await.unwrap();
    }

    fn late_fixture() -> (
        VersionedTrianglesParams<true>,
        CatalogInstrument,
        TriangleFrameSnapshot,
    ) {
        use crate::triangle_frames::TriangleFrameEvent;
        use setups_indicators::{Fixed, TriangleBar};
        let params = VersionedTrianglesParams::<true>::V2(
            serde_json::from_value(json!({
                "signalMode":"recognition","timeframes":["2m","1m"],"atrPeriod":2,
                "leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                "breakoutAtr":0.0,"minCompressionPct":20.0,"multiScale":true,"useWicks":true,
                "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0
            }))
            .unwrap(),
        );
        let instrument = CatalogInstrument {
            id: 1,
            exchange: "test".into(),
            category: "linear".into(),
            symbol: "ABC".into(),
            status: "active".into(),
        };
        let warm = i64::from(params.indicator_params().warmup_frames(0).unwrap()[0].bars) * 2;
        let target = (warm + 12) * 60;
        let floor = target - 60;
        let mut snapshot = TriangleFrameSnapshot {
            instrument_id: 1,
            target_unix: target,
            warmup_target_unix: floor,
            warmup: vec![],
            readiness: vec![],
            events: vec![],
            snapshot_tokens: vec![],
            ranges: vec![],
            retained_bytes: 0,
        };
        let f = |n: i128| Fixed::from_units(n * Fixed::SCALE).unwrap();
        for i in 0..warm + 12 {
            let (h, l, c) = match i - warm {
                ..=0 => (72, 68, 70),
                2 | 6 | 10 => (120, 98, 100),
                4 => (102, 80, 100),
                8 => (102, 88, 100),
                _ => (102, 98, 100),
            };
            let at = i * 60;
            let bar = TriangleBar {
                open_at: at,
                open: f(c),
                high: f(h),
                low: f(l),
                close: f(c),
                volume: f(1),
            };
            if i % 2 == 1 {
                let prev = snapshot.events.last().unwrap().bar.unwrap();
                let pair = TriangleBar {
                    open_at: at - 60,
                    open: prev.open,
                    high: prev.high.max(bar.high),
                    low: prev.low.min(bar.low),
                    close: bar.close,
                    volume: f(2),
                };
                snapshot.events.push(TriangleFrameEvent {
                    frame_index: 0,
                    timeframe: "2m".into(),
                    open_at: at - 60,
                    close_at: at + 60,
                    bar: Some(pair),
                    extrema: Some((
                        if prev.high >= bar.high { at - 60 } else { at },
                        if prev.low <= bar.low { at - 60 } else { at },
                    )),
                });
            }
            snapshot.events.push(TriangleFrameEvent {
                frame_index: 1,
                timeframe: "1m".into(),
                open_at: at,
                close_at: at + 60,
                bar: Some(bar),
                extrema: Some((at, at)),
            });
        }
        (params, instrument, snapshot)
    }

    fn pair_fixture() -> (
        VersionedTrianglesParams<true>,
        CatalogInstrument,
        TriangleFrameSnapshot,
    ) {
        let (mut params, instrument, mut snapshot) = late_fixture();
        let mut config = serde_json::to_value(&params).unwrap();
        config["timeframes"] = json!(["2m"]);
        params = VersionedTrianglesParams::V2(serde_json::from_value(config).unwrap());
        // Stretch the minute recognition pattern to one pair per source bar.
        snapshot.events.retain(|e| e.timeframe == "1m");
        for event in &mut snapshot.events {
            event.timeframe = "2m".into();
            event.frame_index = 0;
            event.open_at *= 2;
            event.close_at *= 2;
            event.bar.as_mut().unwrap().open_at = event.open_at;
            event.extrema = Some((event.open_at, event.open_at));
        }
        let close = snapshot.target_unix * 2;
        let floor = close - 60;
        snapshot.target_unix = close;
        snapshot.warmup_target_unix = floor;
        (params, instrument, snapshot)
    }

    #[tokio::test]
    async fn saved_pair_pages_preserve_boundaries_and_account_for_storage() {
        use axum::{Json, Router, extract::Query, routing::get};
        use std::{collections::HashMap, mem::size_of};
        let (params, _, _) = pair_fixture();
        let start = 1_800_000_000;
        let end = start + 2001 * 120;
        let app = Router::new().route("/v1/aggregates/candles", get(move |Query(q): Query<HashMap<String,String>>| async move {
            let id = q["instrumentId"].parse::<i64>().unwrap();
            let after = q.get("afterUnix").map(|v| v.parse::<i64>().unwrap());
            if after.is_some() {
                assert_eq!(q["snapshotEpoch"], "fixture");
                assert_eq!(q["snapshotRevision"], "42");
            }
            let first = after.map_or(start, |at| if id == 2 {at} else {at+120});
            let stop = (first + 120 * q["limit"].parse::<i64>().unwrap()).min(end);
            let candles = (first..stop).step_by(120).map(|at| json!({
                "instrumentId":id,"timeframe":"2m","openTimeUnix":at,"endTimeUnix":at+120,
                "highTimeUnix":at,"lowTimeUnix":(id != 3 || at != start).then_some(at+60),"timeClosed":true,"realComplete":true,
                "current":false,"quality":{},"candle":{"open":"2","high":"3","low":"1",
                "close":"2","volume":"2","quoteTurnover":"4"}
            })).collect::<Vec<_>>();
            let changed = (id == 4 && after.is_some()) || (id == 5 && q["limit"] == "1");
            Json(json!({"candles":candles,"heads":[],"snapshot":{"epoch":"fixture","revision":if changed {"43"} else {"42"}},
                "nextCursorUnix":(stop<end).then_some(stop-120),"checkedAt":"fixture"}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "fixture",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let snapshot = load_versioned_frames(&market, 1, &params, start, end, false)
            .await
            .unwrap();
        assert_eq!(snapshot.events.len(), 2001);
        let digest = snapshot.study_digest(&[0; 32]).unwrap();
        let mut bytes = vec![0; 1 << 20];
        let len = snapshot.write_study_frames(&mut bytes).unwrap();
        bytes.truncate(len);
        let read = |data: &[u8], cap| {
            TriangleFrameSnapshot::read_study_frames(data, &[0; 32], &digest, len, cap)
        };
        let restored = read(&bytes, 1 << 20).unwrap();
        assert_eq!(restored.study_digest(&[0; 32]).unwrap(), digest);
        assert_eq!(
            restored.readiness[0].complete_bars,
            snapshot.readiness[0].complete_bars
        );
        assert!(read(&bytes, restored.retained_bytes - 1).is_err());
        assert!(
            TriangleFrameSnapshot::read_study_frames(&bytes, &[0; 32], &digest, len - 1, 1 << 20)
                .is_err()
        );
        assert!(
            TriangleFrameSnapshot::read_study_frames(&bytes, &[1; 32], &digest, len, 1 << 20)
                .is_err()
        );
        bytes[1] = b'2';
        assert!(read(&bytes, 1 << 20).is_err());
        assert!(snapshot.write_study_frames(&mut bytes[..len - 1]).is_err());
        assert_ne!(digest, snapshot.study_digest(&[1; 32]).unwrap());
        let mut copy = snapshot.clone();
        copy.retained_bytes += 1;
        assert_eq!(digest, copy.study_digest(&[0; 32]).unwrap());
        let differs = |change: fn(&mut TriangleFrameSnapshot)| {
            let mut other = snapshot.clone();
            change(&mut other);
            assert_ne!(digest, other.study_digest(&[0; 32]).unwrap());
        };
        differs(|s| s.instrument_id += 1);
        differs(|s| s.warmup[0].timeframe = "3m".into());
        differs(|s| s.warmup[0].start_unix += 120);
        differs(|s| s.snapshot_tokens[0].revision = "43".into());
        differs(|s| s.events[1000].extrema = None);
        differs(|s| s.events[1000].bar = None);
        copy.snapshot_tokens.clear();
        assert!(copy.study_digest(&[0; 32]).is_err());
        assert!(
            matches!(load_versioned_frames(&market,4,&params,start,end,false).await,
            Err(WorkerError::Source(msg)) if msg == "triangle aggregate snapshot changed")
        );
        let stale = load_versioned_frames(&market, 5, &params, start, end, false)
            .await
            .unwrap();
        assert!(
            matches!(validate_versioned_frames(&market,5,&params,&stale).await,
            Err(WorkerError::Source(msg)) if msg == "triangle aggregate snapshot changed")
        );
        for require_extrema in [false, true] {
            let input = crate::triangle_frames::load_indicator_frames(
                &market,
                3,
                params.indicator_params(),
                require_extrema,
                start,
                end,
                false,
                &mut || Ok(()),
            )
            .await
            .unwrap();
            crate::triangle_frames::validate_indicator_frames(
                &market,
                3,
                params.indicator_params(),
                &input,
            )
            .await
            .unwrap();
            assert_eq!(input.events[0].bar.is_none(), require_extrema);
            assert_eq!(input.events[0].extrema, None);
            assert_eq!(input.events.len(), snapshot.events.len());
            for (event, live) in input.events.iter().zip(&snapshot.events).skip(1) {
                assert_eq!(
                    (event.close_at, event.bar, event.extrema),
                    (live.close_at, live.bar, live.extrema)
                );
            }
        }
        for (i, event) in snapshot.events.iter().enumerate() {
            let at = start + i as i64 * 120;
            assert_eq!(event.bar.unwrap().open_at, at);
            assert_eq!(event.close_at, at + 120);
            assert_eq!(event.extrema, Some((at, at + 60)));
        }
        let event_bytes = snapshot.events.capacity()
            * size_of::<crate::triangle_frames::TriangleFrameEvent>()
            + snapshot
                .events
                .iter()
                .map(|e| e.timeframe.capacity())
                .sum::<usize>();
        assert!(
            snapshot.retained_bytes
                >= event_bytes
                    + snapshot.ranges.capacity() * size_of::<(usize, i64, i64)>()
                    + snapshot.snapshot_tokens.capacity()
                        * size_of::<setups_mdclient::TailReadToken>()
        );
        assert!(
            matches!(load_versioned_frames(&market,2,&params,start,end,false).await,
            Err(WorkerError::Source(msg)) if msg.contains("non-monotonic triangle aggregate rows"))
        );
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL"]
    async fn fixed_pair_pg_http_retry() {
        let (app, params, item, close, phase) = pair_server();
        run_http_fixture(app, params, item, close, Some(phase), 60, false).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL"]
    async fn fixed_pair_pg_http_recovery_after_notification_ttl() {
        let (app, params, item, close, phase) = pair_server();
        run_http_fixture(app, params, item, close, Some(phase), 53 * 60, false).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL"]
    async fn fixed_pair_pg_http_bootstrap_after_notification_ttl() {
        let (app, params, item, close, phase) = pair_server();
        run_http_fixture(app, params, item, close, Some(phase), 53 * 60, true).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL"]
    async fn fixed_pair_pg_http_late_recovery_rechecks_incomplete_warmup() {
        let (app, params, item, close, phase) = pair_server();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "fixture",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let options: sqlx::postgres::PgConnectOptions =
            std::env::var("TEST_DATABASE_URL").unwrap().parse().unwrap();
        assert!(matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1")
            || options.get_host().starts_with("/tmp/opencode/"));
        let db = super::super::tests::Database::create(options).await;
        let pool = &db.pool;
        settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
        let profile = start_profile(pool, params.identity().algorithm_id, &json!({"algorithmVersion":"2","params":params})).await;
        let hash = config_hash(&params).unwrap();
        let reserve = setups_api::resources::ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
        let stopped = AtomicBool::new(false);
        let warmup_jobs = Arc::new(Semaphore::new(1));
        let run = |at, force| process_item(pool, &market, &item, (profile, 0), &params, &hash, at, 120,
            &reserve, &stopped, force, &warmup_jobs);
        phase.store(0, Ordering::SeqCst);
        assert!(matches!(run(close - 60, true).await, Err(WorkerError::Source(_))));
        phase.store(3, Ordering::SeqCst);
        let incomplete = run(close, true).await.unwrap();
        assert!(!incomplete.ready && incomplete.waiting_frames == ["2m"], "{incomplete:?}");
        let before: FrameState = serde_json::from_slice(
            &sqlx::query_scalar::<_, Vec<u8>>("select checkpoint from triangle_fixed_profile_checkpoints")
                .fetch_one(pool).await.unwrap(),
        ).unwrap();
        assert!(!before.ready);
        let pending = before.pending.unwrap();
        assert_eq!((pending.from_close, pending.expires_at), (close - 60, close + 120));
        assert!(!run(close + 180, true).await.unwrap().ready);
        phase.store(2, Ordering::SeqCst);
        let target = close + 53 * 60;
        let restored = load_versioned_frames(&market, item.id, &params, target, target, true).await.unwrap();
        assert!(restored.readiness[0].available_bars >= restored.readiness[0].required_bars);
        let outcome = run(target, true).await.unwrap();
        assert!(outcome.ready, "late replay must not bypass full-window readiness: {outcome:?}");
        assert!(run(target, false).await.unwrap().ready);
        let state: FrameState = serde_json::from_slice(
            &sqlx::query_scalar::<_, Vec<u8>>("select checkpoint from triangle_fixed_profile_checkpoints")
                .fetch_one(pool).await.unwrap(),
        ).unwrap();
        assert!(state.pending.is_none() && state.ready);
        assert_eq!(sqlx::query_scalar::<_, i64>("select extract(epoch from close_time)::bigint from live_setups")
            .fetch_all(pool).await.unwrap(), [close]);
        server.abort();
        db.close().await;
    }

    fn pair_server() -> (
        axum::Router,
        VersionedTrianglesParams<true>,
        CatalogInstrument,
        i64,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use axum::{Json, Router, extract::Query, http::StatusCode, routing::get};
        use std::{
            collections::HashMap,
            sync::{Arc, atomic::AtomicUsize},
        };
        let (params, item, mut snapshot) = pair_fixture();
        let close = snapshot.target_unix;
        let last = snapshot.events.last().unwrap().bar.unwrap();
        for open_at in (close..close + 3600).step_by(120) {
            snapshot.events.push(crate::triangle_frames::TriangleFrameEvent {
                frame_index: 0,
                timeframe: "2m".into(),
                open_at,
                close_at: open_at + 120,
                bar: Some(setups_indicators::TriangleBar {
                    open_at,
                    ..last
                }),
                extrema: Some((open_at, open_at)),
            });
        }
        let phase = Arc::new(AtomicUsize::new(0));
        let mode = phase.clone();
        let app = Router::new().route("/v1/aggregates/candles", get(move |Query(q): Query<HashMap<String,String>>| {
            let step = mode.load(Ordering::SeqCst);
            let from = q["fromUnix"].parse::<i64>().unwrap();
            let to = q["toUnix"].parse::<i64>().unwrap();
            let limit = q["limit"].parse::<usize>().unwrap();
            let rows = snapshot.events.iter().filter(|e| e.open_at >= from && e.close_at <= to && (step == 2 || e.close_at < close))
                // Only the recent pattern is initially materialised, not its warmup history.
                .filter(|e| step != 3 || e.open_at >= close - 12 * 120)
                .take(limit).map(|e| {
                    let b = e.bar.unwrap();
                    json!({"instrumentId":1,"timeframe":"2m","openTimeUnix":e.open_at,"endTimeUnix":e.close_at,
                        "highTimeUnix":e.open_at,"lowTimeUnix":e.open_at,"timeClosed":true,"realComplete":true,
                        "current":false,"quality":{},"candle":{"open":b.open.to_string(),"high":b.high.to_string(),
                        "low":b.low.to_string(),"close":b.close.to_string(),"volume":"2","quoteTurnover":"200"}})
                }).collect::<Vec<_>>();
            async move {
                if step == 0 {return Err(StatusCode::SERVICE_UNAVAILABLE);}
                Ok(Json(json!({"candles":rows,"heads":[],"snapshot":{"epoch":"fixture","revision":step.to_string()},"checkedAt":"fixture"})))
            }
        }));
        (app, params, item, close, phase)
    }

    #[tokio::test]
    async fn adaptive_triangle_pair_resume_without_minute_candles() {
        use crate::live::VerifiedHistory;
        use axum::{Json, routing::post};
        let (app, params, item, close, phase) = pair_server();
        let app = app.route(
            "/v1/candles/tail-batch",
            post(move |Json(body): Json<Value>| async move {
                Json(
                    json!({"checkedAt":"fixture","instruments":[{"instrumentId":1,"status":"known",
                "earliestStoredOpenTimeUnix":0,"latestStoredOpenTimeUnix":close-60,"candles":[],
                "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "fixture",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        phase.store(1, Ordering::SeqCst);
        let mut head = setups_db::continuous::live::ActiveTriangleCheckpoint {
            source: setups_indicators::Identity {
                venue: "test".into(),
                instrument: "linear:ABC".into(),
                source: "closed".into(),
                snapshot: "ft:1:fixture:1".into(),
                canonical_start: 0,
                timeframe: setups_indicators::Timeframe::MINUTE,
            },
            algorithm_id: "triangles_bullish".into(),
            instrument_id: 1,
            generation_id: 1,
            control_revision: 1,
            winner: json!(params),
            cursor: 0,
            body: vec![],
            watermark: close - 60,
            emit_from: close,
            catch_up_through: Some(close - 60),
            gap_minutes: None,
        };
        while head.cursor < head.watermark {
            let (at, body, source, _) =
                VerifiedHistory::warm_triangle::<true>(&market, &item, &head, head.watermark, "2")
                    .await
                    .unwrap();
            assert!(at > head.cursor && at <= head.watermark);
            head.cursor = at;
            head.body = body;
            head.source = source;
        }
        head.catch_up_through = None;
        let publish =
            || VerifiedHistory::publication_page::<true>(&market, &item, &head, close, "2");
        // A missing timeframe is a local gap: the page advances without
        // emitting from that timeframe instead of failing the whole instrument.
        let (at, _, _, signals) = publish().await.unwrap();
        assert_eq!(at, close);
        assert!(signals.is_empty());
        phase.store(2, Ordering::SeqCst);
        let (at, _, _, signals) = publish().await.unwrap();
        assert_eq!(at, close);
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].close_time_unix, close);
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL"]
    async fn fixed_minute_pg_http_guard() {
        use axum::{
            Json, Router,
            extract::Query,
            routing::{get, post},
        };
        use std::{collections::HashMap, sync::Arc};
        let (params, item, snapshot) = late_fixture();
        let mut config = serde_json::to_value(params).unwrap();
        config["timeframes"] = json!(["1m"]);
        let params = VersionedTrianglesParams::V2(serde_json::from_value(config).unwrap());
        let close = snapshot.target_unix;
        let changed = Arc::new(AtomicBool::new(false));
        let revision = changed.clone();
        let app = Router::new().route("/v1/candles",get(move |Query(q):Query<HashMap<String,i64>>| {
            let rows = snapshot.events.iter().filter(|e| e.timeframe=="1m" && e.open_at>=q["fromUnix"] && e.open_at<q["toUnix"]).map(|e| {
                let b=e.bar.unwrap();
                json!({"openTimeUnix":e.open_at,"open":b.open.to_string(),"high":b.high.to_string(),"low":b.low.to_string(),"close":b.close.to_string(),"volume":"1","quoteTurnover":"100"})
            }).collect::<Vec<_>>();
            if q["toUnix"] == close { changed.store(true,Ordering::SeqCst); }
            async move { Json(json!({"candles":rows})) }
        })).route("/v1/candles/tail-batch",post(move |Json(body):Json<Value>| {
            let rev = if revision.load(Ordering::SeqCst) {"2"} else {"1"};
            let previous=&body["readGuards"][0]["previous"];
            let status=if previous.is_null() || previous["revision"]==rev {"valid"} else {"invalid"};
            async move { Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":1,"status":"known","candles":[],
                "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":status,"token":{"epoch":"fixture","revision":rev}}}]})) }
        }));
        run_http_fixture(app, params, item, close, None, 60, false).await;
    }

    async fn run_http_fixture(
        app: axum::Router,
        params: VersionedTrianglesParams<true>,
        item: CatalogInstrument,
        close: i64,
        phase: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
        delay: i64,
        bootstrap: bool,
    ) {
        let floor = close - 60;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "fixture",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let options: sqlx::postgres::PgConnectOptions =
            std::env::var("TEST_DATABASE_URL").unwrap().parse().unwrap();
        assert!(
            matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1")
                || options.get_host().starts_with("/tmp/opencode/")
        );
        let db = super::super::tests::Database::create(options).await;
        let pool = &db.pool;
        settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
        let profile = start_profile(pool, params.identity().algorithm_id, &json!({"algorithmVersion":"2","params":params})).await;
        if delay > 120 && phase.is_some() {
            sqlx::raw_sql("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1;update telegram_registry set channels='[{\"id\":\"fixture\",\"name\":\"Fixture\"}]' where owner_id='admin'").execute(pool).await.unwrap();
            sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values('admin',$1,array['fixture'],'immediate')").bind(params.identity().algorithm_id).execute(pool).await.unwrap();
        }
        let hash = config_hash(&params).unwrap();
        let reserve = setups_api::resources::ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
        let stopped = AtomicBool::new(false);
        let warmup_jobs = Arc::new(Semaphore::new(1));
        let run = |at| {
            process_item(
                pool,
                &market,
                &item,
                (profile, 0),
                &params,
                &hash,
                at,
                120,
                &reserve,
                &stopped,
                false,
                &warmup_jobs,
            )
        };
        let check = async |at: i64, count: i64| {
            let row:(i64,i64,i64) = sqlx::query_as("select emit_from_open,next_open,(select count(*) from live_setups where fixed_profile_id=$1) from triangle_fixed_profile_checkpoints where profile_id=$1").bind(profile).fetch_one(pool).await.unwrap();
            assert_eq!(row, (floor, at, count));
        };
        if let Some(phase) = phase {
            assert!(matches!(run(floor).await, Err(WorkerError::Source(_))));
            check(floor, 0).await;
            let saved = async || {
                let bytes = sqlx::query_scalar::<_, Vec<u8>>(
                    "select checkpoint from triangle_fixed_profile_checkpoints",
                )
                .fetch_one(pool)
                .await
                .unwrap();
                serde_json::from_slice::<FrameState>(&bytes).unwrap()
            };
            if bootstrap {
                phase.store(2, Ordering::SeqCst);
            } else {
                phase.store(1, Ordering::SeqCst);
                // The warmup has enough bars; the missing close needs replay, not a new warmup.
                let outcome = run(close).await.unwrap();
                assert!(outcome.ready && outcome.waiting_frames.is_empty());
                assert_eq!(outcome.ready_frames, ["2m"]);
                let state = saved().await;
                assert!(state.ready);
                let pending = state.pending.unwrap();
                assert_eq!(
                    (pending.from_close, pending.expires_at),
                    (floor, close + 120)
                );
                check(close, 0).await;
                phase.store(2, Ordering::SeqCst);
            }
            for _ in 0..2 {
                assert!(run(close + delay).await.unwrap().ready);
                check(close + delay, 1).await;
                assert!(saved().await.pending.is_none());
                if delay > 120 {
                    assert!(setups_db::telegram::claim(pool, "fixture", 1).await.unwrap().is_empty());
                }
                let row: (i64, i64, String, i64) = sqlx::query_as(
                    "select extract(epoch from open_time)::bigint,extract(epoch from close_time)::bigint,telegram_delivery_status,(select count(*) from telegram_delivery_outbox) from live_setups",
                )
                .fetch_one(pool)
                .await
                .unwrap();
                let expected_delivery = if delay > 120 { "expired" } else { "disabled" };
                assert_eq!(row, (floor, close, expected_delivery.into(), 0));
            }
        } else {
            assert!(run(floor).await.unwrap().ready);
            let checkpoint = async || {
                sqlx::query_scalar::<_, Vec<u8>>(
                    "select checkpoint from triangle_fixed_profile_checkpoints",
                )
                .fetch_one(pool)
                .await
                .unwrap()
            };
            let before = checkpoint().await;
            assert!(
                matches!(run(close).await, Err(WorkerError::Source(msg)) if msg.contains("triangle minute source changed"))
            );
            check(floor, 0).await;
            assert_eq!(checkpoint().await, before);
            assert!(run(close).await.unwrap().ready);
            check(close, 1).await;
        }
        server.abort();
        db.close().await;
    }

    #[test]
    fn late_pair_recognition_preserves_original_close_beyond_notification_ttl() {
        let (params, instrument, mut snapshot) = pair_fixture();
        let hash = config_hash(&params).unwrap();
        let close = snapshot.target_unix;
        let floor = close - 60;
        let run = |s: &TriangleFrameSnapshot| {
            evaluate(
                TriangleFrameDetector::new_versioned(&params).unwrap(),
                s,
                &instrument,
                &params,
                &hash,
                floor,
                close,
                120,
                None,
                None,
                false,
                false,
            )
            .unwrap()
        };
        let baseline = run(&snapshot);
        assert_eq!(baseline.setups.len(), 1);
        assert_eq!(baseline.setups[0].close_time_unix, close);
        let last = snapshot.events.last_mut().unwrap();
        let late = last.clone();
        last.bar = None;
        last.extrema = None;
        let missing = run(&snapshot);
        assert!(missing.setups.is_empty());
        let bytes = serde_json::to_vec(&missing.state).unwrap();
        let state = decode_state(&bytes, floor, &hash).unwrap().unwrap();
        let pending = state.pending.as_ref().unwrap();
        snapshot.events = vec![late];
        for delay in [60, 120, 180, 53 * 60] {
            snapshot.target_unix = close + delay;
            let detector = TriangleFrameDetector::from_checkpoint(
                &unhex(&pending.detector_hex).unwrap(),
                &pending.source,
                &params,
            )
            .unwrap();
            let retry = evaluate(
                detector,
                &snapshot,
                &instrument,
                &params,
                &hash,
                floor,
                close + delay,
                120,
                Some(&state),
                Some(pending),
                false,
                false,
            )
            .unwrap();
            assert_eq!(retry.setups, baseline.setups);
        }
    }

    #[test]
    fn late_pair_after_restart_preserves_minute_signal_and_floor() {
        use crate::triangle_frames::TriangleFrameEvent;
        let (params, instrument, mut snapshot) = late_fixture();
        let hash = config_hash(&params).unwrap();
        let target = snapshot.target_unix;
        let floor = snapshot.warmup_target_unix;
        let run = |s: &TriangleFrameSnapshot| {
            evaluate(
                TriangleFrameDetector::new_versioned(&params).unwrap(),
                s,
                &instrument,
                &params,
                &hash,
                floor,
                target,
                120,
                None,
                None,
                false,
                false,
            )
            .unwrap()
        };
        let complete = run(&snapshot);
        let mut tail = snapshot.events.split_off(snapshot.events.len() - 2);
        snapshot.events.push(TriangleFrameEvent {
            bar: None,
            extrema: None,
            ..tail[0].clone()
        });
        snapshot.events.push(tail[1].clone());
        let first = run(&snapshot);
        // A local gap is carried by the pending replay, not by a full-window
        // readiness reset: the saved window still has enough bars.
        assert!(first.waiting_frames.is_empty());
        let status = |result: &Evaluated| {
            let outcome = ProcessOutcome {
                ready: result.state.ready,
                waiting_frames: result.waiting_frames.clone(),
                ready_frames: ready_frames(&params, &result.waiting_frames),
            };
            let outcomes = HashMap::from([(instrument.id, outcome)]);
            scan_status(
                params.identity().version,
                target,
                1,
                std::slice::from_ref(&instrument),
                &outcomes,
                0,
            )
        };
        let partial = status(&first);
        assert_eq!(partial["state"], "ready");
        assert_eq!(partial["waitingFrames"], json!({}));
        assert_eq!(partial["ready"], 1);
        assert_eq!(partial["waiting"], 0);
        assert_eq!(first.setups.len(), 1);
        assert_eq!(first.setups[0].figure.timeframe, "1m");
        assert_eq!(first.setups[0].open_time_unix, floor);
        let bytes = serde_json::to_vec(&first.state).unwrap();
        let state = decode_state(&bytes, floor, &hash).unwrap().unwrap();
        let pending = state.pending.as_ref().unwrap();
        assert_eq!(pending.from_close, floor);
        assert_eq!(pending.expires_at, target + 120);
        let detector = TriangleFrameDetector::from_checkpoint(
            &unhex(&pending.detector_hex).unwrap(),
            &pending.source,
            &params,
        )
        .unwrap();
        snapshot.events = std::mem::take(&mut tail);
        let retry = evaluate(
            detector,
            &snapshot,
            &instrument,
            &params,
            &hash,
            floor,
            target,
            120,
            Some(&state),
            Some(pending),
            false,
            false,
        )
        .unwrap();
        assert!(retry.setups.is_empty());
        assert!(retry.state.pending.is_none() && retry.state.ready);
        let restored = status(&retry);
        assert_eq!(restored["state"], "ready");
        assert_eq!(restored["waitingFrames"], json!({}));
        assert_eq!(restored["ready"], 1);
        assert_eq!(restored["waiting"], 0);
        assert_eq!(retry.state.emit_from_open, floor);
        assert_eq!(retry.state.detector_hex, complete.state.detector_hex);
        assert_eq!(first.setups, complete.setups);
    }

    #[test]
    fn full_window_readiness_uses_available_bars_not_consecutive_counts() {
        use crate::triangle_frames::TriangleFrameReadiness;
        let (params, instrument, mut snapshot) = pair_fixture();
        // A local gap resets the consecutive count, but the warmup window
        // still contains the required number of saved bars. Readiness must not
        // block the instrument for another full window.
        snapshot.readiness = vec![
            TriangleFrameReadiness {
                timeframe: "2m".into(),
                required_bars: 10,
                complete_bars: 1,
                available_bars: 10,
                latest_complete: true,
            },
            TriangleFrameReadiness {
                timeframe: "1m".into(),
                required_bars: 10,
                complete_bars: 10,
                available_bars: 10,
                latest_complete: true,
            },
        ];
        let hash = config_hash(&params).unwrap();
        let result = evaluate(
            TriangleFrameDetector::new_versioned(&params).unwrap(),
            &snapshot,
            &instrument,
            &params,
            &hash,
            snapshot.warmup_target_unix,
            snapshot.target_unix,
            120,
            None,
            None,
            false,
            true,
        )
        .unwrap();
        assert!(result.state.ready);
        assert!(result.waiting_frames.is_empty());
    }

    #[test]
    fn interrupted_bootstrap_retries_only_unpublished_admitted_closes() {
        let mut claim = Claim {
            profile_id: 1,
            generation: 2,
            next_open: 600,
            emit_from: 600,
            bytes: bootstrap_marker("same", 600, 600).unwrap(),
            stored: Value::Null,
        };
        let from = |c: &Claim, hash, target| bootstrap_retry_from(c, hash, target).unwrap();
        assert_eq!(from(&claim, "same", 600), None);
        assert_eq!(from(&claim, "same", 660), Some(600));
        assert_eq!(from(&claim, "same", 1200), Some(600));
        assert_eq!(from(&claim, "same", 600 + 53 * 60), Some(600));
        assert_eq!(from(&claim, "changed", 660), None);
        claim.next_open = 660;
        assert_eq!(from(&claim, "same", 720), None);
    }

    #[test]
    fn legacy_json_and_opaque_ftv1_reinitialize_without_moving_floor() {
        let marker = bootstrap_marker("old", 120, 600).unwrap();
        assert!(decode_state(&marker, 120, "new").unwrap().is_none());
        assert!(
            decode_state(b"opaque-ftv1-checkpoint", 120, "new")
                .unwrap()
                .is_none()
        );
        assert!(decode_state(&marker, 180, "new").is_err());
    }

    #[test]
    fn detector_hex_round_trip_and_rejects_noncanonical_input() {
        let bytes = (0..=255).collect::<Vec<_>>();
        assert_eq!(unhex(&hex(&bytes)).unwrap(), bytes);
        assert!(unhex("0").is_err());
        assert!(unhex("xz").is_err());
    }

    #[test]
    fn notification_ttl_is_bounded_and_defaults() {
        assert_eq!(notification_ttl(None), 60);
        assert_eq!(notification_ttl(Some(&json!({"maxAgeSeconds":3600}))), 3600);
        assert_eq!(notification_ttl(Some(&json!({"maxAgeSeconds":0}))), 60);
        assert_eq!(notification_ttl(Some(&json!({"maxAgeSeconds":86401}))), 60);
    }

    #[test]
    fn late_retry_keeps_original_expiry_instead_of_extending_notification_ttl() {
        assert_eq!(pending_expiry(1_000, 60, None), 1_060);
        assert_eq!(pending_expiry(1_040, 60, Some(1_060)), 1_060);
    }

    #[test]
    fn recent_dedup_is_bounded_by_ttl_and_count() {
        let mut recent = (0..MAX_RECENT + 10)
            .map(|i| RecentSetup {
                fingerprint: i.to_string(),
                expires_at: 100,
            })
            .collect::<Vec<_>>();
        recent.retain(|entry| entry.expires_at >= 100);
        if recent.len() > MAX_RECENT {
            recent.drain(..recent.len() - MAX_RECENT);
        }
        assert_eq!(recent.len(), MAX_RECENT);
        assert_eq!(recent.first().unwrap().fingerprint, "10");
        recent.retain(|entry| entry.expires_at >= 101);
        assert!(recent.is_empty());
    }
}
