//! Live readiness is independent of research ownership. No worker types enter this crate.
use super::{ActiveAdaptiveSlot, AdaptiveCheckpoint, owner_lock};
use crate::DbError;
use crate::diagnostics::{self, Level};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_domain::parameter_metadata::{ALGORITHMS, AdaptiveLivePath, algorithm_registration};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};

#[path = "resistance_live.rs"]
pub mod resistance;

// Dormant native hot-cut entry; no production evidence constructor or caller.
#[path = "live/native_hot.rs"]
pub mod native_hot;

pub const WARMUP_LEASE_SECONDS: i64 = 30;
pub const MAX_PROMOTION_INSTRUMENTS: usize = 1000;
pub const MAX_INITIALIZATION_ATTEMPTS: i32 = 3;
/// Full-universe 30..90 day cold reads can take hours. Independent of 30s lease.
pub const DEFAULT_INITIALIZATION_ATTEMPT_SECONDS: i64 = 6 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveInitialization {
    pub version: u32,
    pub anchor_close_unix: i64,
    pub detector_from_open_unix: i64,
    pub emit_from_close_unix: i64,
}

#[derive(Debug, Clone)]
pub struct WaitingInstrument {
    pub instrument_key: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveInstrumentReadiness {
    pub instrument_key: String,
    pub status: String,
    pub reason: Option<String>,
    pub publication_floor_close_unix: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitingReasonCount {
    pub reason: String,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveReadinessSummary {
    pub generation_id: i64,
    pub total_instruments: usize,
    pub ready_instruments: usize,
    pub waiting_instruments: usize,
    pub waiting_reasons: Vec<WaitingReasonCount>,
    pub other_waiting_instruments: usize,
}

pub(super) fn readiness_summary(
    generation: i64,
    spec: &Value,
    readiness: &[LiveInstrumentReadiness],
) -> Result<LiveReadinessSummary, DbError> {
    let scope = scope_keys(spec)?;
    let mut reasons: BTreeMap<String, usize> = BTreeMap::new();
    let mut ready = 0;
    for key in &scope {
        match readiness.iter().find(|entry| &entry.instrument_key == key) {
            Some(entry) if entry.status == "ready" => ready += 1,
            entry => {
                let reason = entry
                    .and_then(|entry| entry.reason.as_deref())
                    .filter(|reason| !reason.is_empty())
                    .unwrap_or("unknown");
                *reasons
                    .entry(reason.chars().take(240).collect())
                    .or_default() += 1;
            }
        }
    }
    let mut reasons: Vec<_> = reasons
        .into_iter()
        .map(|(reason, count)| WaitingReasonCount { reason, count })
        .collect();
    reasons.sort_by(|a, b| b.count.cmp(&a.count).then(a.reason.cmp(&b.reason)));
    let other = reasons.iter().skip(8).map(|reason| reason.count).sum();
    reasons.truncate(8);
    Ok(LiveReadinessSummary {
        generation_id: generation,
        total_instruments: scope.len(),
        ready_instruments: ready,
        waiting_instruments: scope.len() - ready,
        waiting_reasons: reasons,
        other_waiting_instruments: other,
    })
}

pub(super) fn decode_live_metadata(
    row: &sqlx::postgres::PgRow,
) -> Result<(Option<LiveInitialization>, Vec<LiveInstrumentReadiness>), DbError> {
    let initialization: Option<Value> = row.try_get("live_initialization")?;
    let readiness: Value = row.try_get("live_readiness")?;
    Ok((
        initialization
            .map(serde_json::from_value)
            .transpose()
            .map_err(crate::json_error)?,
        serde_json::from_value(readiness).map_err(crate::json_error)?,
    ))
}

fn saved_adaptive_path(algorithm_id: &str, spec: &Value) -> Option<AdaptiveLivePath> {
    let entry = algorithm_registration(algorithm_id)?;
    (spec["algorithmId"] == entry.identity.algorithm_id
        && spec["algorithmVersion"] == entry.identity.version)
        .then_some(entry.adaptive)
}

fn initialization_at(
    profile: &ActiveAdaptiveSlot,
    path: AdaptiveLivePath,
    anchor: i64,
) -> Result<LiveInitialization, DbError> {
    let params: setups_domain::AlgorithmParams = match path {
        AdaptiveLivePath::Numeric => {
            serde_json::from_value(profile.params.clone()).map_err(crate::json_error)?
        }
        AdaptiveLivePath::Native => {
            let params: setups_domain::ResistanceShortParams =
                serde_json::from_value(profile.params.clone()).map_err(crate::json_error)?;
            params.validate().map_err(|_| DbError::Json("invalid native live parameters".into()))?;
            return Ok(LiveInitialization {
                version: 1,
                anchor_close_unix: anchor,
                // A lower bound, not a cursor. Native admission pins each instrument's origin.
                detector_from_open_unix: 0,
                emit_from_close_unix: anchor.checked_add(60)
                    .ok_or_else(|| DbError::Json("native live anchor overflow".into()))?,
            });
        }
    };
    let causal =
        i64::from(params.cooldown_minutes()).max(if profile.analytics["clusterEnabled"] == true {
            profile.analytics["clusterGapMinutes"]
                .as_i64()
                .filter(|v| (1..=10080).contains(v))
                .ok_or_else(|| DbError::Json("invalid persisted live causal gap".into()))?
        } else {
            0
        });
    let minutes = i64::from(
        params
            .baseline_long_days()
            .max(params.baseline_short_days()),
    ) * 1440
        + i64::from(params.window_minutes())
        + causal
        + 1;
    let from = anchor
        .checked_sub(minutes * 60)
        .filter(|v| *v >= 0)
        .ok_or_else(|| DbError::Json("invalid live initialization boundary".into()))?;
    Ok(LiveInitialization {
        version: 1,
        anchor_close_unix: anchor,
        detector_from_open_unix: from,
        emit_from_close_unix: anchor + 60,
    })
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAdaptiveSlot {
    pub profile: ActiveAdaptiveSlot,
    pub expected_active_generation_id: Option<i64>,
    pub warmup_status: String,
    pub readiness_frontier: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct WarmupLease {
    pub owner_id: String,
    pub algorithm_id: String,
    pub slot_id: i64,
    pub generation_id: i64,
    pub config_revision: i64,
    pub worker: String,
    pub token: i64,
    pub initialization: LiveInitialization,
    pub attempt: i32,
    pub attempt_deadline_unix: i64,
    /// Conservative monotonic expiry confirmed by the claim transaction. Not a
    /// new TTL from supervisor startup (which can be delayed by the data plane).
    pub lease_valid_until: std::time::Instant,
}

#[derive(Debug, Clone)]
pub struct CheckpointExpectation {
    pub instrument_key: String,
    pub checkpoint: Option<AdaptiveCheckpoint>,
}

#[derive(Debug, Clone)]
pub struct InitialAdaptiveCheckpoint {
    pub instrument_key: String,
    pub state: Value,
}

// Exclude typed snapshots before numeric decoding and LIMIT. Unknown legacy IDs
// stay visible so each slot can be rejected independently at admission.
pub(super) fn native_adaptive_ids() -> Vec<&'static str> {
    ALGORITHMS.iter().filter_map(|entry| match entry.adaptive {
        AdaptiveLivePath::Native => Some(entry.identity.algorithm_id),
        AdaptiveLivePath::Numeric => None,
    }).collect()
}

pub async fn pending_adaptive_slots(
    pool: &PgPool,
    owner: &str,
) -> Result<Vec<PendingAdaptiveSlot>, DbError> {
    let rows = sqlx::query("select g.kind='manual_profile' and s.kind='manual_profile' and p.source_study_id is not null as manual,
        s.id slot_id,s.owner_id,s.algorithm_id,s.min_setups_per_day::double precision frequency,s.active_generation_id,s.pending_status,s.readiness_frontier,g.id generation_id,coalesce(g.study_id,p.source_study_id) study_id,p.config_revision,g.spec,g.result,g.live_initialization,g.live_readiness,g.result#>'{best,params}' params,g.result#>'{best,analytics}' analytics,g.result->'selectedCell' selected_cell,(g.result->>'meanExpectancy')::double precision mean_expectancy,g.spec->>'direction' direction,n.value->>'externalName' external_name from continuous_slots s join continuous_generations g on g.id=s.pending_generation_id join adaptive_live_controls p on p.id=s.id left join settings n on n.key='algorithm:'||s.algorithm_id where s.owner_id=$1 and s.algorithm_id <> all($2::text[]) and p.desired_running and p.config->'adaptiveEnabled'='true'::jsonb and g.accepted=true and g.status='completed' and g.live_init_status is distinct from 'exhausted' and g.live_init_status is distinct from 'superseded' order by s.id limit 257")
        .bind(owner).bind(native_adaptive_ids()).fetch_all(pool).await?;
    if rows.len() > 256 {
        return Err(DbError::Json(
            "pending live slot admission exceeds 256 profiles".into(),
        ));
    }
    rows.into_iter()
        .map(|r| {
            Ok(PendingAdaptiveSlot {
                expected_active_generation_id: r.try_get("active_generation_id")?,
                warmup_status: r.try_get("pending_status")?,
                readiness_frontier: r.try_get("readiness_frontier")?,
                profile: ActiveAdaptiveSlot {
                    manual: r.try_get("manual")?,
                    owner_id: r.try_get("owner_id")?,
                    algorithm_id: r.try_get("algorithm_id")?,
                    slot_id: r.try_get("slot_id")?,
                    generation_id: r.try_get("generation_id")?,
                    study_id: r.try_get("study_id")?,
                    config_revision: r.try_get("config_revision")?,
                    min_setups_per_day: r.try_get("frequency")?,
                    spec: r.try_get("spec")?,
                    result: r.try_get("result")?,
                    params: r.try_get("params")?,
                    analytics: r.try_get("analytics")?,
                    selected_cell: r.try_get("selected_cell")?,
                    mean_expectancy: r.try_get("mean_expectancy")?,
                    direction: r.try_get("direction")?,
                    live_initialization: decode_live_metadata(&r)?.0,
                    live_readiness: decode_live_metadata(&r)?.1,
                    external_name: r
                        .try_get::<Option<String>, _>("external_name")?
                        .unwrap_or_else(|| {
                            crate::algorithm_name(&r.get::<String, _>("algorithm_id"))
                        }),
                },
            })
        })
        .collect()
}

fn valid_worker(worker: &str) -> Result<(), DbError> {
    if worker.is_empty() || worker.len() > 200 || worker.chars().any(char::is_control) {
        return Err(DbError::Json("invalid live warmup worker identity".into()));
    }
    Ok(())
}

// Always process -> slot -> warmup lane, shared with Stop and scan commit.
async fn lock_pending(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
) -> Result<bool, DbError> {
    owner_lock(tx, &fence.owner_id).await?;
    let process = sqlx::query("select desired_running,config_revision,config from adaptive_live_controls where owner_id=$1 and algorithm_id=$2 and id=$3 for share")
        .bind(&fence.owner_id).bind(&fence.algorithm_id).bind(fence.slot_id).fetch_optional(&mut **tx).await?;
    let slot = sqlx::query("select pending_generation_id,enabled from continuous_slots where id=$1 and owner_id=$2 and algorithm_id=$3 for update")
        .bind(fence.slot_id).bind(&fence.owner_id).bind(&fence.algorithm_id).fetch_optional(&mut **tx).await?;
    Ok(match (process, slot) {
        (Some(p), Some(s)) => {
            p.try_get::<bool, _>("desired_running")?
                && p.try_get::<i64, _>("config_revision")? == fence.config_revision
                && p.try_get::<Value, _>("config")?["adaptiveEnabled"] == true
                && s.try_get::<Option<i64>, _>("pending_generation_id")?
                    == Some(fence.generation_id)
        }
        _ => false,
    })
}

async fn lease_current(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar("select exists(select 1 from adaptive_live_warmup_lane w join continuous_generations g on g.id=w.generation_id where w.id=1 and w.slot_id=$1 and w.generation_id=$2 and w.lease_owner=$3 and w.lease_token=$4 and w.lease_until>clock_timestamp() and (g.live_init_deadline is null or g.live_init_deadline>clock_timestamp()))")
        .bind(fence.slot_id).bind(fence.generation_id).bind(&fence.worker).bind(fence.token).fetch_one(&mut **tx).await?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmupRenewal {
    Renewed,
    Rejected,
}

/// A separate control connection owns this bounded transaction. MVCC reads do
/// NOT queue behind the data plane's owner/process/slot locks. The only write
/// lock is the fenced global lane, ordered before any generation mutation.
pub async fn renew_pending_warmup(
    pool: &PgPool,
    fence: &WarmupLease,
) -> Result<WarmupRenewal, DbError> {
    Ok(
        if renew_pending_warmup_until(pool, fence).await?.is_some() {
            WarmupRenewal::Renewed
        } else {
            WarmupRenewal::Rejected
        },
    )
}

/// Only a confirmed COMMIT earns lease credit. Anchor the server's remaining
/// time BEFORE I/O, conservatively charging acquisition/query/commit latency;
/// a delayed response must never manufacture a fresh 30s lease on receipt.
/// The UPDATE locks only the lane row; all generation/process/slot/settings
/// predicates are ordinary MVCC reads, NOT their report/promotion lock paths.
pub async fn renew_pending_warmup_until(
    pool: &PgPool,
    fence: &WarmupLease,
) -> Result<Option<std::time::Instant>, DbError> {
    let started = std::time::Instant::now();
    let mut tx = pool.begin().await?;
    sqlx::query("select set_config('lock_timeout','500ms',true),set_config('statement_timeout','750ms',true)")
        .execute(&mut *tx).await?;
    // Lock ONLY the lane before testing wall-clock predicates. PostgreSQL may
    // evaluate UPDATE's WHERE before waiting on an unchanged locked tuple;
    // without this step a lease expiring during that wait could be resurrected.
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    let remaining:Option<i64>=sqlx::query_scalar("update adaptive_live_warmup_lane w set lease_until=least(clock_timestamp()+$5::bigint*interval '1 second',g.live_init_deadline) from continuous_generations g,continuous_slots s,adaptive_live_controls p where w.id=1 and w.slot_id=$1 and w.generation_id=$2 and w.lease_owner=$3 and w.lease_token=$4 and w.lease_until>clock_timestamp() and g.id=w.generation_id and g.live_init_deadline>clock_timestamp() and g.live_init_status='running' and g.live_init_attempts=$6 and g.status='completed' and g.accepted and s.id=w.slot_id and s.pending_generation_id=g.id and p.id=s.id and p.owner_id=s.owner_id and p.algorithm_id=s.algorithm_id and p.desired_running and p.config_revision=$7 and p.owner_id=$8 and p.algorithm_id=$9 and p.config->'adaptiveEnabled'='true'::jsonb and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb) returning floor(extract(epoch from (w.lease_until-clock_timestamp()))*1000)::bigint")
        .bind(fence.slot_id).bind(fence.generation_id).bind(&fence.worker).bind(fence.token).bind(WARMUP_LEASE_SECONDS)
        .bind(fence.attempt).bind(fence.config_revision).bind(&fence.owner_id).bind(&fence.algorithm_id)
        .fetch_optional(&mut *tx).await?;
    tx.commit().await?;
    Ok(remaining.map(|ms| started + std::time::Duration::from_millis(ms.max(0) as u64)))
}
async fn control_timeouts(tx: &mut Transaction<'_, Postgres>) -> Result<(), DbError> {
    sqlx::query(
        "select set_config('lock_timeout','1000',true),set_config('statement_timeout','2000',true)",
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
async fn pending_control_current(
    tx: &mut Transaction<'_, Postgres>,
    fence: &WarmupLease,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar("select exists(select 1 from continuous_slots s join adaptive_live_controls p on p.id=s.id join continuous_generations g on g.id=s.pending_generation_id where s.id=$1 and s.owner_id=$2 and s.algorithm_id=$3 and s.pending_generation_id=$4 and p.desired_running and p.config_revision=$5 and p.config->'adaptiveEnabled'='true'::jsonb and g.live_init_status='running' and g.live_init_attempts=$6)")
        .bind(fence.slot_id).bind(&fence.owner_id).bind(&fence.algorithm_id).bind(fence.generation_id)
        .bind(fence.config_revision).bind(fence.attempt).fetch_one(&mut **tx).await?)
}

/// A pending anchor is write-once, including across releases and reclaims.
pub async fn save_pending_triangle(
    pool: &PgPool, fence: &WarmupLease, instrument: i64, source: &setups_indicators::Identity, bytes: &[u8],
) -> Result<bool, DbError> {
    let init = &fence.initialization;
    let at = init.anchor_close_unix;
    let Some((category, symbol)) = source.instrument.split_once(':') else { return Ok(false) };
    let key = format!("{}/{category}/{symbol}", source.venue);
    if instrument <= 0 || bytes.is_empty() || bytes.len() > setups_indicators::MAX_CHECKPOINT_BYTES
        || init.version != 1 || init.detector_from_open_unix != 0 || at.checked_add(60) != Some(init.emit_from_close_unix)
        || source.timeframe != setups_indicators::Timeframe::MINUTE || source.source != "closed"
        || source.canonical_start < 0 || source.canonical_start >= at || source.canonical_start % 60 != 0
        || triangle_revision(&source.snapshot,instrument).is_none() {
        return Ok(false);
    }
    // Validate the actual codec, side and winner before taking the shared lane lock.
    let Some((spec, winner, analytics)) = sqlx::query_as::<_,(Value,Value,Value)>("select spec,result->'best'->'params',result->'best'->'analytics'
        from continuous_generations where id=$1 and slot_id=$2 and owner_id=$3 and algorithm_id=$4 and accepted")
        .bind(fence.generation_id).bind(fence.slot_id).bind(&fence.owner_id).bind(&fence.algorithm_id)
        .fetch_optional(pool).await? else { return Ok(false) };
    let gap = triangle_gap(&analytics)?;
    let Ok((detector,_)) = triangle_parts(bytes,gap,fence.generation_id,source.canonical_start,at) else { return Ok(false) };
    if !scope_keys(&spec)?.contains(&key) || !valid_triangle_body(&spec,&winner,source,at,detector,&fence.algorithm_id)? {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    control_timeouts(&mut tx).await?;
    if !lock_pending(&mut tx, fence).await? || !sqlx::query_scalar::<_,bool>(
        "select value->'enabled'='true'::jsonb from settings where key='live' for share")
        .fetch_optional(&mut *tx).await?.unwrap_or(false) {
        return Ok(false);
    }
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx).await?;
    if !pending_control_current(&mut tx, fence).await? || !lease_current(&mut tx, fence).await? {
        return Ok(false);
    }
    let current = sqlx::query("select g.id from continuous_generations g join adaptive_profiles p
        on p.id=g.slot_id and p.accepted_generation_id=g.id where g.id=$1 and p.control_revision=$2
        and g.accepted and g.status='completed' and g.live_initialization=$3 and g.live_init_deadline>clock_timestamp()
        and g.spec=$4 and g.result->'best'->'params'=$5 and g.result->'best'->'analytics'=$6 for share of g")
        .bind(fence.generation_id).bind(fence.config_revision).bind(json!(init)).bind(spec).bind(winner)
        .bind(analytics)
        .fetch_optional(&mut *tx).await?;
    if current.is_none() { return Ok(false); }
    let source = json!(source);
    let saved = sqlx::query("insert into triangle_pending_checkpoints(generation_id,instrument_id,instrument_key,source,cursor_at,body)
        values($1,$2,$3,$4,$5,$6) on conflict do nothing")
        .bind(fence.generation_id).bind(instrument).bind(&key).bind(&source).bind(at).bind(bytes).execute(&mut *tx).await?;
    if saved.rows_affected() == 0 && !sqlx::query_scalar::<_,bool>("select exists(select 1 from triangle_pending_checkpoints
        where generation_id=$1 and instrument_id=$2 and instrument_key=$3 and source=$4 and cursor_at=$5 and body=$6)")
        .bind(fence.generation_id).bind(instrument).bind(key).bind(source).bind(at).bind(bytes).fetch_one(&mut *tx).await? {
        return Ok(false);
    }
    if !lease_current(&mut tx, fence).await? {
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}

/// Return the original proof for guarded verification before decoding, never a fresh snapshot.
pub async fn read_pending_triangle(pool: &PgPool, fence: &WarmupLease, instrument: i64)
    -> Result<Option<(setups_indicators::Identity, i64, Vec<u8>)>, DbError> {
    let row = sqlx::query_as::<_,(sqlx::types::Json<setups_indicators::Identity>,i64,Vec<u8>)>(
        "select d.source,d.cursor_at,d.body from triangle_pending_checkpoints d
         join continuous_generations g on g.id=d.generation_id
         join continuous_slots s on s.id=g.slot_id and s.pending_generation_id=g.id
         join adaptive_live_controls p on p.id=s.id
         join adaptive_live_warmup_lane w on w.id=1 and w.generation_id=g.id and w.slot_id=s.id
         where g.id=$1 and d.instrument_id=$2 and s.id=$3 and s.owner_id=$4 and s.algorithm_id=$5
           and p.desired_running and p.config_revision=$6 and p.config->'adaptiveEnabled'='true'::jsonb
           and w.lease_owner=$7 and w.lease_token=$8 and w.lease_until>clock_timestamp()
           and g.live_init_status='running' and g.live_init_attempts=$9 and g.live_init_deadline>clock_timestamp()
           and g.live_initialization=$10 and d.cursor_at=$11 and g.accepted and g.status='completed'
           and exists(select 1 from adaptive_profiles a where a.id=s.id and a.accepted_generation_id=g.id)
           and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb)")
        .bind(fence.generation_id).bind(instrument).bind(fence.slot_id).bind(&fence.owner_id).bind(&fence.algorithm_id)
        .bind(fence.config_revision).bind(&fence.worker).bind(fence.token).bind(fence.attempt)
        .bind(json!(fence.initialization)).bind(fence.initialization.anchor_close_unix).fetch_optional(pool).await?;
    Ok(row.map(|(source,at,body)| (source.0,at,body)))
}

/// Capture control-plane facts BEFORE a terminal transition clears them. Never
/// include scientific inputs/results or an error's potentially raw SQL/body.
async fn attempt_diagnostics(
    tx: &mut Transaction<'_, Postgres>,
    generation: i64,
    slot: i64,
) -> Result<Value, DbError> {
    Ok(sqlx::query_scalar("select jsonb_build_object('component','continuous.live','profile_id',$2::bigint,'slot_id',$2::bigint,'generation_id',g.id,'study_id',g.study_id,'algorithm_id',g.algorithm_id,'config_revision',g.config_revision,'runtime_instance',w.lease_owner,'lease_token',w.lease_token,'lane_generation_id',w.generation_id,'attempt',g.live_init_attempts,'attempt_limit',g.live_init_attempt_limit,'deadline_unix',extract(epoch from g.live_init_deadline)::bigint,'deadline_remaining_ms',(extract(epoch from (g.live_init_deadline-clock_timestamp()))*1000)::bigint,'lease_remaining_ms',case when w.generation_id=g.id then (extract(epoch from (w.lease_until-clock_timestamp()))*1000)::bigint end) from continuous_generations g left join adaptive_live_warmup_lane w on w.id=1 where g.id=$1")
        .bind(generation).bind(slot).fetch_one(&mut **tx).await?)
}
pub fn warmup_diagnostic_fields(fence: &WarmupLease) -> Value {
    json!({"component":"continuous.live","runtime_instance":fence.worker,"profile_id":fence.slot_id,"slot_id":fence.slot_id,"generation_id":fence.generation_id,
        "algorithm_id":fence.algorithm_id,"config_revision":fence.config_revision,"lease_token":fence.token,
        "attempt":fence.attempt,"deadline_unix":fence.attempt_deadline_unix,
        "deadline_remaining_ms":fence.attempt_deadline_unix.saturating_sub(chrono::Utc::now().timestamp()).saturating_mul(1000)})
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum AbandonReason {
    Deadline,
    Lease,
    #[serde(rename = "lane-missing")]
    LaneMissing,
}
fn abandon_reason(deadline_expired: bool, lane_present: bool) -> AbandonReason {
    if deadline_expired {
        AbandonReason::Deadline
    } else if lane_present {
        AbandonReason::Lease
    } else {
        AbandonReason::LaneMissing
    }
}

pub async fn claim_pending_warmup(
    pool: &PgPool,
    pending: &PendingAdaptiveSlot,
    worker: &str,
) -> Result<Option<WarmupLease>, DbError> {
    let anchor: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())/60)::bigint*60")
            .fetch_one(pool)
            .await?;
    claim_pending_warmup_at(pool, pending, worker, anchor).await
}

pub async fn claim_pending_warmup_at(
    pool: &PgPool,
    pending: &PendingAdaptiveSlot,
    worker: &str,
    anchor_close_unix: i64,
) -> Result<Option<WarmupLease>, DbError> {
    claim_pending_warmup_with_budget(
        pool,
        pending,
        worker,
        anchor_close_unix,
        DEFAULT_INITIALIZATION_ATTEMPT_SECONDS,
    )
    .await
}

/// Explicit 1 minute..24 hour wall budget, independent of renewable lease TTL.
pub async fn claim_pending_warmup_with_budget(
    pool: &PgPool,
    pending: &PendingAdaptiveSlot,
    worker: &str,
    anchor_close_unix: i64,
    attempt_seconds: i64,
) -> Result<Option<WarmupLease>, DbError> {
    let started = std::time::Instant::now();
    let mut fields = claim_diagnostics(pending, worker);
    diagnostics::emit(
        Level::Debug,
        "live_initialization_claim_started",
        fields.clone(),
    );
    let result = claim_pending_warmup_inner(
        pool,
        pending,
        worker,
        anchor_close_unix,
        attempt_seconds,
        &mut fields,
    )
    .await;
    fields["stage"] = "claim".into();
    fields["duration_ms"] = (started.elapsed().as_millis() as u64).into();
    match &result {
        Ok(Some(_)) => {
            fields["outcome"] = "claimed".into();
            diagnostics::emit(Level::Info, "live_initialization_claimed", fields);
        }
        // Claim is polled. Durable handoff/retry/readmission and successful claim
        // provide the normal-level wait boundaries; do not log each miss at INFO.
        Ok(None) => {
            fields["outcome"] = "not_claimed".into();
            diagnostics::emit(Level::Debug, "live_initialization_claim_finished", fields);
        }
        Err(error) => {
            fields["outcome"] = "error".into();
            fields["error_code"] = diagnostics::db_error_code(error).into();
            diagnostics::emit(Level::Error, "live_initialization_claim_finished", fields);
        }
    }
    result
}
fn claim_diagnostics(pending: &PendingAdaptiveSlot, worker: &str) -> Value {
    let p = &pending.profile;
    json!({"component":"continuous.live","stage":"claim","runtime_instance":worker,"profile_id":p.slot_id,"slot_id":p.slot_id,
        "study_id":p.study_id,"generation_id":p.generation_id,"algorithm_id":p.algorithm_id,"config_revision":p.config_revision})
}
async fn claim_pending_warmup_inner(
    pool: &PgPool,
    pending: &PendingAdaptiveSlot,
    worker: &str,
    anchor_close_unix: i64,
    attempt_seconds: i64,
    fields: &mut Value,
) -> Result<Option<WarmupLease>, DbError> {
    valid_worker(worker)?;
    if anchor_close_unix < 0
        || anchor_close_unix % 60 != 0
        || !(60..=86400).contains(&attempt_seconds)
    {
        return Err(DbError::Json(
            "invalid live initialization anchor/attempt budget".into(),
        ));
    }
    let p = &pending.profile;
    recover_pending_warmups(pool, &p.owner_id).await?;
    // Skip only this candidate, including retries with a saved initialization.
    let Some(path) = saved_adaptive_path(&p.algorithm_id, &p.spec) else {
        fields["reason"] = "unsupported_algorithm_identity".into();
        return Ok(None);
    };
    let initialization = p
        .live_initialization
        .clone()
        .map(Ok)
        .unwrap_or_else(|| initialization_at(p, path, anchor_close_unix))?;
    claim_initialized_pending(pool, p, worker, initialization, attempt_seconds, fields).await
}

/// Whether this exact saved profile identity is registered for the dedicated
/// directional warmup handler. This does not grant activation or fixed live.
pub fn directional_warmup_supported(p: &ActiveAdaptiveSlot) -> bool {
    let Some(version) = p.spec["algorithmVersion"].as_str() else { return false };
    let Some(registration) = setups_domain::parameter_metadata::directional_warmup_registration(
        &p.algorithm_id,
        version,
    ) else { return false };
    p.spec["algorithmId"] == registration.identity.algorithm_id
        && p.spec["direction"] == p.direction
        && p.direction == match registration.direction {
            setups_domain::RecommendationDirection::Long => "long",
            setups_domain::RecommendationDirection::Short => "short",
        }
}

fn directional_initialization_at(
    p: &ActiveAdaptiveSlot,
    anchor: i64,
) -> Result<Option<LiveInitialization>, DbError> {
    use setups_domain::triangles::{directional_identity,VersionedTrianglesParams};
    if anchor < 0 || anchor % 60 != 0 {
        return Err(DbError::Json("invalid directional live anchor".into()));
    }
    let Some(version) = p.spec["algorithmVersion"].as_str() else { return Ok(None) };
    let identity = match p.direction.as_str() {
        "long" => directional_identity::<true>(&p.algorithm_id,version),
        "short" => directional_identity::<false>(&p.algorithm_id,version),
        _ => None,
    };
    if identity.is_none() || p.spec["direction"] != p.direction || p.spec["algorithmId"] != p.algorithm_id {
        return Ok(None);
    }
    let winner = &p.result["best"]["params"];
    if winner != &p.params {
        return Ok(None);
    }
    if p.direction == "long" {
        VersionedTrianglesParams::<true>::decode(&p.algorithm_id,version,winner.clone()).map_err(crate::json_error)?;
    } else {
        VersionedTrianglesParams::<false>::decode(&p.algorithm_id,version,winner.clone()).map_err(crate::json_error)?;
    }
    let initialization = match p.live_initialization.clone() {
        Some(initialization) => initialization,
        None => LiveInitialization {
            version: 1,
            anchor_close_unix: anchor,
            // The instrument owns its canonical history origin.
            detector_from_open_unix: 0,
            emit_from_close_unix: anchor.checked_add(60)
                .ok_or_else(|| DbError::Json("directional live anchor overflow".into()))?,
        },
    };
    if initialization.version != 1
        || initialization.anchor_close_unix < 0
        || initialization.anchor_close_unix % 60 != 0
        || initialization.detector_from_open_unix != 0
        || initialization.anchor_close_unix.checked_add(60)
            != Some(initialization.emit_from_close_unix)
    {
        return Err(DbError::Json("invalid persisted directional live initialization".into()));
    }
    Ok(Some(initialization))
}

pub async fn claim_directional_warmup_at(
    pool: &PgPool,
    pending: &PendingAdaptiveSlot,
    worker: &str,
    anchor: i64,
) -> Result<Option<WarmupLease>, DbError> {
    valid_worker(worker)?;
    if !directional_warmup_supported(&pending.profile) { return Ok(None); }
    claim_directional_checked(pool,pending,worker,anchor).await
}

async fn claim_directional_checked(pool: &PgPool, pending: &PendingAdaptiveSlot, worker: &str, anchor: i64)
    -> Result<Option<WarmupLease>, DbError> {
    let p = &pending.profile;
    let Some(initialization) = directional_initialization_at(p, anchor)? else {
        return Ok(None);
    };
    let matches: bool = sqlx::query_scalar("select exists(select 1 from continuous_generations
        where id=$1 and slot_id=$2 and coalesce(study_id,(select source_study_id from adaptive_profiles where id=$2))=$3 and owner_id=$4 and algorithm_id=$5 and accepted
        and spec=$6 and result=$7)")
        .bind(p.generation_id).bind(p.slot_id).bind(p.study_id).bind(&p.owner_id)
        .bind(&p.algorithm_id).bind(&p.spec).bind(&p.result).fetch_one(pool).await?;
    if !matches {
        return Ok(None);
    }
    recover_pending_warmups(pool, &p.owner_id).await?;
    claim_initialized_pending(pool, p, worker, initialization, DEFAULT_INITIALIZATION_ATTEMPT_SECONDS,
        &mut claim_diagnostics(pending, worker)).await
}

#[cfg(feature = "replay-test-support")]
pub async fn claim_directional_fixture(
    pool: &PgPool,
    pending: &PendingAdaptiveSlot,
    worker: &str,
    anchor: i64,
) -> Result<Option<WarmupLease>, DbError> {
    valid_worker(worker)?;
    if pending.profile.spec["algorithmVersion"] == "2" {
        let database: String = sqlx::query_scalar("select current_database()") .fetch_one(pool).await?;
        if !database.starts_with("native_claim_caller_") || !database.ends_with("_test") { return Ok(None); }
    }
    claim_directional_checked(pool, pending, worker, anchor).await
}

async fn claim_initialized_pending(
    pool: &PgPool,
    p: &ActiveAdaptiveSlot,
    worker: &str,
    initialization: LiveInitialization,
    attempt_seconds: i64,
    fields: &mut Value,
) -> Result<Option<WarmupLease>, DbError> {
    let mut fence = WarmupLease {
        owner_id: p.owner_id.clone(),
        algorithm_id: p.algorithm_id.clone(),
        slot_id: p.slot_id,
        generation_id: p.generation_id,
        config_revision: p.config_revision,
        worker: worker.into(),
        token: 0,
        initialization,
        attempt: 0,
        attempt_deadline_unix: 0,
        lease_valid_until: std::time::Instant::now(),
    };
    let mut tx = pool.begin().await?;
    if !lock_pending(&mut tx, &fence).await? {
        fields["reason"] = "stale_control_or_candidate".into();
        return Ok(None);
    }
    // Process -> slot -> global lane -> generation: no long reads under locks.
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    let eligible: bool = sqlx::query_scalar("select exists(select 1 from continuous_generations g where id=$1 and status='completed' and accepted=true and live_init_attempts<live_init_attempt_limit and live_init_status is distinct from 'exhausted' and live_init_status is distinct from 'superseded' and (live_init_next_attempt_at is null or live_init_next_attempt_at<=clock_timestamp()) and exists(select 1 from adaptive_profiles p where p.id=g.slot_id and p.accepted_generation_id=g.id))")
        .bind(p.generation_id).fetch_one(&mut *tx).await?;
    if !eligible {
        fields["reason"] = "ineligible_or_retry_not_due".into();
        return Ok(None);
    }
    fence.lease_valid_until =
        std::time::Instant::now() + std::time::Duration::from_secs(WARMUP_LEASE_SECONDS as u64);
    let token: Option<i64> = sqlx::query_scalar("update adaptive_live_warmup_lane set slot_id=$1,generation_id=$2,lease_owner=$3,lease_token=lease_token+1,lease_until=clock_timestamp()+$4::bigint*interval '1 second' where id=1 and (lease_owner is null or lease_until<=clock_timestamp()) returning lease_token")
        .bind(p.slot_id).bind(p.generation_id).bind(worker).bind(WARMUP_LEASE_SECONDS).fetch_optional(&mut *tx).await?;
    let Some(token) = token else {
        fields["reason"] = "warmup_lane_busy".into();
        return Ok(None);
    };
    fence.token = token;
    let row=sqlx::query("update continuous_generations set live_initialization=coalesce(live_initialization,$2),live_init_attempts=live_init_attempts+1,live_init_status='running',live_init_deadline=clock_timestamp()+$3::bigint*interval '1 second',live_init_next_attempt_at=null where id=$1 returning live_initialization,live_init_attempts,extract(epoch from live_init_deadline)::bigint deadline")
        .bind(p.generation_id).bind(json!(fence.initialization)).bind(attempt_seconds).fetch_one(&mut *tx).await?;
    fence.initialization =
        serde_json::from_value(row.try_get("live_initialization")?).map_err(crate::json_error)?;
    fence.attempt = row.try_get("live_init_attempts")?;
    fence.attempt_deadline_unix = row.try_get("deadline")?;
    // Keep last error visible during retries instead of erasing a diagnostic.
    sqlx::query("update continuous_slots set pending_status='warming',readiness_frontier=null,updated_at=now() where id=$1")
        .bind(p.slot_id).execute(&mut *tx).await?;
    *fields = attempt_diagnostics(&mut tx, p.generation_id, p.slot_id).await?;
    tx.commit().await?;
    Ok(Some(fence))
}

pub async fn report_warmup(
    pool: &PgPool,
    fence: &WarmupLease,
    status: &str,
    readiness_frontier: Option<i64>,
    error: Option<&Value>,
) -> Result<bool, DbError> {
    let started = std::time::Instant::now();
    let result = report_warmup_inner(pool, fence, status, readiness_frontier, error).await;
    if !matches!(result, Ok(true)) {
        let mut fields = warmup_diagnostic_fields(fence);
        fields["stage"] = status.into();
        fields["duration_ms"] = (started.elapsed().as_millis() as u64).into();
        fields["outcome"] = if result.is_err() {
            "error"
        } else {
            "rejected_stale_or_fenced"
        }
        .into();
        if let Err(error) = &result {
            fields["error_code"] = diagnostics::db_error_code(error).into();
        }
        diagnostics::emit(
            if result.is_err() {
                Level::Error
            } else {
                Level::Warn
            },
            "live_initialization_report_rejected",
            fields,
        );
    }
    result
}
async fn report_warmup_inner(
    pool: &PgPool,
    fence: &WarmupLease,
    status: &str,
    readiness_frontier: Option<i64>,
    error: Option<&Value>,
) -> Result<bool, DbError> {
    if !matches!(status, "warming" | "ready" | "error")
        || (status == "ready" && readiness_frontier.is_none())
        || readiness_frontier.is_some_and(|v| v < 0 || v % 60 != 0)
        || error.is_some_and(|v| !v.is_object() || v.to_string().len() > 4096)
    {
        return Err(DbError::Json("invalid bounded live warmup report".into()));
    }
    if status == "error" {
        return report_warmup_failure(
            pool,
            fence,
            error.unwrap_or(&json!({"code":"adaptive_warmup_failed"})),
            true,
        )
        .await;
    }
    let mut tx = pool.begin().await?;
    control_timeouts(&mut tx).await?;
    if !lock_pending(&mut tx, fence).await? {
        return Ok(false);
    }
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    if !lease_current(&mut tx, fence).await? {
        return Ok(false);
    }
    sqlx::query("update continuous_slots set pending_status=$2,readiness_frontier=$3,pending_error=case when $2='ready' then $4 else coalesce($4,pending_error) end,updated_at=now() where id=$1")
        .bind(fence.slot_id).bind(status).bind(readiness_frontier).bind(error).execute(&mut *tx).await?;
    sqlx::query("update adaptive_live_warmup_lane set lease_until=least(clock_timestamp()+$1::bigint*interval '1 second',(select live_init_deadline from continuous_generations where id=adaptive_live_warmup_lane.generation_id)) where id=1")
        .bind(WARMUP_LEASE_SECONDS).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(true)
}

async fn finish_failed_attempt(
    tx: &mut Transaction<'_, Postgres>,
    generation: i64,
    slot: i64,
    error: &Value,
    retryable: bool,
) -> Result<Value, DbError> {
    let mut diagnostic = attempt_diagnostics(tx, generation, slot).await?;
    let exhausted:bool=sqlx::query_scalar("update continuous_generations set live_init_status=case when not $3 or live_init_attempts>=live_init_attempt_limit then 'exhausted' else 'retry' end,live_init_error=$2,live_init_deadline=null,live_init_next_attempt_at=clock_timestamp()+(case when live_init_attempts<=1 then 5 else 30 end)*interval '1 second' where id=$1 returning live_init_status='exhausted'")
        .bind(generation).bind(error).bind(retryable).fetch_one(&mut **tx).await?;
    sqlx::query("update continuous_slots set pending_generation_id=case when $3 then null else pending_generation_id end,pending_status='error',pending_error=$4,readiness_frontier=null,status=case when active_generation_id is not null then 'active' else 'error' end,updated_at=now() where id=$1 and pending_generation_id=$2")
        .bind(slot).bind(generation).bind(exhausted).bind(error).execute(&mut **tx).await?;
    sqlx::query("update adaptive_live_warmup_lane set slot_id=null,generation_id=null,lease_owner=null,lease_until=null,lease_token=lease_token+1 where id=1 and generation_id=$1")
        .bind(generation).execute(&mut **tx).await?;
    diagnostic["outcome"] = if exhausted { "exhausted" } else { "retry" }.into();
    diagnostic["error_code"] = error.get("code").cloned().unwrap_or(Value::Null);
    diagnostic["reason"] = error.get("reason").cloned().unwrap_or(Value::Null);
    Ok(diagnostic)
}

/// Caller has drained this attempt's CPU/I/O before releasing the global lane.
pub async fn report_warmup_failure(
    pool: &PgPool,
    fence: &WarmupLease,
    error: &Value,
    retryable: bool,
) -> Result<bool, DbError> {
    let started = std::time::Instant::now();
    if !error.is_object() || error.to_string().len() > 4096 {
        return Err(DbError::Json(
            "invalid bounded live initialization failure".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    control_timeouts(&mut tx).await?;
    if !lock_pending(&mut tx, fence).await? {
        return Ok(false);
    }
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    if !lease_current(&mut tx, fence).await? {
        return Ok(false);
    }
    let mut diagnostic = finish_failed_attempt(
        &mut tx,
        fence.generation_id,
        fence.slot_id,
        error,
        retryable,
    )
    .await?;
    tx.commit().await?;
    diagnostic["duration_ms"] = (started.elapsed().as_millis() as u64).into();
    diagnostic["stage"] = "failure".into();
    diagnostics::emit(Level::Warn, "live_initialization_failed", diagnostic);
    Ok(true)
}

/// Expected cohort/CAS changes may yield without classifying the candidate as bad.
pub async fn release_pending_warmup(pool: &PgPool, fence: &WarmupLease) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    control_timeouts(&mut tx).await?;
    // A neutral release changes only this claim's counter and lane. Do not
    // queue behind research's owner lock or mutate incumbent pointers/cursors.
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    // Acquire every potentially contended write lock BEFORE checking expiry;
    // a claim that expires while waiting for its generation is not refundable.
    sqlx::query("select id from continuous_generations where id=$1 for update")
        .bind(fence.generation_id)
        .execute(&mut *tx)
        .await?;
    if !lease_current(&mut tx, fence).await? || !pending_control_current(&mut tx, fence).await? {
        return Ok(false);
    }
    let mut diagnostic = attempt_diagnostics(&mut tx, fence.generation_id, fence.slot_id).await?;
    sqlx::query("update continuous_generations set live_init_attempts=greatest(live_init_attempts-1,0),live_init_status='retry',live_init_deadline=null,live_init_next_attempt_at=clock_timestamp() where id=$1")
        .bind(fence.generation_id).execute(&mut *tx).await?;
    sqlx::query("update adaptive_live_warmup_lane set slot_id=null,generation_id=null,lease_owner=null,lease_until=null,lease_token=lease_token+1 where id=1")
        .execute(&mut *tx).await?;
    tx.commit().await?;
    diagnostic["outcome"] = "neutral_yield".into();
    diagnostic["attempt_refunded"] = true.into();
    diagnostics::emit(Level::Info, "live_initialization_yielded", diagnostic);
    Ok(true)
}

/// Recovers abandoned claims, including the last allowed attempt. Read APIs stay pure.
pub async fn recover_pending_warmups(pool: &PgPool, owner: &str) -> Result<u64, DbError> {
    let mut tx = pool.begin().await?;
    owner_lock(&mut tx, owner).await?;
    sqlx::query("select id from adaptive_profiles where owner_id=$1 order by id for update")
        .bind(owner)
        .execute(&mut *tx)
        .await?;
    let rows=sqlx::query("select s.id slot_id,g.id generation_id from continuous_slots s join continuous_generations g on g.id=s.pending_generation_id where s.owner_id=$1 and g.live_init_status='running' order by s.id for update of s")
        .bind(owner).fetch_all(&mut *tx).await?;
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    let mut count = 0u64;
    // At most the admitted pending slot count; scoped to this transaction only.
    let mut recovered = Vec::new();
    for row in rows {
        let generation: i64 = row.try_get("generation_id")?;
        let expired:bool=sqlx::query_scalar("select exists(select 1 from continuous_generations g where g.id=$1 and (g.live_init_deadline<=clock_timestamp() or not exists(select 1 from adaptive_live_warmup_lane w where w.generation_id=g.id and w.lease_owner is not null and w.lease_until>clock_timestamp())))")
            .bind(generation).fetch_one(&mut *tx).await?;
        if expired {
            let facts=sqlx::query("select g.live_init_deadline<=clock_timestamp() deadline_expired,exists(select 1 from adaptive_live_warmup_lane w where w.generation_id=g.id and w.lease_owner is not null and w.lease_until is not null) lane_present from continuous_generations g where g.id=$1")
                .bind(generation).fetch_one(&mut *tx).await?;
            let reason = abandon_reason(
                facts
                    .try_get::<Option<bool>, _>("deadline_expired")?
                    .unwrap_or(false),
                facts.try_get("lane_present")?,
            );
            let diagnostic=finish_failed_attempt(&mut tx,generation,row.try_get("slot_id")?,&json!({"code":"live_initialization_abandoned","message":"Initialization lease or fixed attempt budget expired","reason":reason}),true).await?;
            if recovered.len() < 256 {
                recovered.push(diagnostic);
            }
            count += 1;
        }
    }
    tx.commit().await?;
    let omitted = count.saturating_sub(recovered.len() as u64);
    for mut diagnostic in recovered {
        diagnostic["stage"] = "recovery".into();
        diagnostics::emit(Level::Warn, "live_initialization_recovered", diagnostic);
    }
    if omitted > 0 {
        diagnostics::emit(
            Level::Warn,
            "live_initialization_recovery_summary",
            json!({"recovered":count,"diagnostic_records_omitted":omitted}),
        );
    }
    Ok(count)
}

fn validate_promotion(
    expected: &[CheckpointExpectation],
    frontier: i64,
    initial: &[InitialAdaptiveCheckpoint],
    generation: i64,
    waiting: &[WaitingInstrument],
    retired_unavailable: &[WaitingInstrument],
) -> Result<(), DbError> {
    if frontier < 0
        || frontier % 60 != 0
        || initial.is_empty()
        || initial.len() > MAX_PROMOTION_INSTRUMENTS
        || expected.len() > MAX_PROMOTION_INSTRUMENTS * 2
    {
        return Err(DbError::Json(
            "invalid live promotion frontier/scope".into(),
        ));
    }
    let mut keys = BTreeSet::new();
    for entry in initial {
        if entry.instrument_key.is_empty()
            || entry.instrument_key.len() > 400
            || entry.instrument_key.chars().any(char::is_control)
            || !keys.insert(&entry.instrument_key)
            || entry.state.to_string().len() > 16384
            || entry.state["generationId"].as_i64() != Some(generation)
            || entry.state["nextOpenUnix"].as_i64() != Some(frontier)
        {
            return Err(DbError::Json(
                "invalid initial live promotion checkpoint".into(),
            ));
        }
    }
    let mut waiting_keys = BTreeSet::new();
    for entry in waiting.iter().chain(retired_unavailable) {
        if !valid_instrument_key(&entry.instrument_key)
            || !waiting_keys.insert(&entry.instrument_key)
            || keys.contains(&entry.instrument_key)
            || entry.reason.is_empty()
            || entry.reason.len() > 240
            || entry.reason.chars().any(char::is_control)
        {
            return Err(DbError::Json(
                "invalid explicit waiting instrument disposition".into(),
            ));
        }
    }
    if initial.len() + waiting.len() > MAX_PROMOTION_INSTRUMENTS
        || retired_unavailable.len() > MAX_PROMOTION_INSTRUMENTS
    {
        return Err(DbError::Json(
            "live disposition scope exceeds admission".into(),
        ));
    }
    let mut keys = BTreeSet::new();
    for entry in expected {
        if entry.instrument_key.is_empty()
            || entry.instrument_key.len() > 400
            || !keys.insert(&entry.instrument_key)
            || entry.checkpoint.as_ref().is_some_and(|c| {
                c.state.to_string().len() > 16384
                    || match c.state["nextOpenUnix"].as_i64() {
                        Some(next) if waiting_keys.contains(&entry.instrument_key) => {
                            next < 0 || next % 60 != 0 || next > frontier
                        }
                        next => next != Some(frontier),
                    }
            })
        {
            return Err(DbError::Json(
                "old live checkpoint has not reached the promotion frontier".into(),
            ));
        }
    }
    if initial
        .iter()
        .any(|entry| !keys.contains(&entry.instrument_key))
    {
        return Err(DbError::Json(
            "promotion must explicitly compare even absent scoped checkpoints".into(),
        ));
    }
    Ok(())
}

pub fn triangle_gap(analytics: &Value) -> Result<Option<i64>,DbError> {
    match (analytics["clusterEnabled"].as_bool(),&analytics["clusterGapMinutes"]) {
        (Some(false),Value::Null) if analytics["setupMaturity"].is_null() => Ok(None),
        (Some(true),gap) if analytics["setupMaturity"].as_f64()==Some(0.0)
            && matches!(gap.as_i64(),Some(1..=10080)) => Ok(gap.as_i64()),
        _ => Err(DbError::Json("invalid triangle cluster settings".into())),
    }
}

// Only clustered adaptive checkpoints have a trailer. Bind it to the exact detector
// bytes (including source, side and cursor), generation and effective winner gap.
fn triangle_digest(body: &[u8], generation: i64, gap: i64) -> [u8;32] {
    use sha2::{Digest,Sha256};
    Sha256::new().chain_update(b"triangle-cluster-v1").chain_update(generation.to_le_bytes())
        .chain_update(gap.to_le_bytes()).chain_update(body).finalize().into()
}

pub fn triangle_body(mut detector: Vec<u8>, gap: Option<i64>, generation: i64, last: Option<i64>) -> Vec<u8> {
    if let Some(gap) = gap {
        detector.extend_from_slice(&last.unwrap_or(-1).to_le_bytes());
        let digest = triangle_digest(&detector,generation,gap);
        detector.extend_from_slice(&digest);
    }
    detector
}

pub fn triangle_parts(body: &[u8], gap: Option<i64>, generation: i64, start: i64, cursor: i64)
    -> Result<(&[u8],Option<i64>),DbError> {
    let Some(gap) = gap else { return Ok((body,None)) };
    let invalid = || DbError::Json("inconsistent triangle cluster checkpoint".into());
    if body.len()<=40 || body.len()>setups_indicators::MAX_CHECKPOINT_BYTES || !(1..=10080).contains(&gap) { return Err(invalid()); }
    let (data,digest) = body.split_at(body.len()-32);
    if triangle_digest(data,generation,gap)!=digest { return Err(invalid()); }
    let (detector,time) = data.split_at(data.len()-8);
    let last = i64::from_le_bytes(time.try_into().unwrap());
    if last != -1 && (last<=start || last>cursor || last%60!=0) { return Err(invalid()); }
    Ok((detector,(last!=-1).then_some(last)))
}

fn valid_triangle_body(spec: &Value, winner: &Value, source: &setups_indicators::Identity,
    at: i64, bytes: &[u8], algorithm: &str) -> Result<bool, DbError> {
    fn matches<const B: bool>(spec: &Value, winner: &Value, source: &setups_indicators::Identity,
        at: i64, bytes: &[u8]) -> Result<bool, DbError> {
        use setups_domain::triangles::{DirectionalTrianglesParams, VersionedTrianglesParams};
        let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
        if spec["algorithmId"] != id || spec["direction"] != (if B { "long" } else { "short" }) { return Ok(false); }
        let Some(version) = spec["algorithmVersion"].as_str() else { return Ok(false) };
        let Ok(params) = VersionedTrianglesParams::<B>::decode(id,version,winner.clone()) else { return Ok(false) };
        if setups_detector::triangles::TriangleFrameDetector::from_adaptive_checkpoint(bytes,source,&params,at).is_ok() {
            return Ok(true);
        }
        // Existing minute-based generations retain their original checkpoint codec.
        Ok(match params {
            VersionedTrianglesParams::V1(p) => setups_detector::triangles::TriangleDetector::from_directional_checkpoint(bytes,source,&p,at).is_ok(),
            VersionedTrianglesParams::V2(p) => setups_detector::triangles::GeometryDetector::from_checkpoint(bytes,source,&p,at).is_ok(),
        })
    }
    match algorithm {
        "triangles_bullish" => matches::<true>(spec,winner,source,at,bytes),
        "triangles_bearish" => matches::<false>(spec,winner,source,at,bytes),
        _ => Ok(false),
    }
}

/// Dormant until directional admission exists. The caller must roll back on rejection.
#[allow(dead_code)]
async fn stage_first_triangle(
    tx: &mut Transaction<'_, Postgres>, fence: &WarmupLease, candidate: &ActiveAdaptiveSlot,
    instrument: i64, source: &setups_indicators::Identity, body: &[u8],
) -> Result<bool, DbError> {
    stage_triangle(tx,fence,candidate,fence.initialization.anchor_close_unix,None,&[TrianglePosition {
        instrument,source,body,cursor:fence.initialization.anchor_close_unix,replacement:None,
    }],&[]).await
}

#[derive(Clone,Copy)]
pub struct TriangleReplacement<'a> {
    pub incumbent: &'a ActiveTriangleCheckpoint,
    pub anchor_source: &'a setups_indicators::Identity,
    pub anchor_body: &'a [u8],
    pub catch_up_raw: Option<i64>,
}

#[derive(Clone,Copy)]
pub struct TrianglePosition<'a> {
    pub instrument: i64,
    pub source: &'a setups_indicators::Identity,
    pub body: &'a [u8],
    pub cursor: i64,
    pub replacement: Option<TriangleReplacement<'a>>,
}

/// Atomically adopts a fully prepared directional candidate. A normal
/// validation/fence rejection leaves both generations and the shared lane
/// unchanged; only the successful transaction releases the lane.
pub async fn promote_triangle(
    pool: &PgPool,
    fence: &WarmupLease,
    candidate: &ActiveAdaptiveSlot,
    watermark: i64,
    profile: Option<&ActiveAdaptiveSlot>,
    positions: &[TrianglePosition<'_>],
    absent: &[WaitingInstrument],
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    if stage_triangle(&mut tx, fence, candidate, watermark, profile, positions, absent).await? {
        tx.commit().await?;
        Ok(true)
    } else {
        tx.rollback().await?;
        Ok(false)
    }
}

async fn stage_triangle(tx: &mut Transaction<'_,Postgres>, fence: &WarmupLease, candidate: &ActiveAdaptiveSlot,
    watermark: i64, profile: Option<&ActiveAdaptiveSlot>, positions: &[TrianglePosition<'_>], absent: &[WaitingInstrument])
    -> Result<bool,DbError> {
    let anchor = fence.initialization.anchor_close_unix;
    let scope = scope_keys(&candidate.spec)?;
    let prior = profile.map(|p| p.generation_id);
    if positions.is_empty() || positions.len()+absent.len()!=scope.len() || watermark<anchor || watermark%60!=0 { return Ok(false); }
    if let Some(p) = profile {
        if p.slot_id!=fence.slot_id || p.algorithm_id!=fence.algorithm_id || p.owner_id!=fence.owner_id
            || p.config_revision!=fence.config_revision || p.generation_id==fence.generation_id
            || scope_keys(&p.spec)?!=scope { return Ok(false); }
    } else if watermark!=anchor { return Ok(false); }
    let Some(emit_from) = watermark.checked_add(60) else { return Ok(false) };
    let gap = triangle_gap(&candidate.analytics)?;
    if candidate.analytics != candidate.result["best"]["analytics"]
        || candidate.generation_id != fence.generation_id || candidate.slot_id != fence.slot_id
        || candidate.config_revision != fence.config_revision || candidate.owner_id != fence.owner_id
        || candidate.algorithm_id != fence.algorithm_id || candidate.params != candidate.result["best"]["params"]
        || candidate.spec["direction"] != candidate.direction || anchor.checked_add(60)!=Some(fence.initialization.emit_from_close_unix) {
        return Ok(false);
    }
    let mut readiness = BTreeMap::new();
    for missing in absent {
        let key = &missing.instrument_key;
        if !scope.contains(key) || missing.reason.trim().is_empty() || missing.reason.len()>240
            || missing.reason.chars().any(char::is_control) || readiness.insert(key.clone(),LiveInstrumentReadiness {
                instrument_key:key.clone(),status:"waiting".into(),reason:Some(missing.reason.clone()),
                publication_floor_close_unix:watermark }).is_some() { return Ok(false); }
    }
    let mut ids = BTreeSet::new();
    let mut prepared = BTreeMap::new();
    for &position in positions {
    let TrianglePosition { instrument,source,body,cursor:frontier,replacement } = position;
    if !ids.insert(instrument) || frontier>watermark || replacement.is_some()!=profile.is_some() { return Ok(false); }
    let Ok((detector,last)) = triangle_parts(body,gap,candidate.generation_id,source.canonical_start,frontier) else { return Ok(false) };
    let Some((category,symbol)) = source.instrument.split_once(':') else { return Ok(false) };
    let key = format!("{}/{category}/{symbol}",source.venue);
    if !scope.contains(&key) || readiness.contains_key(&key)
        || body.is_empty() || body.len() > setups_indicators::MAX_CHECKPOINT_BYTES
        || !source.snapshot.starts_with(&format!("ft:{instrument}:"))
        || !valid_triangle_body(&candidate.spec,&candidate.params,source,frontier,detector,&fence.algorithm_id)?
        || frontier < anchor {
        return Ok(false);
    }
    let mut initial = InitialAdaptiveCheckpoint { instrument_key:key.clone(), state:json!({
        "generationId":fence.generation_id,"nextOpenUnix":frontier,"instrumentId":instrument,
        "source":source,"emitFromCloseUnix":emit_from}) };
    let (pending_source,pending_body) = replacement.as_ref().map_or((source,body),|r| (r.anchor_source,r.anchor_body));
    let checkpoint = if let Some(r) = &replacement {
        let old = r.incumbent;
        let Ok((initial_detector,previous)) = triangle_parts(pending_body,gap,candidate.generation_id,pending_source.canonical_start,anchor)
            else { return Ok(false) };
        // Only the candidate's guarded scan can advance its anchor, never the incumbent watermark.
        if r.catch_up_raw.is_some_and(|at| gap.is_none() || at<=anchor || at>frontier)
            || last != r.catch_up_raw.or(previous) || (frontier==anchor && body!=pending_body) {
            return Ok(false);
        }
        if old.cursor != frontier || old.generation_id == fence.generation_id || old.instrument_id != instrument
            || Some(old.generation_id)!=prior || old.watermark>watermark
            || old.source != *source || !compatible_triangle_source(pending_source,source,instrument)
            || !valid_triangle_body(&candidate.spec,&candidate.params,pending_source,anchor,initial_detector,&fence.algorithm_id)? {
            return Ok(false);
        }
        let mut state = json!({"generationId":old.generation_id,"nextOpenUnix":old.cursor,
            "instrumentId":instrument,"source":old.source,"emitFromCloseUnix":old.emit_from});
        // Carry only the unfinished publication barrier, never the incumbent detector or cluster.
        if let Some(target) = old.catch_up_through {
            state["catchUpThrough"] = json!(target);
            initial.state["catchUpThrough"] = json!(target.max(watermark));
        }
        Some(AdaptiveCheckpoint { generation_id:old.generation_id,state })
    } else { None };
    validate_promotion(&[CheckpointExpectation { instrument_key:key.clone(),checkpoint }],frontier,
        std::slice::from_ref(&initial),fence.generation_id,&[],&[])?;
    let waiting = frontier<watermark || initial.state.get("catchUpThrough").is_some();
    readiness.insert(key.clone(),LiveInstrumentReadiness { instrument_key:key.clone(),
        status:if waiting {"waiting"} else {"ready"}.into(),reason:waiting.then(|| "catch_up_pending".into()),
        publication_floor_close_unix:watermark });
    prepared.insert(key,(position,pending_source,pending_body,initial.state));
    }
    if !readiness.values().any(|entry| entry.status=="ready") { return Ok(false); }
    control_timeouts(tx).await?;
    if !lock_pending(tx, fence).await? || sqlx::query("select key from settings where key='live'
        and value->'enabled'='true'::jsonb for share").fetch_optional(&mut **tx).await?.is_none() {
        return Ok(false);
    }
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update").execute(&mut **tx).await?;
    if !pending_control_current(tx, fence).await? || !lease_current(tx, fence).await? {
        return Ok(false);
    }
    let spec = sqlx::query_scalar::<_,Value>("select g.spec from continuous_slots s
        join continuous_generations g on g.id=s.pending_generation_id
        join adaptive_profiles p on p.id=s.id and p.accepted_generation_id=g.id
        where s.id=$1 and s.pending_status='ready' and s.readiness_frontier=$2
          and s.active_generation_id is not distinct from $7::bigint and p.control_revision=$3
          and ($7 is not null or s.live_watermark is null)
          and g.status='completed' and g.accepted and coalesce(g.study_id,(select source_study_id from adaptive_profiles where id=g.slot_id))=$4 and g.result=$5 and g.live_initialization=$6
          and g.slot_id=s.id and g.owner_id=s.owner_id and g.algorithm_id=s.algorithm_id
          and g.live_init_deadline>clock_timestamp() and g.live_readiness='[]'::jsonb
          for update of g")
        .bind(fence.slot_id).bind(watermark).bind(fence.config_revision).bind(candidate.study_id)
        .bind(&candidate.result).bind(json!(fence.initialization)).bind(prior).fetch_optional(&mut **tx).await?;
    if spec.as_ref() != Some(&candidate.spec) { return Ok(false); }
    // Lock complete sets before comparing any payload. Never bulk-load the detector blobs.
    let pending = sqlx::query_scalar::<_,String>("select instrument_key from triangle_pending_checkpoints
        where generation_id=$1 order by instrument_key collate \"C\" limit 1001 for update")
        .bind(fence.generation_id).fetch_all(&mut **tx).await?;
    let active = sqlx::query_scalar::<_,String>("select instrument_key from adaptive_live_checkpoints
        where slot_id=$1 order by instrument_key collate \"C\" limit 1001 for update")
        .bind(fence.slot_id).fetch_all(&mut **tx).await?;
    if pending.iter().ne(prepared.keys()) || active.as_slice()!=if prior.is_some() {pending.as_slice()} else {&[]} { return Ok(false); }
    if let Some(p) = profile {
        let saved = sqlx::query_scalar::<_,Value>("select live_readiness from continuous_generations where id=$1 for update")
            .bind(p.generation_id).fetch_one(&mut **tx).await?;
        let old_watermark = positions[0].replacement.unwrap().incumbent.watermark;
        for missing in absent {
            if !saved.as_array().is_some_and(|entries| entries.iter().any(|entry| entry["instrumentKey"]==missing.instrument_key
                && entry["status"]=="waiting" && entry["publicationFloorCloseUnix"]==old_watermark)) { return Ok(false); }
        }
    }
    for (key,(position,origin,bytes,_)) in &prepared {
        if sqlx::query("select 1 from triangle_pending_checkpoints where generation_id=$1 and instrument_key=$2
            and instrument_id=$3 and source=$4 and cursor_at=$5 and body=$6")
            .bind(fence.generation_id).bind(key).bind(position.instrument).bind(json!(origin)).bind(anchor).bind(*bytes)
            .fetch_optional(&mut **tx).await?.is_none() { return Ok(false); }
        if let (Some(p),Some(r)) = (profile,position.replacement) {
            if sqlx::query("select 1 from triangle_active_checkpoints where slot_id=$1 and instrument_key=$2
                and generation_id=$3 and instrument_id=$4 for update").bind(fence.slot_id).bind(key).bind(prior)
                .bind(position.instrument).fetch_optional(&mut **tx).await?.is_none()
                || read_triangle_position(tx,p,position.instrument,true).await?.as_ref()!=Some(r.incumbent) { return Ok(false); }
        }
    }
    if prior.is_some() && sqlx::query("delete from adaptive_live_checkpoints where slot_id=$1 and generation_id=$2")
        .bind(fence.slot_id).bind(prior).execute(&mut **tx).await?.rows_affected()!=prepared.len() as u64 { return Ok(false); }
    for (key,(position,_,_,state)) in prepared {
    let TrianglePosition { instrument,source,cursor:frontier,body,.. } = position;
    sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,$2,$3,$4)")
        .bind(fence.slot_id).bind(&key).bind(fence.generation_id).bind(state).execute(&mut **tx).await?;
    let moved = sqlx::query("with moved as (delete from triangle_pending_checkpoints where generation_id=$1
        and instrument_id=$2 returning generation_id,instrument_id,instrument_key,source,cursor_at,body)
        insert into triangle_active_checkpoints(slot_id,generation_id,instrument_id,instrument_key,source,cursor_at,body)
        select $3,generation_id,instrument_id,instrument_key,$4,$5,$6 from moved").bind(fence.generation_id).bind(instrument).bind(fence.slot_id)
        .bind(json!(source)).bind(frontier).bind(body)
        .execute(&mut **tx).await?;
    if moved.rows_affected()!=1 { return Ok(false); }
    }
    let readiness: Vec<_> = readiness.into_values().collect();
    sqlx::query("update continuous_generations set live_readiness=$2,live_init_status='active',
        live_init_next_attempt_at=null,live_init_error=null where id=$1")
        .bind(fence.generation_id).bind(json!(readiness)).execute(&mut **tx).await?;
    let switched = sqlx::query("update continuous_slots s set active_generation_id=g.id,pending_generation_id=null,
        pending_status=null,pending_error=null,readiness_frontier=null,live_watermark=$2,status='active',
        mean_expectancy=(g.result->>'meanExpectancy')::double precision,selected_cell=g.result->'selectedCell',updated_at=now()
        from continuous_generations g where s.id=$1 and g.id=$3 and s.pending_generation_id=g.id and s.active_generation_id is not distinct from $4")
        .bind(fence.slot_id).bind(watermark).bind(fence.generation_id).bind(prior).execute(&mut **tx).await?;
    if switched.rows_affected()!=1 || !lease_current(tx,fence).await? { return Ok(false); }
    sqlx::query("update continuous_generations set live_init_deadline=null where id=$1")
        .bind(fence.generation_id).execute(&mut **tx).await?;
    sqlx::query("update adaptive_live_warmup_lane set slot_id=null,generation_id=null,lease_owner=null,lease_until=null where id=1")
        .execute(&mut **tx).await?;
    Ok(true)
}

#[derive(Debug, PartialEq)]
pub struct ActiveTriangleCheckpoint {
    /// Only present between committed, muted catch-up pages.
    pub catch_up_through: Option<i64>,
    pub gap_minutes: Option<i64>,
    pub generation_id: i64,
    pub control_revision: i64,
    pub watermark: i64,
    pub algorithm_id: String,
    pub instrument_id: i64,
    pub source: setups_indicators::Identity,
    pub cursor: i64,
    pub emit_from: i64,
    pub winner: Value,
    pub body: Vec<u8>,
}

/// Only ready positions are eligible for the active writer.
pub async fn read_active_triangle(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    instrument: i64) -> Result<Option<ActiveTriangleCheckpoint>,DbError> {
    read_triangle_position(tx,profile,instrument,false).await
}

pub async fn read_joining_triangle(pool:&PgPool, profile:&ActiveAdaptiveSlot, instrument:i64)
    -> Result<Option<ActiveTriangleCheckpoint>,DbError> {
    let mut tx=pool.begin().await?;
    let head=read_triangle_position(&mut tx,profile,instrument,true).await?;
    tx.commit().await?;
    Ok(head.filter(|h|h.catch_up_through.is_some() || h.cursor<h.watermark))
}

async fn read_triangle_position(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    instrument: i64, include_waiting: bool) -> Result<Option<ActiveTriangleCheckpoint>,DbError> {
    let Some(row) = sqlx::query("select c.state,c.instrument_key,g.live_readiness,s.live_watermark,d.body,
            d.source,d.cursor_at,d.instrument_id,g.live_initialization,g.result->'best'->'params' winner,g.algorithm_id,
            g.result->'best'->'analytics' analytics
            from continuous_slots s join continuous_generations g on g.id=s.active_generation_id
            join adaptive_live_controls p on p.id=s.id and p.desired_running and p.config->'adaptiveEnabled'='true'::jsonb
            join adaptive_live_checkpoints c on c.slot_id=s.id and c.generation_id=g.id
            join triangle_active_checkpoints d on d.slot_id=c.slot_id and d.instrument_key=c.instrument_key and d.generation_id=g.id
            where s.id=$1 and g.id=$2 and d.instrument_id=$3 and g.result=$9
              and s.status='active' and g.live_init_status='active' and g.live_init_deadline is null
              and g.slot_id=s.id and g.owner_id=s.owner_id and g.algorithm_id=s.algorithm_id and g.accepted
              and s.owner_id=$4 and s.algorithm_id=$5 and p.config_revision=$6 and coalesce(g.study_id,(select source_study_id from adaptive_profiles where id=g.slot_id))=$7 and g.spec=$8
              and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb)")
        .bind(profile.slot_id).bind(profile.generation_id).bind(instrument).bind(&profile.owner_id)
        .bind(&profile.algorithm_id).bind(profile.config_revision).bind(profile.study_id).bind(&profile.spec)
        .bind(&profile.result).fetch_optional(&mut **tx).await? else { return Ok(None) };
    let source: setups_indicators::Identity = row.try_get::<sqlx::types::Json<_>,_>("source")?.0;
    let init: LiveInitialization = row.try_get::<sqlx::types::Json<_>,_>("live_initialization")?.0;
    let watermark: i64 = row.try_get("live_watermark")?;
    let cursor: i64 = row.try_get("cursor_at")?;
    let key: String = row.try_get("instrument_key")?;
    let winner: Value = row.try_get("winner")?;
    let scope = scope_keys(&profile.spec)?;
    let readiness = row.try_get::<sqlx::types::Json<Vec<LiveInstrumentReadiness>>,_>("live_readiness")?.0;
    let mut seen = BTreeSet::new();
    for entry in &readiness {
        if !scope.contains(&entry.instrument_key) || !seen.insert(&entry.instrument_key)
            || entry.publication_floor_close_unix<watermark || entry.publication_floor_close_unix%60!=0
            || match entry.status.as_str() {
                "ready"=>entry.reason.is_some(),
                "waiting"=>entry.publication_floor_close_unix!=watermark || entry.reason.as_deref().is_none_or(|s| s.trim().is_empty()), _=>true,
            } { return Err(DbError::Json("invalid triangle readiness".into())); }
    }
    let entry = readiness.iter().find(|r| r.instrument_key==key)
        .ok_or_else(|| DbError::Json("missing triangle readiness".into()))?;
    let ready = entry.status=="ready";
    let emit_from = entry.publication_floor_close_unix.checked_add(60)
        .ok_or_else(|| DbError::Json("invalid triangle publication floor".into()))?;
    let state: Value = row.try_get("state")?;
    let catch_up_through = state["catchUpThrough"].as_i64();
    let mut expected = json!({"generationId":profile.generation_id,"instrumentId":instrument,
        "source":source,"nextOpenUnix":cursor,"emitFromCloseUnix":emit_from});
    if !ready && entry.reason.as_deref()!=Some("catch_up_pending") {
        return Err(DbError::Json("invalid waiting triangle position".into()));
    }
    if let Some(target) = catch_up_through {
        if ready || target<=cursor || target<watermark
            || target%60!=0 || target.checked_add(60).is_none() {
            return Err(DbError::Json("invalid triangle catch-up target".into()));
        }
        expected["catchUpThrough"] = json!(target);
    }
    if init.version != 1 || init.detector_from_open_unix != 0 || init.anchor_close_unix > watermark
        || init.anchor_close_unix < 0 || init.anchor_close_unix % 60 != 0 || watermark % 60 != 0
        || init.anchor_close_unix.checked_add(60) != Some(init.emit_from_close_unix)
        || winner != profile.params || winner != profile.result["best"]["params"]
        || row.try_get::<Value,_>("analytics")? != profile.analytics || profile.analytics != profile.result["best"]["analytics"]
        || profile.spec["algorithmId"] != profile.algorithm_id || profile.spec["direction"] != profile.direction
        || !matches!((profile.algorithm_id.as_str(),profile.direction.as_str()),("triangles_bullish","long") | ("triangles_bearish","short"))
        || !matches!(profile.spec["algorithmVersion"].as_str(), Some("1" | "2")) || !scope.contains(&key) || seen.len()!=scope.len()
        || ready!=(catch_up_through.is_none() && cursor>=entry.publication_floor_close_unix)
        || cursor<=source.canonical_start || (cursor<init.anchor_close_unix && catch_up_through.is_none())
        || key != format!("{}/{}",source.venue,source.instrument.replacen(':',"/",1))
        || state!=expected {
        return Err(DbError::Json("inconsistent active triangle checkpoint".into()));
    }
    let gap_minutes = triangle_gap(&profile.analytics)?;
    if !ready && !include_waiting { return Ok(None); }
    let body: Vec<u8> = row.try_get("body")?;
    triangle_parts(&body,gap_minutes,profile.generation_id,source.canonical_start,cursor)?;
    Ok(Some(ActiveTriangleCheckpoint { catch_up_through,gap_minutes,algorithm_id:row.try_get("algorithm_id")?, instrument_id:row.try_get("instrument_id")?,
        generation_id:profile.generation_id,control_revision:profile.config_revision,watermark,
        source,cursor,emit_from,winner,body }))
}

fn triangle_revision(snapshot: &str, instrument: i64) -> Option<(&str,i64)> {
    if snapshot.len()+20 > 128 || snapshot.chars().any(char::is_control) { return None; }
    let (epoch,rev) = snapshot.strip_prefix(&format!("ft:{instrument}:"))?.rsplit_once(':')?;
    if epoch.is_empty() || rev.len()>19 || !rev.bytes().all(|b| b.is_ascii_digit()) { return None; }
    Some((epoch,rev.parse().ok()?))
}

fn compatible_triangle_source(old: &setups_indicators::Identity, confirmed: &setups_indicators::Identity, id: i64) -> bool {
    let Some((epoch,rev)) = triangle_revision(&old.snapshot,id) else { return false };
    let Some((new_epoch,new_rev)) = triangle_revision(&confirmed.snapshot,id) else { return false };
    epoch == new_epoch && new_rev >= rev && confirmed.instrument == old.instrument && confirmed.venue == old.venue
        && confirmed.source == old.source && confirmed.canonical_start == old.canonical_start && confirmed.timeframe == old.timeframe
}

/// The caller checks the market guard before SQL; only the revision may advance.
#[allow(dead_code)]
async fn advance_triangle_in(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8]) -> Result<bool,DbError> {
    move_triangle_in(tx,profile,old,confirmed,next,bytes,None,None).await
}

/// Commits one signal-free detector page. Signal publication remains behind
/// its separate guarded path and is not reachable through this API.
pub async fn advance_triangle(
    pool: &PgPool,
    profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint,
    confirmed: &setups_indicators::Identity,
    next: i64,
    bytes: &[u8],
) -> Result<bool, DbError> {
    let mut tx = pool.begin().await?;
    if advance_triangle_in(&mut tx, profile, old, confirmed, next, bytes).await? {
        tx.commit().await?;
        Ok(true)
    } else {
        tx.rollback().await?;
        Ok(false)
    }
}

#[cfg(feature = "replay-test-support")]
type TriangleAdvance<'a> = (&'a ActiveTriangleCheckpoint, &'a (i64,Vec<u8>,setups_indicators::Identity),
    Option<&'a setups_detector::triangles::TriangleSetup>);

/// No queue or market reads here. Only a committed pair can be adopted by the caller.
#[cfg(feature = "replay-test-support")]
async fn advance_triangle_pair(conn:&mut sqlx::PgConnection,profile:&ActiveAdaptiveSlot,
    mut pages:[TriangleAdvance<'_>;2],rollback_fixture:bool) -> Result<Result<(),i64>,DbError> {
    use sqlx::Connection;
    let mut remaining = 32 * 1024 * 1024usize;
    for (old,(next,bytes,source),signal) in pages {
        if let Some(raw) = signal {
            // Reserve both copies of raw and the bounded recommendation in setup and outbox.
            let size = serde_json::to_vec(raw).map_err(crate::json_error)?.len()
                .saturating_add(32768).saturating_mul(2);
            if size>remaining { return Ok(Err(old.instrument_id)); }
            remaining-=size;
        }
        let size = old.body.len().saturating_add(bytes.len())
            .saturating_add(serde_json::to_vec(&(&old.source,source,&old.winner)).map_err(crate::json_error)?.len());
        if size>remaining || *next<=old.cursor || old.catch_up_through.is_some()
            || old.generation_id!=profile.generation_id || old.control_revision!=profile.config_revision {
            return Ok(Err(old.instrument_id));
        }
        remaining-=size;
    }
    pages.sort_unstable_by(|(a,..),(b,..)| (&a.source.venue,&a.source.instrument).cmp(&(&b.source.venue,&b.source.instrument)));
    let [(a,..),(b,..)] = pages;
    if a.instrument_id==b.instrument_id || (a.source.venue==b.source.venue && a.source.instrument==b.source.instrument) {
        return Ok(Err(b.instrument_id));
    }
    tokio::time::timeout(std::time::Duration::from_secs(3),async {
        let mut tx = conn.begin().await?;
        for (old,(next,bytes,source),signal) in pages {
            let advanced = match signal {
                Some(raw) => publish_triangle_in(&mut tx,profile,old,source,*next,bytes,raw).await?,
                None => advance_triangle_in(&mut tx,profile,old,source,*next,bytes).await?,
            };
            if !advanced {
                tx.rollback().await?;
                return Ok(Err(old.instrument_id));
            }
        }
        // Simulate either outcome at the ACK boundary after both writes succeeded.
        if rollback_fixture { tx.rollback().await?; } else { tx.commit().await?; }
        Ok(Ok(()))
    }).await.map_err(|_| DbError::Sqlx(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into())))?
}

/// A muted join can only move a waiting member. Persist the paired cursor and
/// checkpoint on every page, raising the publication floor on the final CAS.
pub async fn join_triangle_page(pool:&PgPool, profile:&ActiveAdaptiveSlot, old:&ActiveTriangleCheckpoint,
    through:i64, page:&(i64,Vec<u8>,setups_indicators::Identity,Option<i64>)) -> Result<bool,DbError> {
    let mut tx=pool.begin().await?;
    let (next,bytes,source,raw)=page;
    if move_triangle_in(&mut tx,profile,old,source,*next,bytes,*raw,Some(through)).await? {
        tx.commit().await?;
        Ok(true)
    } else {
        tx.rollback().await?;
        Ok(false)
    }
}

async fn move_triangle_in(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8], raw: Option<i64>,
    join_through: Option<i64>) -> Result<bool,DbError> {
    let joining = join_through.is_some();
    let absent = old.body.is_empty();
    if absent && (!joining || old.catch_up_through!=join_through || old.cursor!=old.source.canonical_start
        || old.cursor%60!=0 || old.instrument_id<=0 || old.source.source!="closed" || old.source.timeframe!=setups_indicators::Timeframe::MINUTE
        || old.watermark.checked_add(60)!=Some(old.emit_from)) { return Ok(false); }
    if let Some(target) = join_through {
        if target<old.watermark || target%60!=0 || target.checked_add(60).is_none()
            || old.catch_up_through.map_or(old.cursor>=old.watermark,|saved| target<saved)
            || next!=target.min(old.cursor.saturating_add(1000*60))
            || raw.is_some_and(|at| old.gap_minutes.is_none() || at<=old.cursor || at>next) {
            return Ok(false);
        }
    }
    let gap = triangle_gap(&profile.analytics)?;
    let parts = |body,at| triangle_parts(body,gap,old.generation_id,old.source.canonical_start,at);
    let Ok((detector,last)) = parts(bytes,next) else { return Ok(false) };
    let before = if absent { None } else {
        let Ok((_,last)) = parts(&old.body,old.cursor) else { return Ok(false) };
        last
    };
    if old.gap_minutes!=gap || (gap.is_some() && last!=raw.or(before)) { return Ok(false); }
    if old.cursor < 0 || next <= old.cursor || next % 60 != 0 || next-old.cursor > 1000*60
        || !compatible_triangle_source(&old.source,confirmed,old.instrument_id)
        || old.generation_id != profile.generation_id || old.control_revision != profile.config_revision
        || old.winner != profile.params || old.algorithm_id != profile.algorithm_id
        || bytes.len() > setups_indicators::MAX_CHECKPOINT_BYTES
        || !valid_triangle_body(&profile.spec,&old.winner,confirmed,next,detector,&old.algorithm_id)? {
        return Ok(false);
    }
    control_timeouts(tx).await?;
    owner_lock(tx,&profile.owner_id).await?;
    // Lock controls before the slot and both cursor rows; re-read after any lock wait.
    if sqlx::query("select id from adaptive_live_controls where id=$1 and desired_running
        and config_revision=$2 and config->'adaptiveEnabled'='true'::jsonb for share")
        .bind(profile.slot_id).bind(profile.config_revision).fetch_optional(&mut **tx).await?.is_none()
        || sqlx::query("select key from settings where key='live' and value->'enabled'='true'::jsonb for share")
            .fetch_optional(&mut **tx).await?.is_none() { return Ok(false); }
    let pending = join_through.filter(|&target| next<target);
    let key = format!("{}/{}",old.source.venue,old.source.instrument.replacen(':',"/",1));
    let waiting_reason = if !absent { "catch_up_pending" }
        else if profile.live_readiness.iter().any(|r|r.instrument_key==key && r.status=="waiting" && r.reason.as_deref()==Some("not_listed")) {
            "not_listed"
        } else { "no_data" };
    if absent {
        // Lock the generation before testing absence. A ready sibling validates the whole
        // active scope through the same reader as an ordinary page, without advancing it.
        let Some(peer) = sqlx::query_scalar::<_,i64>("select d.instrument_id from continuous_slots s
            join continuous_generations g on g.id=s.active_generation_id
            join triangle_active_checkpoints d on d.slot_id=s.id and d.generation_id=g.id
            where s.id=$1 and g.id=$2 and s.live_watermark=$3 and g.live_readiness @> jsonb_build_array(
                jsonb_build_object('instrumentKey',$4::text,'status','waiting','reason',$6::text),
                jsonb_build_object('instrumentKey',d.instrument_key,'status','ready'))
            and not exists(select 1 from triangle_active_checkpoints where slot_id=s.id and instrument_id=$5)
            limit 1 for update of s,g")
            .bind(profile.slot_id).bind(old.generation_id).bind(old.watermark).bind(&key).bind(old.instrument_id).bind(waiting_reason)
            .fetch_optional(&mut **tx).await? else { return Ok(false) };
        if read_active_triangle(tx,profile,peer).await?.is_none() { return Ok(false); }
        let mut state = json!({"generationId":old.generation_id,"instrumentId":old.instrument_id,
            "source":confirmed,"nextOpenUnix":next,"emitFromCloseUnix":if pending.is_some() {old.emit_from} else {next+60}});
        if let Some(target) = pending { state["catchUpThrough"]=json!(target); }
        let inserted = sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state)
            values($1,$2,$3,$4) on conflict(slot_id,instrument_key) do nothing")
            .bind(profile.slot_id).bind(&key).bind(old.generation_id).bind(state).execute(&mut **tx).await?;
        if inserted.rows_affected()!=1 { return Ok(false); }
        sqlx::query("insert into triangle_active_checkpoints(slot_id,instrument_key,generation_id,instrument_id,source,cursor_at,body)
            values($1,$2,$3,$4,$5,$6,$7)")
            .bind(profile.slot_id).bind(&key).bind(old.generation_id).bind(old.instrument_id).bind(json!(confirmed))
            .bind(next).bind(bytes).execute(&mut **tx).await?;
    } else if sqlx::query("select s.id from continuous_slots s join continuous_generations g on g.id=s.active_generation_id
        join adaptive_live_checkpoints c on c.slot_id=s.id and c.generation_id=g.id
        join triangle_active_checkpoints d on d.slot_id=s.id and d.generation_id=g.id and d.instrument_key=c.instrument_key
        where s.id=$1 and g.id=$2 and d.instrument_id=$3 and g.result=$4 for update of s,g,c,d")
        .bind(profile.slot_id).bind(old.generation_id).bind(old.instrument_id).bind(&profile.result)
        .fetch_optional(&mut **tx).await?.is_none()
        || read_triangle_position(tx,profile,old.instrument_id,joining).await?.as_ref() != Some(old) { return Ok(false); }
    let emit_from = if absent || join_through==Some(next) {
        // Full readiness and the exact predecessor were checked under the generation lock.
        let changed = sqlx::query("update continuous_generations g set live_readiness=
            jsonb_set(g.live_readiness,array[(r.ord-1)::text],r.entry || $3::jsonb)
            from (select entry,ord from continuous_generations,
                jsonb_array_elements(live_readiness) with ordinality as x(entry,ord)
                where id=$1 and entry->>'instrumentKey'=$2 and entry->>'status'='waiting'
                and entry->>'reason'=$4) r where g.id=$1")
            .bind(old.generation_id).bind(key).bind(if pending.is_some() {json!({"reason":"catch_up_pending"})}
                else {json!({"status":"ready","reason":null,"publicationFloorCloseUnix":next})})
            .bind(waiting_reason).execute(&mut **tx).await?;
        if changed.rows_affected()!=1 { return Err(DbError::Json("triangle readiness CAS lost".into())); }
        if absent { return Ok(true); }
        next+60
    } else { old.emit_from };
    let updated = sqlx::query_scalar::<_,i64>("with moved as (
        update triangle_active_checkpoints set cursor_at=$4,body=$5,source=$9 where slot_id=$1 and generation_id=$2
        and instrument_id=$3 and cursor_at=$6 and body=$7 and source=$8 returning instrument_key
    ) update adaptive_live_checkpoints c set state=(state-'catchUpThrough') || jsonb_build_object('nextOpenUnix',$4::bigint,'source',$9::jsonb,'emitFromCloseUnix',$10::bigint)
        || jsonb_strip_nulls(jsonb_build_object('catchUpThrough',$11::bigint)),updated_at=now()
        from moved where c.slot_id=$1 and c.generation_id=$2 and c.instrument_key=moved.instrument_key returning c.slot_id")
        .bind(profile.slot_id).bind(old.generation_id).bind(old.instrument_id).bind(next).bind(bytes)
        .bind(old.cursor).bind(&old.body).bind(json!(old.source)).bind(json!(confirmed)).bind(emit_from).bind(pending).fetch_one(&mut **tx).await?;
    Ok(updated == profile.slot_id)
}

#[cfg(feature = "replay-test-support")]
pub async fn rollback_triangle_advance(pool: &PgPool, fence: &WarmupLease, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, next: i64, bytes: &[u8]) -> Result<ActiveTriangleCheckpoint,DbError> {
    let mut tx = pool.begin().await?;
    assert!(stage_first_triangle(&mut tx,fence,profile,old.instrument_id,&old.source,&old.body).await?);
    assert!(!advance_triangle_in(&mut tx,profile,old,&old.source,old.cursor,bytes).await?);
    assert!(!advance_triangle_in(&mut tx,profile,old,&old.source,next,&old.body).await?);
    let mut wrong = read_active_triangle(&mut tx,profile,old.instrument_id).await?.unwrap();
    wrong.body[0] ^= 1;
    assert!(!advance_triangle_in(&mut tx,profile,&wrong,&old.source,next,bytes).await?);
    drop(wrong);
    assert!(advance_triangle_in(&mut tx,profile,old,&old.source,next,bytes).await?);
    assert!(!advance_triangle_in(&mut tx,profile,old,&old.source,next,bytes).await?);
    let saved = read_active_triangle(&mut tx,profile,old.instrument_id).await?.unwrap();
    assert_eq!(saved.body,bytes);
    assert_eq!((saved.cursor,saved.watermark,saved.emit_from),(next,old.watermark,old.emit_from));
    tx.rollback().await?;
    Ok(saved)
}

pub(super) fn validate_triangle_objective(request: &Value, best: &Value, cell: &Value, manual: bool,
    r: &setups_domain::AdaptiveRecommendationSnapshot) -> Result<(),DbError> {
    use setups_domain::{expectancy::ExpectancyObjective,forecast::ForecastRecipe,trend::{TrendMode,TrendBendDays,TrendBlendLambda}};
    #[derive(serde::Deserialize)]
    #[serde(rename_all="camelCase")]
    struct Objective {
        #[serde(default)] trend_mode: TrendMode,
        #[serde(default)] trend_bend_days: TrendBendDays,
        #[serde(default)] trend_blend_lambda: TrendBlendLambda,
        forecast: Option<ForecastRecipe>,
        #[serde(default)] min_forecast_expectancy: f64,
    }
    let invalid = || DbError::Json("inconsistent triangle objective".into());
    let spec = Objective::deserialize(request).map_err(crate::json_error)?;
    let winner = Objective::deserialize(best).map_err(crate::json_error)?;
    let objective = ExpectancyObjective::from_recommendation(r).map_err(|_| invalid())?;
    let search = r.search_forecast;
    let blend = search.and_then(|s| s.blend);
    let matches = |key: &str, expected: Option<f64>| match expected {
        Some(x) => cell[key].as_f64()==Some(x), None => cell[key].is_null(),
    };
    if spec.trend_mode != objective.trend_mode || winner.trend_mode != objective.trend_mode
        || spec.forecast != r.forecast || winner.forecast != r.forecast
        || winner.trend_bend_days != objective.trend_bend_days || winner.trend_blend_lambda != objective.trend_blend_lambda
        || (search.is_some() && r.forecast.is_none() && spec.trend_bend_days != objective.trend_bend_days)
        || (blend.is_some() && spec.trend_blend_lambda != objective.trend_blend_lambda)
        || !(0.0..=100.0).contains(&spec.min_forecast_expectancy)
        || !matches("meanR",Some(r.mean_r)) || !matches("forecastR",search.map(|s| s.cell_r))
        || !matches("forecastMatrixR",search.map(|s| s.matrix_r)) || !matches("blendR",blend.map(|s| s.cell_r))
        || !matches("blendMatrixR",blend.map(|s| s.matrix_r))
        || (r.forecast.is_some() && best["observationCutoff"] != r.provenance.observation_cutoff)
        || best["partial"] == true {
        return Err(invalid());
    }
    if let Some(s) = search {
        let score = blend.map_or(s.matrix_r,|b| b.matrix_r);
        if (!manual && score <= spec.min_forecast_expectancy) || best["score"].as_f64()!=Some(score)
            || best["meanScore"].as_f64()!=Some(r.mean_r) || best["support"]["score"].as_f64()!=Some(score)
            || blend.is_some_and(|b| b.lambda.combine(r.raw_r,s.cell_r)!=b.cell_r) {
            return Err(invalid());
        }
        // Check the frozen pair, never rank the matrix again. Legacy forecast stores F only in riskExpectancy.
        let matrix = best["matrix"].as_array().filter(|m| m.len()<=4096).ok_or_else(invalid)?;
        let mut pairs = matrix.iter().filter(|c| c["tpPct"].as_f64()==Some(r.tp_pct) && c["slPct"].as_f64()==Some(r.sl_pct));
        let pair = pairs.next().ok_or_else(invalid)?;
        if pairs.next().is_some() || pair["meanRiskExpectancy"].as_f64()!=Some(r.raw_r)
            || pair["riskExpectancy"].as_f64()!=Some(blend.map_or(s.cell_r,|b| b.cell_r))
            || ((blend.is_some() || r.forecast.is_some() || !pair["forecastRiskExpectancy"].is_null())
                && pair["forecastRiskExpectancy"].as_f64()!=Some(s.cell_r)) {
            return Err(invalid());
        }
    } else if !best["meanScore"].is_null() || best.get("score").is_some_and(|v| v.as_f64()!=Some(r.mean_r))
        || best["matrix"].as_array().is_some_and(|m| m.iter().any(|c|
        !c["meanRiskExpectancy"].is_null() || !c["forecastRiskExpectancy"].is_null())) { return Err(invalid()); }
    Ok(())
}

fn triangle_recommendation(p: &ActiveAdaptiveSlot, old: &ActiveTriangleCheckpoint, next: i64,
    signal: &setups_detector::triangles::TriangleSetup) -> Result<Value,DbError> {
    let r: setups_domain::AdaptiveRecommendationSnapshot = serde_json::from_value(p.result["recommendation"].clone())
        .map_err(crate::json_error)?;
    let origin = &r.provenance;
    let cell = &p.selected_cell;
    let analytics = &p.analytics;
    let close = signal.close_time_unix;
    let mut expected = setups_detector::triangles::signal_at_close(signal.signal_mode,close,signal.close_price,&signal.figure)
        .ok_or_else(|| DbError::Json("invalid triangle event".into()))?;
    if origin.algorithm_version == "2" {
        let quality = signal.quality.filter(|&q| q<=100 && p.params["minQuality"].as_u64().is_some_and(|min| u64::from(q)>=min))
            .ok_or_else(|| DbError::Json("invalid triangle quality".into()))?;
        expected.quality = Some(quality);
    }
    if p.generation_id != old.generation_id || p.algorithm_id != old.algorithm_id || old.winner != p.params
        || p.params != p.result["best"]["params"] || analytics != &p.result["best"]["analytics"]
        || cell != &p.result["selectedCell"] || p.result["meanExpectancy"].as_f64() != Some(r.mean_r)
        || p.mean_expectancy != r.mean_r || origin.algorithm_id != p.algorithm_id
        || p.spec["algorithmVersion"] != origin.algorithm_version || p.spec["seed"] != origin.seed
        || p.spec["fromUnix"] != origin.from_unix || p.spec["toUnix"] != origin.to_unix
        || origin.from_unix >= origin.to_unix || origin.snapshot_hash.is_empty() || origin.optimizer_version.is_empty()
        || origin.captured_at.is_empty() || origin.observation_cutoff > close
        || json!(r.direction) != p.direction || signal.direction != r.direction
        || json!(signal.signal_mode) != p.params["signalMode"]
        || signal.open_time_unix < old.cursor || signal.open_time_unix.checked_add(60) != Some(close)
        || close % 60 != 0 || close < old.emit_from || close > next
        || &expected != signal
        || cell["tpPct"].as_f64()!=Some(r.tp_pct) || cell["slPct"].as_f64()!=Some(r.sl_pct)
        || cell["rawR"].as_f64()!=Some(r.raw_r) || cell["robustScore"].as_f64()!=Some(r.robust_score)
        || !(0.0 < r.tp_pct && r.tp_pct <= 100.0 && 0.0 < r.sl_pct && r.sl_pct <= 100.0)
        || analytics["timeShiftMinutes"] != r.time_shift_minutes || !(0..=43200).contains(&r.time_shift_minutes)
        || analytics["priceChangePct"].as_f64()!=r.price_change_pct || r.price_change_pct.is_some_and(|x| !(-100.0..=1000.0).contains(&x))
        || analytics["clusterEnabled"] != r.cluster_enabled || triangle_gap(analytics)? != r.cluster_gap_minutes
        || old.gap_minutes != r.cluster_gap_minutes || (r.cluster_enabled && p.spec["setupMaturity"].as_f64()!=Some(0.0)) {
        return Err(DbError::Json("inconsistent or unsupported triangle recommendation".into()));
    }
    validate_triangle_objective(&p.spec, &p.result["best"], cell, p.manual, &r)?;
    let entry = close.checked_add(r.time_shift_minutes*60).ok_or_else(|| DbError::Json("triangle entry overflow".into()))?;
    let mut value = serde_json::to_value(r).map_err(crate::json_error)?;
    value["params"] = p.params.clone();
    value["ownerId"] = json!(p.owner_id);
    value["slotId"] = json!(p.slot_id);
    value["generationId"] = json!(p.generation_id);
    value["studyId"] = json!(p.study_id);
    value["externalName"] = json!(p.external_name);
    value["rawSignalAt"] = json!(close);
    value["recommendedEntryAt"] = json!(entry);
    Ok(value)
}

pub const MAX_TRIANGLE_PAGE_RAWS: usize = 64;

/// A directional stream emits at most one figure per frame and close, in winner order.
pub fn validate_triangle_order(winner: &Value, signals: &[setups_detector::triangles::TriangleSetup]) -> Result<(),DbError> {
    validate_versioned_triangle_order(winner,signals,"1")
}

pub fn validate_versioned_triangle_order(winner: &Value, signals: &[setups_detector::triangles::TriangleSetup], version: &str) -> Result<(),DbError> {
    let invalid = || DbError::Json("invalid triangle figure identity or detector order".into());
    let prefixes = match version {
        "1" => ["tri:v1","tri:confirmed:v1"],
        "2" => ["tri:v2","tri:confirmed:v2"],
        _ => return Err(invalid()),
    };
    let frames = winner["timeframes"].as_array().ok_or_else(invalid)?;
    let mut previous = None;
    let mut ids = BTreeSet::new();
    for signal in signals {
        let f = &signal.figure;
        let rank = frames.iter().position(|tf| tf==&f.timeframe).ok_or_else(invalid)?;
        let key = (signal.close_time_unix,rank);
        if previous.is_some_and(|p| p>key || (p==key && version=="1")) || !ids.insert(&f.id)
            || !prefixes.iter().any(|prefix|
                f.id==format!("{prefix}:{}:{}:{}",f.timeframe,f.start_at,f.available_at)) {
            return Err(invalid());
        }
        previous = Some(key);
    }
    Ok(())
}

#[cfg(feature = "replay-test-support")]
async fn publish_triangle_in(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8],
    signal: &setups_detector::triangles::TriangleSetup)
    -> Result<bool,DbError> {
    publish_triangle_page_in(tx,profile,old,confirmed,next,bytes,std::slice::from_ref(signal)).await
}

/// Validate the whole guarded page before its sole CAS. Roll back the transaction on any error.
#[allow(dead_code)]
async fn publish_triangle_page_in(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8],
    signals: &[setups_detector::triangles::TriangleSetup]) -> Result<bool,DbError> {
    if signals.is_empty() || signals.len()>MAX_TRIANGLE_PAGE_RAWS {
        return Err(DbError::Json("invalid triangle page size".into()));
    }
    let version = profile.spec["algorithmVersion"].as_str().ok_or_else(|| DbError::Json("missing triangle version".into()))?;
    validate_versioned_triangle_order(&old.winner,signals,version)?;
    let gap = old.gap_minutes;
    let (_,last) = triangle_parts(&old.body,gap,old.generation_id,old.source.canonical_start,old.cursor)?;
    let mut cluster = gap.map(|g| setups_analytics::CausalCluster::new(g*60,last)).transpose()
        .map_err(|e| DbError::Json(e.to_string()))?;
    let mut selected = Vec::with_capacity(signals.len());
    for signal in signals {
        let recommendation = triangle_recommendation(profile,old,next,signal)?;
        if let Some(state) = &mut cluster && !observe_triangle_close(state,signal.close_time_unix)? { continue; }
        if serde_json::to_vec(&recommendation).map_err(crate::json_error)?.len()>32768 {
            return Err(DbError::Json("oversized triangle recommendation".into()));
        }
        selected.push((signal,recommendation));
    }
    let raw = signals.last().map(|s| s.close_time_unix);
    if !move_triangle_in(tx,profile,old,confirmed,next,bytes,raw,None).await? { return Ok(false); }
    for (signal,recommendation) in selected {
        insert_triangle_in(tx,profile,old,next,signal,recommendation).await?;
    }
    Ok(true)
}

/// Atomically advances one validated page and persists its selected signals.
/// A stale guard or any validation/write error leaves the checkpoint, setups,
/// and notification outbox unchanged.
pub async fn publish_triangle_page(pool: &PgPool, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8],
    signals: &[setups_detector::triangles::TriangleSetup]) -> Result<bool,DbError> {
    let mut tx = pool.begin().await?;
    match publish_triangle_page_in(&mut tx,profile,old,confirmed,next,bytes,signals).await {
        Ok(true) => {
            tx.commit().await?;
            Ok(true)
        }
        Ok(false) => {
            tx.rollback().await?;
            Ok(false)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

/// Only for validated detector order. A tie cannot replace a suppressed representative.
pub fn observe_triangle_close(state: &mut setups_analytics::CausalCluster, close: i64) -> Result<bool,DbError> {
    if state.last_raw_close_unix()==Some(close) { return Ok(false); }
    state.observe_raw(close).map_err(|e| DbError::Json(e.to_string()))
}

async fn insert_triangle_in(tx: &mut Transaction<'_,Postgres>, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, next: i64, signal: &setups_detector::triangles::TriangleSetup,
    recommendation: Value) -> Result<(),DbError> {
    let (category,symbol) = old.source.instrument.split_once(':').ok_or_else(|| DbError::Json("triangle instrument".into()))?;
    let close = signal.close_time_unix;
    let expiry = super::outbox::notification_expiry(tx,close).await?;
    let payload = json!({"instrument":{"exchange":old.source.venue,"category":category,"symbol":symbol},
        "raw":signal,"recommendation":recommendation,"externalName":profile.external_name,
        "chartPresentation":super::outbox::OBSERVED_CHART_PRESENTATION});
    let id: i32 = sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,
        algorithm_version,params,open_time,close_time,close_price,details,adaptive_slot_id,adaptive_generation_id,
        recommendation,external_name) select $1,$2,$3,g.algorithm_id,g.spec->>'algorithmVersion',$4,to_timestamp($5),
        to_timestamp($6),$7,$8,g.slot_id,g.id,$9,$10 from continuous_generations g where g.id=$11
        and g.observation_cutoff=$12 and to_timestamp($13)<=clock_timestamp() returning id")
        .bind(&old.source.venue).bind(category).bind(symbol).bind(&old.winner)
        .bind(signal.open_time_unix as f64).bind(close as f64).bind(signal.close_price.to_string())
        .bind(json!(signal)).bind(&recommendation).bind(&profile.external_name).bind(old.generation_id)
        .bind(recommendation["provenance"]["observationCutoff"].as_i64()).bind(next as f64).fetch_one(&mut **tx).await?;
    sqlx::query("insert into adaptive_notification_outbox(setup_id,owner_id,algorithm_id,slot_id,
        generation_id,config_revision,raw_close_unix,expires_at,payload) values($1,$2,$3,$4,$5,$6,$7,to_timestamp($8),$9)")
        .bind(id).bind(&profile.owner_id).bind(&profile.algorithm_id).bind(profile.slot_id).bind(old.generation_id)
        .bind(old.control_revision).bind(close).bind(expiry as f64).bind(&payload).execute(&mut **tx).await?;
    crate::telegram::enqueue(tx,crate::telegram::Enqueue{setup_id:id,owner_id:&profile.owner_id,algorithm_id:&profile.algorithm_id,
        slot_id:Some(profile.slot_id),generation_id:Some(old.generation_id),config_revision:Some(old.control_revision),fixed_config:None,
        raw_close_unix:close,expires_at_unix:expiry,payload:&payload}).await?;
    Ok(())
}

#[cfg(feature = "replay-test-support")]
pub async fn triangle_page_fixture(pool: &PgPool, database: &str, profile: &ActiveAdaptiveSlot,
    lease: &WarmupLease, anchor: &ActiveTriangleCheckpoint, old: &ActiveTriangleCheckpoint,
    confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8], signals: &[setups_detector::triangles::TriangleSetup])
    -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut writer = pool.acquire().await?;
    triangle_fixture_pid(&mut writer,database).await?;
    let mut tx = writer.begin().await?;
    assert!(stage_first_triangle(&mut tx,lease,profile,anchor.instrument_id,&anchor.source,&anchor.body).await?);
    if old!=anchor { assert!(advance_triangle_in(&mut tx,profile,anchor,&old.source,old.cursor,&old.body).await?); }
    tx.commit().await?;
    let counts = async || sqlx::query_as::<_,(i64,i64,i64,i64)>("select
        (select count(*) from live_setups where adaptive_slot_id=$1),
        (select count(*) from adaptive_notification_outbox where slot_id=$1),pending_jobs::bigint,pending_bytes::bigint
        from adaptive_notification_budget where id=1").bind(profile.slot_id).fetch_one(pool).await;
    let baseline = counts().await?;
    assert_eq!((baseline.0,baseline.1),(0,0));
    let mut tx = writer.begin().await?;
    let tied = signals.len()==2;
    if tied && let Some(gap) = old.gap_minutes {
        let close = signals[0].close_time_unix;
        let mut state = setups_analytics::CausalCluster::new(gap*60,Some(close-gap*60)).unwrap();
        for signal in signals { assert!(!observe_triangle_close(&mut state,signal.close_time_unix)?); }
        assert_eq!(state.last_raw_close_unix(),Some(close));
    }
    let mut duplicate = signals.to_vec();
    duplicate[1] = signals[0].clone();
    let mut invalid = signals.to_vec();
    invalid.last_mut().unwrap().open_time_unix += 60;
    let mut foreign = signals.to_vec();
    let figure = &mut foreign[1].figure;
    figure.timeframe = "15m".into();
    figure.id = format!("tri:v1:15m:{}:{}",figure.start_at,figure.available_at);
    let mut repeated_id = signals.to_vec();
    repeated_id[1].figure.id = signals[0].figure.id.clone();
    for bad in [duplicate,invalid,foreign,repeated_id,signals.iter().rev().cloned().collect(),vec![signals[0].clone();MAX_TRIANGLE_PAGE_RAWS+1]] {
        assert!(matches!(publish_triangle_page_in(&mut tx,profile,old,confirmed,next,bytes,&bad).await,Err(DbError::Json(_))));
        assert_eq!(read_active_triangle(&mut tx,profile,old.instrument_id).await?.as_ref(),Some(old));
    }
    tx.commit().await?;
    let expected = match old.gap_minutes {
        None=>signals, Some(14) if tied=>&signals[..1], Some(14)=>&signals[1..], Some(16)=>&signals[3..],_=>unreachable!()
    };
    if !expected.is_empty() {
        // Fail the last fresh outbox insert after the preceding fresh row and its budget update.
        let mut tx = writer.begin().await?;
        let frame = match expected.last().unwrap().figure.timeframe.as_str() {
            "1m"=>"1m", "5m"=>"5m", _=>panic!("unexpected fixture frame"),
        };
        sqlx::query(&format!("alter table adaptive_notification_outbox add constraint triangle_page_failure
            check (payload #>> '{{raw,figure,timeframe}}' <> '{frame}' or raw_close_unix <> {}) not valid",
            expected.last().unwrap().close_time_unix)).execute(&mut *tx).await?;
        let DbError::Sqlx(err) = publish_triangle_page_in(&mut tx,profile,old,confirmed,next,bytes,signals).await.unwrap_err()
            else { panic!("expected last outbox constraint") };
        assert_eq!(err.as_database_error().and_then(|e| e.constraint()),Some("triangle_page_failure"));
        tx.rollback().await?;
    }
    for rollback in [true,false] {
        assert_eq!(counts().await?,baseline);
        let mut tx = writer.begin().await?;
        assert_eq!(read_active_triangle(&mut tx,profile,old.instrument_id).await?.as_ref(),Some(old));
        assert!(publish_triangle_page_in(&mut tx,profile,old,confirmed,next,bytes,signals).await?);
        assert_eq!(counts().await?,baseline);
        if rollback { tx.rollback().await?; } else { tx.commit().await?; }
    }
    let mut tx = writer.begin().await?;
    assert!(!publish_triangle_page_in(&mut tx,profile,old,confirmed,next,bytes,signals).await?);
    let saved = read_active_triangle(&mut tx,profile,old.instrument_id).await?.unwrap();
    assert_eq!((&saved.source,saved.cursor,saved.body.as_slice()),(confirmed,next,bytes));
    let rows = sqlx::query_as::<_,(Value,Value,String,Option<i64>,Option<Value>,Option<i64>)>("select l.details,l.recommendation,
        l.notification_delivery_status,o.raw_close_unix,o.payload,extract(epoch from o.expires_at)::bigint
        from live_setups l left join adaptive_notification_outbox o on o.setup_id=l.id
        where l.adaptive_slot_id=$1 order by l.close_time,l.id").bind(profile.slot_id).fetch_all(&mut *tx).await?;
    assert_eq!(rows.len(),expected.len());
    for ((details,recommendation,status,queued,payload,expiry),signal) in rows.into_iter().zip(expected) {
        let close = signal.close_time_unix;
        assert_eq!(details,json!(signal));
        assert_eq!(recommendation,triangle_recommendation(profile,old,next,signal)?);
        if !tied && close==signals[0].close_time_unix {
            assert_eq!(status,"expired");
            assert!(queued.is_none() && payload.is_none() && expiry.is_none());
        } else {
            assert_eq!(status,"pending");
            assert_eq!((queued,expiry),(Some(close),Some(close+1500)));
            let payload = payload.unwrap();
            assert_eq!(payload["raw"],details);
            assert_eq!(payload["recommendation"],recommendation);
        }
    }
    if tied {
        let err = insert_triangle_in(&mut tx,profile,old,next,&signals[0],triangle_recommendation(profile,old,next,&signals[0])?).await.unwrap_err();
        let DbError::Sqlx(err) = err else { panic!("expected duplicate figure") };
        assert_eq!(err.as_database_error().and_then(|e| e.constraint()),Some("live_setups_adaptive_triangle_identity_unique"));
    }
    tx.rollback().await?;
    let after = counts().await?;
    let jobs = if tied { expected.len() as i64 } else if expected.is_empty() { 0 } else { 2 };
    assert_eq!((after.0,after.1,after.2),(expected.len() as i64,jobs,baseline.2+jobs));
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
pub async fn cluster_triangle_fixture(pool: &PgPool, database: &str, profile: &ActiveAdaptiveSlot,
    init: Option<(&WarmupLease,&ActiveTriangleCheckpoint)>, old: &ActiveTriangleCheckpoint,
    confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8], signal: &setups_detector::triangles::TriangleSetup,
    published: i64) -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut writer = pool.acquire().await?;
    triangle_fixture_pid(&mut writer,database).await?;
    if let Some((lease,anchor)) = init {
        let mut tx = writer.begin().await?;
        assert!(stage_first_triangle(&mut tx,lease,profile,anchor.instrument_id,&anchor.source,&anchor.body).await?);
        assert!(advance_triangle_in(&mut tx,profile,anchor,&old.source,old.cursor,&old.body).await?);
        tx.commit().await?;
    }
    let counts = async || sqlx::query_as::<_,(i64,i64)>("select
        (select count(*) from live_setups where adaptive_slot_id=$1),
        (select count(*) from adaptive_notification_outbox where slot_id=$1)")
        .bind(profile.slot_id).fetch_one(pool).await;
    let before = counts().await?;
    for rollback in [true,false] {
        let mut tx = writer.begin().await?;
        assert_eq!(read_active_triangle(&mut tx,profile,old.instrument_id).await?.as_ref(),Some(old));
        assert!(!advance_triangle_in(&mut tx,profile,old,confirmed,next,bytes).await?);
        let mut corrupt = bytes.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        assert!(!publish_triangle_in(&mut tx,profile,old,confirmed,next,&corrupt,signal).await?);
        assert!(publish_triangle_in(&mut tx,profile,old,confirmed,next,bytes,signal).await?);
        if rollback { tx.rollback().await?; assert_eq!(counts().await?,before); } else { tx.commit().await?; }
    }
    let mut tx = writer.begin().await?;
    assert!(!publish_triangle_in(&mut tx,profile,old,confirmed,next,bytes,signal).await?);
    let saved = read_active_triangle(&mut tx,profile,old.instrument_id).await?.unwrap();
    tx.rollback().await?;
    assert_eq!(saved.body,bytes);
    assert_eq!(saved.cursor,next);
    assert_eq!(counts().await?,(published,published));
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
pub async fn rollback_triangle_publication(pool: &PgPool, fence: &WarmupLease, profile: &ActiveAdaptiveSlot,
    anchor: &ActiveTriangleCheckpoint, old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8],
    signal: &setups_detector::triangles::TriangleSetup) -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    use setups_domain::RecommendationDirection;

    async fn counts(conn: &mut sqlx::PgConnection, slot: i64) -> Result<(i64,i64,i64,i64),DbError> {
        Ok(sqlx::query_as("select (select count(*) from live_setups where adaptive_slot_id=$1),
            (select count(*) from adaptive_notification_outbox where slot_id=$1),pending_jobs::bigint,pending_bytes::bigint
            from adaptive_notification_budget where id=1").bind(slot).fetch_one(conn).await?)
    }

    let (category,symbol) = old.source.instrument.split_once(':').expect("fixture instrument");
    assert_eq!(signal.direction,match profile.direction.as_str() {
        "long" => RecommendationDirection::Long, "short" => RecommendationDirection::Short,
        _ => panic!("invalid triangle direction"),
    });
    assert!(signal.open_time_unix >= old.cursor && signal.close_time_unix >= old.emit_from
        && signal.close_time_unix <= next && signal.open_time_unix + 60 == signal.close_time_unix);
    let raw = json!(signal);
    let recommendation = triangle_recommendation(profile,old,next,signal)?;
    let close = signal.close_time_unix;
    let expired = close == 4440;
    assert_eq!(recommendation["rawSignalAt"],close);
    assert_eq!(recommendation["recommendedEntryAt"],close+180);
    assert_eq!(recommendation["params"],old.winner);
    assert_eq!(recommendation["priceChangePct"],0.25);
    assert_eq!(recommendation["provenance"],profile.result["recommendation"]["provenance"]);
    for (key,value) in profile.result["recommendation"].as_object().unwrap() {
        assert_eq!(recommendation.get(key),Some(value));
    }
    for (path,value) in [("/recommendation/searchForecast",Value::Null),
        ("/recommendation/searchForecast/cellR",json!(-2)),("/recommendation/searchForecast/matrixR",json!(-2)),
        ("/recommendation/searchForecast/bendDays",json!("bad")),("/recommendation/searchForecast/blend/lambda",json!(0.25)),
        ("/recommendation/searchForecast/blend/cellR",json!(0)),("/recommendation/searchForecast/blend/matrixR",json!(0)),
        ("/recommendation/forecast",Value::Null),("/best/trendMode",json!("mean")),("/best/meanScore",json!(-3)),
        ("/best/score",json!(-4)),("/selectedCell/meanR",json!(-2)),("/selectedCell/forecastMatrixR",json!(0))] {
        let mut wrong = profile.clone();
        let Some(field) = wrong.result.pointer_mut(path) else { continue };
        if *field == value { continue; }
        *field = value;
        wrong.selected_cell = wrong.result["selectedCell"].clone();
        assert!(triangle_recommendation(&wrong,old,next,signal).is_err(),"{path}");
    }
    for (key,value) in [("trendMode",json!("unknown")),("forecast",json!({"method":"trend_sum_r","version":1,"bendDays":7})),
        ("minForecastExpectancy",json!(profile.result["best"]["score"])),("trendBlendLambda",json!(0.25))] {
        if key=="trendBlendLambda" && recommendation["searchForecast"]["blend"].is_null()
            || key=="minForecastExpectancy" && recommendation["searchForecast"].is_null() { continue; }
        let mut wrong = profile.clone();
        wrong.spec[key] = value;
        assert!(triangle_recommendation(&wrong,old,next,signal).is_err(),"{key}");
    }
    let payload = json!({"instrument":{"exchange":old.source.venue,"category":category,"symbol":symbol},
        "raw":raw,"recommendation":recommendation,"externalName":profile.external_name,
        "chartPresentation":super::outbox::OBSERVED_CHART_PRESENTATION});
    let mut tx = pool.begin().await?;
    assert!(stage_first_triangle(&mut tx,fence,profile,anchor.instrument_id,&anchor.source,&anchor.body).await?);
    assert!(advance_triangle_in(&mut tx,profile,anchor,&old.source,old.cursor,&old.body).await?);
    let baseline = counts(&mut tx,profile.slot_id).await?;
    assert_eq!((baseline.0,baseline.1),(0,0));
    let mut wrong = signal.clone();
    wrong.direction = if signal.direction == RecommendationDirection::Long { RecommendationDirection::Short } else { RecommendationDirection::Long };
    assert!(matches!(publish_triangle_in(&mut tx,profile,old,confirmed,next,bytes,&wrong).await,Err(DbError::Json(_))));
    let mut wrong = profile.clone();
    wrong.result["recommendation"]["tpPct"] = json!(99);
    assert!(matches!(publish_triangle_in(&mut tx,&wrong,old,confirmed,next,bytes,signal).await,Err(DbError::Json(_))));
    if confirmed != &old.source {
        assert!(!publish_triangle_in(&mut tx,profile,old,&old.source,next,bytes,signal).await?);
        assert_eq!(read_active_triangle(&mut tx,profile,old.instrument_id).await?.as_ref(),Some(old));
        assert_eq!(counts(&mut tx,profile.slot_id).await?,baseline);
    }
    for (inject,stale) in [(true,false),(false,false),(false,true)] {
        if expired && inject { continue; } // The trigger suppresses expired rows before CHECK.
        let mut attempt = tx.begin().await?;
        if inject {
            // Rolled back with this savepoint. CHECK runs after the real BEFORE INSERT budget trigger.
            sqlx::query("alter table adaptive_notification_outbox add constraint triangle_fixture_failure
                check (false) not valid").execute(&mut *attempt).await?;
        }
        let queued = publish_triangle_in(&mut attempt,profile,old,confirmed,next,bytes,signal).await;
        if inject {
            let DbError::Sqlx(err) = queued.unwrap_err() else { panic!("expected outbox constraint") };
            assert_eq!(err.as_database_error().and_then(|e| e.constraint()),Some("triangle_fixture_failure"),"{err}");
            attempt.rollback().await?;
            assert_eq!(counts(&mut tx,profile.slot_id).await?,baseline);
            assert_eq!(read_active_triangle(&mut tx,profile,old.instrument_id).await?.as_ref(),Some(old));
        } else {
            assert_eq!(queued?,!stale);
            attempt.commit().await?; // RELEASE SAVEPOINT only
        }
    }
    let saved = read_active_triangle(&mut tx,profile,old.instrument_id).await?.unwrap();
    assert_eq!(&saved.source,confirmed);
    assert_eq!(saved.body,bytes);
    assert_eq!((saved.cursor,saved.watermark,saved.emit_from),(next,old.watermark,old.emit_from));
    if expired {
        assert!(sqlx::query_scalar::<_,bool>("select notification_delivery_status='expired' and details=$2 and recommendation=$3
            and close_time=to_timestamp(4440) and open_time=to_timestamp(4380) and adaptive_generation_id=$4
            from live_setups where adaptive_slot_id=$1").bind(profile.slot_id).bind(&raw).bind(&recommendation)
            .bind(old.generation_id).fetch_one(&mut *tx).await?);
        assert_eq!(counts(&mut tx,profile.slot_id).await?,(1,0,baseline.2,baseline.3));
    } else {
    let size: i32 = sqlx::query_scalar("select octet_length(o.payload::text) from live_setups l
        join adaptive_notification_outbox o on o.setup_id=l.id and o.slot_id=l.adaptive_slot_id
            and o.generation_id=l.adaptive_generation_id and o.algorithm_id=l.algorithm_id
        where o.slot_id=$1 and o.generation_id=$2 and o.owner_id=$3 and o.algorithm_id=$4 and o.config_revision=$5
            and o.raw_close_unix=$14 and o.payload=$6 and o.attempts=0 and l.notification_delivery_status='pending'
            and o.expires_at=l.close_time+interval '600 seconds' and o.payload->'recommendation'=l.recommendation
            and l.open_time=to_timestamp(o.raw_close_unix-60) and l.close_time=to_timestamp(o.raw_close_unix) and l.details=$7 and l.params=$8
            and l.recommendation=$9 and l.exchange_code=$10 and l.category=$11 and l.symbol=$12 and l.close_price=$13")
        .bind(profile.slot_id).bind(old.generation_id).bind(&profile.owner_id).bind(&profile.algorithm_id)
        .bind(old.control_revision).bind(&payload).bind(&raw).bind(&old.winner).bind(&recommendation)
        .bind(&old.source.venue).bind(category).bind(symbol).bind(signal.close_price.to_string()).bind(close).fetch_one(&mut *tx).await?;
    assert_eq!(counts(&mut tx,profile.slot_id).await?,(1,1,baseline.2+1,baseline.3+i64::from(size)));
    }
    tx.rollback().await?;
    assert_eq!(counts(&mut *pool.acquire().await?,profile.slot_id).await?,baseline);
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
async fn triangle_fixture_pid(conn: &mut sqlx::PgConnection, database: &str) -> Result<i32,DbError> {
    let prefix = format!("native_claim_caller_{}_",std::process::id());
    assert!(database.strip_prefix(&prefix).and_then(|s| s.strip_suffix("_test"))
        .is_some_and(|s| (1..=16).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit())));
    Ok(sqlx::query_scalar("select pg_backend_pid() where current_database()=$1 and
        (inet_server_addr() is null or inet_server_addr() <<= '127.0.0.0/8'::inet or inet_server_addr()='::1'::inet)")
        .bind(database).fetch_one(conn).await?)
}

#[cfg(feature = "replay-test-support")]
pub async fn start_triangle_scope_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,fence:&WarmupLease,
    first:&ActiveTriangleCheckpoint,slow:&ActiveTriangleCheckpoint,at:i64,source:&setups_indicators::Identity,bytes:&[u8])
    -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    triangle_fixture_pid(&mut conn,database).await?;
    assert!(report_warmup(pool,fence,"ready",Some(first.cursor),None).await?);
    let mut tx = conn.begin().await?;
    let positions = [slow,first].map(|h| TrianglePosition { instrument:h.instrument_id,source:&h.source,
        cursor:h.cursor,body:&h.body,replacement:None });
    let absent = WaitingInstrument { instrument_key:"test/linear/WAIT".into(),reason:"no_data".into() };
    assert!(stage_triangle(&mut tx,fence,p,first.cursor,None,&positions,&[absent]).await?);
    assert!(advance_triangle_in(&mut tx,p,first,source,at,bytes).await?);
    assert_eq!(read_active_triangle(&mut tx,p,slow.instrument_id).await?.as_ref(),Some(slow));
    let head = read_active_triangle(&mut tx,p,first.instrument_id).await?.unwrap();
    tx.commit().await?;
    Ok(head)
}

#[cfg(feature = "replay-test-support")]
pub async fn reject_unready_triangle_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,
    peer:&ActiveTriangleCheckpoint,slow:&ActiveTriangleCheckpoint,candidate:&ActiveAdaptiveSlot,
    fence:&WarmupLease,fast:&ActiveTriangleCheckpoint,lag:&ActiveTriangleCheckpoint,fast_body:&[u8],lag_body:&[u8])
    -> Result<(),DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    triangle_fixture_pid(&mut conn,database).await?;
    let w = slow.cursor;
    assert!(peer.cursor<w && slow.catch_up_through.is_some_and(|target| target>w));
    assert!(report_warmup(pool,fence,"ready",Some(w),None).await?);
    let positions = [(slow,lag,lag_body),(peer,fast,fast_body)].map(|(old,anchor,body)| TrianglePosition {
        instrument:old.instrument_id,source:&old.source,cursor:old.cursor,body,
        replacement:Some(TriangleReplacement { incumbent:old,anchor_source:&anchor.source,anchor_body:&anchor.body,catch_up_raw:None }) });
    let absent = [WaitingInstrument { instrument_key:"test/linear/WAIT".into(),reason:"no_data".into() }];
    let mut tx = conn.begin().await?;
    assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&positions,&absent).await?);
    for head in [peer,slow] { assert_eq!(read_triangle_position(&mut tx,p,head.instrument_id,true).await?.as_ref(),Some(head)); }
    tx.rollback().await?;
    Ok(())
}

#[cfg(feature = "replay-test-support")]
pub async fn replace_triangle_scope_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,
    old:&ActiveTriangleCheckpoint,slow:&ActiveTriangleCheckpoint,pending:&PendingAdaptiveSlot,
    stale:&WarmupLease,fence:&WarmupLease,fast:&ActiveTriangleCheckpoint,lag:&ActiveTriangleCheckpoint,
    body:&[u8],raw:Option<i64>,lag_body:&[u8]) -> Result<[ActiveTriangleCheckpoint;2],DbError> {
    use sqlx::Acquire;
    let mut writer = pool.acquire().await?;
    let mut reader = pool.acquire().await?;
    assert_ne!(triangle_fixture_pid(&mut writer,database).await?,triangle_fixture_pid(&mut reader,database).await?);
    let candidate = &pending.profile;
    let w = old.cursor;
    assert!(slow.cursor<w || slow.catch_up_through.is_some());
    if slow.catch_up_through.is_none() { assert!(report_warmup(pool,fence,"ready",Some(w),None).await?); }
    let positions = [TrianglePosition { instrument:slow.instrument_id,source:&slow.source,cursor:slow.cursor,body:lag_body,
        replacement:Some(TriangleReplacement { incumbent:slow,anchor_source:&lag.source,anchor_body:&lag.body,catch_up_raw:None }) },
        TrianglePosition { instrument:old.instrument_id,source:&old.source,cursor:w,body,
        replacement:Some(TriangleReplacement { incumbent:old,anchor_source:&fast.source,anchor_body:&fast.body,catch_up_raw:raw }) }];
    let absent = [WaitingInstrument { instrument_key:"test/linear/WAIT".into(),reason:"no_data".into() }];
    let mut tx = writer.begin().await?;
    assert!(!stage_triangle(&mut tx,stale,candidate,w,Some(p),&positions,&absent).await?);
    assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&positions[1..],&absent).await?);
    let foreign = WaitingInstrument { instrument_key:"test/linear/FOREIGN".into(),reason:"no_data".into() };
    assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&positions,&[foreign]).await?);
    assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&[positions[1];2],&absent).await?);
    let mut outdated = read_triangle_position(&mut tx,p,slow.instrument_id,true).await?.unwrap();
    if outdated.catch_up_through.is_some() {
        outdated.catch_up_through=None;
        let mut copied = positions;
        copied[0].body=&slow.body;
        assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&copied,&absent).await?);
    } else { outdated.body[0]^=1; }
    let mut wrong = positions;
    wrong[0].replacement.as_mut().unwrap().incumbent=&outdated;
    assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&wrong,&absent).await?);
    for head in [old,slow] { assert_eq!(read_triangle_position(&mut tx,p,head.instrument_id,true).await?.as_ref(),Some(head)); }
    tx.commit().await?;
    for commit in [false,true] {
        let mut tx = writer.begin().await?;
        assert!(stage_triangle(&mut tx,fence,candidate,w,Some(p),&positions,&absent).await?);
        let mut other = reader.begin().await?;
        for head in [old,slow] {
            assert_eq!(read_triangle_position(&mut other,p,head.instrument_id,true).await?.as_ref(),Some(head));
            assert!(read_active_triangle(&mut other,candidate,head.instrument_id).await?.is_none());
        }
        other.rollback().await?;
        if commit { tx.commit().await?; } else {
            tx.rollback().await?;
            for h in [fast,lag] {
                assert_eq!(read_pending_triangle(pool,fence,h.instrument_id).await?,Some((h.source.clone(),h.cursor,h.body.clone())));
            }
        }
    }
    let mut tx = reader.begin().await?;
    assert!(!stage_triangle(&mut tx,fence,candidate,w,Some(p),&positions,&absent).await?);
    let a = read_active_triangle(&mut tx,candidate,old.instrument_id).await?.unwrap();
    assert!(read_active_triangle(&mut tx,candidate,slow.instrument_id).await?.is_none());
    let b = read_triangle_position(&mut tx,candidate,slow.instrument_id,true).await?.unwrap();
    assert_eq!(b.catch_up_through,slow.catch_up_through.map(|target| target.max(w)));
    for (saved,pos) in [(&a,positions[1]),(&b,positions[0])] {
        assert_eq!((saved.cursor,saved.watermark,saved.emit_from),(pos.cursor,w,w+60));
        assert_eq!((&saved.source,saved.body.as_slice()),(pos.source,pos.body));
        assert!(read_triangle_position(&mut tx,p,pos.instrument,true).await?.is_none());
    }
    let counts = sqlx::query_as::<_,(i64,i64,i64,i64,i64)>("select
        (select count(*) from adaptive_live_checkpoints where slot_id=$1),
        (select count(*) from triangle_active_checkpoints where slot_id=$1),
        (select count(*) from triangle_pending_checkpoints where generation_id=$2),
        (select count(*) from live_setups where adaptive_slot_id=$1),
        (select count(*) from adaptive_notification_outbox where slot_id=$1)")
        .bind(p.slot_id).bind(candidate.generation_id).fetch_one(&mut *tx).await?;
    assert_eq!(counts,(2,2,0,0,0));
    tx.commit().await?;
    Ok([a,b])
}

#[cfg(feature = "replay-test-support")]
pub async fn stale_triangle_page_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,
    old:&ActiveTriangleCheckpoint,page:&(i64,Vec<u8>,setups_indicators::Identity,Option<i64>)) -> Result<(),DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    triangle_fixture_pid(&mut conn,database).await?;
    let mut tx = conn.begin().await?;
    assert!(!move_triangle_in(&mut tx,p,old,&page.2,page.0,&page.1,page.3,old.catch_up_through).await?);
    tx.commit().await?;
    Ok(())
}

#[cfg(feature = "replay-test-support")]
pub async fn join_triangle_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,peer:&ActiveTriangleCheckpoint,
    old:&ActiveTriangleCheckpoint,through:i64,at:i64,source:&setups_indicators::Identity,bytes:&[u8],raw:Option<i64>)
    -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    triangle_fixture_pid(&mut conn,database).await?;
    assert!(at>old.watermark && at<=through);
    let id = old.instrument_id;
    let check = async |tx:&mut Transaction<'_,Postgres>| {
        assert_eq!(read_active_triangle(tx,p,peer.instrument_id).await?.as_ref(),Some(peer));
        let counts = sqlx::query_as::<_,(i64,i64,i64,i64)>("select
            (select count(*) from adaptive_live_checkpoints where slot_id=$1),
            (select count(*) from triangle_active_checkpoints where slot_id=$1),
            (select count(*) from live_setups where adaptive_slot_id=$1),
            (select count(*) from adaptive_notification_outbox where slot_id=$1)")
            .bind(p.slot_id).fetch_one(&mut **tx).await?;
        assert_eq!(counts,(2,2,0,0));
        let readiness = sqlx::query_scalar::<_,Value>("select live_readiness from continuous_generations where id=$1")
            .bind(p.generation_id).fetch_one(&mut **tx).await?;
        assert!(readiness.as_array().unwrap().iter().any(|e| e["instrumentKey"]=="test/linear/WAIT"
            && e["status"]=="waiting" && e["reason"]=="no_data" && e["publicationFloorCloseUnix"]==old.watermark));
        Ok::<_,DbError>(())
    };
    for commit in [false,true] {
        let mut tx = conn.begin().await?;
        check(&mut tx).await?;
        assert_eq!(read_triangle_position(&mut tx,p,id,true).await?.as_ref(),Some(old));
        assert!(read_active_triangle(&mut tx,p,id).await?.is_none());
        assert!(!move_triangle_in(&mut tx,p,old,source,at,bytes,raw,None).await?);
        if old.catch_up_through.is_some() {
            assert!(!move_triangle_in(&mut tx,p,old,source,at,bytes,raw,Some(through-60)).await?);
        }
        if at==through { assert!(!move_triangle_in(&mut tx,p,old,source,at,bytes,raw,Some(through+60)).await?); }
        let wrong_raw = if raw.is_some() {None} else {Some(at)};
        assert!(!move_triangle_in(&mut tx,p,old,source,at,bytes,wrong_raw,Some(through)).await?);
        let mut stale = read_triangle_position(&mut tx,p,id,true).await?.unwrap();
        stale.control_revision+=1;
        assert!(!move_triangle_in(&mut tx,p,&stale,source,at,bytes,raw,Some(through)).await?);
        stale.control_revision=old.control_revision;
        stale.source.snapshot=format!("ft:{id}:fixture:0");
        assert!(!move_triangle_in(&mut tx,p,&stale,source,at,bytes,raw,Some(through)).await?);
        let mut partial = p.clone();
        partial.spec["instruments"].as_array_mut().unwrap().pop();
        assert!(!move_triangle_in(&mut tx,&partial,old,source,at,bytes,raw,Some(through)).await?);
        assert!(move_triangle_in(&mut tx,p,old,source,at,bytes,raw,Some(through)).await?);
        check(&mut tx).await?;
        if commit { tx.commit().await?; } else { tx.rollback().await?; }
    }
    let mut tx = conn.begin().await?;
    assert!(!move_triangle_in(&mut tx,p,old,source,at,bytes,raw,Some(through)).await?);
    let head = read_triangle_position(&mut tx,p,id,true).await?.unwrap();
    assert_eq!(head.catch_up_through,(at<through).then_some(through));
    assert_eq!(read_active_triangle(&mut tx,p,id).await?.as_ref(),(at==through).then_some(&head));
    assert_eq!((head.watermark,head.cursor,head.emit_from),(old.watermark,at,if at==through {at+60} else {old.emit_from}));
    assert_eq!((&head.source,head.body.as_slice()),(source,bytes));
    check(&mut tx).await?;
    tx.commit().await?;
    Ok(head)
}

#[cfg(feature = "replay-test-support")]
async fn triangle_writer_blocked(reader:&mut sqlx::PgConnection,pid:i32,waiting:i32) -> Result<(),DbError> {
    while !sqlx::query_scalar::<_,bool>("select $1::int = any(pg_blocking_pids($2))")
        .bind(pid).bind(waiting).fetch_one(&mut *reader).await? {}
    Ok(())
}

#[cfg(feature = "replay-test-support")]
pub async fn cold_triangle_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,peers:[&ActiveTriangleCheckpoint;2],
    old:&ActiveTriangleCheckpoint,through:i64,page:&(i64,Vec<u8>,setups_indicators::Identity,Option<i64>),
    race:Option<(bool,&ActiveTriangleCheckpoint,&(i64,Vec<u8>,setups_indicators::Identity,Option<i64>))>)
    -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    let observer = triangle_fixture_pid(&mut conn,database).await?;
    let (at,bytes,source,raw) = page;
    let check = async |tx:&mut Transaction<'_,Postgres>,count:i64| {
        for peer in peers { assert_eq!(read_active_triangle(tx,p,peer.instrument_id).await?.as_ref(),Some(peer)); }
        let counts = sqlx::query_as::<_,(i64,i64,i64,i64)>("select
            (select count(*) from adaptive_live_checkpoints where slot_id=$1 and instrument_key='test/linear/WAIT'),
            (select count(*) from triangle_active_checkpoints where slot_id=$1 and instrument_key='test/linear/WAIT'),
            (select count(*) from live_setups where adaptive_slot_id=$1),
            (select count(*) from adaptive_notification_outbox where slot_id=$1)")
            .bind(p.slot_id).fetch_one(&mut **tx).await?;
        assert_eq!(counts,(count,count,0,0));
        Ok::<_,DbError>(())
    };
    if let Some((rollback_first,alternate,short)) = race {
        assert!(old.body.is_empty() && alternate.body.is_empty());
        assert_eq!((old.instrument_id,&old.source),(alternate.instrument_id,&alternate.source));
        assert_ne!(short.0,*at);
        assert_ne!(short.3,*raw);
        let mut writer = pool.acquire().await?;
        let mut contender = pool.acquire().await?;
        let pid = triangle_fixture_pid(&mut writer,database).await?;
        let waiting = triangle_fixture_pid(&mut contender,database).await?;
        assert_eq!(BTreeSet::from([pid,observer,waiting]).len(),3);
        // The long page must win both scenarios, but from different writers.
        let (first,a,second,b) = if rollback_first {(alternate,short,old,page)} else {(old,page,alternate,short)};
        let mut one = writer.begin().await?;
        let mut two = contender.begin().await?;
        check(&mut one,0).await?;
        check(&mut two,0).await?;
        assert!(move_triangle_in(&mut one,p,first,&a.2,a.0,&a.1,a.3,first.catch_up_through).await?);
        check(&mut one,1).await?;
        let staged = read_active_triangle(&mut one,p,old.instrument_id).await?.unwrap();
        assert_eq!((staged.cursor,&staged.body,staged.emit_from),(a.0,&a.1,a.0+60));
        check(&mut two,0).await?;
        let mut competing = std::pin::pin!(async {
            let won = move_triangle_in(&mut two,p,second,&b.2,b.0,&b.1,b.3,second.catch_up_through).await?;
            two.commit().await?;
            Ok::<_,DbError>(won)
        });
        tokio::select! {
            early = &mut competing => panic!("cold writer finished before lock release: {early:?}"),
            proof = tokio::time::timeout(std::time::Duration::from_millis(750),triangle_writer_blocked(&mut conn,pid,waiting)) =>
                proof.expect("no observed cold writer lock dependency")?,
        }
        if rollback_first { one.rollback().await?; } else { one.commit().await?; }
        let won = tokio::time::timeout(std::time::Duration::from_secs(3),competing).await
            .expect("cold writer did not finish after lock release")?;
        assert_eq!(won,rollback_first);
    } else {
    for commit in [false,true] {
        let mut tx = conn.begin().await?;
        check(&mut tx,i64::from(!old.body.is_empty())).await?;
        assert_eq!(read_triangle_position(&mut tx,p,old.instrument_id,true).await?.as_ref(),(!old.body.is_empty()).then_some(old));
        let mut stale = p.clone();
        stale.config_revision+=1;
        assert!(!move_triangle_in(&mut tx,&stale,old,source,*at,bytes,*raw,Some(through)).await?);
        let mut partial = p.clone();
        partial.spec["instruments"].as_array_mut().unwrap().remove(0);
        assert!(!move_triangle_in(&mut tx,&partial,old,source,*at,bytes,*raw,Some(through)).await?);
        assert!(!move_triangle_in(&mut tx,p,old,source,*at,bytes,*raw,None).await?);
        assert!(move_triangle_in(&mut tx,p,old,source,*at,bytes,*raw,Some(through)).await?);
        check(&mut tx,1).await?;
        if commit { tx.commit().await?; } else { tx.rollback().await?; }
    }
    }
    let mut tx = conn.begin().await?;
    assert!(!move_triangle_in(&mut tx,p,old,source,*at,bytes,*raw,Some(through)).await?);
    let head = read_triangle_position(&mut tx,p,old.instrument_id,true).await?.unwrap();
    assert_eq!(head.catch_up_through,(*at<through).then_some(through));
    assert_eq!(read_active_triangle(&mut tx,p,old.instrument_id).await?.as_ref(),(*at==through).then_some(&head));
    assert_eq!((head.watermark,head.cursor,head.emit_from),(old.watermark,*at,if *at==through {through+60} else {old.emit_from}));
    assert_eq!((&head.source,&head.body),(source,bytes));
    check(&mut tx,1).await?;
    tx.commit().await?;
    Ok(head)
}

#[cfg(feature = "replay-test-support")]
#[derive(Debug,PartialEq)]
enum TriangleAck { Previous, Confirmed, Conflict }

#[cfg(feature = "replay-test-support")]
async fn exact_triangle_publication(tx:&mut Transaction<'_,Postgres>,profile:&ActiveAdaptiveSlot,
    old:&ActiveTriangleCheckpoint,next:i64,signal:&setups_detector::triangles::TriangleSetup,
    expired:bool,max_age:i64,allow_delivery_progress:bool) -> Result<bool,DbError> {
    let recommendation = triangle_recommendation(profile,old,next,signal)?;
    let (category,symbol) = old.source.instrument.split_once(':').unwrap();
    let payload = json!({"instrument":{"exchange":old.source.venue,"category":category,"symbol":symbol},
        "raw":signal,"recommendation":recommendation,"externalName":profile.external_name,
        "chartPresentation":super::outbox::OBSERVED_CHART_PRESENTATION});
    Ok(sqlx::query_scalar("select exists(select 1 from live_setups l
        left join adaptive_notification_outbox o on o.setup_id=l.id
        where l.adaptive_slot_id=$1 and l.adaptive_generation_id=$2 and l.algorithm_id=$3 and l.algorithm_version=$4
          and l.exchange_code=$5 and l.category=$6 and l.symbol=$7 and l.params=$8 and l.details=$9
          and l.recommendation=$10 and l.external_name=$11 and l.close_price=$12 and l.close_time=to_timestamp($13)
          and l.open_time=l.close_time-interval '60 seconds' and l.expectancy_artifact_id is null
          and case when $14 then l.notification_delivery_status='expired' and o.id is null
              when $19 and l.notification_delivery_status='expired' then o.id is null
                and l.notification_delivery_updated_at is not null
              when $19 and l.notification_delivery_status='sent' then o.id is null
                and l.notification_delivery_updated_at is not null and l.notification_delivery_error is null
              when $19 and l.notification_delivery_status='failed' then o.id is null
                and l.notification_delivery_updated_at is not null
              else l.notification_delivery_status='pending' and o.slot_id=l.adaptive_slot_id
                and o.generation_id=l.adaptive_generation_id and o.algorithm_id=l.algorithm_id and o.fixed_config is null
                and o.owner_id=$15 and o.config_revision=$16 and o.payload=$17
                and o.last_error is not distinct from l.notification_delivery_error
                and o.lease_token=o.attempts
                and ((o.attempts=0 and o.lease_owner is null and o.lease_until is null and o.last_error is null)
                  or ($19 and o.attempts between 1 and $20 and (
                    (length(btrim(o.lease_owner))>0 and o.lease_until>o.not_before and o.not_before<=clock_timestamp()
                        and (o.lease_until>clock_timestamp() or (o.attempts<$20 and o.expires_at>clock_timestamp())))
                    or (o.attempts<$20 and o.lease_owner is null and o.lease_until is null and o.last_error is not null
                        and l.notification_delivery_updated_at is not null and o.not_before>l.notification_delivery_updated_at))))
                and to_timestamp(o.raw_close_unix)=l.close_time and o.expires_at=to_timestamp($18) end)")
        .bind(profile.slot_id).bind(profile.generation_id).bind(&profile.algorithm_id).bind(profile.spec["algorithmVersion"].as_str())
        .bind(&old.source.venue).bind(category).bind(symbol).bind(&old.winner).bind(json!(signal)).bind(&recommendation)
        .bind(&profile.external_name).bind(signal.close_price.to_string()).bind(signal.close_time_unix as f64).bind(expired)
        .bind(&profile.owner_id).bind(old.control_revision).bind(&payload).bind((signal.close_time_unix+max_age) as f64)
        .bind(allow_delivery_progress).bind(super::outbox::MAX_NOTIFICATION_ATTEMPTS).fetch_one(&mut **tx).await?)
}

#[cfg(feature = "replay-test-support")]
#[derive(Clone,Copy,PartialEq)]
pub enum TriangleExpiry { Queued, BeforeCleanup, AfterCleanup }

#[cfg(feature = "replay-test-support")]
pub async fn triangle_pair_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,peer:&ActiveTriangleCheckpoint,
    first:TriangleAdvance<'_>,second:TriangleAdvance<'_>,expiry:TriangleExpiry) -> Result<[ActiveTriangleCheckpoint;2],DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    let mut reader = pool.acquire().await?;
    assert_ne!(triangle_fixture_pid(&mut conn,database).await?,triangle_fixture_pid(&mut reader,database).await?);
    assert_ne!(first.0.cursor,second.0.cursor);
    assert_ne!(first.0.emit_from,second.0.emit_from);
    assert!(first.0.source.instrument<second.0.source.instrument);
    use TriangleAck as Outcome;
    let both = first.2.is_some() && second.2.is_some();
    let snapshot = "set transaction isolation level repeatable read";
    let reconcile = async |tx:&mut Transaction<'_,Postgres>| -> Result<Outcome,DbError> {
        if read_active_triangle(tx,p,peer.instrument_id).await?.as_ref()!=Some(peer) { return Ok(Outcome::Conflict); }
        if !sqlx::query_scalar::<_,bool>("select exists(select 1 from continuous_generations where id=$1 and observation_cutoff=$2)")
            .bind(p.generation_id).bind(p.result["recommendation"]["provenance"]["observationCutoff"].as_i64())
            .fetch_one(&mut **tx).await? { return Ok(Outcome::Conflict); }
        let mut previous = 0;
        for (old,(next,body,source),_) in [first,second] {
            let current = match read_active_triangle(tx,p,old.instrument_id).await {
                Ok(Some(current)) => current,
                Ok(None) | Err(DbError::Json(_)) => return Ok(Outcome::Conflict),
                Err(error) => return Err(error),
            };
            if &current==old { previous+=1; continue; }
            if (current.cursor,&current.body,&current.source)!=(*next,body,source)
                || current.emit_from!=old.emit_from || current.watermark!=old.watermark
                || current.catch_up_through!=old.catch_up_through || current.gap_minutes!=old.gap_minutes
                || current.generation_id!=old.generation_id || current.control_revision!=old.control_revision
                || current.algorithm_id!=old.algorithm_id || current.instrument_id!=old.instrument_id || current.winner!=old.winner {
                return Ok(Outcome::Conflict);
            }
        }
        if previous==1 { return Ok(Outcome::Conflict); }
        for (old,page,signal) in [first,second] {
            let Some(raw) = signal else { continue };
            // 0052 deduplicates across generations. Only a successor must match generation and payload.
            let (category,symbol) = old.source.instrument.split_once(':').unwrap();
            let occupied = sqlx::query_scalar::<_,bool>("select exists(select 1 from live_setups
                where adaptive_slot_id=$1 and exchange_code=$2 and category=$3 and symbol=$4 and open_time=to_timestamp($5)
                and coalesce(details #>> '{figure,id}','')=$6 and algorithm_id in ('triangles_bullish','triangles_bearish'))")
                .bind(p.slot_id).bind(&old.source.venue).bind(category).bind(symbol).bind(raw.open_time_unix as f64)
                .bind(&raw.figure.id).fetch_one(&mut **tx).await?;
            if occupied!=(previous==0) || (occupied && !exact_triangle_publication(tx,p,old,page.0,raw,false,if both {1500} else {600},true).await?) {
                return Ok(Outcome::Conflict);
            }
        }
        Ok(if previous==2 { Outcome::Previous } else { Outcome::Confirmed })
    };
    let mut tx = conn.begin().await?;
    let mut stale = read_active_triangle(&mut tx,p,second.0.instrument_id).await?.unwrap();
    // Keep an unrelated figure on the very same candle in the previous generation.
    let history = if let Some(raw) = first.2 {
        let prior:i64 = sqlx::query_scalar("select id from continuous_generations where slot_id=$1 and id<$2 order by id desc limit 1")
            .bind(p.slot_id).bind(p.generation_id).fetch_one(&mut *tx).await?;
        let mut prior_position = read_active_triangle(&mut tx,p,first.0.instrument_id).await?.unwrap();
        prior_position.generation_id=prior;
        let mut other = raw.clone();
        other.figure.id.push_str(":prior");
        let mut recommendation = triangle_recommendation(p,first.0,first.1.0,raw)?;
        recommendation["generationId"]=json!(prior);
        insert_triangle_in(&mut tx,p,&prior_position,first.1.0,&other,recommendation).await?;
        Some(sqlx::query_as::<_,(i32,Value)>("select l.id,jsonb_build_array(to_jsonb(l),to_jsonb(o)) from live_setups l
            join adaptive_notification_outbox o on o.setup_id=l.id where l.adaptive_slot_id=$1 and l.adaptive_generation_id=$2")
            .bind(p.slot_id).bind(prior).fetch_one(&mut *tx).await?)
    } else { None };
    tx.commit().await?;
    // Fixture-only accounting, never an input to reconciliation.
    let verify_history = async |tx:&mut Transaction<'_,Postgres>,committed:bool,terminal:i64| {
        if let Some((id,original)) = &history {
            let current:Value = sqlx::query_scalar("select jsonb_build_array(to_jsonb(l),to_jsonb(o)) from live_setups l
                join adaptive_notification_outbox o on o.setup_id=l.id where l.id=$1")
                .bind(id).fetch_one(&mut **tx).await?;
            assert_eq!(&current,original);
        }
        let n = i64::from(history.is_some()) + if committed { i64::from(first.2.is_some())+i64::from(second.2.is_some()) } else { 0 };
        let counts = sqlx::query_as::<_,(i64,i64)>("select (select count(*) from live_setups where adaptive_slot_id=$1),
            (select count(*) from adaptive_notification_outbox where slot_id=$1)").bind(p.slot_id).fetch_one(&mut **tx).await?;
        assert_eq!(counts,(n,n-terminal));
        Ok::<_,DbError>(())
    };
    stale.emit_from-=60;
    assert_eq!(advance_triangle_pair(&mut conn,p,[first,first],false).await?,Err(first.0.instrument_id));
    assert_eq!(advance_triangle_pair(&mut conn,p,[(&stale,second.1,second.2),first],false).await?,Err(second.0.instrument_id));
    let mut tx = reader.begin().await?;
    sqlx::query(snapshot).execute(&mut *tx).await?;
    assert_eq!(reconcile(&mut tx).await?,Outcome::Previous);
    verify_history(&mut tx,false,0).await?;
    if let Some((id,_)) = &history {
        let mut fault = tx.begin().await?;
        assert_eq!(sqlx::query("update live_setups set details=$2 where id=$1 and adaptive_generation_id<>$3")
            .bind(id).bind(json!(first.2.unwrap())).bind(p.generation_id).execute(&mut *fault).await?.rows_affected(),1);
        assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict);
        fault.rollback().await?;
    }
    tx.commit().await?;
    for rollback in [true,false] {
        if rollback && !both { continue; }
        let ack = advance_triangle_pair(&mut conn,p,[second,first],rollback).await;
        let mut check = reader.begin().await?;
        sqlx::query(snapshot).execute(&mut *check).await?;
        let outcome = reconcile(&mut check).await?;
        assert_eq!(ack?,Ok(()));
        assert_eq!(outcome,if rollback { Outcome::Previous } else { Outcome::Confirmed });
        verify_history(&mut check,!rollback,0).await?;
        if outcome==Outcome::Previous {
            // A partial publication must never authorize the retry of both pages.
            let (old,(next,body,source),raw) = first;
            assert!(publish_triangle_in(&mut check,p,old,source,*next,body,raw.unwrap()).await?);
            assert_eq!(reconcile(&mut check).await?,Outcome::Conflict);
        } else if both {
            let close = second.2.unwrap().close_time_unix;
            // A valid envelope with the wrong cluster state is not the intended successor either.
            let (detector,last) = triangle_parts(&second.1.1,second.0.gap_minutes,p.generation_id,second.0.source.canonical_start,second.1.0)?;
            assert_eq!(last,Some(close));
            let mut fault = check.begin().await?;
            assert_eq!(sqlx::query("update triangle_active_checkpoints set body=$3 where slot_id=$1 and instrument_id=$2")
                .bind(p.slot_id).bind(second.0.instrument_id).bind(triangle_body(detector.to_vec(),second.0.gap_minutes,p.generation_id,None))
                .execute(&mut *fault).await?.rows_affected(),1);
            assert!(read_active_triangle(&mut fault,p,second.0.instrument_id).await?.is_some());
            assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict);
            fault.rollback().await?;
            for (key,sql) in [
                (second.0.instrument_id,"update triangle_active_checkpoints set body=set_byte(body,0,get_byte(body,0)#1) where slot_id=$1 and instrument_id=$2"),
                (close,"delete from adaptive_notification_outbox where slot_id=$1 and raw_close_unix=$2"),
                (close,"with damaged as (update live_setups set recommendation=recommendation-'rawSignalAt' where adaptive_slot_id=$1 and close_time=to_timestamp($2::bigint) returning id,recommendation)
                 update adaptive_notification_outbox o set payload=jsonb_set(payload,'{recommendation}',d.recommendation) from damaged d where o.setup_id=d.id"),
            ] {
                let mut fault = check.begin().await?;
                assert_eq!(sqlx::query(sql).bind(p.slot_id).bind(key).execute(&mut *fault).await?.rows_affected(),1);
                assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
                fault.rollback().await?;
            }
        }
        check.rollback().await?;
    }
    assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
    let mut tx = reader.begin().await?;
    sqlx::query(snapshot).execute(&mut *tx).await?;
    assert_eq!(reconcile(&mut tx).await?,Outcome::Confirmed);
    verify_history(&mut tx,true,0).await?;
    let a = read_active_triangle(&mut tx,p,first.0.instrument_id).await?.unwrap();
    let b = read_active_triangle(&mut tx,p,second.0.instrument_id).await?.unwrap();
    for (saved,(old,(next,body,source),_)) in [(&a,first),(&b,second)] {
        assert_eq!((saved.cursor,&saved.body,&saved.source),(*next,body,source));
        assert_eq!((saved.watermark,saved.emit_from),(old.watermark,old.emit_from));
    }
    tx.commit().await?;
    if let Some(raw) = first.2 {
        use super::outbox::{claim_notifications,finish_notification,notification_permitted,NotificationOutcome};
        let target:i32 = sqlx::query_scalar("select id from live_setups where adaptive_slot_id=$1
            and adaptive_generation_id=$2 and details=$3")
            .bind(p.slot_id).bind(p.generation_id).bind(json!(raw)).fetch_one(&mut *conn).await?;
        let worker = "triangle-pair-delivery";
        let try_claim = async |target:i32| {
            let mut locker = pool.acquire().await?;
            triangle_fixture_pid(&mut locker,database).await?;
            let mut guard = locker.begin().await?;
            // The global claimer skips these locked fixture rows, including the other direction's history.
            sqlx::query("select id from adaptive_notification_outbox where setup_id<>$1 for update")
                .bind(target).execute(&mut *guard).await?;
            let mut jobs = claim_notifications(pool,worker,1).await?;
            guard.rollback().await?;
            assert!(jobs.len()<=1);
            Ok::<_,DbError>(jobs.pop())
        };
        let Some(other) = second.2 else {
            // Unlike expiry at insert, this job was actually queued. Only move its deadline.
            let mut expected:Value = sqlx::query_scalar("select to_jsonb(l) from live_setups l
                join adaptive_notification_outbox o on o.setup_id=l.id where l.id=$1
                and l.notification_delivery_status='pending' and o.attempts=0 and o.lease_owner is null
                and o.expires_at>clock_timestamp() and o.expires_at=l.close_time+interval '600 seconds'")
                .bind(target).fetch_one(&mut *conn).await?;
            let leased = if expiry!=TriangleExpiry::Queued {
                let job = try_claim(target).await?.expect("expected first lease before notification expiry");
                assert_eq!((job.setup_id,job.attempts,job.lease_token),(i64::from(target),1,1));
                assert_eq!(job.payload["raw"],json!(raw));
                assert!(notification_permitted(pool,worker,&job).await?);
                let mut check = reader.begin().await?;
                sqlx::query(snapshot).execute(&mut *check).await?;
                assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
                check.rollback().await?;
                assert_eq!(sqlx::query("update adaptive_notification_outbox set expires_at=clock_timestamp()
                    where id=$1 and setup_id=$2 and lease_owner=$3 and lease_token=$4 and attempts=1
                    and expires_at>clock_timestamp() and lease_until>clock_timestamp()")
                    .bind(job.id).bind(target).bind(worker).bind(job.lease_token).execute(&mut *conn).await?.rows_affected(),1);
                assert!(!notification_permitted(pool,worker,&job).await?);
                Some(job)
            } else {
                assert_eq!(sqlx::query("update adaptive_notification_outbox set expires_at=clock_timestamp()
                    where setup_id=$1 and slot_id=$2 and generation_id=$3 and attempts=0 and expires_at>clock_timestamp()")
                    .bind(target).bind(p.slot_id).bind(p.generation_id).execute(&mut *conn).await?.rows_affected(),1);
                None
            };
            if expiry==TriangleExpiry::BeforeCleanup {
                // Record the result of the previously permitted send, not a new send after TTL.
                let job = leased.as_ref().unwrap();
                assert!(sqlx::query_scalar::<_,bool>("select expires_at<clock_timestamp() and lease_until>clock_timestamp()
                    from adaptive_notification_outbox where id=$1 and lease_owner=$2 and lease_token=$3")
                    .bind(job.id).bind(worker).bind(job.lease_token).fetch_one(&mut *reader).await?);
                assert!(finish_notification(pool,worker,job,NotificationOutcome::Sent).await?);
                expected["notification_delivery_status"]=json!("sent");
            } else {
                expected["notification_delivery_status"]=json!("expired");
            }
            assert!(try_claim(target).await?.is_none());
            for replay in [false,true] {
                if replay {
                    assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
                }
                let mut check = reader.begin().await?;
                sqlx::query(snapshot).execute(&mut *check).await?;
                assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
                verify_history(&mut check,true,1).await?;
                let actual:Value = sqlx::query_scalar("select to_jsonb(l) from live_setups l where l.id=$1
                    and not exists(select 1 from adaptive_notification_outbox where setup_id=l.id)")
                    .bind(target).fetch_one(&mut *check).await?;
                if !replay {
                    expected["notification_delivery_updated_at"]=actual["notification_delivery_updated_at"].clone();
                    for sql in [
                        "update live_setups set notification_delivery_status='pending' where id=$1",
                        "update live_setups set recommendation=recommendation-'rawSignalAt' where id=$1",
                        "update live_setups set details=details-'direction' where id=$1",
                    ] {
                        let mut fault = check.begin().await?;
                        assert_eq!(sqlx::query(sql).bind(target).execute(&mut *fault).await?.rows_affected(),1);
                        assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
                        fault.rollback().await?;
                    }
                }
                assert_eq!(actual,expected);
                check.rollback().await?;
                if !replay {
                    if let Some(job) = &leased {
                        assert!(!finish_notification(pool,worker,job,NotificationOutcome::Sent).await?);
                        assert_eq!(sqlx::query_scalar::<_,Value>("select to_jsonb(l) from live_setups l where id=$1")
                            .bind(target).fetch_one(&mut *reader).await?,expected);
                    }
                }
            }
            return Ok([a,b]);
        };
        let pending = async |tx:&mut Transaction<'_,Postgres>| -> Result<Value,DbError> {
            Ok(sqlx::query_scalar("select jsonb_build_array(to_jsonb(l),to_jsonb(o)) from live_setups l
                join adaptive_notification_outbox o on o.setup_id=l.id where l.adaptive_slot_id=$1
                and l.adaptive_generation_id=$2 and l.details=$3")
                .bind(p.slot_id).bind(p.generation_id).bind(json!(other)).fetch_one(&mut **tx).await?)
        };
        let mut guard = conn.begin().await?;
        let unchanged = pending(&mut guard).await?;
        let retry_target:i32 = sqlx::query_scalar("select id from live_setups where adaptive_slot_id=$1
            and adaptive_generation_id=$2 and details=$3")
            .bind(p.slot_id).bind(p.generation_id).bind(json!(other)).fetch_one(&mut *guard).await?;
        guard.rollback().await?;
        let claim = async |target:i32| {
            let job = try_claim(target).await?.expect("expected a claimable notification");
            assert_eq!(job.setup_id,i64::from(target));
            Ok::<_,DbError>(job)
        };
        let old_job = claim(target).await?;
        assert_eq!((old_job.attempts,old_job.lease_token),(1,1));
        // Simulate a lost worker, not a Retry or notification expiry. Keep the lease identity intact.
        assert_eq!(sqlx::query("update adaptive_notification_outbox set lease_until=clock_timestamp()
            where id=$1 and setup_id=$2 and lease_owner=$3 and lease_token=$4 and lease_until>clock_timestamp()
            and expires_at>clock_timestamp() and last_error is null")
            .bind(old_job.id).bind(target).bind(worker).bind(old_job.lease_token).execute(&mut *conn).await?.rows_affected(),1);
        let mut job = old_job.clone();
        for recaptured in [false,true] {
            if recaptured {
                job = claim(target).await?;
                assert_eq!((job.id,job.setup_id),(old_job.id,old_job.setup_id));
                assert_eq!((job.attempts,job.lease_token),(old_job.attempts+1,old_job.lease_token+1));
                assert_eq!(job.payload,old_job.payload);
            }
            let mut check = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *check).await?;
            assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
            let rows = "select jsonb_build_array(to_jsonb(l),to_jsonb(o)) from live_setups l
                join adaptive_notification_outbox o on o.setup_id=l.id where l.id=$1 and o.id=$2";
            let original:Value = sqlx::query_scalar(rows).bind(target).bind(job.id).fetch_one(&mut *check).await?;
            assert_eq!(original[1]["lease_owner"],worker);
            assert_eq!(original[1]["lease_token"],job.lease_token);
            assert_eq!(original[1]["attempts"],job.attempts);
            assert!(original[1]["last_error"].is_null());
            assert_eq!(sqlx::query_scalar::<_,bool>("select lease_until>clock_timestamp() from adaptive_notification_outbox where id=$1")
                .bind(job.id).fetch_one(&mut *check).await?,recaptured);
            for sql in [
                "update adaptive_notification_outbox set lease_until=null where id=$1",
                "update adaptive_notification_outbox set lease_owner=null where id=$1",
                "update adaptive_notification_outbox set payload=payload-'raw' where id=$1",
            ] {
                let mut fault = check.begin().await?;
                assert_eq!(sqlx::query(sql).bind(job.id).execute(&mut *fault).await?.rows_affected(),1);
                assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
                fault.rollback().await?;
            }
            check.rollback().await?;
            assert!(!finish_notification(pool,worker,&old_job,NotificationOutcome::Sent).await?);
            assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
            let mut after = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *after).await?;
            assert_eq!(reconcile(&mut after).await?,Outcome::Confirmed);
            assert_eq!(sqlx::query_scalar::<_,Value>(rows).bind(target).bind(job.id).fetch_one(&mut *after).await?,original);
            assert_eq!(pending(&mut after).await?,unchanged);
            verify_history(&mut after,true,0).await?;
            after.rollback().await?;
        }
        assert_eq!(job.payload["raw"],json!(raw));
        assert!(finish_notification(pool,worker,&job,NotificationOutcome::Sent).await?);
        for retry in [false,true] {
            if retry {
                assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
            }
            let mut check = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *check).await?;
            assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
            verify_history(&mut check,true,1).await?;
            assert_eq!(pending(&mut check).await?,unchanged);
            assert!(sqlx::query_scalar::<_,bool>("select exists(select 1 from live_setups l where l.id=$1
                and notification_delivery_status='sent' and not exists(select 1 from adaptive_notification_outbox where setup_id=l.id))")
                .bind(target).fetch_one(&mut *check).await?);
            if !retry {
                for sql in [
                    "update live_setups set notification_delivery_status='pending' where id=$1",
                    "update live_setups set recommendation=recommendation-'rawSignalAt' where id=$1",
                    "update live_setups l set adaptive_generation_id=(select max(g.id) from continuous_generations g
                        where g.slot_id=l.adaptive_slot_id and g.id<l.adaptive_generation_id) where l.id=$1",
                ] {
                    let mut fault = check.begin().await?;
                    assert_eq!(sqlx::query(sql).bind(target).execute(&mut *fault).await?.rows_affected(),1);
                    assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
                    fault.rollback().await?;
                }
            }
            check.rollback().await?;
        }
        let sent = async |tx:&mut Transaction<'_,Postgres>| -> Result<Value,DbError> {
            Ok(sqlx::query_scalar("select to_jsonb(l) from live_setups l where id=$1 and notification_delivery_status='sent'")
                .bind(target).fetch_one(&mut **tx).await?)
        };
        let mut before = reader.begin().await?;
        let delivered = sent(&mut before).await?;
        before.rollback().await?;
        let job = claim(retry_target).await?;
        assert_eq!((job.attempts,job.lease_token),(1,1));
        assert_eq!(job.payload["raw"],json!(other));
        assert_eq!(job.payload,unchanged[1]["payload"]);
        let error = "fixture-delivery-retry";
        for deferred in [false,true] {
            if deferred {
                assert!(finish_notification(pool,worker,&job,NotificationOutcome::Retry {
                    delay_seconds:2,error:error.into(),
                }).await?);
            }
            let mut check = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *check).await?;
            assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
            let original = pending(&mut check).await?;
            assert!(sqlx::query_scalar::<_,bool>("select exists(select 1 from adaptive_notification_outbox o
                join live_setups l on l.id=o.setup_id where o.id=$1 and l.id=$2 and o.attempts=$3 and o.lease_token=$4
                and case when $5 then o.lease_owner is null and o.lease_until is null and o.not_before>clock_timestamp()
                    and o.last_error=$6 and l.notification_delivery_error=$6
                else o.lease_owner=$7 and o.lease_until>clock_timestamp() and o.last_error is null end)")
                .bind(job.id).bind(retry_target).bind(job.attempts).bind(job.lease_token).bind(deferred).bind(error).bind(worker)
                .fetch_one(&mut *check).await?);
            for sql in [
                "update adaptive_notification_outbox set payload=payload-'raw' where id=$1",
                "update adaptive_notification_outbox set config_revision=config_revision+1 where id=$1",
                "update adaptive_notification_outbox set lease_token=lease_token+1 where id=$1",
                "update adaptive_notification_outbox set last_error='wrong' where id=$1",
            ] {
                let mut fault = check.begin().await?;
                assert_eq!(sqlx::query(sql).bind(job.id).execute(&mut *fault).await?.rows_affected(),1);
                assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
                fault.rollback().await?;
            }
            check.rollback().await?;
            assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
            let mut after = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *after).await?;
            assert_eq!(reconcile(&mut after).await?,Outcome::Confirmed);
            assert_eq!(pending(&mut after).await?,original);
            assert_eq!(sent(&mut after).await?,delivered);
            verify_history(&mut after,true,1).await?;
            after.rollback().await?;
        }
        // Wait on the database clock without changing the retry schedule or holding row locks.
        sqlx::query("select pg_sleep(greatest(0,extract(epoch from not_before-clock_timestamp()))::float8)
            from adaptive_notification_outbox where id=$1 and not_before<=clock_timestamp()+interval '2 seconds'")
            .bind(job.id).fetch_one(&mut *reader).await?;
        let reclaimed = claim(retry_target).await?;
        assert_eq!((reclaimed.id,reclaimed.setup_id),(job.id,job.setup_id));
        assert_eq!((reclaimed.attempts,reclaimed.lease_token),(job.attempts+1,job.lease_token+1));
        assert_eq!(reclaimed.payload,job.payload);
        let mut check = reader.begin().await?;
        sqlx::query(snapshot).execute(&mut *check).await?;
        assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
        let leased = pending(&mut check).await?;
        assert_eq!(leased[1]["lease_owner"],worker);
        assert_eq!(leased[1]["attempts"],reclaimed.attempts);
        assert_eq!(leased[1]["lease_token"],reclaimed.lease_token);
        assert_eq!(leased[1]["last_error"],error);
        check.rollback().await?;
        // Same worker and job: only the old token fences the late completion.
        assert!(!finish_notification(pool,worker,&job,NotificationOutcome::Sent).await?);
        for replay in [false,true] {
            if replay {
                assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
            }
            let mut after = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *after).await?;
            assert_eq!(reconcile(&mut after).await?,Outcome::Confirmed);
            assert_eq!(pending(&mut after).await?,leased);
            assert_eq!(sent(&mut after).await?,delivered);
            verify_history(&mut after,true,1).await?;
            after.rollback().await?;
        }
        // Only advance the lease clock. The real claimer owns attempts, fencing and terminal cleanup.
        let mut last = reclaimed;
        loop {
            assert_eq!(sqlx::query("update adaptive_notification_outbox set lease_until=clock_timestamp()
                where id=$1 and setup_id=$2 and lease_owner=$3 and lease_token=$4 and attempts=$5
                and lease_until>clock_timestamp() and expires_at>clock_timestamp()")
                .bind(last.id).bind(retry_target).bind(worker).bind(last.lease_token).bind(last.attempts)
                .execute(&mut *conn).await?.rows_affected(),1);
            if last.attempts==super::outbox::MAX_NOTIFICATION_ATTEMPTS { break; }
            let next = claim(retry_target).await?;
            assert_eq!((next.id,next.attempts,next.lease_token),(last.id,last.attempts+1,last.lease_token+1));
            assert_eq!(next.payload,last.payload);
            last=next;
        }
        assert_eq!((last.attempts,last.lease_token),(5,5));
        assert!(try_claim(retry_target).await?.is_none());
        let failed = async |tx:&mut Transaction<'_,Postgres>| -> Result<Value,DbError> {
            Ok(sqlx::query_scalar("select to_jsonb(l) from live_setups l where id=$1 and notification_delivery_status='failed'
                and notification_delivery_error=$2 and not exists(select 1 from adaptive_notification_outbox where setup_id=l.id)")
                .bind(retry_target).bind(error).fetch_one(&mut **tx).await?)
        };
        let mut check = reader.begin().await?;
        sqlx::query(snapshot).execute(&mut *check).await?;
        assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
        let terminal = failed(&mut check).await?;
        let mut expected = leased[0].clone();
        expected["notification_delivery_status"]=json!("failed");
        expected["notification_delivery_updated_at"]=terminal["notification_delivery_updated_at"].clone();
        assert_eq!(terminal,expected);
        for sql in [
            "update live_setups set notification_delivery_status='pending' where id=$1",
            "update live_setups set recommendation=recommendation-'rawSignalAt' where id=$1",
            "update live_setups set details=details-'direction' where id=$1",
        ] {
            let mut fault = check.begin().await?;
            assert_eq!(sqlx::query(sql).bind(retry_target).execute(&mut *fault).await?.rows_affected(),1);
            assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
            fault.rollback().await?;
        }
        check.rollback().await?;
        assert!(!finish_notification(pool,worker,&last,NotificationOutcome::Sent).await?);
        for replay in [false,true] {
            if replay {
                assert_eq!(advance_triangle_pair(&mut conn,p,[second,first],false).await?,Err(first.0.instrument_id));
            }
            let mut after = reader.begin().await?;
            sqlx::query(snapshot).execute(&mut *after).await?;
            assert_eq!(reconcile(&mut after).await?,Outcome::Confirmed);
            assert_eq!(failed(&mut after).await?,terminal);
            assert_eq!(sent(&mut after).await?,delivered);
            verify_history(&mut after,true,2).await?;
            after.rollback().await?;
        }
    }
    Ok([a,b])
}

#[cfg(feature = "replay-test-support")]
pub async fn advance_joined_triangle_fixture(pool:&PgPool,database:&str,p:&ActiveAdaptiveSlot,old:&ActiveTriangleCheckpoint,
    next:i64,source:&setups_indicators::Identity,bytes:&[u8]) -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut conn = pool.acquire().await?;
    triangle_fixture_pid(&mut conn,database).await?;
    let mut tx = conn.begin().await?;
    assert!(advance_triangle_in(&mut tx,p,old,source,next,bytes).await?);
    tx.commit().await?;
    let mut tx = conn.begin().await?;
    let saved = read_active_triangle(&mut tx,p,old.instrument_id).await?.unwrap();
    assert_eq!((saved.cursor,saved.watermark,saved.emit_from),(next,old.watermark,old.emit_from));
    assert_eq!((&saved.source,saved.body.as_slice()),(source,bytes));
    tx.commit().await?;
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
pub async fn replace_triangle_fixture(pool: &PgPool, database: &str, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, pending: &PendingAdaptiveSlot, stale: &WarmupLease, fence: &WarmupLease,
    anchor: &ActiveTriangleCheckpoint, caught_up: &[u8], catch_up_raw: Option<i64>, late: &[u8]) -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut writer = pool.acquire().await?;
    let mut reader = pool.acquire().await?;
    assert_ne!(triangle_fixture_pid(&mut writer,database).await?,triangle_fixture_pid(&mut reader,database).await?);
    let id = old.instrument_id;
    let candidate = &pending.profile;
    assert_eq!(pending.expected_active_generation_id,Some(old.generation_id));
    assert!(anchor.cursor < old.cursor && stale.token < fence.token);
    assert_ne!(candidate.params,old.winner);
    assert_ne!(caught_up,old.body);
    let stage = async |tx: &mut Transaction<'_,Postgres>, holder: &WarmupLease, at: i64, data: &[u8]| {
        let source = if at == anchor.cursor { &anchor.source } else { &old.source };
        stage_triangle(tx,holder,candidate,at,Some(profile),&[TrianglePosition { instrument:id,source,body:data,cursor:at,
            replacement:Some(TriangleReplacement { incumbent:old,anchor_source:&anchor.source,anchor_body:&anchor.body,catch_up_raw }),
        }],&[]).await
    };
    assert!(report_warmup(pool,fence,"ready",Some(anchor.cursor),None).await?);
    let mut tx = writer.begin().await?;
    assert!(!stage(&mut tx,fence,anchor.cursor,&anchor.body).await?);
    tx.rollback().await?;
    assert!(report_warmup(pool,fence,"ready",Some(old.cursor),None).await?);
    for commit in [false,true] {
        let mut tx = writer.begin().await?;
        assert!(!stage(&mut tx,stale,old.cursor,caught_up).await?);
        assert!(!stage(&mut tx,fence,old.cursor,&old.body).await?);
        if let Some(raw) = catch_up_raw {
            let (detector,last) = triangle_parts(caught_up,anchor.gap_minutes,candidate.generation_id,old.source.canonical_start,old.cursor)?;
            let (_,incumbent) = triangle_parts(&old.body,old.gap_minutes,old.generation_id,old.source.canonical_start,old.cursor)?;
            assert_eq!(last,Some(raw));
            assert_ne!(last,incumbent);
            for wrong in [None,incumbent] {
                let forged = triangle_body(detector.to_vec(),anchor.gap_minutes,candidate.generation_id,wrong);
                assert!(!stage(&mut tx,fence,old.cursor,&forged).await?);
            }
        }
        assert_eq!(read_active_triangle(&mut tx,profile,id).await?.as_ref(),Some(old));
        assert!(stage(&mut tx,fence,old.cursor,caught_up).await?);
        let staged = read_active_triangle(&mut tx,candidate,id).await?.unwrap();
        assert_eq!((staged.cursor,staged.watermark,staged.emit_from),(old.cursor,old.cursor,old.cursor+60));
        assert_eq!(staged.body,caught_up);
        let mut before = reader.begin().await?;
        assert_eq!(read_active_triangle(&mut before,profile,id).await?.as_ref(),Some(old));
        assert!(read_active_triangle(&mut before,candidate,id).await?.is_none());
        before.rollback().await?;
        if commit { tx.commit().await?; } else {
            tx.rollback().await?;
            assert_eq!(read_pending_triangle(pool,fence,id).await?,Some((anchor.source.clone(),anchor.cursor,anchor.body.clone())));
        }
    }
    let mut tx = reader.begin().await?;
    assert!(read_active_triangle(&mut tx,profile,id).await?.is_none());
    let (detector,_) = triangle_parts(late,old.gap_minutes,old.generation_id,old.source.canonical_start,old.cursor+60)?;
    assert!(valid_triangle_body(&profile.spec,&old.winner,&old.source,old.cursor+60,detector,&old.algorithm_id)?);
    assert!(!advance_triangle_in(&mut tx,profile,old,&old.source,old.cursor+60,late).await?);
    let saved = read_active_triangle(&mut tx,candidate,id).await?.unwrap();
    assert_eq!((&saved.source,saved.cursor,saved.body.as_slice()),(&old.source,old.cursor,caught_up));
    tx.commit().await?;
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
pub async fn triangle_append_fixture(pool: &PgPool, database: &str, profile: &ActiveAdaptiveSlot,
    old: &ActiveTriangleCheckpoint, confirmed: &setups_indicators::Identity, next: i64, bytes: &[u8],
    detector: &setups_detector::triangles::TriangleDetector) -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut writer = pool.acquire().await?;
    let mut reader = pool.acquire().await?;
    let pid = triangle_fixture_pid(&mut writer,database).await?;
    assert_ne!(pid,triangle_fixture_pid(&mut reader,database).await?);
    let id = old.instrument_id;
    assert!(matches!(triangle_revision(&old.source.snapshot,id),Some(("fixture",1|2))));
    assert_eq!(confirmed.snapshot,format!("ft:{id}:fixture:3"));
    let mut tx = writer.begin().await?;
    for snapshot in [format!("ft:{id}:fixture:0"),format!("ft:{id}:other:3"),format!("ft:{}:fixture:3",id+1)] {
        let wrong = setups_indicators::Identity { snapshot,..confirmed.clone() };
        let matching = detector.encode_checkpoint(&wrong).unwrap();
        assert!(!advance_triangle_in(&mut tx,profile,old,&wrong,next,&matching).await?);
    }
    let mut wrong = confirmed.clone();
    wrong.instrument.push('X');
    assert!(!advance_triangle_in(&mut tx,profile,old,&wrong,next,&detector.encode_checkpoint(&wrong).unwrap()).await?);
    wrong = confirmed.clone();
    wrong.canonical_start += 60;
    assert!(!advance_triangle_in(&mut tx,profile,old,&wrong,next,bytes).await?);
    assert!(!advance_triangle_in(&mut tx,profile,old,confirmed,next,&detector.encode_checkpoint(&old.source).unwrap()).await?);
    assert!(advance_triangle_in(&mut tx,profile,old,confirmed,next,bytes).await?);
    assert_eq!(read_active_triangle(&mut reader.begin().await?,profile,id).await?.as_ref(),Some(old));
    tx.commit().await?;
    let mut retry = writer.begin().await?;
    assert!(!advance_triangle_in(&mut retry,profile,old,confirmed,next,bytes).await?);
    retry.commit().await?;
    let mut check = reader.begin().await?;
    let saved = read_active_triangle(&mut check,profile,id).await?.unwrap();
    assert_eq!((&saved.source,saved.cursor,saved.body.as_slice()),(confirmed,next,bytes));
    assert_eq!((saved.watermark,saved.emit_from),(old.watermark,old.emit_from));
    check.rollback().await?;
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
pub async fn lost_triangle_ack_fixture(pool: &PgPool, database: &str, rollback_first: bool, fence: &WarmupLease,
    profile: &ActiveAdaptiveSlot, anchor: &ActiveTriangleCheckpoint, old: &ActiveTriangleCheckpoint,
    expected: &ActiveTriangleCheckpoint, signal: &setups_detector::triangles::TriangleSetup)
    -> Result<ActiveTriangleCheckpoint,DbError> {
    use sqlx::Acquire;
    let mut writer = pool.acquire().await?;
    let mut reader = pool.acquire().await?;
    let pid = triangle_fixture_pid(&mut writer,database).await?;
    let observer = triangle_fixture_pid(&mut reader,database).await?;
    let mut contender = pool.acquire().await?;
    let waiting = triangle_fixture_pid(&mut contender,database).await?;
    assert_eq!(BTreeSet::from([pid,observer,waiting]).len(),3);
    let mut init = writer.begin().await?;
    assert!(stage_first_triangle(&mut init,fence,profile,anchor.instrument_id,&anchor.source,&anchor.body).await?);
    assert!(advance_triangle_in(&mut init,profile,anchor,&old.source,old.cursor,&old.body).await?);
    init.commit().await?;

    use TriangleAck as Outcome;
    let close = signal.close_time_unix;
    let expired = close == 4440;
    let recommendation = triangle_recommendation(profile,old,expected.cursor,signal)?;
    let slot = profile.slot_id;
    // The intent survives the lost ACK. Never derive expected fields from the recovery snapshot.
    let reconcile = async |tx: &mut Transaction<'_,Postgres>| -> Result<Outcome,DbError> {
        let Some(current) = read_active_triangle(tx,profile,old.instrument_id).await? else { return Ok(Outcome::Conflict) };
        if !sqlx::query_scalar::<_,bool>("select result=$2 and observation_cutoff=$3 from continuous_generations where id=$1")
            .bind(profile.generation_id).bind(&profile.result).bind(recommendation["provenance"]["observationCutoff"].as_i64())
            .fetch_one(&mut **tx).await? { return Ok(Outcome::Conflict); }
        let counts: (i64,i64) = sqlx::query_as("select (select count(*) from live_setups where adaptive_slot_id=$1),
            (select count(*) from adaptive_notification_outbox where slot_id=$1)")
            .bind(slot).fetch_one(&mut **tx).await?;
        if &current == old && counts == (0,0) { return Ok(Outcome::Previous); }
        if &current != expected || counts != (1,if expired {0} else {1}) { return Ok(Outcome::Conflict); }
        let exact = exact_triangle_publication(tx,profile,old,expected.cursor,signal,expired,600,false).await?;
        Ok(if exact { Outcome::Confirmed } else { Outcome::Conflict })
    };
    let snapshot = "set transaction isolation level repeatable read";
    let mut before = reader.begin().await?;
    sqlx::query(snapshot).execute(&mut *before).await?;
    assert_eq!(reconcile(&mut before).await?,Outcome::Previous);
    before.rollback().await?;

    let mut second = contender.begin().await?;
    assert_eq!(read_active_triangle(&mut second,profile,old.instrument_id).await?.as_ref(),Some(old));
    let mut tx = writer.begin().await?;
    assert!(publish_triangle_in(&mut tx,profile,old,&expected.source,expected.cursor,&expected.body,signal).await?);
    // Keep the first write uncommitted until PostgreSQL confirms the competing writer is blocked by it.
    let mut competing = std::pin::pin!(async {
        let won = publish_triangle_in(&mut second,profile,old,&expected.source,expected.cursor,&expected.body,signal).await?;
        second.commit().await?;
        Ok::<_,DbError>(won)
    });
    let blocked = triangle_writer_blocked(&mut reader,pid,waiting);
    tokio::select! {
        early = &mut competing => panic!("second writer finished before lock release: {early:?}"),
        proof = tokio::time::timeout(std::time::Duration::from_millis(750),blocked) =>
            proof.expect("no observed writer lock dependency")?,
    }
    // Withhold the COMMIT result from recovery; check the harness itself only after reconciliation.
    let ack = if rollback_first { tx.rollback().await } else { tx.commit().await };
    let second_won = tokio::time::timeout(std::time::Duration::from_secs(3),competing).await
        .expect("second writer did not finish after lock release")?;
    assert_eq!(second_won,rollback_first);
    let mut check = reader.begin().await?;
    sqlx::query(snapshot).execute(&mut *check).await?;
    assert_eq!(reconcile(&mut check).await?,Outcome::Confirmed);
    ack?;
    let saved = read_active_triangle(&mut check,profile,old.instrument_id).await?.unwrap();
    for sql in [
        "update triangle_active_checkpoints set body=set_byte(body,0,get_byte(body,0)#1) where slot_id=$1",
        "update adaptive_profiles set control_revision=control_revision+1 where id=$1",
        "update live_setups set recommendation=recommendation-'rawSignalAt' where adaptive_slot_id=$1",
        "delete from live_setups where adaptive_slot_id=$1",
        if expired { "update live_setups set notification_delivery_status='pending' where adaptive_slot_id=$1" }
        else { "delete from adaptive_notification_outbox where slot_id=$1" },
        if expired { "update live_setups set details='{}' where adaptive_slot_id=$1" }
        else { "update adaptive_notification_outbox set payload='{}' where slot_id=$1" },
    ] {
        let mut fault = check.begin().await?;
        assert_eq!(sqlx::query(sql).bind(slot).execute(&mut *fault).await?.rows_affected(),1);
        assert_eq!(reconcile(&mut fault).await?,Outcome::Conflict,"{sql}");
        fault.rollback().await?;
    }
    check.rollback().await?;
    let mut retry = writer.begin().await?;
    assert!(!publish_triangle_in(&mut retry,profile,old,&expected.source,expected.cursor,&expected.body,signal).await?);
    retry.commit().await?;
    let mut after = reader.begin().await?;
    sqlx::query(snapshot).execute(&mut *after).await?;
    assert_eq!(reconcile(&mut after).await?,Outcome::Confirmed);
    after.rollback().await?;
    Ok(saved)
}

#[cfg(feature = "replay-test-support")]
pub async fn rollback_first_triangle(pool: &PgPool, fence: &WarmupLease, candidate: &ActiveAdaptiveSlot,
    instrument: i64, source: &setups_indicators::Identity, body: &[u8]) -> Result<Option<ActiveTriangleCheckpoint>, DbError> {
    let mut tx = pool.begin().await?;
    let prepared = if stage_first_triangle(&mut tx,fence,candidate,instrument,source,body).await? {
        let active = read_active_triangle(&mut tx,candidate,instrument).await?.expect("missing staged triangle");
        assert_eq!(active.cursor,fence.initialization.anchor_close_unix);
        assert_eq!(&active.source,source);
        assert_eq!(active.body,body);
        assert!(sqlx::query_scalar::<_,bool>("select pending_generation_id is null and pending_status is null and readiness_frontier is null
              and not exists(select 1 from triangle_pending_checkpoints where generation_id=$2)
              and exists(select 1 from adaptive_live_warmup_lane where id=1 and generation_id is null and lease_owner is null)
              from continuous_slots where id=$1").bind(fence.slot_id).bind(fence.generation_id).fetch_one(&mut *tx).await?);
        assert!(read_active_triangle(&mut tx,candidate,instrument+1).await?.is_none());
        let mut stale = candidate.clone();
        stale.generation_id = -1;
        assert!(read_active_triangle(&mut tx,&stale,instrument).await?.is_none());
        sqlx::query("update adaptive_live_checkpoints set state=state-'emitFromCloseUnix' where slot_id=$1")
            .bind(fence.slot_id).execute(&mut *tx).await?;
        assert!(matches!(read_active_triangle(&mut tx,candidate,instrument).await,Err(DbError::Json(_))));
        Some(active)
    } else { None };
    tx.rollback().await?;
    Ok(prepared)
}

/// A short transactional CAS only: caller must finish independent live warmup outside this call.
/// `expected_checkpoints` describes the complete old durable cursor set (plus optional absent keys).
pub async fn promote_pending(
    pool: &PgPool,
    fence: &WarmupLease,
    expected_active_generation_id: Option<i64>,
    expected_checkpoints: &[CheckpointExpectation],
    readiness_frontier: i64,
    initial_new_checkpoints: &[InitialAdaptiveCheckpoint],
) -> Result<bool, DbError> {
    promote_pending_with_waiting(
        pool,
        fence,
        expected_active_generation_id,
        expected_checkpoints,
        readiness_frontier,
        initial_new_checkpoints,
        &[],
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn promote_pending_with_waiting(
    pool: &PgPool,
    fence: &WarmupLease,
    expected_active_generation_id: Option<i64>,
    expected_checkpoints: &[CheckpointExpectation],
    readiness_frontier: i64,
    initial_new_checkpoints: &[InitialAdaptiveCheckpoint],
    waiting: &[WaitingInstrument],
) -> Result<bool, DbError> {
    promote_pending_with_dispositions(
        pool,
        fence,
        expected_active_generation_id,
        expected_checkpoints,
        readiness_frontier,
        initial_new_checkpoints,
        waiting,
        &[],
    )
    .await
}

/// Retired unavailable keys are a separate, explicit old-only disposition;
/// never count them as candidate readiness or invent cursor progress for them.
#[allow(clippy::too_many_arguments)]
pub async fn promote_pending_with_dispositions(
    pool: &PgPool,
    fence: &WarmupLease,
    expected_active_generation_id: Option<i64>,
    expected_checkpoints: &[CheckpointExpectation],
    readiness_frontier: i64,
    initial_new_checkpoints: &[InitialAdaptiveCheckpoint],
    waiting: &[WaitingInstrument],
    retired_unavailable: &[WaitingInstrument],
) -> Result<bool, DbError> {
    promote_pending_with_dispositions_guarded(
        pool,
        fence,
        expected_active_generation_id,
        expected_checkpoints,
        readiness_frontier,
        initial_new_checkpoints,
        waiting,
        retired_unavailable,
        || true,
    )
    .await
}

/// The synchronous final gate also fences a locally lost progress/supervision
/// permit while an already-admitted CAS was waiting on database locks.
#[allow(clippy::too_many_arguments)]
pub async fn promote_pending_with_dispositions_guarded(
    pool: &PgPool,
    fence: &WarmupLease,
    expected_active_generation_id: Option<i64>,
    expected_checkpoints: &[CheckpointExpectation],
    readiness_frontier: i64,
    initial_new_checkpoints: &[InitialAdaptiveCheckpoint],
    waiting: &[WaitingInstrument],
    retired_unavailable: &[WaitingInstrument],
    can_commit: impl Fn() -> bool,
) -> Result<bool, DbError> {
    promote_pending_inner_guarded(pool, fence, expected_active_generation_id,
        expected_checkpoints, readiness_frontier, initial_new_checkpoints,
        waiting, retired_unavailable, can_commit, None).await
}

#[allow(clippy::too_many_arguments)]
async fn promote_pending_inner_guarded(
    pool: &PgPool,
    fence: &WarmupLease,
    expected_active_generation_id: Option<i64>,
    expected_checkpoints: &[CheckpointExpectation],
    readiness_frontier: i64,
    initial_new_checkpoints: &[InitialAdaptiveCheckpoint],
    waiting: &[WaitingInstrument],
    retired_unavailable: &[WaitingInstrument],
    can_commit: impl Fn() -> bool,
    native: Option<&native_hot::VerifiedHotCommit<'_>>,
) -> Result<bool, DbError> {
    if !can_commit() {
        return Ok(false);
    }
    if initial_new_checkpoints.is_empty() {
        return Ok(false);
    }
    let publication_watermark = if let Some(native) = native {
        native.validate_inputs(fence, expected_active_generation_id, expected_checkpoints,
            readiness_frontier, initial_new_checkpoints, waiting, retired_unavailable)?;
        native.watermark()
    } else {
        validate_promotion(expected_checkpoints, readiness_frontier,
            initial_new_checkpoints, fence.generation_id, waiting, retired_unavailable)?;
        readiness_frontier
    };
    let mut tx = pool.begin().await?;
    if !lock_pending(&mut tx, fence).await? {
        return Ok(false);
    }
    sqlx::query("select id from adaptive_live_warmup_lane where id=1 for update")
        .execute(&mut *tx)
        .await?;
    if !lease_current(&mut tx, fence).await? {
        return Ok(false);
    }
    let Some(candidate_spec) = sqlx::query_scalar::<_, Value>(
        "select g.spec from continuous_slots s join continuous_generations g on g.id=s.pending_generation_id
         where s.id=$1 and s.active_generation_id is not distinct from $2 and s.pending_status='ready'
           and s.readiness_frontier=$3 and g.status='completed' and g.accepted=true and g.owner_id=$4 and g.algorithm_id=$5
           and exists(select 1 from adaptive_profiles p where p.id=s.id and p.control_revision=$6 and p.accepted_generation_id=g.id)
           and exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb)
           and exists(select 1 from adaptive_profiles p where p.id=g.slot_id and p.accepted_generation_id=g.id)
         for update of g")
        .bind(fence.slot_id).bind(expected_active_generation_id).bind(readiness_frontier)
        .bind(&fence.owner_id).bind(&fence.algorithm_id).bind(fence.config_revision)
        .fetch_optional(&mut *tx).await? else {
        return Ok(false);
    };
    let use_native = match saved_adaptive_path(&fence.algorithm_id, &candidate_spec) {
        Some(AdaptiveLivePath::Numeric) => false,
        Some(AdaptiveLivePath::Native) => true,
        None => return Ok(false),
    };
    let candidate_scope = scope_keys(&candidate_spec)?;
    let mut scope = candidate_scope.clone();
    if let Some(id) = expected_active_generation_id {
        let old_spec: Value =
            sqlx::query_scalar("select spec from continuous_generations where id=$1")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        scope.extend(scope_keys(&old_spec)?);
    }
    if scope.iter().any(|key| {
        !expected_checkpoints
            .iter()
            .any(|e| &e.instrument_key == key)
    }) || expected_checkpoints
        .iter()
        .any(|entry| !scope.contains(&entry.instrument_key))
        || initial_new_checkpoints
            .iter()
            .any(|entry| !candidate_scope.contains(&entry.instrument_key))
        || waiting
            .iter()
            .any(|entry| !candidate_scope.contains(&entry.instrument_key))
        || retired_unavailable.iter().any(|entry| {
            !scope.contains(&entry.instrument_key)
                || candidate_scope.contains(&entry.instrument_key)
        })
        || candidate_scope.len() != initial_new_checkpoints.len() + waiting.len()
    {
        return Err(DbError::Json(
            "promotion must compare the complete old/new declared scope, including absent cursors"
                .into(),
        ));
    }
    let actual = sqlx::query("select instrument_key,generation_id,state from adaptive_live_checkpoints where slot_id=$1 order by instrument_key limit 2001 for update")
        .bind(fence.slot_id).fetch_all(&mut *tx).await?;
    if actual.len() > MAX_PROMOTION_INSTRUMENTS * 2 {
        return Err(DbError::Json(
            "live promotion cursor count exceeds bounded admission".into(),
        ));
    }
    if actual.len()
        != expected_checkpoints
            .iter()
            .filter(|e| e.checkpoint.is_some())
            .count()
    {
        return Ok(false);
    }
    for row in &actual {
        let key: String = row.try_get("instrument_key")?;
        let checkpoint = AdaptiveCheckpoint {
            generation_id: row.try_get("generation_id")?,
            state: row.try_get("state")?,
        };
        if !expected_checkpoints
            .iter()
            .any(|e| e.instrument_key == key && e.checkpoint.as_ref() == Some(&checkpoint))
        {
            return Ok(false);
        }
    }
    if let Some(native) = native {
        if !native.check_locked(&mut tx).await? { return Ok(false); }
    }
    if use_native {
        resistance::promote_references_in(&mut tx,fence,expected_checkpoints,initial_new_checkpoints).await?;
    }
    // Delete only these ephemeral old detector cursors, never historical setups or research.
    sqlx::query("delete from adaptive_live_checkpoints where slot_id=$1")
        .bind(fence.slot_id)
        .execute(&mut *tx)
        .await?;
    for entry in initial_new_checkpoints {
        sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,$2,$3,$4)")
            .bind(fence.slot_id).bind(&entry.instrument_key).bind(fence.generation_id).bind(&entry.state).execute(&mut *tx).await?;
    }
    let readiness: Vec<_> = candidate_scope
        .iter()
        .map(|key| {
            let missing = waiting.iter().find(|entry| &entry.instrument_key == key);
            LiveInstrumentReadiness {
                instrument_key: key.clone(),
                status: if missing.is_some() {
                    "waiting"
                } else {
                    "ready"
                }
                .into(),
                reason: missing.map(|entry| entry.reason.clone()),
                publication_floor_close_unix: publication_watermark,
            }
        })
        .collect();
    let readiness = if use_native {
        resistance::merge_readiness_in(&mut tx, fence.generation_id, &readiness).await?
    } else {
        json!(readiness)
    };
    sqlx::query("update continuous_generations set live_readiness=$2,live_init_status='active',live_init_next_attempt_at=null,live_init_error=null where id=$1")
        .bind(fence.generation_id).bind(readiness).execute(&mut *tx).await?;
    sqlx::query("update continuous_slots s set active_generation_id=s.pending_generation_id,pending_generation_id=null,
        pending_status=null,pending_error=null,readiness_frontier=null,live_watermark=$2,status='active',
        mean_expectancy=case when $3 then (g.result#>>'{analytics,winner,mean_score}')::double precision else (g.result->>'meanExpectancy')::double precision end,
        selected_cell=case when $3 then g.result#>'{analytics,winner,recommendation}' else g.result->'selectedCell' end,
        updated_at=now() from continuous_generations g where s.id=$1 and g.id=s.pending_generation_id")
        .bind(fence.slot_id).bind(publication_watermark).bind(use_native).execute(&mut *tx).await?;
    if !lease_current(&mut tx, fence).await? || !can_commit() {
        return Ok(false);
    }
    sqlx::query("update continuous_generations set live_init_deadline=null where id=$1")
        .bind(fence.generation_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("update adaptive_live_warmup_lane set slot_id=null,generation_id=null,lease_owner=null,lease_until=null where id=1").execute(&mut *tx).await?;
    if !can_commit() {
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}

fn valid_instrument_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 400
        && !key.chars().any(char::is_control)
        && key.split('/').count() == 3
        && key.split('/').all(|part| !part.is_empty())
}

/// A waiting instrument joins using real computed state; no historical emission.
pub async fn join_waiting_adaptive_instrument(
    pool: &PgPool,
    expected: &ActiveAdaptiveSlot,
    instrument_key: &str,
    previous: Option<&AdaptiveCheckpoint>,
    publication_floor_close_unix: i64,
    initial_state: &Value,
) -> Result<bool, DbError> {
    if !valid_instrument_key(instrument_key)
        || publication_floor_close_unix < 0
        || publication_floor_close_unix % 60 != 0
        || initial_state.to_string().len() > 16384
        || initial_state["generationId"].as_i64() != Some(expected.generation_id)
        || initial_state["nextOpenUnix"].as_i64() != Some(publication_floor_close_unix)
    {
        return Err(DbError::Json(
            "invalid waiting instrument join state/frontier".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let process=sqlx::query("select desired_running,config_revision,config from adaptive_live_controls where owner_id=$1 and algorithm_id=$2 and id=$3 for share")
        .bind(&expected.owner_id).bind(&expected.algorithm_id).bind(expected.slot_id).fetch_optional(&mut *tx).await?;
    let slot=sqlx::query("select active_generation_id,enabled from continuous_slots where id=$1 and owner_id=$2 and algorithm_id=$3 for update")
        .bind(expected.slot_id).bind(&expected.owner_id).bind(&expected.algorithm_id).fetch_optional(&mut *tx).await?;
    let global: bool = sqlx::query_scalar(
        "select exists(select 1 from settings where key='live' and value->'enabled'='true'::jsonb)",
    )
    .fetch_one(&mut *tx)
    .await?;
    let valid = match (process, slot) {
        (Some(p), Some(s)) => {
            global
                && p.try_get::<bool, _>("desired_running")?
                && p.try_get::<i64, _>("config_revision")? == expected.config_revision
                && p.try_get::<Value, _>("config")?["adaptiveEnabled"] == true
                && s.try_get::<Option<i64>, _>("active_generation_id")?
                    == Some(expected.generation_id)
        }
        _ => false,
    };
    if !valid {
        return Ok(false);
    }
    let raw: Value = sqlx::query_scalar(
        "select live_readiness from continuous_generations where id=$1 for update",
    )
    .bind(expected.generation_id)
    .fetch_one(&mut *tx)
    .await?;
    let mut readiness: Vec<LiveInstrumentReadiness> =
        serde_json::from_value(raw).map_err(crate::json_error)?;
    let Some(entry) = readiness
        .iter_mut()
        .find(|entry| entry.instrument_key == instrument_key && entry.status == "waiting")
    else {
        return Ok(false);
    };
    if publication_floor_close_unix < entry.publication_floor_close_unix {
        return Ok(false);
    }
    let actual=sqlx::query("select generation_id,state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2 for update")
        .bind(expected.slot_id).bind(instrument_key).fetch_optional(&mut *tx).await?
        .map(|r|Ok::<_,DbError>(AdaptiveCheckpoint {generation_id:r.try_get("generation_id")?,state:r.try_get("state")?})).transpose()?;
    if actual.as_ref() != previous {
        return Ok(false);
    }
    entry.status = "ready".into();
    entry.reason = None;
    entry.publication_floor_close_unix = publication_floor_close_unix;
    sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,$2,$3,$4) on conflict(slot_id,instrument_key) do update set generation_id=excluded.generation_id,state=excluded.state,updated_at=now()")
        .bind(expected.slot_id).bind(instrument_key).bind(expected.generation_id).bind(initial_state).execute(&mut *tx).await?;
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(expected.generation_id)
        .bind(json!(readiness))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

fn scope_keys(spec: &Value) -> Result<BTreeSet<String>, DbError> {
    let instruments = spec["instruments"]
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= MAX_PROMOTION_INSTRUMENTS)
        .ok_or_else(|| DbError::Json("invalid persisted live generation scope".into()))?;
    let mut keys = BTreeSet::new();
    for instrument in instruments {
        let parts = ["exchange", "category", "symbol"].map(|key| instrument[key].as_str());
        let [Some(exchange), Some(category), Some(symbol)] = parts else {
            return Err(DbError::Json(
                "invalid persisted live instrument identity".into(),
            ));
        };
        let key = format!("{exchange}/{category}/{symbol}");
        if key.len() > 400
            || [exchange, category, symbol]
                .iter()
                .any(|p| p.is_empty() || p.contains('/') || p.chars().any(char::is_control))
            || !keys.insert(key)
        {
            return Err(DbError::Json(
                "invalid duplicate/bounded live generation scope".into(),
            ));
        }
    }
    Ok(keys)
}

/// Only a newer accepted handoff supersedes pending live work; completed
/// nonpass/no-winner research does not revoke an already accepted candidate.
pub(super) async fn supersede_pending(
    tx: &mut Transaction<'_, Postgres>,
    slot: i64,
) -> Result<(), DbError> {
    let previous: Option<i64> = sqlx::query_scalar(
        "select pending_generation_id from continuous_slots where id=$1 for update",
    )
    .bind(slot)
    .fetch_one(&mut **tx)
    .await?;
    if let Some(previous) = previous {
        sqlx::query("delete from triangle_pending_checkpoints where generation_id=$1")
            .bind(previous).execute(&mut **tx).await?;
        sqlx::query("update continuous_generations set live_init_status='superseded',live_init_deadline=null,live_init_next_attempt_at=null where id=$1")
            .bind(previous).execute(&mut **tx).await?;
        // Fence the old worker now. Keep its occupied 30s lease until expiry;
        // no second process may overlap work that has not observed the fence.
        sqlx::query("update adaptive_live_warmup_lane set lease_token=lease_token+1 where id=1 and generation_id=$1")
            .bind(previous).execute(&mut **tx).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directional_profiles_remain_in_the_shared_active_projection() {
        use setups_domain::{
            parameter_metadata::RESISTANCE_SHORT_IDENTITY,
            triangles::DirectionalTrianglesParams,
        };
        let excluded = native_adaptive_ids();
        assert!(excluded.contains(&RESISTANCE_SHORT_IDENTITY.algorithm_id));
        for identity in [
            DirectionalTrianglesParams::<true>::IDENTITY,
            DirectionalTrianglesParams::<false>::IDENTITY,
        ] {
            assert!(!excluded.contains(&identity.algorithm_id));
        }
    }

    #[test]
    fn directional_geometry_winner_and_pending_snapshot_are_version_bound() {
        use setups_domain::triangles::GeometryTrianglesParams;
        fn check<const B: bool>() {
            let params = GeometryTrianglesParams::<B>::default();
            let id = GeometryTrianglesParams::<B>::IDENTITY.algorithm_id;
            let direction = if B { "long" } else { "short" };
            let mut p = ActiveAdaptiveSlot {
                manual: false,
                owner_id:"fixture".into(), algorithm_id:id.into(), slot_id:1, generation_id:2, study_id:3,
                config_revision:1, min_setups_per_day:1., direction:direction.into(),
                spec:json!({"algorithmId":id,"algorithmVersion":"2","direction":direction}),
                result:json!({"best":{"params":params}}), params:json!(params), analytics:json!({}),
                selected_cell:Value::Null, mean_expectancy:0., external_name:String::new(),
                live_initialization:None, live_readiness:vec![],
            };
            assert!(directional_warmup_supported(&p));
            assert_eq!(directional_initialization_at(&p,60).unwrap().unwrap().emit_from_close_unix,120);
            let mut wrong = p.clone();
            wrong.spec["direction"] = json!(if B { "short" } else { "long" });
            assert!(directional_initialization_at(&wrong,60).unwrap().is_none());
            let mut wrong = p.clone();
            wrong.spec["algorithmId"] = json!(if B { "triangles_bearish" } else { "triangles_bullish" });
            assert!(directional_initialization_at(&wrong,60).unwrap().is_none());
            let mut wrong = p.clone();
            wrong.params["minQuality"] = json!(if p.params["minQuality"] == 0 { 1 } else { 0 });
            assert!(directional_initialization_at(&wrong,60).unwrap().is_none());
            let mut wrong = p.clone();
            wrong.spec["algorithmVersion"] = json!("3");
            assert!(directional_initialization_at(&wrong,60).unwrap().is_none());
            let source = setups_indicators::Identity {venue:"test".into(), instrument:"linear:ABC".into(),
                source:"closed".into(),snapshot:"ft:42:fixture:1".into(),timeframe:setups_indicators::Timeframe::MINUTE,canonical_start:0};
            let mut detector = setups_detector::triangles::GeometryDetector::new(&params,0).unwrap();
            detector.step(0,None).unwrap();
            let bytes = detector.encode_checkpoint(&source).unwrap();
            assert!(valid_triangle_body(&p.spec,&p.params,&source,60,&bytes,id).unwrap());
            let check_frames = |versioned: setups_domain::triangles::VersionedTrianglesParams<B>, spec:&Value, winner:&Value| {
                let frames = setups_detector::triangles::TriangleFrameDetector::new_versioned(&versioned).unwrap();
                let saved = frames.encode_adaptive_checkpoint(&source,60).unwrap();
                assert!(valid_triangle_body(spec,winner,&source,60,&saved,id).unwrap());
                assert!(!valid_triangle_body(spec,winner,&source,120,&saved,id).unwrap());
                let mut revised = source.clone();
                revised.snapshot = "ft:42:fixture:2".into();
                assert!(!valid_triangle_body(spec,winner,&revised,60,&saved,id).unwrap());
                let unbound = frames.encode_checkpoint(&source).unwrap();
                assert!(!valid_triangle_body(spec,winner,&source,60,&unbound,id).unwrap());
            };
            use setups_domain::triangles::VersionedTrianglesParams;
            check_frames(VersionedTrianglesParams::V2(params),&p.spec,&p.params);
            p.spec["algorithmVersion"] = json!("1");
            let legacy = setups_domain::triangles::DirectionalTrianglesParams::<B>::default();
            let winner = json!(&legacy);
            check_frames(VersionedTrianglesParams::V1(legacy),&p.spec,&winner);
            assert!(directional_initialization_at(&p,60).is_err());
            assert!(!valid_triangle_body(&p.spec,&json!(setups_domain::triangles::DirectionalTrianglesParams::<B>::default()),&source,60,&bytes,id).unwrap());
        }
        check::<true>();
        check::<false>();
    }

    #[test]
    fn directional_initialization_at_checks_identity_winner_and_anchor() {
        use setups_domain::triangles::DirectionalTrianglesParams;
        for (identity, direction) in [
            (DirectionalTrianglesParams::<true>::IDENTITY, "long"),
            (DirectionalTrianglesParams::<false>::IDENTITY, "short"),
        ] {
            let mut p = ActiveAdaptiveSlot {
                manual: false,
                owner_id: "fixture".into(), algorithm_id: identity.algorithm_id.into(),
                slot_id: 1, generation_id: 2, study_id: 3, config_revision: 1,
                min_setups_per_day: 1.0, direction: direction.into(),
                spec: json!({"algorithmId":identity.algorithm_id,"algorithmVersion":identity.version,"direction":direction}),
                result: json!({"best":{"params":{}}}), params: json!({}), analytics: json!({}),
                selected_cell: Value::Null, mean_expectancy: 0.0, external_name: String::new(),
                live_initialization: None, live_readiness: vec![],
            };
            for anchor in [0, 3600] {
                assert!(directional_warmup_supported(&p));
                assert_eq!(directional_initialization_at(&p, anchor).unwrap(), Some(LiveInitialization {
                    version: 1, anchor_close_unix: anchor, detector_from_open_unix: 0,
                    emit_from_close_unix: anchor + 60,
                }));
            }
            for anchor in [-60, 3601, i64::MAX / 60 * 60] {
                assert!(matches!(directional_initialization_at(&p, anchor), Err(DbError::Json(_))));
            }
            for key in ["algorithmId", "algorithmVersion", "direction"] {
                let mut wrong = p.clone();
                wrong.spec[key] = json!("wrong");
                assert_eq!(directional_initialization_at(&wrong, 3600).unwrap(), None);
            }
            let mut wrong = p.clone();
            wrong.algorithm_id = "wrong".into();
            assert_eq!(directional_initialization_at(&wrong, 3600).unwrap(), None);
            wrong = p.clone();
            wrong.direction = "unknown".into();
            assert_eq!(directional_initialization_at(&wrong, 3600).unwrap(), None);
            assert!(!directional_warmup_supported(&wrong));
            p.params = json!({"atrPeriod":0});
            assert_eq!(directional_initialization_at(&p, 3600).unwrap(), None);
            p.result["best"]["params"] = p.params.clone();
            assert!(directional_initialization_at(&p, 3600).is_err());
        }
        let legacy = ActiveAdaptiveSlot {
            manual: false,
            owner_id: "fixture".into(), algorithm_id: "triangles".into(),
            slot_id: 1, generation_id: 2, study_id: 3, config_revision: 1,
            min_setups_per_day: 1.0, direction: "long".into(),
            spec: json!({"algorithmId":"triangles","algorithmVersion":"1","direction":"long"}),
            result: json!({"best":{"params":{}}}), params: json!({}), analytics: json!({}),
            selected_cell: Value::Null, mean_expectancy: 0.0, external_name: String::new(),
            live_initialization: None, live_readiness: vec![],
        };
        assert!(!directional_warmup_supported(&legacy));
        assert_eq!(directional_initialization_at(&legacy, 3600).unwrap(), None);
    }

    #[test]
    fn directional_initialization_reuses_and_validates_durable_anchor() {
        use setups_domain::triangles::DirectionalTrianglesParams;
        let identity = DirectionalTrianglesParams::<true>::IDENTITY;
        let saved = LiveInitialization { version: 1, anchor_close_unix: 1200,
            detector_from_open_unix: 0, emit_from_close_unix: 1260 };
        let mut p = ActiveAdaptiveSlot {
            manual: false,
            owner_id: "fixture".into(), algorithm_id: identity.algorithm_id.into(),
            slot_id: 1, generation_id: 2, study_id: 3, config_revision: 1,
            min_setups_per_day: 1.0, direction: "long".into(),
            spec: json!({"algorithmId":identity.algorithm_id,"algorithmVersion":identity.version,"direction":"long"}),
            result: json!({"best":{"params":{}}}), params: json!({}), analytics: json!({}),
            selected_cell: Value::Null, mean_expectancy: 0.0, external_name: String::new(),
            live_initialization: Some(saved.clone()), live_readiness: vec![],
        };
        assert_eq!(directional_initialization_at(&p, 3600).unwrap(), Some(saved));
        p.live_initialization.as_mut().unwrap().emit_from_close_unix += 60;
        assert!(directional_initialization_at(&p, 3600).is_err());
    }

    #[test]
    fn abandonment_reasons_distinguish_fixed_deadline_expired_lease_and_missing_lane() {
        assert_eq!(
            serde_json::to_value(abandon_reason(true, true)).unwrap(),
            "deadline"
        );
        assert_eq!(
            serde_json::to_value(abandon_reason(false, true)).unwrap(),
            "lease"
        );
        assert_eq!(
            serde_json::to_value(abandon_reason(false, false)).unwrap(),
            "lane-missing"
        );
        assert_eq!(abandon_reason(true, false), AbandonReason::Deadline);
    }

    #[test]
    fn public_readiness_summary_counts_entire_declared_scope_and_bounds_reasons() {
        let spec = json!({"instruments":(0..12).map(|n|json!({"exchange":"bybit","category":"linear","symbol":format!("S{n}")})).collect::<Vec<_>>()});
        let mut readiness = vec![LiveInstrumentReadiness {
            instrument_key: "bybit/linear/S0".into(),
            status: "ready".into(),
            reason: None,
            publication_floor_close_unix: 60,
        }];
        readiness.extend((1..11).map(|n| LiveInstrumentReadiness {
            instrument_key: format!("bybit/linear/S{n}"),
            status: "waiting".into(),
            reason: Some(format!("reason_{n}")),
            publication_floor_close_unix: 60,
        }));
        let summary = readiness_summary(42, &spec, &readiness).unwrap();
        assert_eq!(summary.generation_id, 42);
        assert_eq!(summary.total_instruments, 12);
        assert_eq!(summary.ready_instruments, 1);
        assert_eq!(
            summary.waiting_instruments, 11,
            "missing readiness must not count ready"
        );
        assert_eq!(summary.waiting_reasons.len(), 8);
        assert_eq!(summary.other_waiting_instruments, 3);
        assert_eq!(
            summary
                .waiting_reasons
                .iter()
                .map(|r| r.count)
                .sum::<usize>()
                + summary.other_waiting_instruments,
            summary.waiting_instruments
        );
        let missing = readiness_summary(99, &spec, &[]).unwrap();
        assert_eq!(missing.ready_instruments, 0);
        assert_eq!(
            missing.waiting_reasons,
            vec![WaitingReasonCount {
                reason: "unknown".into(),
                count: 12
            }]
        );
    }
}
