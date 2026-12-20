//! Fixed directional-triangle live on saved aggregates. No minute scan, no
//! runtime aggregation, and no full canonical-prefix catch-up.
use crate::WorkerError;
use crate::live::{FixedMemory as Memory, FixedReserve as Reserve};
use crate::triangle_frames::{
    load_directional_triangle_frames, replay_directional_triangle_frames,
};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::{settings_get, settings_set};
use setups_domain::triangles::DirectionalTrianglesParams;
use setups_mdclient::{CatalogInstrument, MarketDataClient};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const FORMAT: &str = "triangle-frame-v1";
const STATUS_POLL: Duration = Duration::from_secs(15);
const CATALOG_TTL: Duration = Duration::from_secs(30);
const WINDOW: usize = 8;
const SCRATCH_BYTES: u64 = 1 << 20;

fn invalid(message: impl Into<String>) -> WorkerError {
    WorkerError::Source(message.into())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrameCheckpoint {
    format: String,
    config_hash: String,
    emit_from_open: i64,
    last_target: i64,
    ready: bool,
}

#[derive(Debug, Clone)]
struct ProcessOutcome {
    ready: bool,
    waiting_frames: Vec<String>,
}

fn config_hash<const B: bool>(
    params: &DirectionalTrianglesParams<B>,
) -> Result<String, WorkerError> {
    let identity = DirectionalTrianglesParams::<B>::IDENTITY;
    let payload = json!([identity.algorithm_id, identity.version, params]);
    let value =
        serde_json::to_vec(&payload).map_err(|error| WorkerError::Json(error.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(value)))
}

fn encode_checkpoint(marker: &FrameCheckpoint) -> Result<Vec<u8>, WorkerError> {
    serde_json::to_vec(marker).map_err(|error| WorkerError::Json(error.to_string()))
}

fn decode_checkpoint(bytes: &[u8]) -> Result<FrameCheckpoint, WorkerError> {
    let marker: FrameCheckpoint = serde_json::from_slice(bytes)
        .map_err(|_| invalid("invalid fixed triangle frame checkpoint"))?;
    if marker.format != FORMAT
        || marker.emit_from_open < 0
        || marker.emit_from_open % 60 != 0
        || marker.last_target < marker.emit_from_open
        || marker.last_target % 60 != 0
    {
        return Err(invalid("invalid fixed triangle frame checkpoint"));
    }
    Ok(marker)
}

async fn algorithm_stored<const B: bool>(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<Value, WorkerError> {
    let id = DirectionalTrianglesParams::<B>::IDENTITY;
    let value: Option<Value> =
        sqlx::query_scalar("select value from settings where key=$1 for share")
            .bind(format!("algorithm:{}", id.algorithm_id))
            .fetch_optional(&mut **tx)
            .await?;
    Ok(value.unwrap_or(json!({})))
}

async fn claim_marker<const B: bool>(
    pool: &PgPool,
    instrument: &CatalogInstrument,
    hash: &str,
    emit_from: i64,
) -> Result<(FrameCheckpoint, i64, Value), WorkerError> {
    let id = DirectionalTrianglesParams::<B>::IDENTITY;
    let key = format!("{}:{}", instrument.category, instrument.symbol);
    let mut tx = pool.begin().await?;
    if let Some(reason) = super::live_rejection(&mut tx, instrument).await? {
        return Err(invalid(reason));
    }
    let stored = algorithm_stored::<B>(&mut tx).await?;
    let row = sqlx::query(
        "select generation,next_open,checkpoint,emit_from_open from triangle_fixed_checkpoints \
         where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4 for update",
    )
    .bind(id.algorithm_id)
    .bind(id.version)
    .bind(&instrument.exchange)
    .bind(&key)
    .fetch_optional(&mut *tx)
    .await?;
    let existing = row.is_some();
    let marker = match row {
        Some(row) => {
            let bytes: Vec<u8> = row.try_get("checkpoint")?;
            let mut marker = decode_checkpoint(&bytes)?;
            let stored_floor: Option<i64> = row.try_get("emit_from_open")?;
            if marker.config_hash != hash || stored_floor != Some(marker.emit_from_open) {
                marker.config_hash = hash.to_owned();
                marker.emit_from_open = emit_from;
                marker.last_target = emit_from;
                marker.ready = false;
            }
            marker
        }
        None => FrameCheckpoint {
            format: FORMAT.to_owned(),
            config_hash: hash.to_owned(),
            emit_from_open: emit_from,
            last_target: emit_from,
            ready: false,
        },
    };
    let bytes = encode_checkpoint(&marker)?;
    let generation: i64 = if existing {
        sqlx::query_scalar(
            "update triangle_fixed_checkpoints set generation=generation+1,checkpoint=$5,emit_from_open=$6 \
             where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4 returning generation",
        )
        .bind(id.algorithm_id)
        .bind(id.version)
        .bind(&instrument.exchange)
        .bind(&key)
        .bind(&bytes)
        .bind(marker.emit_from_open)
        .fetch_one(&mut *tx)
        .await?
    } else {
        sqlx::query_scalar(
            "insert into triangle_fixed_checkpoints \
             (algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open) \
             values ($1,$2,$3,$4,1,$5,$6,$7) returning generation",
        )
        .bind(id.algorithm_id)
        .bind(id.version)
        .bind(&instrument.exchange)
        .bind(&key)
        .bind(marker.last_target)
        .bind(&bytes)
        .bind(marker.emit_from_open)
        .fetch_one(&mut *tx)
        .await?
    };
    tx.commit().await?;
    Ok((marker, generation, stored))
}

async fn publish_marker<const B: bool>(
    pool: &PgPool,
    instrument: &CatalogInstrument,
    expected: &FrameCheckpoint,
    generation: i64,
    stored: &Value,
    target: i64,
    ready: bool,
    setups: &[setups_detector::triangles::TriangleSetup],
    params_value: &Value,
    stopped: &AtomicBool,
) -> Result<bool, WorkerError> {
    if stopped.load(Ordering::SeqCst) {
        return Err(invalid("fixed triangle frame live stopped"));
    }
    let id = DirectionalTrianglesParams::<B>::IDENTITY;
    let key = format!("{}:{}", instrument.category, instrument.symbol);
    let mut marker = expected.clone();
    marker.ready = ready;
    marker.last_target = marker.last_target.max(target);
    let bytes = encode_checkpoint(&marker)?;
    let mut tx = pool.begin().await?;
    if let Some(reason) = super::live_rejection(&mut tx, instrument).await? {
        return Err(invalid(reason));
    }
    if &algorithm_stored::<B>(&mut tx).await? != stored {
        return Err(invalid("fixed triangle frame settings changed"));
    }
    let updated = sqlx::query(
        "update triangle_fixed_checkpoints set generation=generation+1,next_open=$7,checkpoint=$8 \
         where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4 \
         and generation=$5 and checkpoint=$6 and emit_from_open=$9 and next_open <= $7",
    )
    .bind(id.algorithm_id)
    .bind(id.version)
    .bind(&instrument.exchange)
    .bind(&key)
    .bind(generation)
    .bind(encode_checkpoint(expected)?)
    .bind(marker.last_target)
    .bind(&bytes)
    .bind(marker.emit_from_open)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    for setup in setups {
        if stopped.load(Ordering::SeqCst) {
            tx.rollback().await?;
            return Err(invalid("fixed triangle frame live stopped"));
        }
        let setup_id: i32 = sqlx::query_scalar(
            "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version, \
             params,open_time,close_time,close_price,details) values \
             ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id",
        )
        .bind(&instrument.exchange)
        .bind(&instrument.category)
        .bind(&instrument.symbol)
        .bind(id.algorithm_id)
        .bind(id.version)
        .bind(params_value)
        .bind(
            chrono::DateTime::<chrono::Utc>::from_timestamp(setup.open_time_unix, 0)
                .ok_or_else(|| invalid("invalid triangle open time"))?,
        )
        .bind(
            chrono::DateTime::<chrono::Utc>::from_timestamp(setup.close_time_unix, 0)
                .ok_or_else(|| invalid("invalid triangle close time"))?,
        )
        .bind(setup.close_price.to_string())
        .bind(sqlx::types::Json(setup))
        .fetch_one(&mut *tx)
        .await?;
        setups_db::telegram::fixed_triangle(
            &mut tx,
            setup_id,
            id.algorithm_id,
            params_value,
            setup.close_time_unix,
            serde_json::json!(setup),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn process_item<const B: bool>(
    pool: &PgPool,
    market: &MarketDataClient,
    instrument: &CatalogInstrument,
    params: &DirectionalTrianglesParams<B>,
    hash: &str,
    target: i64,
    reserve: &Reserve,
    stopped: &AtomicBool,
) -> Result<ProcessOutcome, WorkerError> {
    if stopped.load(Ordering::SeqCst) {
        return Err(invalid("fixed triangle frame live stopped"));
    }
    let (marker, generation, stored) = claim_marker::<B>(pool, instrument, hash, target).await?;
    let snapshot = load_directional_triangle_frames(
        market,
        instrument.id,
        params,
        marker.emit_from_open,
        target,
    )
    .await?;
    let waiting_frames: Vec<_> = snapshot
        .readiness
        .iter()
        .filter(|frame| frame.complete_bars < frame.required_bars || !frame.latest_complete)
        .map(|frame| frame.timeframe.clone())
        .collect();
    let ready = waiting_frames.is_empty();
    let bytes = snapshot.retained_bytes as u64 + SCRATCH_BYTES;
    let Some(memory): Option<Memory> = reserve(bytes) else {
        return Ok(ProcessOutcome {
            ready: false,
            waiting_frames,
        });
    };
    let Some(_cpu) = memory() else {
        return Ok(ProcessOutcome {
            ready: false,
            waiting_frames,
        });
    };
    // A missing bucket is an explicit gap for its own timeframe. Other frames
    // remain causal and can publish a setup on the same closed boundary.
    let raw = replay_directional_triangle_frames(&snapshot, params, marker.emit_from_open, target)?;
    let setups: Vec<_> = raw
        .into_iter()
        .filter(|setup| {
            setup.close_time_unix > marker.last_target && setup.close_time_unix <= target
        })
        .collect();
    let params_value =
        serde_json::to_value(params).map_err(|error| WorkerError::Json(error.to_string()))?;
    let published = publish_marker::<B>(
        pool,
        instrument,
        &marker,
        generation,
        &stored,
        target,
        ready,
        &setups,
        &params_value,
        stopped,
    )
    .await?;
    Ok(ProcessOutcome {
        ready: ready && published,
        waiting_frames,
    })
}

async fn run_side<const B: bool>(
    pool: PgPool,
    market: Arc<MarketDataClient>,
    reserve: Reserve,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
) {
    let identity = DirectionalTrianglesParams::<B>::IDENTITY;
    let status_key = format!("live-directional-status:{}", identity.algorithm_id);
    let mut catalog: Option<(Instant, Vec<CatalogInstrument>)> = None;
    let mut first_pass = true;
    let mut not_ready: std::collections::HashSet<i64> = std::collections::HashSet::new();
    loop {
        if stopped.load(Ordering::SeqCst) {
            break;
        }
        let now = chrono::Utc::now().timestamp();
        let target = now.div_euclid(60) * 60;
        let enabled = settings_get(&pool, "live")
            .await
            .ok()
            .flatten()
            .is_some_and(|value| value["enabled"] == json!(true));
        let stored = settings_get(&pool, &format!("algorithm:{}", identity.algorithm_id))
            .await
            .ok()
            .flatten();
        let params: Option<DirectionalTrianglesParams<B>> = stored
            .as_ref()
            .filter(|value| value["enabled"] == json!(true))
            .and_then(|value| value.get("params"))
            .and_then(|value| serde_json::from_value(value.clone()).ok());
        if !enabled || params.is_none() {
            let _ = settings_set(&pool, &status_key, &json!({
                "state": if enabled { "disabled" } else { "live_disabled" },
                "lastScanAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            })).await;
            not_ready.clear();
        } else if let Some(params) = params {
            let frames = params.indicator.warmup_frames(target).ok();
            let boundary = frames.as_ref().is_some_and(|frames| {
                frames.iter().any(|frame| {
                    frame
                        .boundaries_until(target)
                        .is_ok_and(|mut closes| closes.pop() == Some(target))
                })
            });
            if boundary || first_pass || !not_ready.is_empty() {
                if catalog
                    .as_ref()
                    .is_none_or(|(at, _)| at.elapsed() >= CATALOG_TTL)
                {
                    let items = market.chart_instruments().await.ok().unwrap_or_default();
                    catalog = Some((Instant::now(), items));
                }
                let items = catalog
                    .as_ref()
                    .map(|(_, items)| items.as_slice())
                    .unwrap_or_default();
                let configured = settings_get(&pool, "instrument-list:live")
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|value| value["configured"] == json!(true));
                let selected: Vec<_> = if configured {
                    let rows = setups_db::controls::instrument_list_by_kind(&pool, "live")
                        .await
                        .unwrap_or_default();
                    let names: std::collections::HashSet<_> = rows
                        .iter()
                        .map(|row| (&row.exchange_code, &row.category, &row.symbol))
                        .collect();
                    items
                        .iter()
                        .filter(|item| {
                            item.status == "active"
                                && names.contains(&(&item.exchange, &item.category, &item.symbol))
                        })
                        .cloned()
                        .collect()
                } else {
                    items
                        .iter()
                        .filter(|item| item.status == "active")
                        .cloned()
                        .collect()
                };
                let selected_ids: std::collections::HashSet<_> =
                    selected.iter().map(|item| item.id).collect();
                not_ready.retain(|id| selected_ids.contains(id));
                let work: Vec<_> = if boundary || first_pass {
                    selected.clone()
                } else {
                    selected
                        .iter()
                        .filter(|item| not_ready.contains(&item.id))
                        .cloned()
                        .collect()
                };
                let hash = config_hash::<B>(&params).unwrap_or_default();
                let mut errors = 0usize;
                let mut deferred = 0usize;
                let mut waiting_frames: BTreeMap<String, usize> = BTreeMap::new();
                for batch in work.chunks(WINDOW) {
                    if stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    let futures = batch.iter().map(|instrument| {
                        let pool = pool.clone();
                        let market = market.clone();
                        let params = params.clone();
                        let hash = hash.clone();
                        let reserve = reserve.clone();
                        let stopped = stopped.clone();
                        async move {
                            process_item::<B>(
                                &pool, &market, instrument, &params, &hash, target, &reserve,
                                &stopped,
                            )
                            .await
                        }
                    });
                    let ids: Vec<_> = batch.iter().map(|instrument| instrument.id).collect();
                    for (id, result) in ids.iter().zip(join_all(futures).await) {
                        match result {
                            Ok(outcome) => {
                                for timeframe in &outcome.waiting_frames {
                                    *waiting_frames.entry(timeframe.clone()).or_default() += 1;
                                }
                                if !outcome.ready && outcome.waiting_frames.is_empty() {
                                    deferred += 1;
                                }
                                if outcome.ready {
                                not_ready.remove(id);
                                } else {
                                    not_ready.insert(*id);
                                }
                            }
                            Err(_) => {
                                errors += 1;
                                not_ready.insert(*id);
                            }
                        }
                    }
                }
                let waiting = not_ready.len();
                let ready = selected.len().saturating_sub(waiting);
                let state = if errors > 0 {
                    "error"
                } else if deferred > 0 {
                    "lagging"
                } else if waiting > 0 {
                    "warming"
                } else {
                    "ready"
                };
                let _ = settings_set(&pool, &status_key, &json!({
                    "state": state,
                    "running": true,
                    "total": selected.len(),
                    "ready": ready,
                    "waiting": waiting,
                    "waitingFrames": waiting_frames,
                    "deferred": deferred,
                    "errors": errors,
                    "targetUnix": target,
                    "lastScanAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    "warmupFrames": frames.clone().map(|frames| frames.into_iter().map(|frame| json!({
                        "timeframe": frame.timeframe, "requiredBars": frame.bars, "startUnix": frame.start_unix
                    })).collect::<Vec<_>>()).unwrap_or_default(),
                })).await;
                first_pass = false;
            }
        }
        let wake = notify.notified();
        tokio::select! {
            _ = wake => {},
            _ = tokio::time::sleep(STATUS_POLL) => {},
        }
    }
}

pub(crate) async fn run(
    pool: PgPool,
    market: MarketDataClient,
    reserve: Reserve,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
) {
    let market = Arc::new(market);
    tokio::join!(
        run_side::<true>(
            pool.clone(),
            market.clone(),
            reserve.clone(),
            stopped.clone(),
            notify.clone()
        ),
        run_side::<false>(pool, market, reserve, stopped, notify),
    );
}
