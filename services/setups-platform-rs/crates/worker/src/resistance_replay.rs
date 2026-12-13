//! Actual manual native replay worker. One bounded page and one complete
//! decoded detector live per job, released on completion/error/cancellation. Outputs
//! are paged into the existing run, capped by DB storage; no full candle array.
use super::{RunOutcome, WorkerError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::runs::resistance::{self as db, Run};
use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity};
use setups_indicators::ResistanceReadiness;
use setups_mdclient::{
    CandlesQuery, MarketDataClient, TailBatchQuery, TailReadGuard, TailReadGuardQuery,
    TailReadToken,
};
use setups_replay::{
    CancelToken, OhlcBarDto, OhlcPage, OhlcSource, OhlcSourceQuery, ResistanceReplayLimits,
    ResistanceReplayOptions, ResistanceReplayStop,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceProof {
    pub instrument_id: i64,
    pub canonical_start: Option<i64>,
    pub token: TailReadToken,
    pub through: i64,
}
pub struct Observation {
    pub instrument_id: i64,
    pub earliest: Option<i64>,
    pub guard: TailReadGuard,
}
pub fn saved_setup(value: &Value) -> Result<Value, WorkerError> {
    let setup: setups_detector::ResistanceShortSetup = serde_json::from_value(value.clone())?;
    if setup.algorithm_id != setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID
        || setup.algorithm_version != setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION
        || setup.close_price.units() <= 0
    {
        return Err(WorkerError::Json("invalid native replay result".into()));
    }
    setup
        .params
        .validate()
        .map_err(|_| WorkerError::Json("invalid native replay params".into()))?;
    Ok(serde_json::to_value(setup)?)
}
#[allow(async_fn_in_trait)]
pub trait VerifiedSource: OhlcSource {
    async fn observe(&self, query: &TailReadGuardQuery) -> Result<Observation, String>;
}
pub struct MarketSource<'a> {
    pub client: &'a MarketDataClient,
    pub instrument_id: i64,
}
impl OhlcSource for MarketSource<'_> {
    async fn read(&self, q: &OhlcSourceQuery) -> Result<OhlcPage, String> {
        let limit = q
            .limit
            .filter(|n| *n > 0 && *n <= 1000)
            .ok_or("native_source_page_limit")?;
        let page = self
            .client
            .chart_canonical_page(&CandlesQuery {
                instrument_id: self.instrument_id,
                from_unix: q.from_unix,
                to_unix: q.to_unix,
                after_unix: q.after_unix,
                limit: Some(limit),
            })
            .await
            .map_err(|_| "native_market_read_failed")?;
        if page.candles.len() > limit as usize {
            return Err("native_source_page_limit".into());
        }
        let bars=page.candles.into_iter().map(|row| {
            let bar=row.candle;
            if row.instrument_id!=self.instrument_id || [&bar.high,&bar.low,&bar.close].iter().any(|v|v.is_empty()||v.len()>128) {return Err("native_source_identity_or_price".into());}
            serde_json::from_value::<OhlcBarDto>(json!({"openTimeUnix":bar.open_time_unix,"closeTimeUnix":bar.open_time_unix.checked_add(60).ok_or("native_time_overflow")?,"high":bar.high,"low":bar.low,"close":bar.close})).map_err(|_|"native_invalid_hlc".into())
        }).collect::<Result<Vec<_>,String>>()?;
        Ok(OhlcPage {
            bars,
            next_cursor_unix: page.next_cursor_unix,
        })
    }
}
impl VerifiedSource for MarketSource<'_> {
    async fn observe(&self, q: &TailReadGuardQuery) -> Result<Observation, String> {
        if q.instrument_id != self.instrument_id {
            return Err("native_source_route".into());
        }
        let end = q.to_unix.max(60);
        let response = self
            .client
            .tail_batch_guarded(
                &TailBatchQuery {
                    instrument_ids: vec![self.instrument_id],
                    from_unix: end - 60,
                    to_unix: end,
                },
                std::slice::from_ref(q),
            )
            .await
            .map_err(|_| "native_source_guard_unavailable")?;
        let row = response
            .instruments
            .into_iter()
            .next()
            .ok_or("native_source_guard_missing")?;
        if row.status != "known" {
            return Err("instrument_not_found".into());
        }
        Ok(Observation {
            instrument_id: row.instrument_id,
            earliest: row.earliest_stored_open_time_unix,
            guard: row.read_guard.ok_or("native_source_guard_missing")?,
        })
    }
}
pub fn target(to: i64) -> i64 {
    (to - 1).div_euclid(60) * 60
}
async fn observe<S: VerifiedSource>(
    source: &S,
    q: &TailReadGuardQuery,
) -> Result<Observation, String> {
    let row = tokio::time::timeout(Duration::from_secs(15), source.observe(q))
        .await
        .map_err(|_| "native_guard_timeout")??;
    if row.instrument_id != q.instrument_id
        || row
            .earliest
            .is_some_and(|t| t < 0 || t % 60 != 0 || t > 4_102_444_800)
    {
        return Err("native_source_canonical_start_invalid".into());
    }
    Ok(row)
}
pub async fn capture<S: VerifiedSource>(
    source: &S,
    instrument_id: i64,
    through: i64,
) -> Result<SourceProof, String> {
    let q = TailReadGuardQuery {
        instrument_id,
        from_unix: 0,
        to_unix: through,
        previous: None,
    };
    let first = observe(source, &q).await?;
    // Older producers omit this field. Unknown origin is not an empty input.
    if first.earliest.is_none() {
        return Err("native_source_canonical_start_unavailable".into());
    }
    let token = first.guard.token.ok_or("native_source_token_missing")?;
    token
        .validate()
        .map_err(|_| "native_source_token_invalid")?;
    let proof = SourceProof {
        instrument_id,
        canonical_start: first.earliest,
        token,
        through,
    };
    verify(source, &proof).await?;
    Ok(proof)
}
async fn verify<S: VerifiedSource>(source: &S, proof: &SourceProof) -> Result<(), String> {
    let q = TailReadGuardQuery {
        instrument_id: proof.instrument_id,
        from_unix: 0,
        to_unix: proof.through,
        previous: Some(proof.token.clone()),
    };
    let row = observe(source, &q).await?;
    if row.earliest != proof.canonical_start || !row.guard.validates(&proof.token) {
        return Err("native_frozen_source_changed_or_unknown".into());
    }
    Ok(())
}
pub async fn execute_market(
    pool: &PgPool,
    run: &Run,
    url: &str,
    key: &str,
    stopped: &AtomicBool,
) -> Result<RunOutcome, WorkerError> {
    execute_market_admitted(pool, run, url, key, stopped, None).await
}

pub async fn execute_market_admitted(
    pool: &PgPool, run: &Run, url: &str, key: &str, stopped: &AtomicBool,
    admission: Option<super::ReplayAdmission>,
) -> Result<RunOutcome, WorkerError> {
    // Cache copy precedes even catalog discovery. Ordinary manual cache keeps
    // its original proof/quality without revalidating today's source.
    let result = async {
        if setups_db::runs::complete_run_from_cache_by_key(pool, run.id, &run.cache_key()).await? {
            return Ok(RunOutcome::Completed);
        }
        let client = MarketDataClient::new(url, key);
        let catalog = client
            .instruments()
            .await
            .map_err(|_| WorkerError::Source("native_catalog_unavailable".into()))?;
        let instrument = catalog
            .iter()
            .find(|i| {
                i.exchange == run.instrument.exchange
                    && i.category == run.instrument.category
                    && i.symbol == run.instrument.symbol
            })
            .ok_or_else(|| WorkerError::Source("instrument_not_found".into()))?;
        let source = MarketSource {
            client: &client,
            instrument_id: instrument.id,
        };
        if run.cache_hit {
            let proof = capture(&source, instrument.id, target(run.to_unix))
                .await
                .map_err(WorkerError::Source)?;
            let canonical_start = proof.canonical_start.ok_or_else(|| {
                WorkerError::Source("native_source_canonical_start_unavailable".into())
            })?;
            db::admit_captured_miss(
                pool,
                run,
                canonical_start,
                &setups_db::admission::ReplayAdmissionLimits::default(),
            )
            .await?;
        }
        run_source(pool, run, &source, instrument.id, stopped, admission).await
    }
    .await;
    settle(pool, run, stopped, &result).await?;
    result
}
async fn settle(
    pool: &PgPool,
    run: &Run,
    stopped: &AtomicBool,
    result: &Result<RunOutcome, WorkerError>,
) -> Result<(), WorkerError> {
    if matches!(result, Ok(RunOutcome::Cancelled)) && !stopped.load(Ordering::SeqCst) {
        // A failed status watcher is not a user cancellation or a resumable run.
        let failed=sqlx::query("update replay_runs set status='failed',error='native_replay_supervision_lost',updated_at=now() where id=$1 and status='running'")
            .bind(run.id as i32).execute(pool).await?;
        if failed.rows_affected() > 0 {
            return Err(WorkerError::Source("native_replay_supervision_lost".into()));
        }
    }
    if let Err(error) = result {
        let message: String = error.to_string().chars().take(240).collect();
        sqlx::query("update replay_runs set status='failed',error=$2,updated_at=now() where id=$1 and status='running'").bind(run.id as i32).bind(message).execute(pool).await?;
    }
    sqlx::query("update replay_runs set status='cancelled',updated_at=now() where id=$1 and status='cancel_requested'").bind(run.id as i32).execute(pool).await?;
    if stopped.load(Ordering::SeqCst) {
        sqlx::query("update replay_runs set status='failed',error='interrupted by application shutdown',updated_at=now() where id=$1 and status='running'").bind(run.id as i32).execute(pool).await?;
    }
    Ok(())
}
struct Watcher(tokio::task::JoinHandle<()>);
impl Drop for Watcher {
    fn drop(&mut self) {
        self.0.abort();
    }
}
pub async fn run_source<S: VerifiedSource>(
    pool: &PgPool,
    run: &Run,
    source: &S,
    instrument_id: i64,
    stopped: &AtomicBool,
    admission: Option<super::ReplayAdmission>,
) -> Result<RunOutcome, WorkerError> {
    let cutoff = target(run.to_unix);
    if cutoff > chrono::Utc::now().timestamp().div_euclid(60) * 60 {
        return Err(WorkerError::Source("native_range_not_closed".into()));
    }
    let generation = super::current_generation(pool).await?;
    let proof = capture(source, instrument_id, cutoff)
        .await
        .map_err(WorkerError::Source)?;
    let cancel = Arc::new(CancelToken::default());
    let observed_cancel = cancel.clone();
    let owned_pool = pool.clone();
    let id = run.id;
    let _watcher = Watcher(tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            match super::run_status(&owned_pool, id).await {
                Ok(status) if status == "running" => {}
                _ => {
                    observed_cancel.cancel();
                    break;
                }
            }
        }
    }));
    let first_open = ((run.from_unix + 59).div_euclid(60) * 60 - 60).max(0);
    let before = proof
        .canonical_start
        .unwrap_or(cutoff)
        .min(cutoff)
        .saturating_sub(first_open)
        .max(0)
        / 60;
    let mut quality = json!({"kind":"resistance_short/replay-v1","timeAxis":"candle_open_utc_minute","source":proof,
        "bootstrap":{"kind":"independent_replay","emission_floor":(run.from_unix+59).div_euclid(60)*60},
        "evaluatedMinutes":0,"unavailableMinutes":before,"complete":false});
    let mut initial = Vec::new();
    if before > 0 {
        initial.push((
            first_open,
            first_open + before * 60,
            "insufficient_history".into(),
        ));
    }
    if !db::save_page(pool, run, &[], &quality, 0, 0, &initial).await? {
        return Ok(RunOutcome::Cancelled);
    }
    let identity:Option<ResistanceDetectorIdentity>=proof.canonical_start.map(|start|serde_json::from_value(json!({"consumer":format!("manual-replay/{:x}",Sha256::digest(run.cache_key().as_bytes())),"source":{
        "venue":run.instrument.exchange,"instrument":run.instrument.symbol,"source":"canonical-1m","snapshot":format!("{}/{}",proof.token.epoch,proof.token.revision),"timeframe":{"kind":"fixed","seconds":60,"alignment_offset_seconds":0},"canonical_start":start}}))).transpose()?;
    let mut resident = None;
    let mut processed = 0i64;
    let mut warmup = 0i64;
    let mut evaluated = 0i64;
    let mut unavailable = before;
    if let Some(identity) = identity.as_ref() {
        loop {
            if stopped.load(Ordering::SeqCst) {
                cancel.cancel();
            }
            if cancel.is_cancelled() || super::run_status(pool, run.id).await? != "running" {
                return Ok(RunOutcome::Cancelled);
            }
            if super::replay_paused(pool).await? {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            verify(source, &proof).await.map_err(WorkerError::Source)?;
            let page = setups_replay::resistance_replay_page_admitted(
                ResistanceReplayOptions {
                    source,
                    identity,
                    params: run.params.clone(),
                    bootstrap: ResistanceBootstrap::IndependentReplay {
                        emission_floor: (run.from_unix + 59).div_euclid(60) * 60,
                    },
                    from_unix: run.from_unix,
                    to_unix: run.to_unix,
                    observation_cutoff: cutoff,
                    detector_limits: Default::default(),
                    checkpoint: None,
                    cancel: Some(&cancel),
                },
                ResistanceReplayLimits::default(),
                resident.take(),
                admission,
            );
            tokio::pin!(page);
            let page = loop {
                if let Ok(result) = tokio::time::timeout(Duration::from_millis(250), &mut page).await {
                    break result;
                }
                if stopped.load(Ordering::SeqCst) { cancel.cancel(); }
            }
            .map_err(|e| WorkerError::Source(e.to_string()))?;
            if page.stop == ResistanceReplayStop::Cancelled {
                return Ok(RunOutcome::Cancelled);
            }
            verify(source, &proof).await.map_err(WorkerError::Source)?;
            if page.processed_minutes == 0 && page.stop != ResistanceReplayStop::Complete {
                return Err(WorkerError::Source(
                    "native_replay_page_cannot_progress_within_budget".into(),
                ));
            }
            processed += i64::from(page.processed_minutes);
            evaluated += i64::from(page.evaluated_export_minutes);
            unavailable += i64::from(page.unavailable_export_minutes);
            warmup += i64::from(
                page.processed_minutes
                    - page.evaluated_export_minutes
                    - page.unavailable_export_minutes,
            );
            quality["evaluatedMinutes"] = json!(evaluated);
            quality["unavailableMinutes"] = json!(unavailable);
            quality["complete"] = json!(page.stop == ResistanceReplayStop::Complete);
            let intervals: Vec<_> = page
                .readiness
                .iter()
                .filter_map(|r| {
                    let from = r.from_open_unix.max(first_open);
                    let to = r.to_open_unix.min(cutoff);
                    (from < to).then(|| {
                        (
                            from,
                            to,
                            match r.score {
                                ResistanceReadiness::Ready => "ready",
                                ResistanceReadiness::Warmup { .. } => "warmup",
                                ResistanceReadiness::HistoricalGap { .. } => "historical_gap",
                            }
                            .into(),
                        )
                    })
                })
                .collect();
            if !db::save_page(
                pool,
                run,
                &page.setups,
                &quality,
                warmup,
                processed,
                &intervals,
            )
            .await?
            {
                return Ok(RunOutcome::Cancelled);
            }
            if page.stop == ResistanceReplayStop::Complete {
                break;
            }
            resident = Some(page.checkpoint);
        }
    }
    quality["complete"] = json!(true);
    quality["status"] = json!(if evaluated == 0 {
        "no_usable_data"
    } else if unavailable > 0 {
        "partial"
    } else {
        "complete"
    });
    verify(source, &proof).await.map_err(WorkerError::Source)?;
    if stopped.load(Ordering::SeqCst) || cancel.is_cancelled() {
        return Ok(RunOutcome::Cancelled);
    }
    if !db::save_page(pool, run, &[], &quality, warmup, processed, &[]).await? {
        return Ok(RunOutcome::Cancelled);
    }
    Ok(if db::publish(pool, run, &generation).await? {
        RunOutcome::Completed
    } else {
        RunOutcome::Cancelled
    })
}
