use super::model::{Source, chart, first_signal_open};
use crate::optimization::snapshot::exact::{ExactSnapshot, acquire_instruments};
use crate::replay::ReplayState;
use futures::FutureExt;
use serde_json::{Value, json};
use setups_analytics::{
    AnalyticsSetup, CausalCluster, OhlcCandle,
    live_outcomes::{TradeOutcome, TradeTerms, evaluate_with_horizon},
};
use setups_db::study_actual::{self as db, Job};
use setups_mdclient::{CandleDto, CandlesQuery, CandlesResponse, MarketDataClient, MdClientError};
use setups_replay::{ArrayCandleSource, CandleBarDto, ReplayRunOptions, replay_run_bounded};
#[cfg(feature = "replay-test-support")]
use setups_replay::{ReplayRunError, ReplayRunResult};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    panic::AssertUnwindSafe,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const MAX_INPUT_BYTES: usize = 64 * 1024 * 1024;
const MAX_INSTRUMENT_OUTPUT: usize = 8 * 1024 * 1024;
const JOB_SECONDS: u64 = 600;
const MAX_JOB_SECONDS: u64 = 3600;
const SLOW_STAGE_MS: u128 = 2_000;

#[cfg(feature = "replay-test-support")]
type FixtureReplay = dyn for<'a> Fn(
        ReplayRunOptions<'a, ArrayCandleSource>, usize, usize,
    ) -> futures::future::BoxFuture<'a, Result<ReplayRunResult, ReplayRunError>>
    + Send + Sync;

#[derive(Clone, Default)]
enum ActualReplay {
    #[cfg(test)]
    Inspect(tokio::sync::mpsc::Sender<(Value, Value)>),
    #[default]
    Legacy,
    #[cfg(test)]
    LostAck { job_id: String, confirmed: tokio::sync::mpsc::Sender<Job> },
    #[cfg(feature = "replay-test-support")]
    Fixture { job_id: String, replay: Arc<FixtureReplay> },
    #[cfg(feature = "replay-test-support")]
    Modules(super::model::ActualFixtures),
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub(crate) enum ActualEvent {
    Legacy(setups_domain::SpikeSetup),
    Module(Value),
}

impl ActualEvent {
    fn signal(&self) -> Result<(i64, i64, &str), &'static str> {
        match self {
            Self::Legacy(setup) => Ok((setup.open_time_unix, setup.close_time_unix, &setup.close_price)),
            Self::Module(event) => Ok((
                event["openTimeUnix"].as_i64().ok_or("study_actual_output_invalid")?,
                event["closeTimeUnix"].as_i64().ok_or("study_actual_output_invalid")?,
                event["closePrice"].as_str().ok_or("study_actual_output_invalid")?,
            )),
        }
    }
}

pub(crate) struct DirectionalSetups {
    pub(crate) fingerprint: String,
    quality: setups_worker::ReplayQualityTracker,
    source: Arc<Source>,
    index: usize,
    pub snapshot: ExactSnapshot,
    pub events: Vec<ActualEvent>,
    pub outcomes: Vec<TradeOutcome>,
    pub raw_count: u64,
    pub excluded: u64,
    // The frozen bars and retained events remain charged until their consumer drops them.
    _memory: crate::resources::ComputeLease,
}

// The dispatcher drains this single outstanding blocking task even if the
// enclosing future is dropped by the deadline or ownership select.
type ReplayTasks = tokio::task::JoinSet<Result<Option<DirectionalSetups>, &'static str>>;

impl Source {
    /// Internal per-instrument replay and outcomes only. No actual job or publication.
    pub(crate) async fn directional_setups(
        self: Arc<Self>, index: usize, cutoff: i64, url: &str, key: &str, cancel: &CancellationToken,
        tasks: &mut ReplayTasks,
    ) -> Result<Option<DirectionalSetups>, &'static str> {
        let instrument = self.instruments.get(index).ok_or("study_actual_instrument_unavailable")?;
        let params = ExactSnapshot::directional_params((&self.algorithm_id, &self.algorithm_version, self.direction), &self.params)
            .map_err(|_| "study_actual_source_invalid")?;
        let first = first_signal_open(self.replay_start()?);
        let from = self.selection_from_open_unix.max(0);
        if cutoff <= 0 || cutoff % 60 != 0 || from % 60 != 0 || from > first.max(0) {
            return Err("study_actual_source_invalid");
        }
        if first >= cutoff { return Ok(None); }
        let scratch = params.scratch_bytes(MAX_INSTRUMENT_OUTPUT, 0);
        let budget = crate::resources::ComputeBudget::process();
        let mut memory = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("study_actual_cancelled"),
            lease = budget.reserve_replay(MAX_INPUT_BYTES as u64 + scratch) => lease.map_err(|_| "study_actual_input_budget_exceeded")?,
        };
        let reserved = self.canonical_inputs.get(index).copied();
        let (mut inputs, _) = acquire_instruments(std::slice::from_ref(instrument), cutoff, url, key, MAX_INPUT_BYTES, cancel, reserved.map_or(0, |v| v.1))
            .await.map_err(|e| if cancel.is_cancelled() { "study_actual_cancelled" } else { e.code })?;
        let snapshot = inputs.pop().expect("one resolved triangle instrument");
        if reserved.is_some_and(|pair|pair!=(snapshot.instrument_id,snapshot.canonical_start)) {
            return Err("study_actual_source_changed");
        }
        if (cutoff - snapshot.canonical_start) / 60 > i32::MAX as i64 { return Err("study_actual_period_budget_exceeded"); }
        let frames = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("study_actual_cancelled"),
            result = crate::optimization::snapshot::exact::acquire_actual_frames(&params, &snapshot, from, url, key, MAX_INPUT_BYTES, cancel) =>
                result.map_err(|e| e.code)?,
        };
        let retained = snapshot.retained_bytes() + frames.as_ref().map_or(0, |f| f.retained_bytes);
        memory.trim_replay(retained as u64, scratch);
        let cpu = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("study_actual_cancelled"),
            lease = memory.acquire_reserved_cpu() => lease,
        };
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        tasks.spawn_blocking(move || {
            let _cpu = cpu;
            let mut tracker = setups_worker::ReplayQualityTracker::new(first, cutoff,
                ((first - snapshot.canonical_start).max(0) / 60) as u64);
            let events = if let Some(frame) = &frames {
                use setups_worker::triangle_frames as tf;
                tracker = setups_worker::ReplayQualityTracker::new(first, cutoff, tf::bounded_required_minutes(frame) as u64);
                tf::observe_frame_quality(&mut tracker, &tf::missing_signal_intervals(frame, first, cutoff));
                ExactSnapshot::frame_setups(frame, &params, &self.params, from, cutoff, 50_000, MAX_INSTRUMENT_OUTPUT, &token)
                    .map_err(|_| if token.is_cancelled() { "study_actual_cancelled" } else { "study_actual_replay_failed" })?
            } else {
                let events = snapshot.replay_setups(params, from..cutoff, 50_000, MAX_INSTRUMENT_OUTPUT,
                || token.is_cancelled(), |at, present| {
                    if at < first { return; }
                    if present { tracker.observe_status(at, setups_domain::PushStatus::Evaluated, None, None); }
                    else { tracker.observe_missing(at); }
                    // This report needs counts, not a retained interval history.
                    if at.rem_euclid(60 * 1024) == 0 { drop(tracker.drain()); }
                }).map_err(|_| "study_actual_replay_failed")?
                .ok_or("study_actual_cancelled")?;
                tracker.finish();
                events
            };
            drop(tracker.drain());
            let mut hash = Sha256::new();
            hash.update(b"triangle-exact-ohlcv-v1");
            for v in [snapshot.instrument_id, snapshot.canonical_start, cutoff] { hash.update(v.to_le_bytes()); }
            for chunk in snapshot.retained_rows().chunks(1024) {
                if token.is_cancelled() { return Err("study_actual_cancelled"); }
                for (at, row) in chunk {
                    hash.update(at.to_le_bytes());
                    for v in [row.open, row.high, row.low, row.close, row.volume] { hash.update(v.units().to_le_bytes()); }
                }
            }
            let digest = hash.finalize();
            let fingerprint = if let Some(frame) = frames {
                let combined = frame.study_digest(&digest.into()).map_err(|_| "study_actual_source_invalid")?;
                combined.iter().map(|b| format!("{b:02x}")).collect()
            } else { format!("{digest:x}") };
            let events = events.into_iter().map(ActualEvent::Module).collect();
            let (selected, events, raw_count, excluded) = select_events(&self, index, events, cutoff)?;
            let outcomes = directional_outcomes(&self, &selected, snapshot.retained_rows(), snapshot.cutoff, &token)?;
            if token.is_cancelled() { return Err("study_actual_cancelled"); }
            Ok(Some(DirectionalSetups { source: self, index, snapshot, events, outcomes, raw_count, excluded, fingerprint, quality: tracker, _memory: memory }))
        });
        tasks.join_next().await.expect("one directional replay").map_err(|_| "study_actual_replay_failed")?
    }
}

impl ActualReplay {
    async fn run(
        &self, _job: &Job, options: ReplayRunOptions<'_, ArrayCandleSource>,
    ) -> Result<setups_replay::ReplayRunResult, setups_replay::ReplayRunError> {
        #[cfg(feature = "replay-test-support")]
        if let Self::Fixture { job_id, replay } = self && *job_id == _job.job_id {
            return replay(options, 50_000, MAX_INSTRUMENT_OUTPUT).await;
        }
        replay_run_bounded(options, 50_000, MAX_INSTRUMENT_OUTPUT).await
    }
}

#[derive(Default, Clone, Copy)]
struct InstrumentTimings {
    progress_ms: u128,
    read_ms: u128,
    replay_ms: u128,
    evaluate_ms: u128,
    append_ms: u128,
    pages: usize,
    retries: usize,
    max_page_ms: u128,
    max_replay_ms: u128,
    max_evaluate_ms: u128,
    max_append_ms: u128,
}

impl std::ops::AddAssign for InstrumentTimings {
    fn add_assign(&mut self, other: Self) {
        self.progress_ms += other.progress_ms;
        self.read_ms += other.read_ms;
        self.replay_ms += other.replay_ms;
        self.evaluate_ms += other.evaluate_ms;
        self.append_ms += other.append_ms;
        self.pages += other.pages;
        self.retries += other.retries;
        self.max_page_ms = self.max_page_ms.max(other.max_page_ms);
        self.max_replay_ms = self.max_replay_ms.max(other.max_replay_ms);
        self.max_evaluate_ms = self.max_evaluate_ms.max(other.max_evaluate_ms);
        self.max_append_ms = self.max_append_ms.max(other.max_append_ms);
    }
}

fn slow_stage(
    job: &Job,
    index: usize,
    stage: &str,
    started: std::time::Instant,
) -> u128 {
    let elapsed_ms = started.elapsed().as_millis();
    if elapsed_ms >= SLOW_STAGE_MS {
        eprintln!(
            "study_actual event=stage_timing outcome=finished study_id={} revision={} instrument_index={index} stage={stage} duration_ms={elapsed_ms}",
            job.study, job.revision
        );
    }
    elapsed_ms
}

async fn observe_stage<F: Future>(
    job: &Job,
    index: usize,
    stage: &'static str,
    operation: F,
) -> (F::Output, u128) {
    let started = std::time::Instant::now();
    tokio::pin!(operation);
    let slow = tokio::time::sleep(Duration::from_millis(SLOW_STAGE_MS as u64));
    tokio::pin!(slow);
    let result = tokio::select! {
        result = &mut operation => result,
        _ = &mut slow => {
            eprintln!(
                "study_actual event=stage_timing outcome=pending study_id={} revision={} instrument_index={index} stage={stage} duration_ms={SLOW_STAGE_MS}",
                job.study, job.revision
            );
            operation.await
        }
    };
    (result, slow_stage(job, index, stage, started))
}

fn job_seconds(source: &Value, cutoff: i64, work_minutes: i64) -> u64 {
    // Admission counts warmup for every instrument, unlike the weekly floor.
    const WORK_MINUTES_PER_SECOND: u64 = 27_000;
    const WEEK: i64 = 7 * 86400;
    let weeks = source["researchPeriodEndUnix"].as_i64().map_or(1, |end| {
        cutoff.saturating_sub(end).saturating_add(WEEK - 1).div_euclid(WEEK).max(1) as u64
    });
    let volume_seconds = u64::try_from(work_minutes)
        .expect("study_actualizations.work_minutes is nonnegative")
        .div_ceil(WORK_MINUTES_PER_SECOND);
    JOB_SECONDS.saturating_mul(weeks).max(volume_seconds).min(MAX_JOB_SECONDS)
}
const MARKET_REQUEST_ATTEMPTS: usize = 4;
pub struct ActualHandle {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl Drop for ActualHandle {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl ActualHandle {
    pub async fn stop(mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

pub(super) async fn connect_owner(
    state: &ReplayState,
) -> Result<Option<sqlx::PgConnection>, setups_db::DbError> {
    let mut owner = state.pool.acquire().await?.detach();
    sqlx::query("select set_config('application_name','study_actual_runtime',false),set_config('statement_timeout','5000',false)").execute(&mut owner).await?;
    let owns: bool = sqlx::query_scalar("select pg_try_advisory_lock($1)")
        .bind(db::RUNTIME_LOCK)
        .fetch_one(&mut owner)
        .await?;
    if !owns {
        return Ok(None);
    }
    // Recovery writes and lock ownership use the SAME session too. Losing it
    // rolls back its current mutation; no pool-based recovery can outlive it.
    db::recover_owned(&mut owner).await?;
    Ok(Some(owner))
}

async fn settle_until<F, Fut>(job: &Job, stop: &CancellationToken, mut attempt: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), setups_db::DbError>>,
{
    let mut retries = 0u32;
    loop {
        match tokio::time::timeout(Duration::from_secs(5), attempt()).await {
            Ok(Ok(())) => {
                if retries > 0 {
                    eprintln!(
                        "study_actual event=settled study_id={} revision={} retries={retries}",
                        job.study, job.revision
                    );
                }
                return true;
            }
            _ => {
                if retries == 0 {
                    eprintln!(
                        "study_actual event=settlement_pending study_id={} revision={}",
                        job.study, job.revision
                    );
                }
            }
        }
        if stop.is_cancelled() {
            eprintln!(
                "study_actual event=settlement_deferred_to_restart study_id={} revision={}",
                job.study, job.revision
            );
            return false;
        }
        let backoff =
            Duration::from_millis(200u64.saturating_mul(1u64 << retries.min(5)).min(5000));
        retries = retries.saturating_add(1);
        tokio::select! {_=stop.cancelled()=>{},_=tokio::time::sleep(backoff)=>{}}
    }
}

async fn run_job(
    state: Arc<ReplayState>,
    job: Job,
    root: CancellationToken,
    epoch: CancellationToken,
    replay: ActualReplay,
) {
    let started = std::time::Instant::now();
    let cancel = setups_replay::CancelToken::new();
    let directional = job.source["algorithmId"].as_str().and_then(crate::optimization::triangle_direction).is_some();
    let stop = CancellationToken::new();
    let mut tasks = ReplayTasks::new();
    let deadline_seconds = job_seconds(&job.source, job.cutoff, job.work_minutes);
    eprintln!(
        "study_actual event=started study_id={} revision={} work_minutes={} deadline_seconds={}",
        job.study, job.revision, job.work_minutes, deadline_seconds
    );
    let outcome = {
        let compute = AssertUnwindSafe(async {
            if !directional { return compute(&state, &job, &cancel, &replay).await; }
            let stage = Source::stage_directional(&state.pool, &job, &state.market_url, &state.market_key, &stop, &mut tasks).await?;
            stage.publish(&state.pool, &stop).await?;
            #[cfg(test)]
            if matches!(&replay, ActualReplay::LostAck { job_id, .. } if job_id == &job.job_id) {
                return Err("study_actual_storage_unavailable");
            }
            Ok(())
        }).catch_unwind();
        tokio::select! {
            biased;
            _=root.cancelled()=>Err("study_actual_interrupted_by_shutdown"),
            _=epoch.cancelled()=>Err("study_actual_runtime_ownership_lost"),
            result=tokio::time::timeout(Duration::from_secs(deadline_seconds),compute)=>match result {
                Ok(Ok(result))=>result,Ok(Err(_))=>Err("study_actual_compute_panicked"),Err(_)=>Err("study_actual_deadline_exceeded"),
            }
        }
    };
    cancel.cancel();
    stop.cancel();
    while tasks.join_next().await.is_some() {}
    if let Err(code) = outcome {
        let confirmed = settle_until(&job, &root, || async {
            if !directional { return db::fail(&state.pool, &job, code).await; }
            if db::settle_directional(&state.pool, &job, code).await? {
                eprintln!("study_actual event=publication_confirmed study_id={} revision={} cutoff={}",job.study,job.revision,job.cutoff);
                #[cfg(test)]
                if let ActualReplay::LostAck { job_id, confirmed } = &replay && job_id == &job.job_id {
                    confirmed.try_send(job.clone()).unwrap();
                }
            }
            Ok(())
        }).await;
        // A lost acknowledgement of completed publication remains completed;
        // settlement is confirmed without falsely logging that job as failed.
        eprintln!(
            "study_actual event={} study_id={} revision={} reason={code} duration_ms={}",
            if confirmed {
                "settlement_finished"
            } else {
                "settlement_deferred"
            },
            job.study,
            job.revision,
            started.elapsed().as_millis()
        );
    } else {
        eprintln!(
            "study_actual event=completed study_id={} revision={} duration_ms={}",
            job.study,
            job.revision,
            started.elapsed().as_millis()
        );
    }
}

async fn coordinator(
    state: Arc<ReplayState>,
    workers: usize,
    root: CancellationToken,
    mut owner: sqlx::PgConnection,
    replay: ActualReplay,
) {
    let mut bootstrap_at = tokio::time::Instant::now();
    let market = MarketDataClient::new(&state.market_url, &state.market_key);
    let mut market_ready = false;
    let mut market_retry_at = tokio::time::Instant::now();
    loop {
        let epoch = CancellationToken::new();
        let mut tasks = tokio::task::JoinSet::new();
        let mut preparations = tokio::task::JoinSet::new();
        // At most two retained jobs. Removed on join; never a persistent registry.
        let mut jobs: HashMap<tokio::task::Id, Job> = HashMap::new();
        let mut poll = tokio::time::interval(Duration::from_millis(500));
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _=root.cancelled()=>break,
                Some(result)=tasks.join_next_with_id(),if !tasks.is_empty()=>{
                    match result {Ok((id,()))=>{jobs.remove(&id);},Err(_)=>break}
                },
                _=preparations.join_next(),if !preparations.is_empty()=>{},
                _=poll.tick()=>{
                    // Check even when every local slot is occupied. A pool ping
                    // would not establish ownership of this advisory-lock session.
                    if !matches!(tokio::time::timeout(Duration::from_secs(2),db::owns_runtime(&mut owner)).await,Ok(Ok(true))) {break;}
                    if setups_domain::live_priority::active() {continue;}
                    if tasks.len()<workers.min(2) {
                        // Docker restart policies do not preserve Compose startup
                        // ordering. Do not claim a durable job until market-data
                        // actually serves requests after a host restart.
                        if !market_ready {
                            if tokio::time::Instant::now()<market_retry_at {continue;}
                            match tokio::time::timeout(Duration::from_secs(6),market.ready()).await {
                                Ok(Ok(true))=>{market_ready=true;eprintln!("study_actual event=market_data_ready");},
                                _=>{market_retry_at=tokio::time::Instant::now()+Duration::from_secs(1);continue;}
                            }
                        }
                        // Durable requests always claim before speculative source
                        // preparation. Slow DB/source reads cannot hold this loop.
                        match tokio::time::timeout(Duration::from_secs(5),db::claim_owned(&mut owner,workers as i64)).await {
                            Ok(Ok(Some(job)))=>{let task=tasks.spawn(run_job(state.clone(),job.clone(),root.clone(),epoch.clone(),replay.clone()));jobs.insert(task.id(),job);},
                            Ok(Ok(None))=>{
                                if preparations.is_empty() {
                                    let bootstrap=tokio::time::Instant::now()>=bootstrap_at;
                                    if bootstrap {bootstrap_at=tokio::time::Instant::now()+Duration::from_secs(30);}
                                    let state=state.clone();let root=root.clone();let epoch=epoch.clone();
                                    preparations.spawn(async move {
                                        let prepare=async {
                                            if bootstrap {db::continuous::bootstrap(&state.pool).await?;}
                                            schedule_automatic(&state).await
                                        };
                                        tokio::select! {
                                            biased;
                                            _=root.cancelled()=>{},_=epoch.cancelled()=>{},
                                            // Prefix discovery alone has a 15s deadline. This task never blocks claims.
                                            result=tokio::time::timeout(Duration::from_secs(20),prepare)=>{
                                                if let Ok(Err(e))=result {eprintln!("study_actual event=automatic_admission_failed cause={e}");}
                                                else if result.is_err() {eprintln!("study_actual event=automatic_admission_timeout");}
                                            }
                                        }
                                    });
                                }
                            },_=>break,
                        }
                    }
                }
            }
        }
        epoch.cancel();
        while preparations.join_next().await.is_some() {}
        while let Some(result) = tasks.join_next_with_id().await {
            if let Ok((id, ())) = result {
                jobs.remove(&id);
            }
        }
        // A panic outside the guarded compute still has an explicit job owner.
        for job in jobs.into_values() {
            settle_until(&job, &root, || {
                db::fail(&state.pool, &job, "study_actual_runtime_task_failed")
            })
            .await;
        }
        drop(owner);
        if root.is_cancelled() {
            return;
        }
        eprintln!("study_actual event=runtime_session_lost action=reacquire");
        // Same singleton lock, bounded attempts/backoff; never recover another
        // owner's work. No fresh claims before acquisition AND recovery succeed.
        let mut retries = 0u32;
        loop {
            let backoff =
                Duration::from_millis(200u64.saturating_mul(1u64 << retries.min(5)).min(5000));
            tokio::select! {_=root.cancelled()=>return,_=tokio::time::sleep(backoff)=>{}}
            let result = tokio::select! {_=root.cancelled()=>return,result=tokio::time::timeout(Duration::from_secs(10),connect_owner(&state))=>result};
            if let Ok(Ok(Some(connection))) = result {
                owner = connection;
                break;
            }
            retries = retries.saturating_add(1);
        }
        eprintln!("study_actual event=runtime_session_restored");
    }
}

/// Same source loader, immutable request and admission as manual. At most one
/// 16-candidate page is inspected per tick; never hold the market or a full circle.
async fn schedule_automatic(state: &ReplayState) -> Result<(), setups_db::DbError> {
    let Some(ticket) = db::continuous::next(&state.pool).await? else {
        return Ok(());
    };
    schedule_ticket(state, ticket).await
}

pub(crate) async fn schedule_ticket(
    state: &ReplayState, ticket: db::continuous::Ticket,
) -> Result<(), setups_db::DbError> {
    if !db::continuous::automatic_supported(&ticket.settings.algorithm_id) {
        return db::continuous::backoff(&state.pool, &ticket, "study_actual_native_refresh_unsupported").await;
    }
    use super::PreparationError::*;
    let mut reason = "no_eligible_studies";
    for candidate in &ticket.candidates {
        let (source, work) = match super::prepare_source(
            state, &ticket.settings.owner_id, candidate.study, ticket.cutoff,
        ).await {
            Ok((source, work)) if source.execution_started_at == candidate.start
                && source.algorithm_id == ticket.settings.algorithm_id => (source, work),
            Ok(_) => {
                return db::continuous::backoff(&state.pool, &ticket, "source_changed").await;
            }
            Err(Resource) => return db::continuous::backoff(&state.pool, &ticket, "resource_limit").await,
            Err(Timeout) => return db::continuous::backoff(&state.pool, &ticket, "market_data_unavailable").await,
            Err(Market(code) | Ineligible(code @ ("study_actual_storage_unavailable" | "study_presentation_source_unavailable"
                | "study_actual_generation_pending" | "combined_cutoff_invalid"))) => {
                return db::continuous::backoff(&state.pool, &ticket, code).await;
            }
            Err(Ineligible(code)) => {
                reason = code;
                continue;
            }
        };
        if work > state.limits.max_work_minutes {
            reason = "study_actual_candidate_work_limit";
            continue;
        }
        let value = json!(source);
        let job = format!("{:032x}", rand::random::<u128>());
        match db::continuous::admit(
            &state.pool,
            &ticket,
            db::Request {
                owner: &ticket.settings.owner_id,
                study: candidate.study,
                job: &job,
                start: source.execution_started_at,
                cutoff: ticket.cutoff,
                source: &value,
                identity: &source.source_identity,
                work,
                limits: &state.limits,
            },
        )
        .await?
        {
            db::Admission::SourceChanged => {
                return db::continuous::backoff(&state.pool, &ticket, "source_changed").await;
            }
            db::Admission::Resource => {
                db::continuous::backoff(&state.pool, &ticket, "resource_limit").await?;
                return Ok(());
            }
            _ => return Ok(()),
        }
    }
    db::continuous::skipped(&state.pool, &ticket, reason).await
}

pub async fn start_actual_runtime(
    state: Arc<ReplayState>,
    workers: usize,
) -> Result<ActualHandle, String> {
    start_with_replay(state, workers, ActualReplay::Legacy).await
}

#[cfg(test)]
pub(crate) async fn start_lost_ack_fixture(state: Arc<ReplayState>, job_id: String, confirmed: tokio::sync::mpsc::Sender<Job>) -> Result<ActualHandle, String> {
    start_with_replay(state, 1, ActualReplay::LostAck { job_id, confirmed }).await
}

#[cfg(feature = "replay-test-support")]
pub async fn start_actual_runtime_with_fixture(
    state: Arc<ReplayState>, workers: usize, job_id: String, replay: Arc<FixtureReplay>,
) -> Result<ActualHandle, String> {
    start_with_replay(state, workers, ActualReplay::Fixture { job_id, replay }).await
}

#[cfg(feature = "replay-test-support")]
pub async fn start_actual_runtime_with_modules(
    state: Arc<ReplayState>, workers: usize, allowed: super::model::ActualFixtures,
) -> Result<ActualHandle, String> {
    start_with_replay(state, workers, ActualReplay::Modules(allowed)).await
}

async fn start_with_replay(
    state: Arc<ReplayState>, workers: usize, replay: ActualReplay,
) -> Result<ActualHandle, String> {
    let stop = CancellationToken::new();
    let mut handle = ActualHandle {
        stop: stop.clone(),
        task: None,
    };
    if workers == 0 {
        return Ok(handle);
    }
    let owner = tokio::time::timeout(Duration::from_secs(10), connect_owner(&state))
        .await
        .map_err(|_| "actual_runtime_storage_timeout")?
        .map_err(|_| "actual_runtime_storage")?
        .ok_or("actual_runtime_already_owned")?;
    handle.task = Some(tokio::spawn(coordinator(state, workers, stop, owner, replay)));
    Ok(handle)
}

async fn candles(
    job: &Job,
    index: usize,
    client: &MarketDataClient,
    instrument: i64,
    from: i64,
    cutoff: i64,
) -> Result<(Vec<CandleDto>, String, InstrumentTimings), &'static str> {
    let mut rows = Vec::new();
    let mut after = None;
    let mut bytes = 0;
    let mut hash = Sha256::new();
    let mut timings = InstrumentTimings::default();
    for _ in 0..512 {
        let (page, page_ms) = observe_stage(
            job,
            index,
            "market_data_page",
            candle_page(
                client,
                &CandlesQuery {
                    instrument_id: instrument,
                    from_unix: from,
                    to_unix: cutoff,
                    after_unix: after,
                    limit: Some(5000),
                },
                &mut timings,
            ),
        )
        .await;
        let page = page?;
        timings.read_ms += page_ms;
        timings.max_page_ms = timings.max_page_ms.max(page_ms);
        timings.pages += 1;
        if page.candles.is_empty() && page.next_cursor_unix.is_some() {
            return Err("study_actual_pagination_incomplete");
        }
        for row in page.candles {
            if row.open_time_unix < from
                || row.open_time_unix + 60 > cutoff
                || row.open_time_unix % 60 != 0
                || after.is_some_and(|last| row.open_time_unix <= last)
            {
                return Err("study_actual_pagination_nonforward");
            }
            let data = serde_json::to_vec(&row).map_err(|_| "study_actual_input_invalid")?;
            bytes += data.len() + std::mem::size_of::<CandleDto>();
            if bytes > MAX_INPUT_BYTES || rows.len() >= super::model::MAX_CANDLES as usize {
                return Err("study_actual_input_budget_exceeded");
            }
            hash.update(data);
            after = Some(row.open_time_unix);
            rows.push(row);
        }
        match page.next_cursor_unix {
            None => return Ok((rows, format!("{:x}", hash.finalize()), timings)),
            Some(cursor) if Some(cursor) == after => {}
            _ => return Err("study_actual_pagination_incomplete"),
        }
    }
    Err("study_actual_read_budget_exceeded")
}

fn transient_market_error(error: &MdClientError) -> bool {
    match error {
        MdClientError::Network(_) => true,
        MdClientError::Http { status, .. } => matches!(*status, 408 | 425 | 429 | 500..=599),
        MdClientError::Decode(_) => false,
    }
}

fn market_retry_delay(attempt: usize) -> Duration {
    #[cfg(test)]
    {
        let _ = attempt;
        Duration::from_millis(1)
    }
    #[cfg(not(test))]
    {
        Duration::from_millis(250 * (1u64 << attempt.min(3)))
    }
}

async fn candle_page(
    client: &MarketDataClient,
    query: &CandlesQuery,
    timings: &mut InstrumentTimings,
) -> Result<CandlesResponse, &'static str> {
    market_request(
        || client.candles(query, Duration::from_secs(30)),
        Some(timings),
    )
    .await
}

async fn market_request<T, F, Fut>(
    mut request: F,
    mut timings: Option<&mut InstrumentTimings>,
) -> Result<T, &'static str>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, MdClientError>>,
{
    for attempt in 0..MARKET_REQUEST_ATTEMPTS {
        match request().await {
            Ok(page) => {
                if attempt > 0 {
                    if let Some(timings) = timings.as_deref_mut() {
                        timings.retries += attempt;
                    }
                    eprintln!("study_actual event=market_data_request_recovered retries={attempt}");
                }
                return Ok(page);
            }
            Err(error)
                if transient_market_error(&error) && attempt + 1 < MARKET_REQUEST_ATTEMPTS =>
            {
                tokio::time::sleep(market_retry_delay(attempt)).await;
            }
            Err(error) => {
                eprintln!(
                    "study_actual event=market_data_request_failed transient={} attempts={}",
                    transient_market_error(&error),
                    attempt + 1
                );
                return Err("study_actual_market_data_unavailable");
            }
        }
    }
    Err("study_actual_market_data_unavailable")
}

#[cfg(test)]
mod request_tests {
    use super::*;
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::get};
    use serde_json::json;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    async fn fixture(
        failures: usize,
        path: &'static str,
        status: StatusCode,
        body: &'static str,
    ) -> (
        MarketDataClient,
        Arc<AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let app = Router::new().route(path, get(move || {
            let count = count.clone();
            async move {
                let call = count.fetch_add(1, Ordering::SeqCst);
                if call < failures {
                    return (status, body).into_response();
                }
                if path == "/v1/instruments" {
                    return Json(json!({"instruments":[{"id":1,"exchange":"fixture","category":"linear","symbol":"FIX","status":"trading"}]})).into_response();
                }
                Json(json!({"candles":[{"openTimeUnix":60,"open":"1","high":"1","low":"1","close":"1","volume":"0","quoteTurnover":"0"}],"nextCursorUnix":null})).into_response()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (
            MarketDataClient::new(format!("http://{address}"), "fixture"),
            calls,
            server,
        )
    }

    fn query() -> CandlesQuery {
        CandlesQuery {
            instrument_id: 1,
            from_unix: 60,
            to_unix: 120,
            after_unix: None,
            limit: Some(5000),
        }
    }

    #[tokio::test]
    async fn transient_market_failure_retries_then_returns_the_same_page() {
        let (client, calls, server) = fixture(
            1,
            "/v1/candles",
            StatusCode::SERVICE_UNAVAILABLE,
            "not ready",
        )
        .await;
        let page = candle_page(&client, &query(), &mut InstrumentTimings::default()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(page.candles.len(), 1);
        assert_eq!(page.candles[0].open_time_unix, 60);
        server.abort();
    }

    #[tokio::test]
    async fn persistent_market_failure_exhausts_the_bounded_budget() {
        for path in ["/v1/candles", "/v1/instruments"] {
            let (client, calls, server) = fixture(
                MARKET_REQUEST_ATTEMPTS,
                path,
                StatusCode::SERVICE_UNAVAILABLE,
                "not ready",
            )
            .await;
            assert_eq!(
                request_len(&client, path).await,
                Err("study_actual_market_data_unavailable")
            );
            assert_eq!(calls.load(Ordering::SeqCst), 4);
            server.abort();
        }
    }

    async fn request_len(client: &MarketDataClient, path: &str) -> Result<usize, &'static str> {
        if path == "/v1/instruments" {
            market_request(|| client.instruments(), None)
                .await
                .map(|rows| rows.len())
        } else {
            candle_page(client, &query(), &mut InstrumentTimings::default())
                .await
                .map(|page| page.candles.len())
        }
    }

    #[tokio::test]
    async fn catalog_and_candles_retry_only_transient_http_responses() {
        for path in ["/v1/candles", "/v1/instruments"] {
            for status in [408, 425, 429, 500, 502, 503, 504, 599] {
                let (client, calls, server) =
                    fixture(1, path, StatusCode::from_u16(status).unwrap(), "temporary").await;
                assert_eq!(request_len(&client, path).await, Ok(1), "{path} {status}");
                assert_eq!(calls.load(Ordering::SeqCst), 2, "{path} {status}");
                server.abort();
            }
            let empty = if path == "/v1/instruments" {
                r#"{"instruments":[]}"#
            } else {
                r#"{"candles":[],"nextCursorUnix":null}"#
            };
            for (status, body, expected) in [
                (400, "invalid", Err("study_actual_market_data_unavailable")),
                (
                    401,
                    "unauthorized",
                    Err("study_actual_market_data_unavailable"),
                ),
                (
                    403,
                    "forbidden",
                    Err("study_actual_market_data_unavailable"),
                ),
                (404, "absent", Err("study_actual_market_data_unavailable")),
                (200, "not JSON", Err("study_actual_market_data_unavailable")),
                (200, "{}", Err("study_actual_market_data_unavailable")),
                (200, empty, Ok(0)),
            ] {
                let (client, calls, server) =
                    fixture(1, path, StatusCode::from_u16(status).unwrap(), body).await;
                assert_eq!(
                    request_len(&client, path).await,
                    expected,
                    "{path} {status} {body}"
                );
                assert_eq!(calls.load(Ordering::SeqCst), 1, "{path} {status} {body}");
                server.abort();
            }
        }
    }

    #[tokio::test]
    async fn network_error_retries_without_changing_the_result() {
        let mut calls = 0;
        let result = market_request(
            || {
                calls += 1;
                std::future::ready(if calls == 1 {
                    Err(MdClientError::Network("fixture disconnect".into()))
                } else {
                    Ok(42)
                })
            },
            None,
        )
        .await;
        assert_eq!(result, Ok(42));
        assert_eq!(calls, 2);
    }

    #[tokio::test]
    async fn cancelling_pending_request_drops_it_without_another_attempt() {
        let stop = CancellationToken::new();
        let calls = AtomicUsize::new(0);
        let request = market_request(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            stop.cancel();
            std::future::pending::<Result<(), MdClientError>>()
        }, None);
        tokio::select! {
            biased;
            result = request => panic!("pending request completed: {result:?}"),
            _ = stop.cancelled() => {}
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

fn ohlc(rows: &[CandleDto]) -> Result<Vec<OhlcCandle>, &'static str> {
    fn finite(s: &str) -> Result<f64, &'static str> {
        s.parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0)
            .ok_or("study_actual_candle_invalid")
    }
    rows.iter()
        .map(|c| {
            let bar = OhlcCandle {
                open_time_unix: c.open_time_unix,
                open: finite(&c.open)?,
                high: finite(&c.high)?,
                low: finite(&c.low)?,
                close: finite(&c.close)?,
            };
            if bar.high < bar.open.max(bar.close)
                || bar.low > bar.open.min(bar.close)
                || bar.low > bar.high
            {
                return Err("study_actual_candle_invalid");
            }
            Ok(bar)
        })
        .collect()
}

fn select_events(source: &Source, index: usize, setups: Vec<ActualEvent>, cutoff: i64)
    -> Result<(Vec<AnalyticsSetup>, Vec<ActualEvent>, u64, u64), &'static str> {
    let instrument = &source.instruments[index];
    let raw = setups.iter().map(|event| {
        let (open_time_unix, close_time_unix, price) = event.signal()?;
        Ok(AnalyticsSetup {
            exchange_code: instrument.exchange.clone(), category: instrument.category.clone(),
            symbol: instrument.symbol.clone(), open_time_unix, close_time_unix, close_price: price.to_owned(),
        })
    }).collect::<Result<Vec<_>, &'static str>>()?;
    let (selected, raw_count, excluded) = emitted(source, &raw, cutoff)?;
    let selected_times: BTreeSet<_> = selected.iter().map(|s| s.close_time_unix).collect();
    let exported = setups.into_iter().zip(raw)
        .filter_map(|(event, setup)| selected_times.contains(&setup.close_time_unix).then_some(event))
        .collect();
    Ok((selected, exported, raw_count, excluded))
}

pub(crate) fn emitted(
    source: &Source,
    all: &[AnalyticsSetup],
    cutoff: i64,
) -> Result<(Vec<AnalyticsSetup>, u64, u64), &'static str> {
    let start = source.replay_start()?;
    let in_scope = |s: &AnalyticsSetup| {
        s.close_time_unix <= cutoff
            && (s.close_time_unix > start.timestamp()
                || s.close_time_unix == start.timestamp() && start.timestamp_subsec_nanos() == 0)
    };
    let raw = all.iter().filter(|s| in_scope(s)).count() as u64;
    let selected = if !source.analytics.cluster_enabled {
        all.to_vec()
    } else if source.continuous || source.analytics.setup_maturity == Some(0.0) {
        let mut cluster = CausalCluster::new(
            source
                .analytics
                .cluster_gap_minutes
                .ok_or("selection_recipe_unavailable")?
                * 60,
            None,
        )
        .map_err(|_| "selection_recipe_invalid")?;
        let mut selected = Vec::new();
        // Pre-S raw context advances the SAME cluster seed; never restart at export boundary.
        for s in all {
            if cluster
                .observe_raw(s.close_time_unix)
                .map_err(|_| "selection_recipe_invalid")?
            {
                selected.push(s.clone());
            }
        }
        selected
    } else {
        setups_analytics::select_by_maturity(
            all,
            source
                .analytics
                .setup_maturity
                .ok_or("selection_recipe_unavailable")?,
            source
                .analytics
                .cluster_gap_minutes
                .ok_or("selection_recipe_unavailable")?
                * 60,
        )
        .rows
    };
    let selected: Vec<_> = selected.into_iter().filter(in_scope).collect();
    let excluded = raw
        .checked_sub(selected.len() as u64)
        .ok_or("study_actual_selection_counts_invalid")?;
    Ok((selected, raw, excluded))
}

pub(crate) fn evaluate(
    setup: &AnalyticsSetup,
    source: &Source,
    candles: &[OhlcCandle],
    cutoff: i64,
    at: i64,
) -> TradeOutcome {
    let mut trade = setup.clone();
    // Trade evaluator's open axis means entry anchor, not detector candle open.
    trade.open_time_unix = setup.close_time_unix;
    let closed = candles.partition_point(|c| c.open_time_unix.saturating_add(60) <= cutoff);
    evaluate_with_horizon(
        &trade,
        TradeTerms {
            direction: source.direction,
            tp_pct: source.tp_pct,
            sl_pct: source.sl_pct,
            time_shift_minutes: source.analytics.time_shift_minutes,
            price_change_pct: source.analytics.price_change_pct,
        },
        &candles[..closed],
        cutoff,
        at,
        source.analytics.horizon_minutes,
    )
}

fn directional_outcomes(
    source: &Source, selected: &[AnalyticsSetup], rows: &[(i64, setups_optimizer::ExactOhlcv)],
    cutoff: i64, cancel: &CancellationToken,
) -> Result<Vec<TradeOutcome>, &'static str> {
    let Some(first) = selected.first() else { return Ok(Vec::new()); };
    // Selection preserves signal order. Skip the canonical detector prefix, but retain negative shifts.
    let shift = source.analytics.time_shift_minutes * 60;
    let from = first.close_time_unix + shift;
    let until = cutoff.min(selected.last().unwrap().close_time_unix + shift + source.analytics.horizon_minutes * 60);
    let start = rows.partition_point(|(at, _)| *at < from);
    let rows = &rows[start..];
    let end = rows.partition_point(|(at, _)| *at < until);
    let mut bars = Vec::with_capacity(end);
    for (i, &(at, row)) in rows[..end].iter().enumerate() {
        if i % 512 == 0 && cancel.is_cancelled() { return Err("study_actual_cancelled"); }
        bars.push(row.analytics_candle(at));
    }
    let now = chrono::Utc::now().timestamp();
    let mut outcomes = Vec::with_capacity(selected.len());
    for setup in selected {
        if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
        outcomes.push(evaluate(setup, source, &bars, cutoff, now));
    }
    Ok(outcomes)
}

#[derive(Default, Debug)]
struct Aggregate {
    total: u64,
    tp: u64,
    sl: u64,
    gate: u64,
    unclosed: u64,
    no_data: u64,
    sum: f64,
}
impl Aggregate {
    fn observe_signal(&mut self, days: &mut BTreeMap<i64, Aggregate>, close: i64, outcome: &TradeOutcome) -> Result<(), &'static str> {
        self.observe(outcome)?;
        days.entry(close.div_euclid(86400) * 86400).or_default().observe(outcome)?;
        if days.len() > 3661 { return Err("study_actual_daily_budget_exceeded"); }
        Ok(())
    }

    fn observe(&mut self, out: &TradeOutcome) -> Result<(), &'static str> {
        self.total += 1;
        match out.status.as_str() {
            "tp" | "sl" => {
                let r = out
                    .risk_return
                    .filter(|v| v.is_finite())
                    .ok_or("study_actual_closed_r_invariant")?;
                self.sum += r;
                if !self.sum.is_finite() {
                    return Err("study_actual_closed_r_invariant");
                }
                if out.status == "tp" {
                    self.tp += 1
                } else {
                    self.sl += 1
                }
            }
            "gate_failed" => self.gate += 1,
            "unclosed" => self.unclosed += 1,
            "no_data" => self.no_data += 1,
            _ => return Err("study_actual_status_invariant"),
        }
        Ok(())
    }
    fn value(&self) -> Value {
        let closed = self.tp + self.sl;
        json!({"total":self.total,"closed":closed,"tp":self.tp,"sl":self.sl,"tpCount":self.tp,"slCount":self.sl,"gateFailed":self.gate,"gateFailedCount":self.gate,"unclosed":self.unclosed,"unclosedCount":self.unclosed,"noData":self.no_data,"noDataCount":self.no_data,"gatePassed":closed+self.unclosed,"meanR":if closed>0{Some(self.sum/closed as f64)}else{None}})
    }
}

pub(crate) struct DirectionalAggregate {
    last_setup: Option<i64>,
    source: Arc<Source>,
    cutoff: i64,
    seen: BTreeSet<usize>,
    raw: u64,
    excluded: u64,
    period: Aggregate,
    days: BTreeMap<i64, Aggregate>,
}

impl Source {
    pub(crate) fn directional_aggregate(self: &Arc<Self>, cutoff: i64) -> DirectionalAggregate {
        DirectionalAggregate { source: self.clone(), cutoff, seen: BTreeSet::new(), raw: 0, excluded: 0, last_setup: None,
            period: Aggregate::default(), days: BTreeMap::new() }
    }

    pub(crate) async fn directional_result(
        self: &Arc<Self>, cutoff: i64, url: &str, key: &str, cancel: &CancellationToken,
    ) -> Result<Value, &'static str> {
        Ok(self.collect_directional(cutoff, url, key, cancel, None, &mut ReplayTasks::new()).await?.0)
    }

    pub(crate) async fn stage_directional(
        pool: &sqlx::PgPool, job: &Job, url: &str, key: &str, cancel: &CancellationToken,
        tasks: &mut ReplayTasks,
    ) -> Result<DirectionalStage, &'static str> {
        if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
        let mut source = super::model::original_source(pool, job.study, &job.owner).await?;
        if let Some(inputs)=job.source.get("canonicalInputs") {
            source.canonical_inputs=serde_json::from_value(inputs.clone()).map_err(|_|"study_actual_source_invalid")?;
            source.canonical_work(job.cutoff)?;
        } else if source.continuous {
            return Err("study_actual_source_invalid");
        }
        let source = Arc::new(source);
        if source.source_identity != job.identity || json!(&*source) != job.source
            || job.cutoff % 60 != 0 || job.cutoff < source.replay_start()?.timestamp()
            || ExactSnapshot::directional_params((&source.algorithm_id, &source.algorithm_version, source.direction), &source.params).is_err()
        { return Err("study_actual_source_invalid"); }
        let batch = db::create_directional_stage(pool, job).await.map_err(|_| "study_actual_storage_unavailable")?
            .ok_or("study_actual_fence_lost")?;
        let (result, days) = source.collect_directional(job.cutoff, url, key, cancel, Some((pool, job, batch)), tasks).await?;
        Ok(DirectionalStage { result, days, source, job: job.clone(), batch })
    }

    async fn collect_directional(
        self: &Arc<Self>, cutoff: i64, url: &str, key: &str, cancel: &CancellationToken,
        stage: Option<(&sqlx::PgPool, &Job, i32)>,
        tasks: &mut ReplayTasks,
    ) -> Result<(Value, BTreeMap<i64, Aggregate>), &'static str> {
        if self.instruments.is_empty() { return Err("study_actual_instrument_unavailable"); }
        let first = first_signal_open(self.replay_start()?);
        let mut summary = self.directional_aggregate(cutoff);
        let mut manifest = Vec::new();
        let mut bytes = 0usize;
        let mut ids = BTreeSet::new();
        let mut present = 0u64;
        let mut empty_catalog = None;
        for (index, instrument) in self.instruments.iter().enumerate() {
            if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
            if let Some((pool, job, _)) = stage {
                summary.progress(pool, job, "acquiring").await?;
            }
            let batch = self.clone().directional_setups(index, cutoff, url, key, cancel, tasks).await?;
            let (id, mut item) = if let Some(batch) = &batch {
                summary = summary.add(batch)?;
                present += batch.quality.quality().evaluated_minutes;
                let snapshot = &batch.snapshot;
                (snapshot.instrument_id, json!({"readFromUnix":snapshot.canonical_start,
                    "capturedAt":snapshot.captured_at,"inputSha256":batch.fingerprint,
                    "candles":snapshot.retained_rows().len(),"quality":batch.quality.quality(),
                    "rawDetectedCount":batch.raw_count,"clusterExcludedCount":batch.excluded,
                    "artifactSetupCount":batch.outcomes.len()}))
            } else {
                // No eligible minute: resolve identity once without reading a candle prefix.
                if empty_catalog.is_none() {
                    let client = MarketDataClient::new(url, key);
                    empty_catalog = Some(tokio::select! {
                        _ = cancel.cancelled() => return Err("study_actual_cancelled"),
                        catalog = market_request(|| client.instruments(), None) => setups_mdclient::InstrumentsResponse { instruments: catalog? },
                    });
                }
                let id = crate::optimization::snapshot::exact::catalog_id(empty_catalog.as_ref().unwrap(), instrument)
                    .map_err(|e| e.code)?;
                summary = summary.add_rows(self, index, 0, 0, std::iter::empty())?;
                let mut tracker = setups_worker::ReplayQualityTracker::new(cutoff, cutoff, 0);
                tracker.finish();
                (id, json!({"readFromUnix":cutoff,"capturedAt":chrono::Utc::now(),"inputSha256":format!("{:x}",Sha256::digest([])),
                    "candles":0,"quality":tracker.quality(),"rawDetectedCount":0,"clusterExcludedCount":0,"artifactSetupCount":0}))
            };
            if !ids.insert(id) { return Err("study_actual_instrument_unavailable"); }
            item["instrumentId"] = json!(id);
            item["exchange"] = json!(instrument.exchange);
            item["category"] = json!(instrument.category);
            item["symbol"] = json!(instrument.symbol);
            item["observedThroughUnix"] = json!(cutoff);
            bytes += serde_json::to_vec(&item).map_err(|_| "study_actual_manifest_invalid")?.len();
            if bytes > 1024 * 1024 { return Err("study_actual_manifest_budget_exceeded"); }
            if let Some((pool, job, batch_id)) = stage {
                let batch = batch.as_ref().ok_or("study_actual_source_invalid")?;
                let mut rows = Vec::with_capacity(batch.outcomes.len());
                for (event, outcome) in batch.events.iter().zip(&batch.outcomes) {
                    let (open, close, _) = event.signal()?;
                    if open < first || open.checked_add(60) != Some(close) || close > cutoff
                        || outcome.entry_time_unix.into_iter().chain(outcome.close_time_unix).any(|t| t > cutoff - 60)
                    { return Err("study_actual_output_invalid"); }
                    let mut row = json!(outcome);
                    row["symbol"] = json!(instrument.symbol);
                    row["exchange"] = json!(instrument.exchange);
                    row["category"] = json!(instrument.category);
                    row["studyId"] = json!(job.study);
                    row["slotId"] = Value::Null;
                    row["direction"] = json!(self.direction);
                    row["setupTimeUnix"] = json!(close);
                    rows.push(row);
                }
                let emitted = json!(batch.events);
                if serde_json::to_vec(&emitted).map_err(|_| "study_actual_output_invalid")?.len()
                    + serde_json::to_vec(&rows).map_err(|_| "study_actual_output_invalid")?.len() > MAX_INSTRUMENT_OUTPUT
                { return Err("study_actual_output_budget_exceeded"); }
                if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
                if !db::append(pool, job, batch_id, db::InstrumentOutput {
                    exchange: &instrument.exchange, category: &instrument.category, symbol: &instrument.symbol,
                    emitted: &emitted, rows: &rows, quality: &item["quality"],
                }).await.map_err(|_| "study_actual_storage_or_output_budget")? { return Err("study_actual_fence_lost"); }
            }
            manifest.push(item);
        }
        if summary.seen.len() != self.instruments.len() { return Err("study_actual_instrument_unavailable"); }
        if let Some((pool, job, batch)) = stage {
            if !db::directional_stage_matches(pool, job, batch, manifest.len() as i64, summary.period.total as i64)
                .await.map_err(|_| "study_actual_storage_unavailable")? { return Err("study_actual_stage_mismatch"); }
            summary.progress(pool, job, "publishing").await?;
        }
        let daily: Vec<_> = summary.daily().map(|(day, mut counts)| {
            counts["dayUnix"] = json!(day);
            counts["plotAtUnix"] = json!((day as f64).max(self.start_unix).min(cutoff as f64));
            counts["closedCount"] = counts["closed"].clone();
            counts
        }).collect();
        let expected = ((cutoff - first).max(0) / 60) as u64 * self.instruments.len() as u64;
        let last = summary.last_setup.map(|at| chrono::DateTime::from_timestamp(at, 0).ok_or("study_actual_output_invalid")).transpose()?;
        let result = json!({"totals":summary.totals(),"daily":daily,"lastSetupAt":last,
            "coverage":coverage(self.instruments.len(), expected, present),
            "provenance":{"manifest":manifest,"rawDetectedCount":summary.raw,"clusterExcludedCount":summary.excluded,
                "artifactSetupCount":summary.period.total,"retrospective":true,"pointInTimeMarketSnapshot":false}});
        if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
        Ok((result, summary.days))
    }
}

#[derive(Debug)]
pub(crate) struct DirectionalStage {
    result: Value,
    days: BTreeMap<i64, Aggregate>,
    source: Arc<Source>,
    job: Job,
    batch: i32,
}

impl DirectionalStage {
    #[cfg(test)]
    pub(crate) fn result(&self) -> &Value { &self.result }

    pub(crate) async fn publish(self, pool: &sqlx::PgPool, cancel: &CancellationToken) -> Result<(), &'static str> {
        let Self { mut result, days, source, job, batch } = self;
        let totals = result["totals"].take();
        let daily = serde_json::from_value(result["daily"].take()).map_err(|_| "study_actual_daily_invalid")?;
        let mut report = chart(&super::model::OriginalSource::from(&*source), job.cutoff, daily);
        report["coverage"] = result["coverage"].take();
        report["provenance"] = result["provenance"].take();
        report["provenance"]["replayBatchId"] = json!(batch);
        report["lastSetupAt"] = result["lastSetupAt"].take();
        let permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("study_actual_cancelled"),
            lease = crate::resources::ComputeBudget::process().acquire_packet(1, 32 << 20, 0) => lease,
        };
        let presentation = prepare_actual(pool, &job, &source, &days, &totals).await?
            .ok_or("study_presentation_source_unavailable")?;
        drop(permit);
        if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
        if !db::finish_with_presentation(pool, &job, &report, &totals, Some(&presentation)).await
            .map_err(|_| "study_actual_storage_unavailable")? { return Err("study_actual_fence_lost"); }
        Ok(())
    }
}

fn coverage(instruments: usize, expected: u64, present: u64) -> Value {
    json!({"status":if present==0{"empty"}else if present<expected{"partial"}else{"complete"},
        "instrumentsExpected":instruments,"instrumentsRead":instruments,"expectedMinutes":expected,
        "presentMinutes":present,"missingMinutes":expected.saturating_sub(present),"pointInTimeMarketSnapshot":false})
}

impl DirectionalAggregate {
    async fn progress(&self, pool: &sqlx::PgPool, job: &Job, stage: &str) -> Result<(), &'static str> {
        let value = json!({"instrumentsTotal":self.source.instruments.len(),"instrumentsDone":self.seen.len(),
            "rawDetectedCount":self.raw,"clusterExcludedCount":self.excluded,"evaluatedSetups":self.period.total});
        if !db::progress(pool, job, stage, &value).await.map_err(|_| "study_actual_storage_unavailable")? {
            return Err("study_actual_fence_lost");
        }
        Ok(())
    }

    // Consume the accumulator so a failed instrument cannot leave a usable partial sum.
    pub(crate) fn add(self, batch: &DirectionalSetups) -> Result<Self, &'static str> {
        if batch.snapshot.cutoff != self.cutoff || batch.events.len() != batch.outcomes.len() {
            return Err("study_actual_output_invalid");
        }
        let rows = batch.events.iter().zip(&batch.outcomes).map(|(event, out)| Ok((event.signal()?.1, out)));
        self.add_rows(&batch.source, batch.index, batch.raw_count, batch.excluded, rows)
    }

    fn add_rows<'a>(mut self, source: &Arc<Source>, index: usize, raw: u64, excluded: u64,
        rows: impl ExactSizeIterator<Item = Result<(i64, &'a TradeOutcome), &'static str>>,
    ) -> Result<Self, &'static str> {
        if !Arc::ptr_eq(&self.source, source) || index >= source.instruments.len() || !self.seen.insert(index) {
            return Err("study_actual_source_invalid");
        }
        if raw.checked_sub(excluded) != Some(rows.len() as u64) { return Err("study_actual_selection_counts_invalid"); }
        for row in rows {
            let (close, out) = row?;
            if close > self.cutoff || out.observed_through_unix != self.cutoff { return Err("study_actual_output_invalid"); }
            self.period.observe_signal(&mut self.days, close, out)?;
            self.last_setup = self.last_setup.max(Some(close));
        }
        self.raw += raw;
        self.excluded += excluded;
        Ok(self)
    }

    pub(crate) fn totals(&self) -> Value {
        let mut totals = self.period.value();
        totals["rawDetectedCount"] = json!(self.raw);
        totals["clusterExcludedCount"] = json!(self.excluded);
        totals
    }

    pub(crate) fn daily(&self) -> impl Iterator<Item = (i64, Value)> + '_ {
        self.days.iter().map(|(&day, counts)| (day, counts.value()))
    }
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_selected(
    selected: Vec<AnalyticsSetup>,
    source: &Source,
    bars: &[OhlcCandle],
    job: &Job,
    aggregate: &mut Aggregate,
    days: &mut BTreeMap<i64, Aggregate>,
    cancel: &setups_replay::CancelToken,
) -> Result<Vec<Value>, &'static str> {
    let mut rows = Vec::with_capacity(selected.len());
    for (ordinal, s) in selected.into_iter().enumerate() {
        // A single scan is bounded by MAX_CANDLES. Yield between small groups
        // so deadline/ownership cancellation is polled during a large cohort.
        if ordinal % 16 == 0 {
            tokio::task::yield_now().await;
        }
        if cancel.is_cancelled() {
            return Err("study_actual_cancelled");
        }
        let outcome = evaluate(&s, source, bars, job.cutoff, chrono::Utc::now().timestamp());
        aggregate.observe_signal(days, s.close_time_unix, &outcome)?;
        let mut row = serde_json::to_value(&outcome).map_err(|_| "study_actual_output_invalid")?;
        let object = row.as_object_mut().unwrap();
        for (key, value) in [
            ("symbol", json!(s.symbol)),
            ("exchange", json!(s.exchange_code)),
            ("category", json!(s.category)),
            ("studyId", json!(job.study)),
            ("slotId", Value::Null),
            ("direction", json!(source.direction)),
            ("setupTimeUnix", json!(s.close_time_unix)),
        ] {
            object.insert(key.into(), value);
        }
        rows.push(row);
    }
    Ok(rows)
}

pub(super) fn validate_resistance_source(source: &Source, cutoff: i64) -> Result<(), &'static str> {
    use setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION;
    if source.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION {
        return Err("study_actual_algorithm_version_unavailable");
    }
    let params = source.native_params.as_ref().ok_or("study_actual_source_invalid")?;
    if !source.params.is_null() || !matches!(source.direction, setups_analytics::TradeDirection::Short)
        || params.validate().is_err() || source.instruments.is_empty()
        || cutoff < source.replay_start()?.timestamp()
    {
        return Err("study_actual_source_invalid");
    }
    Ok(())
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct ResistanceSetups {
    pub setups: Vec<setups_detector::ResistanceShortSetup>,
    // OPEN-axis intervals include warmup; only the counters exclude it.
    pub readiness: Vec<setups_replay::ResistanceReplayReadiness>,
    pub gaps: Vec<setups_replay::ResistanceReplayGap>,
    pub evaluated_export_minutes: u64,
    pub unavailable_export_minutes: u64,
}

struct ResistanceInput(ExactSnapshot);

impl setups_replay::OhlcSource for ResistanceInput {
    async fn read(&self, q: &setups_replay::OhlcSourceQuery) -> setups_replay::OhlcSourceResult {
        if q.from_unix < self.0.canonical_start || q.to_unix > self.0.cutoff || q.limit == Some(0) {
            return Err("study_actual_source_invalid".into());
        }
        let rows = self.0.retained_rows();
        let start = rows.partition_point(|(at, _)| *at < q.from_unix || q.after_unix.is_some_and(|after| *at <= after));
        let rows = &rows[start..];
        let count = rows.partition_point(|(at, _)| *at < q.to_unix);
        let n = count.min(q.limit.unwrap_or(u32::MAX) as usize).min(setups_replay::PAGE_LIMIT);
        let bars = rows[..n].iter().map(|&(at, bar)| setups_replay::OhlcBarDto {
            open_time_unix: at, close_time_unix: at + 60, high: bar.high, low: bar.low, close: bar.close,
        }).collect();
        Ok(setups_replay::OhlcPage { bars, next_cursor_unix: (n < count).then(|| rows[n-1].0) })
    }
}

impl Source {
    pub(crate) async fn resistance_market_setups(
        &self, index: usize, cutoff: i64, work: i64, url: &str, key: &str, stop: &CancellationToken,
    ) -> Result<(ResistanceSetups, Vec<(AnalyticsSetup, TradeOutcome)>, Value), &'static str> {
        validate_resistance_job(self, cutoff, work)?;
        let instrument = self.instruments.get(index).ok_or("study_actual_source_invalid")?;
        let reserved = self.canonical_inputs[index];
        let budget = crate::resources::ComputeBudget::process();
        let mut memory = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err("study_actual_cancelled"),
            lease = budget.reserve_replay((MAX_INPUT_BYTES + MAX_INSTRUMENT_OUTPUT) as u64) => lease.map_err(|_| "study_actual_input_budget_exceeded")?,
        };
        let (mut inputs, _) = acquire_instruments(std::slice::from_ref(instrument), cutoff, url, key, MAX_INPUT_BYTES, stop, reserved.1)
            .await.map_err(|e| if stop.is_cancelled() { "study_actual_cancelled" } else { e.code })?;
        let snapshot = inputs.pop().ok_or("study_actual_source_invalid")?;
        if (snapshot.instrument_id, snapshot.canonical_start) != reserved || snapshot.cutoff != cutoff {
            return Err("study_actual_source_changed");
        }
        let input = ResistanceInput(snapshot);
        let cancel = setups_replay::CancelToken::new();
        tokio::select! {
            biased;
            _ = stop.cancelled() => { cancel.cancel(); Err("study_actual_cancelled") },
            result = async {
                let _cpu = memory.acquire_reserved_cpu().await;
                let replay = self.resistance_setups(index, &input, cutoff, work, &cancel, Default::default()).await?;
                let raw: Vec<_> = replay.setups.iter().map(|signal| AnalyticsSetup {
                    exchange_code: instrument.exchange.clone(),
                    category: instrument.category.clone(),
                    symbol: instrument.symbol.clone(),
                    open_time_unix: signal.open_time_unix,
                    close_time_unix: signal.close_time_unix,
                    close_price: signal.close_price.to_string(),
                }).collect();
                let (selected, _, _) = emitted(self, &raw, cutoff)?;
                drop(raw);
                let outcomes = directional_outcomes(self, &selected, input.0.retained_rows(), cutoff, stop)?;
                let mut hash = Sha256::new();
                hash.update(b"resistance-exact-ohlcv-v1");
                for v in [reserved.0, reserved.1, cutoff] { hash.update(v.to_le_bytes()); }
                for chunk in input.0.retained_rows().chunks(1024) {
                    if stop.is_cancelled() { return Err("study_actual_cancelled"); }
                    for (at, row) in chunk {
                        hash.update(at.to_le_bytes());
                        for v in [row.open,row.high,row.low,row.close,row.volume] { hash.update(v.units().to_le_bytes()); }
                    }
                }
                let manifest = json!({"capturedAt":input.0.captured_at,"candles":input.0.retained_rows().len(),"inputSha256":format!("{:x}",hash.finalize())});
                Ok((replay, selected.into_iter().zip(outcomes).collect(), manifest))
            } => result,
        }
    }

    /// The caller supplies frozen, exhaustive OHLC for the indexed canonical instrument.
    pub(crate) async fn resistance_setups<S: setups_replay::OhlcSource>(
        &self, index: usize, input: &S, cutoff: i64, work: i64,
        cancel: &setups_replay::CancelToken, limits: setups_replay::ResistanceReplayLimits,
    ) -> Result<ResistanceSetups, &'static str> {
        const MAX_COVERAGE_INTERVALS: usize = 32_768;
        use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity};
        use setups_replay::{ResistanceReplayOptions, ResistanceReplayStop, resistance_replay_page};
        if self.algorithm_id != setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID {
            return Err("study_actual_source_invalid");
        }
        validate_resistance_job(self, cutoff, work)?;
        let instrument = self.instruments.get(index).ok_or("study_actual_source_invalid")?;
        let (id, canonical_start) = self.canonical_inputs[index];
        let identity = ResistanceDetectorIdentity {
            source: setups_indicators::Identity {
                venue: instrument.exchange.clone(), instrument: instrument.symbol.clone(),
                source: format!("{}:{id}", instrument.category), snapshot: self.source_identity.clone(),
                timeframe: setups_indicators::Timeframe::MINUTE, canonical_start,
            },
            consumer: "study_actual".into(),
        };
        let params = self.native_params.as_ref().ok_or("study_actual_source_invalid")?;
        // Selection is in candle opens; the replay exports signal closes in [from, to).
        let from = self.selection_from_open_unix.max(canonical_start) + 60;
        let mut checkpoint = None;
        let mut result = ResistanceSetups::default();
        let mut remaining = MAX_INSTRUMENT_OUTPUT;
        loop {
            if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
            let page = resistance_replay_page(ResistanceReplayOptions {
                source: input, identity: &identity, params: params.clone(),
                bootstrap: ResistanceBootstrap::IndependentReplay { emission_floor: from },
                from_unix: from, to_unix: cutoff + 1, observation_cutoff: cutoff,
                detector_limits: Default::default(), checkpoint: checkpoint.as_ref(), cancel: Some(cancel),
            }, setups_replay::ResistanceReplayLimits {
                max_output_bytes: limits.max_output_bytes.min(remaining),
                max_setups: limits.max_setups.min(50_000 - result.setups.len()), ..limits
            }).await.map_err(|_| "study_actual_replay_failed")?;
            if cancel.is_cancelled() || page.stop == ResistanceReplayStop::Cancelled {
                return Err("study_actual_cancelled");
            }
            remaining = remaining.checked_sub(page.setup_bytes).ok_or("study_actual_output_budget_exceeded")?;
            result.setups.extend(page.setups);
            result.evaluated_export_minutes += u64::from(page.evaluated_export_minutes);
            result.unavailable_export_minutes += u64::from(page.unavailable_export_minutes);
            for interval in page.readiness {
                if let Some(last) = result.readiness.last_mut().filter(|last| {
                    last.to_open_unix == interval.from_open_unix && last.score == interval.score
                        && last.divergence_gate == interval.divergence_gate
                }) {
                    last.to_open_unix = interval.to_open_unix;
                } else {
                    if result.readiness.len() + result.gaps.len() >= MAX_COVERAGE_INTERVALS {
                        return Err("study_actual_output_budget_exceeded");
                    }
                    result.readiness.push(interval);
                }
            }
            for gap in page.gaps {
                if let Some(last) = result.gaps.last_mut().filter(|last| last.to_open_unix == gap.from_open_unix) {
                    last.to_open_unix = gap.to_open_unix;
                } else {
                    if result.readiness.len() + result.gaps.len() >= MAX_COVERAGE_INTERVALS {
                        return Err("study_actual_output_budget_exceeded");
                    }
                    result.gaps.push(gap);
                }
            }
            if page.stop == ResistanceReplayStop::Complete { return Ok(result); }
            if page.processed_minutes == 0 { return Err("study_actual_output_budget_exceeded"); }
            checkpoint = Some(page.checkpoint);
            tokio::task::yield_now().await;
        }
    }
}

fn validate_resistance_job(source: &Source, cutoff: i64, work: i64) -> Result<(), &'static str> {
    validate_resistance_source(source, cutoff)?;
    // Charge the full detector prefix, not the numeric baseline window.
    if source.canonical_work(cutoff)? != work {
        return Err("study_actual_source_invalid");
    }
    Ok(())
}

async fn compute(
    state: &ReplayState,
    job: &Job,
    cancel: &setups_replay::CancelToken,
    replay: &ActualReplay,
) -> Result<(), &'static str> {
    let source: Source =
        serde_json::from_value(job.source.clone()).map_err(|_| "study_actual_source_invalid")?;
    if source.source_identity != job.identity {
        return Err("study_actual_source_identity_invalid");
    }
    let native = source.algorithm_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID;
    if native {
        validate_resistance_job(&source, job.cutoff, job.work_minutes)?;
    } else if source.native_params.is_some() {
        return Err("study_actual_source_invalid");
    }
    let first_open = first_signal_open(source.replay_start()?);
    #[cfg(feature = "replay-test-support")]
    let module = match replay {
        ActualReplay::Modules(allowed) => super::model::fixture_module(allowed, &source.algorithm_id, &source.algorithm_version)
            .map_err(|_| "study_actual_algorithm_version_unavailable")?,
        _ => None,
    };
    #[cfg(feature = "replay-test-support")]
    let prepared = module.map(|module| module.prepare(&source.params)
        .map_err(|_| "study_actual_source_invalid")).transpose()?;
    let fixture_minutes = {
        #[cfg(feature = "replay-test-support")]
        { prepared.as_ref().map(|(_, minutes)| *minutes as i64) }
        #[cfg(not(feature = "replay-test-support"))]
        { None }
    };
    let (params, warmup_minutes) = if native { (None, 0) } else if let Some(minutes) = fixture_minutes {
        source.refresh_eligibility(job.cutoff, minutes, true)?;
        (None, minutes)
    } else {
        let params: setups_domain::AlgorithmParams = serde_json::from_value(source.params.clone())
            .map_err(|_| "study_actual_source_invalid")?;
        super::model::validate_replay_params(&source.algorithm_id, &source.algorithm_version, &params)
            .map_err(|_| "study_actual_algorithm_version_unavailable")?;
        let minutes = i64::from(params.baseline_long_days()) * 1440;
        (Some(params), minutes)
    };
    let (warmup, read_from) = source.read_bounds(warmup_minutes)?;
    let budget = crate::resources::ComputeBudget::process();
    let client = MarketDataClient::new(&state.market_url, &state.market_key)
        .with_fresh_pressure(budget.fresh_pressure().clone());
    let catalog = if native { Vec::new() } else { observe_stage(job, 0, "catalog", market_request(|| client.instruments(), None))
        .await
        .0? };
    #[cfg(test)]
    let inspect = native && matches!(replay, ActualReplay::Inspect(_));
    #[cfg(not(test))]
    let inspect = false;
    let batch = if inspect { None } else { Some(db::create_batch(&state.pool, job)
        .await
        .map_err(|_| "study_actual_storage_unavailable")?
        .ok_or("study_actual_fence_lost")?) };
    let mut aggregate = Aggregate::default();
    let mut days: BTreeMap<i64, Aggregate> = BTreeMap::new();
    let mut manifest = Vec::new();
    let (mut raw_total, mut excluded_total) = (0, 0);
    let mut present_minutes = 0u64;
    let mut manifest_bytes = 0usize;
    let mut total_timings = InstrumentTimings::default();
    let mut group = Vec::new().into_iter();
    let mut width = 1usize;
    for (index, instrument) in source.instruments.iter().enumerate() {
        if native {
            if cancel.is_cancelled() { return Err("study_actual_cancelled"); }
            let stop = CancellationToken::new();
            let _guard = stop.clone().drop_guard();
            let (signals, trades, capture) = source.resistance_market_setups(index, job.cutoff, job.work_minutes,
                &state.market_url, &state.market_key, &stop).await?;
            let minutes = |from: i64, to: i64| ((to.min(job.cutoff) - from.max(first_open)).max(0) / 60) as u64;
            let evaluated: u64 = signals.readiness.iter().filter(|r| r.score == setups_indicators::ResistanceReadiness::Ready
                && r.divergence_gate != setups_indicators::ResistanceGate::Unavailable)
                .map(|r| minutes(r.from_open_unix, r.to_open_unix)).sum();
            let gaps: u64 = signals.gaps.iter().map(|g| minutes(g.from_open_unix, g.to_open_unix)).sum();
            let expected = minutes(first_open, job.cutoff);
            present_minutes += evaluated;
            let quality = json!({"evaluatedMinutes":evaluated,"unavailableMinutes":expected-evaluated,"gapMinutes":gaps});
            let times: BTreeSet<_> = trades.iter().map(|(s,_)| s.close_time_unix).collect();
            let raw = signals.setups.iter().filter(|s| s.open_time_unix >= first_open).count();
            let excluded = raw.checked_sub(trades.len()).ok_or("study_actual_selection_counts_invalid")?;
            let emitted = json!(signals.setups.iter().filter(|s| times.contains(&s.close_time_unix)).collect::<Vec<_>>());
            let mut rows = Vec::with_capacity(trades.len());
            for (signal, outcome) in trades {
                aggregate.observe_signal(&mut days, signal.close_time_unix, &outcome)?;
                let mut row = json!(outcome);
                row["symbol"] = json!(instrument.symbol);
                row["exchange"] = json!(instrument.exchange);
                row["category"] = json!(instrument.category);
                row["studyId"] = json!(job.study);
                row["slotId"] = Value::Null;
                row["direction"] = json!(source.direction);
                row["setupTimeUnix"] = json!(signal.close_time_unix);
                rows.push(row);
            }
            if serde_json::to_vec(&(&emitted,&rows)).map_err(|_| "study_actual_output_invalid")?.len() > MAX_INSTRUMENT_OUTPUT {
                return Err("study_actual_output_budget_exceeded");
            }
            if let Some(batch) = batch {
                if !db::append(&state.pool, job, batch, db::InstrumentOutput { exchange:&instrument.exchange,
                    category:&instrument.category, symbol:&instrument.symbol, emitted:&emitted, rows:&rows, quality:&quality })
                    .await.map_err(|_| "study_actual_storage_or_output_budget")? { return Err("study_actual_fence_lost"); }
            }
            let (id, start) = source.canonical_inputs[index];
            let item = json!({"instrumentId":id,"exchange":instrument.exchange,"category":instrument.category,"symbol":instrument.symbol,
                "capturedAt":capture["capturedAt"],"candles":capture["candles"],"inputSha256":capture["inputSha256"],
                "readFromUnix":start,"observedThroughUnix":job.cutoff,"quality":quality,"rawDetectedCount":raw,
                "clusterExcludedCount":excluded,"artifactSetupCount":rows.len()});
            manifest_bytes += serde_json::to_vec(&item).map_err(|_| "study_actual_manifest_invalid")?.len();
            if manifest_bytes > 1024*1024 { return Err("study_actual_manifest_budget_exceeded"); }
            manifest.push(item);
            raw_total += raw as u64;
            excluded_total += excluded as u64;
            continue;
        }
        let batch = batch.ok_or("study_actual_fence_lost")?;
        let context_open = source.selection_from_open_unix;
        let progress = json!({"instrumentsTotal":source.instruments.len(),"instrumentsDone":index,"rawDetectedCount":raw_total,"clusterExcludedCount":excluded_total,"evaluatedSetups":aggregate.total});
        let (progress_result, progress_ms) = observe_stage(
            job,
            index,
            "progress",
            db::progress(&state.pool, job, "acquiring", &progress),
        )
        .await;
        if !progress_result.map_err(|_| "study_actual_storage_unavailable")? {
            return Err("study_actual_fence_lost");
        }
        if group.len() == 0 {
            let mut reads = Vec::new();
            for (offset, item) in source.instruments[index..].iter().take(width).enumerate() {
                let reservation = if offset == 0 { None } else {
                    let Some(extra) = budget.try_actual_read(2 * MAX_INPUT_BYTES as u64) else { break };
                    Some(extra)
                };
                let mut matches = catalog.iter().filter(|c| c.exchange == item.exchange
                    && c.category == item.category && c.symbol == item.symbol);
                let id = matches.next().ok_or("study_actual_instrument_unavailable")?.id;
                if matches.next().is_some() { return Err("study_actual_instrument_unavailable"); }
                let client = &client;
                reads.push(async move {
                    let page = if first_open >= job.cutoff {
                        (Vec::new(), format!("{:x}", Sha256::digest([])), InstrumentTimings::default())
                    } else {
                        candles(job, index + offset, client, id, read_from, job.cutoff).await?
                    };
                    Ok::<_, &'static str>((id, page, reservation))
                });
            }
            // Ordered, scoped futures: no detached requests on error or timeout.
            let inputs = futures::future::try_join_all(reads).await?;
            width = if inputs.iter().any(|(_, (_, _, t), _)| t.retries > 0 || t.max_page_ms >= 500) {
                1
            } else { inputs.len() + 1 };
            group = inputs.into_iter();
        }
        let (instrument_id, (input, fingerprint, read_timings), reservation) =
            group.next().expect("each group starts with the current instrument");
        drop(reservation); // This input now occupies the serial lane.
        // Input is already resident. Reserve the replay copy, OHLC and output scratch.
        let scratch = MAX_INPUT_BYTES + input.len() * std::mem::size_of::<OhlcCandle>()
            + 2 * MAX_INSTRUMENT_OUTPUT;
        let (lease, admission_ms) = observe_stage(job, index, "compute_admission",
            crate::resources::ComputeBudget::process().acquire_packet(1, scratch as u64, 0),
        ).await;
        let bars = ohlc(&input)?;
        present_minutes += input
            .iter()
            .filter(|b| {
                b.open_time_unix >= first_open
                    && b.open_time_unix + 60 <= job.cutoff
            })
            .count() as u64;
        let data = ArrayCandleSource::new(
            input
                .iter()
                .map(|c| CandleBarDto {
                    open_time_unix: c.open_time_unix,
                    close: c.close.clone(),
                    volume: c.volume.clone(),
                    quote_turnover: c.quote_turnover.clone(),
                })
                .collect(),
        );
        let (replay_result, replay_ms) = observe_stage(job, index, "replay", async {
            #[cfg(feature = "replay-test-support")]
            if let Some((factory, _)) = &prepared {
                let mut detect = factory();
                let result = setups_replay::replay_with_detector_bounded(&data, setups_replay::ReplayWindow {
                    from_unix: context_open, to_unix: job.cutoff, warmup_unix: warmup,
                    required_history_minutes: warmup_minutes as u64, cancel: Some(cancel),
                }, 50_000, MAX_INSTRUMENT_OUTPUT, |bar| {
                    let (status, setup) = detect(bar);
                    Ok(setups_replay::ReplayObservation { status, setup, skip_reason: None, missing_minutes: None })
                }).await.map_err(|_| "study_actual_replay_failed")?;
                return Ok((result.setups.into_iter().map(ActualEvent::Module).collect(), result.quality, result.cancelled));
            }
            let result = replay.run(job, ReplayRunOptions {
                    source: &data,
                    from_unix: context_open,
                    to_unix: job.cutoff,
                    params: params.clone(),
                    last_setup_unix: None,
                    warmup_unix: Some(warmup),
                    cancel: Some(cancel),
            }).await.map_err(|_| "study_actual_replay_failed")?;
            let setups: Vec<_> = result.setups.into_iter().map(ActualEvent::Legacy).collect();
            Ok::<_, &'static str>((setups, result.quality, result.cancelled))
        }).await;
        let (setups, quality, cancelled) = replay_result?;
        if cancelled {
            return Err("study_actual_cancelled");
        }
        drop(data);
        let (selected, exported, raw_count, excluded) = select_events(&source, index, setups, job.cutoff)?;
        raw_total += raw_count;
        excluded_total += excluded;
        let (evaluation_result, evaluate_ms) = observe_stage(
            job,
            index,
            "evaluate",
            evaluate_selected(
                selected,
                &source,
                &bars,
                job,
                &mut aggregate,
                &mut days,
                cancel,
            ),
        )
        .await;
        let rows = evaluation_result?;
        drop(bars);
        let emitted = json!(exported);
        let quality = json!(quality);
        if serde_json::to_vec(&emitted)
            .map_err(|_| "study_actual_output_invalid")?
            .len()
            + serde_json::to_vec(&rows)
                .map_err(|_| "study_actual_output_invalid")?
                .len()
            > MAX_INSTRUMENT_OUTPUT
        {
            return Err("study_actual_output_budget_exceeded");
        }
        drop(lease);
        let (append_result, append_ms) = observe_stage(
            job,
            index,
            "append",
            db::append(
                &state.pool,
                job,
                batch,
                db::InstrumentOutput {
                    exchange: &instrument.exchange,
                    category: &instrument.category,
                    symbol: &instrument.symbol,
                    emitted: &emitted,
                    rows: &rows,
                    quality: &quality,
                },
            ),
        )
        .await;
        if !append_result.map_err(|_| "study_actual_storage_or_output_budget")? {
            return Err("study_actual_fence_lost");
        }
        let timings = InstrumentTimings {
            progress_ms,
            read_ms: read_timings.read_ms,
            replay_ms,
            evaluate_ms,
            append_ms,
            pages: read_timings.pages,
            retries: read_timings.retries,
            max_page_ms: read_timings.max_page_ms,
            max_replay_ms: replay_ms,
            max_evaluate_ms: evaluate_ms,
            max_append_ms: append_ms,
        };
        total_timings += timings;
        eprintln!(
            "study_actual event=instrument_timing study_id={} revision={} instrument_index={index} candles={} pages={} retries={} read_ms={} max_page_ms={} admission_ms={admission_ms} replay_ms={} evaluate_ms={} append_ms={} progress_ms={progress_ms}",
            job.study,
            job.revision,
            input.len(),
            timings.pages,
            timings.retries,
            timings.read_ms,
            timings.max_page_ms,
            timings.replay_ms,
            timings.evaluate_ms,
            timings.append_ms,
        );
        let item = json!({"exchange":instrument.exchange,"category":instrument.category,"symbol":instrument.symbol,"instrumentId":instrument_id,"readFromUnix":read_from,"observedThroughUnix":job.cutoff,"capturedAt":chrono::Utc::now(),"inputSha256":fingerprint,"candles":input.len(),"quality":quality,"rawDetectedCount":raw_count,"clusterExcludedCount":excluded,"artifactSetupCount":rows.len()});
        manifest_bytes = manifest_bytes.saturating_add(
            serde_json::to_vec(&item)
                .map_err(|_| "study_actual_manifest_invalid")?
                .len(),
        );
        if manifest_bytes > 1024 * 1024 {
            return Err("study_actual_manifest_budget_exceeded");
        }
        manifest.push(item);
        tokio::task::yield_now().await;
    }
    eprintln!(
        "study_actual event=compute_timing study_id={} revision={} instruments={} pages={} retries={} read_ms={} replay_ms={} evaluate_ms={} append_ms={} progress_ms={} max_page_ms={} max_replay_ms={} max_evaluate_ms={} max_append_ms={}",
        job.study,
        job.revision,
        source.instruments.len(),
        total_timings.pages,
        total_timings.retries,
        total_timings.read_ms,
        total_timings.replay_ms,
        total_timings.evaluate_ms,
        total_timings.append_ms,
        total_timings.progress_ms,
        total_timings.max_page_ms,
        total_timings.max_replay_ms,
        total_timings.max_evaluate_ms,
        total_timings.max_append_ms,
    );
    let actual_counts=aggregate.value();
    let original_source=super::model::OriginalSource::from(&source);
    let daily=days.iter().map(|(&day,a)|json!({"dayUnix":day,"plotAtUnix":(day as f64).max(source.start_unix).min(job.cutoff as f64),"meanR":a.value()["meanR"],"closedCount":a.tp+a.sl,"tpCount":a.tp,"slCount":a.sl})).collect();
    let mut report = chart(&original_source, job.cutoff, daily);
    let expected_minutes = ((job.cutoff - first_open).max(0)
        / 60) as u64
        * source.instruments.len() as u64;
    report["coverage"] = coverage(source.instruments.len(), expected_minutes, present_minutes);
    report["provenance"] = json!({"manifest":manifest,"rawDetectedCount":raw_total,"clusterExcludedCount":excluded_total,"artifactSetupCount":aggregate.total,"retrospective":true,"pointInTimeMarketSnapshot":false});
    let mut totals = aggregate.value();
    totals["rawDetectedCount"] = json!(raw_total);
    totals["clusterExcludedCount"] = json!(excluded_total);
    #[cfg(test)]
    if let ActualReplay::Inspect(tx) = replay {
        return tx.try_send((report, totals)).map_err(|_| "study_actual_output_invalid");
    }
    let presentation=prepare_actual(&state.pool,job,&source,&days,&actual_counts).await?;
    if !db::progress(&state.pool,job,"publishing",&json!({"instrumentsTotal":source.instruments.len(),"instrumentsDone":source.instruments.len(),"rawDetectedCount":raw_total,"clusterExcludedCount":excluded_total,"evaluatedSetups":aggregate.total})).await.map_err(|_|"study_actual_storage_unavailable")? {return Err("study_actual_fence_lost");}
    if !db::finish_with_presentation(&state.pool, job, &report, &totals,presentation.as_ref())
        .await
        .map_err(|_| "study_actual_storage_unavailable")?
    {
        return Err("study_actual_fence_lost");
    }
    Ok(())
}

async fn prepare_actual(pool: &sqlx::PgPool, job: &Job, source: &Source, days: &BTreeMap<i64, Aggregate>, actual_counts: &Value)
    -> Result<Option<setups_db::study_presentation::Prepared>, &'static str> {
    let original_source=super::model::OriginalSource::from(source);
    Ok(match crate::study_presentation::original(pool,&job.owner,job.study,&original_source).await {
        Ok((original,observed,_))=>{
            let include_gate=source.objective.trend_mode.is_mean() && source.objective.forecast.is_none();
            let actual=days.iter().filter_map(|(&day,a)| {
                let row_count=a.total-if include_gate {0}else{a.gate};
                (row_count>0).then(||setups_domain::expectancy::UtcDailyInput{day_start_unix:day,row_count,tp_count:a.tp,sl_count:a.sl,mean_r:if a.tp+a.sl>0 {Some(a.sum/(a.tp+a.sl) as f64)}else{None}})
            }).collect::<Vec<_>>();
            let actual_observed=days.iter().map(|(&day,a)|Ok(setups_db::study_display::DisplayDay{day_unix:day,
                date:setups_domain::expectancy::utc_date(day).map_err(|_|"study_actual_daily_invalid")?,sum_r:a.sum,
                mean_r:if a.tp+a.sl>0{Some(a.sum/(a.tp+a.sl) as f64)}else{None},closed_count:a.tp+a.sl,tp_count:a.tp,sl_count:a.sl})).collect::<Result<Vec<_>,&'static str>>()?;
            Some(crate::study_presentation::render_owned(pool,||crate::study_presentation::prepare(
                &job.owner,job.study,&original_source,&original,observed,&actual,actual_observed,job.cutoff,Some(job.revision),Some(actual_counts))).await?)
        },
        // Expected legacy absence keeps the original post-only diagnostics
        // usable. Corruption/transient storage failures never count as absence.
        Err("original_outcomes_not_persisted"|"original_series_unavailable")=>None,
        Err(code)=>return Err(code),
    })
}

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../../db/tests/resistance_manifest_support/mod.rs"]
mod isolated_pg;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    pub(crate) fn source() -> Source {
        serde_json::from_value(json!({"algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","params":setups_domain::AlgorithmParams::default(),
            "instruments":[{"exchange":"fixture","category":"linear","symbol":"FIX"}],"startUnix":0.0,"executionStartedAt":"1970-01-01T00:00:00Z","selectionFromOpenUnix":-60,
            "direction":"short","analytics":{"clusterEnabled":true,"clusterGapMinutes":1,"timeShiftMinutes":1,"priceChangePct":null,"setupMaturity":0.0,"horizonMinutes":10},
            "tpPct":10.0,"slPct":10.0,"continuous":true,"objective":{"version":1,"trendMode":"mean","trendBendDays":"linear","trendBlendLambda":0.5},
            "originalEndpoint":{},"sourceArtifactId":null,"artifact":null,"sourceIdentity":"fixture"})).unwrap()
    }
    #[tokio::test]
    async fn resistance_actual_pages_match_single_pass_and_stop_at_cutoff() {
        use setups_replay::{ArrayOhlcSource, OhlcBarDto, ResistanceReplayLimits};
        let mut job = source();
        job.algorithm_id = setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID.into();
        job.algorithm_version = setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION.into();
        job.params = Value::Null;
        job.native_params = Some(serde_json::from_value(json!({"approachDistancePct":3,"minScore":2,"cooldownMinutes":5,
            "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
            "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap());
        job.canonical_inputs = vec![(42, 0)];
        job.selection_from_open_unix = 2640;
        job.research_period_end_unix = Some(2700);
        let bars = |n, gap: std::ops::Range<i64>| ArrayOhlcSource::new((0..n).filter(|i| !gap.contains(i)).map(|i| {
            let (h,l,c) = match i { 0 => (80,70,75), 1 => (100,1,80), _ => (99,50,if i%2==0 {99} else {98}) };
            OhlcBarDto { open_time_unix:i*60, close_time_unix:(i+1)*60,
                high:h.to_string().parse().unwrap(), low:l.to_string().parse().unwrap(), close:c.to_string().parse().unwrap() }
        }).collect());
        let cancel = setups_replay::CancelToken::new();
        let expected = job.resistance_setups(0, &bars(60, 0..0), 3600, 60, &cancel, Default::default()).await.unwrap();
        assert!(!expected.setups.is_empty());
        assert!(expected.gaps.is_empty());
        let limits = ResistanceReplayLimits { max_minutes:7, source_page_bars:3, ..Default::default() };
        let input = bars(90, 0..0);
        assert_eq!(job.resistance_setups(0, &input, 3600, 60, &cancel, limits).await.unwrap(), expected);
        let (url, server, reads) = resistance_http().await;
        check_resistance_http(&mut job, &url, &cancel, &expected, reads).await;
        server.abort();
        let missing = bars(60, 44..60);
        let partial = job.resistance_setups(0, &missing, 3600, 60, &cancel, limits).await.unwrap();
        assert_eq!(partial, job.resistance_setups(0, &missing, 3600, 60, &cancel, Default::default()).await.unwrap());
        assert_eq!(partial.gaps, [setups_replay::ResistanceReplayGap { from_open_unix: 2640, to_open_unix: 3600 }]);
        assert_eq!(partial.readiness.first().unwrap().from_open_unix, 0);
        assert_eq!(partial.readiness.last().unwrap().to_open_unix, 3600);
        assert!(partial.setups.is_empty());
        assert_eq!((partial.evaluated_export_minutes, partial.unavailable_export_minutes), (0, 16));
        assert_eq!(job.resistance_setups(0, &input, 3600, 60, &cancel, ResistanceReplayLimits { max_output_bytes:0, ..limits }).await.unwrap_err(), "study_actual_output_budget_exceeded");
        cancel.cancel();
        assert_eq!(job.resistance_setups(0, &input, 3600, 60, &cancel, limits).await.unwrap_err(), "study_actual_cancelled");
    }

    #[tokio::test]
    #[ignore = "requires isolated resistance manifest PG socket"]
    async fn resistance_compute_publishes_actual_and_rejects_stale_fence() {
        isolated_pg::isolated(|pool| async move {
            use setups_db::{study_display::{ManualArchive, OriginalMinute}, study_presentation as presentation};
            let (mut spec, mut result, archive) = super::super::model::native_original::tests::saved();
            let mut s = source();
            spec["toUnix"] = json!(2700);
            spec["instruments"] = json!(s.instruments);
            for recipe in [&mut spec, &mut result["best"]] {
                recipe["trendBendDays"] = json!("linear");
                recipe["trendBlendLambda"] = json!(0.5);
            }
            result["best"]["observationCutoff"] = json!(2700);
            result["best"]["provenance"]["capturedAt"] = json!("1970-01-01T00:45:00Z");
            let params: setups_domain::ResistanceShortParams = serde_json::from_value(json!({"approachDistancePct":3,"minScore":2,"cooldownMinutes":5,
                "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
                "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap();
            result["best"]["params"] = json!(params);
            let study:i64 = sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,owner_id,execution_started_at,manual_execution_reserved) values('resistance_short','running',$1,'{}','admin',to_timestamp(2700),true) returning id")
                .bind(&spec).fetch_one(&pool).await.unwrap();
            let ledger = ManualArchive { observation_cutoff:2700, tp_pct:8., sl_pct:4., kernel:archive["kernel"].as_str().unwrap().into(),
                model_daily:Some(serde_json::from_value(archive["modelDaily"].clone()).unwrap()),
                minutes:vec![OriginalMinute { signal_close_unix:60, sum_r:3., closed_count:3, tp_count:2, sl_count:1 }] };
            setups_db::optimization::finish_with_original_archive(&pool, study, "completed", &json!({}), Some(&result), None, &json!([]), Some(&ledger)).await.unwrap();
            let original = super::super::model::native_original::load(&pool, study, "admin").await.unwrap();
            assert!(original.artifact.is_some(), "{:?}", original.model_unavailable);
            s.algorithm_id = original.algorithm_id;
            s.algorithm_version = original.algorithm_version;
            s.native_params = original.native_params;
            s.params = Value::Null;
            s.continuous = false;
            s.analytics = original.analytics;
            s.direction = original.direction;
            s.tp_pct = original.tp_pct;
            s.sl_pct = original.sl_pct;
            s.objective = original.objective;
            s.original_endpoint = original.original_endpoint;
            s.artifact = original.artifact;
            s.source_identity = original.source_identity;
            s.execution_started_at = original.execution_started_at;
            s.start_unix = original.start_unix;
            s.research_period_end_unix = original.research_period_end_unix;
            s.selection_from_open_unix = 2640;
            let (url, server, reads) = resistance_http().await;
            let state = ReplayState { pool:pool.clone(), auth:Arc::new(crate::SessionAuth::new(&["fixture-key".into()])),
                market_url:url, market_key:"fixture".into(), limits:Default::default() };
            use tower::ServiceExt;
            let state = Arc::new(state);
            let app = super::super::study_actual_router(state.clone()).layer(axum::Extension(chrono::DateTime::<chrono::Utc>::from_timestamp(3600,0).unwrap()));
            let http = async |method: &str, id: i64, suffix: &str| {
                let response = app.clone().oneshot(axum::http::Request::builder().method(method)
                    .uri(format!("/v1/optimization-studies/{id}/actual{suffix}"))
                    .header("x-api-key", "fixture-key").header("content-type", "application/json")
                    .body(axum::body::Body::from("{}")).unwrap()).await.unwrap();
                let status = response.status().as_u16();
                let body: Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 1<<20).await.unwrap()).unwrap();
                (status, body)
            };
            let foreign:i64 = sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,owner_id,execution_started_at,result) values('resistance_short','completed',$1,'{}','other',to_timestamp(2700),$2) returning id")
                .bind(&spec).bind(&result).fetch_one(&pool).await.unwrap();
            assert_eq!(http("POST",foreign,"/refresh").await.0,404);
            let (status, accepted) = http("POST",study,"/refresh").await;
            assert_eq!(status,202,"{accepted}");
            assert_eq!(accepted["fromUnix"],2700);
            assert_eq!(http("POST",study,"/refresh").await.0,409);
            let mut job = db::claim(&pool, 1).await.unwrap().unwrap();
            s.canonical_inputs = vec![(42, 0)];
            assert_eq!(job.source, json!(s));
            let cancel = setups_replay::CancelToken::new();
            job.token += 1;
            assert_eq!(compute(&state, &job, &cancel, &ActualReplay::Legacy).await, Err("study_actual_fence_lost"));
            job.token -= 1;
            compute(&state, &job, &cancel, &ActualReplay::Legacy).await.unwrap();
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
            let head = db::get(&pool,"admin",study).await.unwrap().unwrap();
            assert_eq!(head["status"], "completed");
            let (status, detail) = http("GET",study,"").await;
            assert_eq!(status,200);
            assert_eq!(detail["status"],"completed");
            assert_eq!(detail["counts"],head["totals"]);
            assert_eq!(detail["report"]["provenance"]["manifest"][0]["inputSha256"].as_str().unwrap().len(),64);
            assert_eq!(head["totals"]["meanR"], 2.0);
            assert!(head["totals"]["closed"].as_u64().unwrap() > 0);
            assert_eq!(head["report"]["actual"]["daily"][0]["closedCount"], head["totals"]["closed"]);
            let saved = presentation::summary(&pool,"admin",study).await.unwrap();
            let snap = &saved["snapshot"];
            assert_eq!(snap["source"], "actual", "{saved}");
            assert_eq!(snap["sourceRevision"], job.revision);
            assert_eq!(snap["observationCutoff"], 3600);
            assert!(matches!(presentation::png(&pool,"admin",study,snap["revision"].as_i64().unwrap()).await.unwrap(), presentation::Png::Available(bytes) if bytes.starts_with(b"\x89PNG")));
            assert!(!db::finish(&pool,&job,&json!({}),&json!({})).await.unwrap());
            assert_eq!(db::get(&pool,"admin",study).await.unwrap().unwrap(), head);
            assert_eq!(presentation::summary(&pool,"admin",study).await.unwrap(), saved);
            server.abort();
        }).await;
    }

    async fn resistance_http() -> (String, tokio::task::JoinHandle<()>, Arc<std::sync::atomic::AtomicUsize>) {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = reads.clone();
        let app = Router::new()
            .route("/v1/instruments", get(|| async { Json(json!({"instruments":[{"id":42,"exchange":"fixture","category":"linear","symbol":"FIX","status":"active"}]})) }))
            .route("/v1/candles/tail-batch", post(|Json(body): Json<Value>| async move {
                let guard = &body["readGuards"][0];
                assert_eq!(guard["toUnix"], 3600);
                Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{"instrumentId":42,"status":"known",
                    "earliestStoredOpenTimeUnix":0,"readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }))
            .route("/v1/candles", get(move |Query(q): Query<std::collections::HashMap<String,i64>>| {
                let pass = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                assert_eq!((q["instrumentId"], q["fromUnix"], q["toUnix"]), (42,0,3600));
                let candles: Vec<_> = (0..if pass == 3 { 44 } else { 60 }).map(|i| {
                    let (h,l,c) = match i { 0 => (80,70,75), 1 => (100,1,80), _ => (99,50,if i%2==0 {99} else {98}) };
                    json!({"instrumentId":42,"openTimeUnix":i*60,"open":c.to_string(),"high":h.to_string(),"low":l.to_string(),
                        "close":c.to_string(),"volume":"1","quoteTurnover":"1"})
                }).collect();
                Json(json!({"candles":candles,"nextCursorUnix":null}))
            }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, server, reads)
    }

    async fn check_resistance_http(job: &mut Source, url: &str, cancel: &setups_replay::CancelToken, expected: &ResistanceSetups, reads: Arc<std::sync::atomic::AtomicUsize>) {
        let stop = CancellationToken::new();
        job.tp_pct = 10.0;
        job.sl_pct = 5.0;
        job.analytics.time_shift_minutes = 2;
        let (actual, trades, _) = job.resistance_market_setups(0, 3600, 60, &url, "fixture", &stop).await.unwrap();
        assert_eq!(&actual, expected);
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
        let (signal, outcome) = &trades[0];
        assert_eq!(outcome.entry_time_unix, Some(signal.close_time_unix + 120));
        assert_eq!(outcome.status, "tp");
        assert_eq!(outcome.risk_return, Some(2.0));
        assert!(trades.iter().all(|(_, t)| t.close_time_unix.is_none_or(|at| at + 60 <= 3600)));
        job.analytics.price_change_pct = Some(10.0);
        let (_, gated, _) = job.resistance_market_setups(0, 3600, 60, &url, "fixture", &stop).await.unwrap();
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(gated[0].1.status, "gate_failed");
        assert_eq!(gated[0].1.risk_return, None);
        job.analytics.price_change_pct = None;
        job.start_unix = 2700.0;
        let state = ReplayState {
            pool: sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://unused@127.0.0.1:1/unused_test").unwrap(),
            auth: Arc::new(crate::SessionAuth::new(&["fixture-key".into()])),
            market_url: url.to_owned(), market_key: "fixture".into(), limits: Default::default(),
        };
        let request = Job { work_minutes:60, owner:"admin".into(), study:1, revision:1, token:1,
            source:json!(job), identity:job.source_identity.clone(), cutoff:3600, job_id:"fixture".into() };
        for pass in [3, 4] {
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            compute(&state, &request, &cancel, &ActualReplay::Inspect(tx)).await.unwrap();
            let (report, totals) = rx.try_recv().unwrap();
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), pass);
            assert_eq!(report["coverage"]["expectedMinutes"], 16);
            if pass == 3 {
                assert_eq!(totals["total"], trades.len());
                assert_eq!(totals["meanR"], 2.0);
                assert_eq!(report["actual"]["daily"][0]["closedCount"], totals["closed"]);
                assert_eq!(report["coverage"]["presentMinutes"], expected.evaluated_export_minutes);
            } else {
                assert_eq!(totals["total"], 0);
                assert_eq!(report["coverage"]["status"], "empty");
                assert_eq!(report["provenance"]["manifest"][0]["quality"]["gapMinutes"], 16);
            }
        }
        let mut changed = job.clone();
        changed.canonical_inputs[0].0 = 43;
        assert_eq!(changed.resistance_market_setups(0, 3600, 60, &url, "fixture", &stop).await.unwrap_err(), "study_actual_source_changed");
    }

    #[test]
    fn resistance_job_requires_exact_short_and_full_prefix_budget() {
        use setups_domain::resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION};
        let mut job = source();
        job.algorithm_id = RESISTANCE_SHORT_ALGORITHM_ID.into();
        job.algorithm_version = RESISTANCE_SHORT_ALGORITHM_VERSION.into();
        job.params = Value::Null;
        job.native_params = Some(Default::default());
        job.research_period_end_unix = Some(600);
        job.canonical_inputs = vec![(42, 0)];
        let invalid = Err("study_actual_source_invalid");
        assert_eq!(validate_resistance_job(&job, 1200, 20), Ok(()));
        assert_eq!(validate_resistance_job(&job, 1200, 10), invalid);
        assert_eq!(validate_resistance_job(&job, 540, 9), invalid);
        assert_eq!(validate_resistance_job(&job, 1201, 20), invalid);
        let mut wrong = job.clone();
        wrong.algorithm_version.push_str("-other");
        assert_eq!(validate_resistance_job(&wrong, 1200, 20), Err("study_actual_algorithm_version_unavailable"));
        wrong = job.clone();
        wrong.direction = setups_analytics::TradeDirection::Long;
        assert_eq!(validate_resistance_job(&wrong, 1200, 20), invalid);
        job.native_params = None;
        assert_eq!(validate_resistance_job(&job, 1200, 20), invalid);
    }

    #[test]
    fn directional_canonical_work_counts_full_prefix_and_rejects_invalid_bounds() {
        let mut saved = source();
        let cutoff = super::super::model::MAX_CANDLES * 60;
        assert_eq!(saved.canonical_work(cutoff), Err("study_actual_source_invalid"));
        saved.canonical_inputs = vec![(42, 0)];
        assert_eq!(saved.canonical_work(cutoff), Ok(cutoff / 60));
        assert_eq!(saved.canonical_work(cutoff + 60), Err("study_actual_period_budget_exceeded"));
        assert_eq!(saved.canonical_work(cutoff - 1), Err("study_actual_source_invalid"));
        let mut second = saved.instruments[0].clone();
        second.symbol = "SECOND".into();
        saved.instruments.push(second);
        for pair in [(42, 0), (43, -60), (43, 1), (43, cutoff), (0, 0)] {
            saved.canonical_inputs = vec![(42, 0), pair];
            assert_eq!(saved.canonical_work(cutoff), Err("study_actual_source_invalid"));
        }
        saved.canonical_inputs = vec![(42, 0), (43, 60)];
        assert_eq!(saved.canonical_work(cutoff), Ok(2 * (cutoff / 60) - 1));
    }
    #[test]
    fn original_view_adapter_preserves_legacy_executable_source_bytes() {
        let source=source();let before=serde_json::to_vec(&source).unwrap();
        let original=super::super::model::OriginalSource::from(&source);
        assert_eq!(serde_json::to_vec(&source).unwrap(),before);
        assert!(original.native_params.is_none());
        assert_eq!(original.objective,source.objective);
        assert_eq!(original.original_endpoint,source.original_endpoint);
        assert_eq!(original.display_start().unwrap(),source.replay_start().unwrap());
    }
    fn setup(close: i64) -> AnalyticsSetup {
        AnalyticsSetup {
            exchange_code: "fixture".into(),
            category: "linear".into(),
            symbol: "FIX".into(),
            open_time_unix: close - 60,
            close_time_unix: close,
            close_price: "100".into(),
        }
    }
    #[test]
    fn directional_outcomes_respect_shift_cutoff_horizon_and_signed_gate() {
        use setups_analytics::TradeDirection::{Long, Short};
        use setups_domain::triangles::{DirectionalTrianglesParams, GeometryTrianglesParams};
        use setups_optimizer::ExactOhlcv;
        let cancel = CancellationToken::new();
        for (id, version, direction, mut winner) in [
            ("triangles_bullish", "1", Long, json!(DirectionalTrianglesParams::<true>::default())),
            ("triangles_bearish", "1", Short, json!(DirectionalTrianglesParams::<false>::default())),
            ("triangles_bullish", "2", Long, json!(GeometryTrianglesParams::<true>::default())),
            ("triangles_bearish", "2", Short, json!(GeometryTrianglesParams::<false>::default())),
        ] {
            let (price, high, low, threshold) = match direction {
                Long => ("101", "112", "100", 102.0), Short => ("99", "100", "89", 98.0),
            };
            winner["atrPeriod"] = json!(17);
            let mut saved = json!(source());
            saved["continuous"] = json!(false);
            saved["algorithmId"] = json!(id);
            saved["algorithmVersion"] = json!(version);
            saved["direction"] = json!(direction);
            saved["params"] = winner.clone();
            saved["tpPct"] = json!(10.0);
            saved["slPct"] = json!(5.0);
            saved["analytics"]["timeShiftMinutes"] = json!(-1);
            saved["analytics"]["horizonMinutes"] = json!(2);
            saved["analytics"]["priceChangePct"] = json!(-2.0);
            let mut recipe: Source = serde_json::from_value(saved).unwrap();
            let prepared = ExactSnapshot::directional_params((&recipe.algorithm_id, &recipe.algorithm_version, recipe.direction), &recipe.params).unwrap();
            assert_eq!(json!(prepared), winner);
            let entry = price.parse().unwrap();
            let flat = ExactOhlcv { open: entry, high: entry, low: entry, close: entry, volume: "1".parse().unwrap() };
            let hit = ExactOhlcv { high: high.parse().unwrap(), low: low.parse().unwrap(), ..flat };
            let rows = [(120, flat), (180, hit)];
            let run = |s: &Source, cutoff| directional_outcomes(s, &[setup(180)], &rows, cutoff, &cancel).unwrap().pop().unwrap();
            let early = run(&recipe, 180);
            assert_eq!(early.status, "unclosed");
            assert_eq!((early.entry_time_unix, early.close_time_unix, early.risk_return), (Some(120), None, None));
            let closed = run(&recipe, 240);
            assert_eq!(closed.gate_threshold, Some(threshold));
            assert_eq!(closed.status, "tp");
            assert_eq!((closed.close_time_unix, closed.risk_return), (Some(180), Some(2.0)));
            recipe.analytics.horizon_minutes = 1;
            assert_eq!(run(&recipe, 240).status, "unclosed");
            recipe.analytics.horizon_minutes = 2;
            recipe.analytics.price_change_pct = Some(0.0);
            let gated = run(&recipe, 240);
            assert_eq!(gated.status, "gate_failed");
            assert_eq!((gated.gate_threshold, gated.close_time_unix, gated.risk_return), (Some(100.0), None, None));
            recipe.analytics.price_change_pct = Some(2.0);
            let blocked = run(&recipe, 240);
            assert_eq!(blocked.gate_threshold, Some(200.0 - threshold));
            assert_eq!(blocked.status, "gate_failed");
        }
    }

    #[tokio::test]
    async fn independent_service_replay_events_match_actual_outcomes() {
        use setups_replay::{ReplayObservation, ReplayWindow, replay_with_detector_bounded};

        #[derive(serde::Serialize)]
        struct TestEvent {
            signal_open: i64,
            signal_close_price: String,
        }

        const SIGNAL_OPENS: [i64; 3] = [1_700_088_320, 1_700_088_620, 1_700_088_920];
        let fixture: Value = serde_json::from_str(include_str!("../../../../fixtures/parity.json")).unwrap();
        let fixture = &fixture["replay"];
        let candles = ArrayCandleSource::new(serde_json::from_value(fixture["bars"].clone()).unwrap());
        let from_unix = fixture["fromUnix"].as_i64().unwrap();
        let cutoff = SIGNAL_OPENS[2] + 120;
        let legacy = replay_run_bounded(ReplayRunOptions {
            source: &candles,
            from_unix,
            to_unix: cutoff,
            params: Some(setups_domain::AlgorithmParams::Spike(serde_json::from_value(fixture["params"].clone()).unwrap())),
            last_setup_unix: None,
            warmup_unix: None,
            cancel: None,
        }, 3, 4096).await.unwrap();
        let independent = replay_with_detector_bounded(&candles, ReplayWindow {
            from_unix,
            to_unix: cutoff,
            warmup_unix: from_unix - 60,
            required_history_minutes: 1,
            cancel: None,
        }, 3, 4096, |bar| {
            Ok(ReplayObservation {
                status: if bar.open_time_unix < from_unix { setups_domain::PushStatus::Warmup } else { setups_domain::PushStatus::Evaluated },
                setup: SIGNAL_OPENS.contains(&bar.open_time_unix).then(|| TestEvent {
                    signal_open: bar.open_time_unix,
                    signal_close_price: bar.close.clone(),
                }),
                skip_reason: None,
                missing_minutes: None,
            })
        }).await.unwrap();
        assert_eq!(independent.warmup_minutes, 1);
        assert_eq!(independent.quality.required_history_minutes, 1);

        let project = |open, price| AnalyticsSetup { close_price: price, ..setup(open + 60) };
        let legacy: Vec<_> = legacy.setups.into_iter().map(|s| {
            assert_eq!(s.close_time_unix, s.open_time_unix + 60);
            project(s.open_time_unix, s.close_price)
        }).collect();
        let independent: Vec<_> = independent.setups.into_iter()
            .map(|s| project(s.signal_open, s.signal_close_price)).collect();
        assert_eq!(legacy, independent);

        let bars = std::array::from_fn::<_, 3, _>(|i| OhlcCandle {
            open_time_unix: SIGNAL_OPENS[i] + 120,
            open: 100.0,
            high: if i == 0 { 120.0 } else { 101.0 },
            low: 75.0,
            close: 100.0,
        });
        let mut recipe = source();
        recipe.tp_pct = 20.0;
        let score = |events: &[AnalyticsSetup]| {
            let (selected, raw, excluded) = emitted(&recipe, events, cutoff).unwrap();
            assert_eq!((raw, excluded), (3, 0));
            let trades: Vec<_> = selected.iter().map(|s| evaluate(s, &recipe, &bars, cutoff, cutoff)).collect();
            let mut aggregate = Aggregate::default();
            for trade in &trades {
                aggregate.observe(trade).unwrap();
            }
            (trades, aggregate.value())
        };
        let (trades, totals) = score(&legacy);
        assert_eq!(score(&independent), (trades.clone(), totals.clone()));
        assert_eq!(trades.iter().map(|trade| trade.status.as_str()).collect::<Vec<_>>(), ["sl", "tp", "no_data"]);
        assert_eq!(totals["meanR"], json!(0.5));
    }
    #[test]
    fn trade_adapter_anchors_to_signal_close_and_does_not_mutate_detector_fields() {
        let raw = setup(120);
        let source = source();
        let bars = [OhlcCandle {
            open_time_unix: 180,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
        }];
        let out = evaluate(&raw, &source, &bars, 240, 241);
        assert_eq!(out.entry_time_unix, Some(180));
        assert_eq!(out.entry_price, Some(100.0));
        assert_eq!(raw.open_time_unix, 60);
        assert_eq!(out.status, "unclosed");
        assert_eq!(
            evaluate(&raw, &source, &bars, 180, 181).entry_price,
            None,
            "entry candle open at cutoff is not closed"
        );
    }
    #[test]
    fn causal_cluster_keeps_pre_start_seed_and_filters_close_interval() {
        let mut source = source();
        source.start_unix = 150.5;
        source.execution_started_at = chrono::DateTime::from_timestamp(150, 500_000_000).unwrap();
        let (selected, raw, excluded) = emitted(
            &source,
            &[setup(120), setup(180), setup(360), setup(420)],
            400,
        )
        .unwrap();
        assert_eq!((raw, excluded), (2, 1));
        assert_eq!(
            selected
                .iter()
                .map(|s| s.close_time_unix)
                .collect::<Vec<_>>(),
            vec![360]
        );
    }
    #[test]
    fn new_jobs_include_the_historical_boundary_before_execution_and_keep_a_bounded_budget() {
        let mut source = source();
        source.analytics.cluster_enabled = false;
        source.execution_started_at = chrono::DateTime::from_timestamp(360, 0).unwrap();
        source.research_period_end_unix = Some(120);
        source.start_unix = 120.0;
        assert_eq!(first_signal_open(source.replay_start().unwrap()), 60);
        let (selected, raw, excluded) = emitted(&source, &[setup(60), setup(120), setup(180), setup(420)], 180).unwrap();
        assert_eq!((raw, excluded), (2, 0));
        assert_eq!(selected.iter().map(|s| s.close_time_unix).collect::<Vec<_>>(), vec![120, 180]);
        assert_eq!(job_seconds(&json!({}), 90 * 86400, 0), JOB_SECONDS);
        assert_eq!(job_seconds(&json!(source), 86400, 1), JOB_SECONDS);
        assert_eq!(job_seconds(&json!(source), 75 * 86400, 1), MAX_JOB_SECONDS);
    }
    #[test]
    fn deadline_counts_warmup_and_preserves_weekly_floor_and_cap() {
        let source = json!({"researchPeriodEndUnix": 0});
        let week = 7 * 86400;
        assert_eq!(job_seconds(&source, 165_102, 33_183_756), 1230);
        assert_eq!(job_seconds(&source, 148_431, 38_617_092), 1431);
        assert_eq!(job_seconds(&source, week, 16_200_000), 600);
        assert_eq!(job_seconds(&source, week, 16_200_001), 601);
        assert_eq!(job_seconds(&source, week + 1, 16_200_001), 1200);
        assert_eq!(job_seconds(&source, week, i64::MAX), MAX_JOB_SECONDS);
    }
    #[test]
    fn manual_maturity_is_preserved_and_gate_is_not_a_selection_stage() {
        let mut source = source();
        source.continuous = false;
        source.analytics.setup_maturity = Some(0.5);
        source.start_unix = 150.5;
        source.execution_started_at = chrono::DateTime::from_timestamp(150, 500_000_000).unwrap();
        source.analytics.price_change_pct = Some(-1.0);
        let (selected, raw, excluded) =
            emitted(&source, &[setup(120), setup(180), setup(240)], 240).unwrap();
        assert_eq!((raw, excluded), (2, 1));
        assert_eq!(selected[0].close_time_unix, 180);
    }
    #[test]
    fn directional_aggregate_weights_trades_across_instruments_by_signal_utc_day() {
        let mut recipe = source();
        let mut second = recipe.instruments[0].clone();
        second.symbol = "SECOND".into();
        recipe.instruments.push(second);
        let source = Arc::new(recipe);
        let cutoff = 259200;
        let outcome = |status: &str, risk_return: Option<f64>| TradeOutcome {
            status: status.into(), risk_return, close_time_unix: risk_return.map(|_| 86580),
            ..evaluate(&setup(120), &source, &[], cutoff, cutoff)
        };
        let tp = outcome("tp", Some(1.0));
        let sl = outcome("sl", Some(-1.0));
        let gate = outcome("gate_failed", None);
        let open = outcome("unclosed", None);
        let missing = outcome("no_data", None);
        let first = [Ok((86340,&tp)), Ok((86400,&sl)), Ok((172800,&gate))];
        for last in [&gate, &open, &missing] {
            let summary = source.directional_aggregate(cutoff)
                .add_rows(&source, 0, 1, 0, [Ok((172800,last))].into_iter()).unwrap()
                .add_rows(&source, 1, 1, 0, [Ok((86340,&tp))].into_iter()).unwrap();
            assert_eq!(summary.last_setup, Some(172800));
        }
        let second = [Ok((86460,&sl)), Ok((86520,&sl)), Ok((172860,&open)), Ok((172920,&missing))];
        let summary = source.directional_aggregate(cutoff)
            .add_rows(&source, 0, 5, 2, first.into_iter()).unwrap()
            .add_rows(&source, 1, 5, 1, second.into_iter()).unwrap();
        let totals = summary.totals();
        for (key, count) in [("rawDetectedCount",10), ("clusterExcludedCount",3), ("total",7), ("closed",4),
            ("tp",1), ("sl",3), ("gateFailed",1), ("unclosed",1), ("noData",1)] {
            assert_eq!(totals[key], count, "{key}");
        }
        assert_eq!(totals["meanR"], -0.5);
        let days: Vec<_> = summary.daily().map(|(day, d)| json!([day,d["total"],d["closed"],d["meanR"]])).collect();
        assert_eq!(json!(days), json!([[0,1,1,1.0],[86400,3,3,-1.0],[172800,3,0,null]]));
        let mut other = (*source).clone();
        other.direction = setups_analytics::TradeDirection::Long;
        assert!(source.directional_aggregate(cutoff).add_rows(&Arc::new(other), 0, 5, 2, first.into_iter()).is_err());
    }

    #[test]
    fn denominator_includes_every_emitted_status_without_a_fake_mean() {
        let source = source();
        let mut out = evaluate(&setup(120), &source, &[], 240, 241);
        let mut a = Aggregate::default();
        out.status = "gate_failed".into();
        for _ in 0..20 {
            a.observe(&out).unwrap();
        }
        out.status = "unclosed".into();
        for _ in 0..3 {
            a.observe(&out).unwrap();
        }
        assert_eq!(a.value()["total"], 23);
        assert_eq!(a.value()["closed"], 0);
        assert_eq!(a.value()["meanR"], Value::Null);
        out.status = "tp".into();
        assert!(
            a.observe(&out).is_err(),
            "closed without finite R must fail fast"
        );
    }
    #[test]
    fn no_original_chart_does_not_remove_factual_points() {
        let source = source();
        let original_source = super::super::model::OriginalSource::from(&source);
        let report = chart(
            &original_source,
            240,
            vec![json!({"dayUnix":0,"plotAtUnix":source.start_unix,"meanR":1.0})],
        );
        assert_eq!(
            report["historical"]["availability"]["status"],
            "unavailable"
        );
        assert_eq!(
            report["projection"]["availability"]["status"],
            "unavailable"
        );
        assert_eq!(report["sourceArtifactId"], Value::Null);
        assert_eq!(report["actual"]["daily"][0]["meanR"], 1.0);
    }
    #[tokio::test(flavor = "current_thread")]
    async fn long_outcome_cohort_yields_to_cancellation_between_bounded_scans() {
        let mut source = source();
        source.analytics.horizon_minutes = 200_000;
        let bars: Vec<_> = (0..super::super::model::MAX_CANDLES)
            .map(|i| OhlcCandle {
                open_time_unix: 180 + i * 60,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
            })
            .collect();
        let selected = (0..1000).map(|i| setup(120 + i * 60)).collect();
        let cancel = Arc::new(setups_replay::CancelToken::new());
        let trigger = cancel.clone();
        let task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            trigger.cancel();
        });
        let job = Job {
            work_minutes: 200_000,
            owner: "fixture".into(),
            study: 1,
            revision: 1,
            token: 1,
            source: Value::Null,
            identity: "fixture".into(),
            cutoff: 180 + 200_000 * 60,
            job_id: "fixture".into(),
        };
        let mut aggregate = Aggregate::default();
        let mut days = BTreeMap::new();
        let started = std::time::Instant::now();
        let result = evaluate_selected(
            selected,
            &source,
            &bars,
            &job,
            &mut aggregate,
            &mut days,
            &cancel,
        )
        .await;
        task.await.unwrap();
        assert_eq!(result.unwrap_err(), "study_actual_cancelled");
        assert!(aggregate.total <= 32);
        assert!(started.elapsed() < Duration::from_secs(2));
    }
}
