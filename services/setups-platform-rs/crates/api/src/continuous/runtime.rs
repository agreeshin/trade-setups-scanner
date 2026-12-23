//! One retained frozen input per leased owner, through search -> durable replay -> analytics.
use super::ContinuousRuntimeConfig;
use crate::optimization::{JobError,snapshot};
use serde_json::{Value,json};
use setups_db::continuous::scheduler::{self as db,ChainJob,OwnerLease,ServiceReplayRun};
use setups_db::continuous::recovery;
use setups_optimizer::{self as core,CancelToken,StudyRequest,StudyCandidate,ContinuousContext,ContinuousReplay,TerminationReason};
use sqlx::PgPool;
use std::{sync::{Arc,atomic::{AtomicBool,Ordering}},time::{Duration,Instant}};
use tokio::sync::{Notify,watch};
use tokio::time::Instant as LeaseInstant;
use tokio_util::sync::CancellationToken;

/// In-memory input only. Keep the reservation until the last prefix is dropped.
#[allow(dead_code)]
pub(crate) struct DirectionalSnapshot {
    pub(super) binding: [u8; 32],
    pub spec: StudyRequest,
    pub context: ContinuousContext,
    pub snapshots: Vec<snapshot::exact::ExactSnapshot>,
    pub catalog: setups_mdclient::InstrumentsResponse,
    pub(super) saved: Option<(Vec<setups_worker::triangle_frames::TriangleFrameSnapshot>,String)>,
    pub(super) _memory: crate::resources::ComputeLease,
}

impl DirectionalSnapshot {
    fn with_groups<T>(&self,mut limits:core::StudyLimits,
        run:impl FnOnce(&core::StudyLimits,Option<(&core::SavedTriangleGroups<'_>,&str)>)->Result<T,core::StudyError>,
    )->Result<T,core::StudyError> {
        let Some((frames,digest))=&self.saved else {return run(&limits,None)};
        let mut rows=Vec::with_capacity(frames.len());
        for f in frames {
            let bytes=f.events.len().saturating_mul(std::mem::size_of::<(&str,Option<setups_indicators::TriangleBar>,Option<(i64,i64)>)>()+3*std::mem::size_of::<usize>());
            limits.max_working_bytes=limits.max_working_bytes.checked_sub(bytes.saturating_add(256))
                .ok_or_else(||core::StudyError::InvalidInput("continuous group memory limit".into()))?;
            rows.push(f.events.iter().map(|e|(e.timeframe.as_str(),e.bar,e.extrema)).collect::<Vec<_>>());
        }
        let mut groups=Vec::with_capacity(frames.len());
        for (frame,data) in frames.iter().zip(&rows) {
            let mut list=Vec::with_capacity(data.len());
            let mut offset=0;
            for group in frame.events.chunk_by(|a,b|a.close_at==b.close_at) {
                list.push((group[0].close_at,&data[offset..offset+group.len()]));
                offset+=group.len();
            }
            groups.push((frame.instrument_id,list));
        }
        let saved=groups.iter().map(|(id,g)|(*id,g.as_slice())).collect();
        run(&limits,Some((&saved,digest)))
    }
}

pub(crate) async fn acquire_directional_snapshot(
    job: &ChainJob, config: &ContinuousRuntimeConfig, url: &str, key: &str,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
) -> Result<DirectionalSnapshot, JobError> {
    acquire_versioned_snapshot(job,config,url,key,budget,cancel,false).await.map(|p|p.0)
}

async fn acquire_versioned_snapshot(job:&ChainJob,config:&ContinuousRuntimeConfig,url:&str,key:&str,
    budget:&Arc<crate::resources::ComputeBudget>,cancel:&CancellationToken,saved:bool,
) -> Result<(DirectionalSnapshot,Option<Vec<setups_worker::triangle_frames::TriangleFrameSnapshot>>),JobError> {
    let (spec, context) = super::directional_study_request(job, &config.optimizer)
        .map_err(|message| JobError::new("invalid_persisted_spec", message))?;
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(JobError::new("cancelled", "Directional snapshot cancelled")),
        result = async {
            let limit = snapshot::exact::continuous_prefix_budget(&spec.instruments, context.observation_cutoff,
                url, key, config.optimizer.max_snapshot_bytes, budget, cancel).await?;
            let limit=if saved {
                limit.saturating_add(snapshot::exact::study_group_budget(&spec,context.observation_cutoff)?)
                    .min(config.optimizer.max_snapshot_bytes)
            } else {limit};
            let mut memory = budget.reserve_replay(limit as u64).await
                .map_err(|_| JobError::new("resource_limit", "Continuous snapshot exceeds shared memory budget"))?;
            let (snapshots, catalog, retained) = snapshot::exact::acquire_accounted(
                &spec.instruments, context.observation_cutoff, url, key, limit, cancel, 0,
            ).await?;
            let mut used=retained;
            let frames=if saved {
                let minutes=snapshots.iter().map(snapshot::exact::ExactSnapshot::retained_bytes).sum::<usize>();
                let frames=snapshot::exact::acquire_study_frames(&spec,&snapshots,context.observation_cutoff,url,key,
                    limit.saturating_sub(retained.saturating_sub(minutes)),cancel).await?;
                for f in &frames {used=used.saturating_add(f.retained_bytes);}
                if used>limit {return Err(JobError::new("resource_limit","Continuous frame budget exceeded"));}
                Some(frames)
            } else {None};
            memory.trim_replay(used as u64, 0);
            let binding = super::frozen::directional::binding(job);
            Ok((DirectionalSnapshot { binding, spec, context, snapshots, catalog, saved:None, _memory: memory },frames))
        } => result,
    }
}

#[allow(dead_code)]
pub(crate) struct DirectionalReplay {
    pub raw: core::DirectionalWinnerReplay,
    pub evaluation: core::CandidateEvaluation,
    _memory: crate::resources::ComputeLease,
}

fn directional_digest(job: &ChainJob, best: &core::StudyBest, raw: &core::DirectionalWinnerReplay) -> Result<String, JobError> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &("directional-replay-v1", super::frozen::directional::binding(job), best, raw))
        .map_err(|e| JobError::new("serialization_failed", e.to_string()))?;
    Ok(format!("{:x}", hash.finalize()))
}

fn invalid_gate() -> JobError {
    JobError::new("invalid_directional_gate", "Incompatible directional decision or winner")
}

fn gate_digest(id: &Value, best: &core::StudyBest, analysis: &core::ContinuousEvaluation,
    selected: core::RobustCell, accepted: bool) -> Result<String, JobError> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &("directional-gate-v1", id, best, analysis, selected, accepted))
        .map_err(|_| invalid_gate())?;
    Ok(format!("{:x}", hash.finalize()))
}

fn verified_gate(id: &Value, best: &core::StudyBest, gate: &recovery::Gate)
    -> Result<(core::ContinuousEvaluation, core::RobustCell), JobError> {
    let analysis: core::ContinuousEvaluation = serde_json::from_value(gate.result["analysis"].clone()).map_err(|_| invalid_gate())?;
    let selected: core::RobustCell = serde_json::from_value(gate.selected.clone().ok_or_else(invalid_gate)?).map_err(|_| invalid_gate())?;
    if gate.mean != Some(selected.mean_r) || analysis.evaluation.summary != best.support
        || analysis.evaluation.matrix != best.matrix || gate.result["sha256"] != gate_digest(id, best, &analysis, selected, gate.accepted)? {
        return Err(invalid_gate());
    }
    Ok((analysis, selected))
}

struct DirectionalDecision {
    best: core::StudyBest,
    analysis: core::ContinuousEvaluation,
    selected: core::RobustCell,
    recommendation: Option<setups_domain::AdaptiveRecommendationSnapshot>,
    _grant: crate::resources::ComputeLease,
}

#[allow(dead_code)]
pub(crate) async fn directional_recommendation(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
) -> Result<Option<setups_domain::AdaptiveRecommendationSnapshot>, JobError> {
    Ok(read_directional_decision(pool, job, config, budget, cancel, cancel).await?.and_then(|d| d.recommendation))
}

// Match continuous post-processing's bounded admission. A resident snapshot can
// prevent a working set from ever fitting, so never wait indefinitely for RAM.
const DIRECTIONAL_WAIT: Duration = Duration::from_secs(30);

pub(super) async fn directional_lease(
    budget: &Arc<crate::resources::ComputeBudget>, threads: usize, bytes: usize,
    cancel: &CancellationToken, shutdown: &CancellationToken, wait: Duration,
) -> Result<crate::resources::ComputeLease, JobError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(interrupted()),
        _ = shutdown.cancelled() => Err(suspended()),
        grant = budget.acquire_packet(threads, bytes as u64, 0) => Ok(grant),
        _ = tokio::time::sleep(wait.min(DIRECTIONAL_WAIT)) =>
            Err(JobError::new("resource_limit", "Directional CPU or memory unavailable within admission limit")),
    }
}

#[tokio::test]
async fn directional_admission_interrupts_and_bounds_wait() {
    let budget = crate::resources::ComputeBudget::new(0,0,1024);
    let busy = budget.try_acquire(usize::MAX,0,0).unwrap();
    for stop in [false,true] {
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let request = directional_lease(&budget,1,1,&cancel,&shutdown,DIRECTIONAL_WAIT);
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        assert!(budget.admission_busy());
        if stop { shutdown.cancel(); } else { cancel.cancel(); }
        let error = tokio::time::timeout(Duration::from_secs(1),request).await.unwrap().err().unwrap();
        assert_eq!(error.code,if stop {"chain_suspended"} else {"chain_interrupted"});
    }
    drop(busy);
    let token = CancellationToken::new();
    let error = directional_lease(&budget,1,1025,&token,&token,Duration::from_millis(10)).await.err().unwrap();
    assert_eq!(error.code,"resource_limit");
    assert!(!budget.admission_busy());
    budget.assert_compute_released();
}

/// Resume from the committed snapshot. Each stage releases its payload before the next grant.
#[allow(dead_code)]
pub(crate) async fn run_directional_chain(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
    #[cfg(test)] now: chrono::DateTime<chrono::Utc>,
    #[cfg(test)] after_success: Option<PersistenceFault>,
) -> Result<recovery::Gate, JobError> {
    let boundary = || if cancel.is_cancelled() { Err(interrupted()) } else { check_shutdown(shutdown) };
    boundary()?;
    let winner = match directional_search_result(pool, job, config, budget, cancel, shutdown,
        #[cfg(test)] now, #[cfg(test)] after_success).await? {
        core::ContinuousSearchExit::Suspended(_) => return Err(suspended()),
        core::ContinuousSearchExit::Completed(result) => result.best.is_some(),
    };
    boundary()?;
    if winner {
        let (has_replay, has_gate) = {
            let _grant = directional_lease(budget,1,config.optimizer.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
            let id = super::frozen::directional::stored_identity(pool,job).await?;
            let state = Persistence::default().call("load", || recovery::load(pool, job, &id)).await?;
            (state.replay_committed, state.gate.is_some())
        };
        boundary()?;
        if !has_gate {
            if !has_replay {
                drop(replay_directional_winner(pool, job, config, budget, cancel, shutdown).await?);
                boundary()?;
            }
            drop(directional_gate(pool, job, config, budget, cancel, shutdown, #[cfg(test)] None).await?);
            boundary()?;
        }
    }
    let outcome = directional_outcome(pool, job, config, budget, cancel, shutdown).await?;
    boundary()?;
    Ok(outcome)
}

/// Assemble the internal result without writing it to the generation or publishing a profile.
#[allow(dead_code)]
pub(crate) async fn directional_outcome(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
) -> Result<recovery::Gate, JobError> {
    let Some(decision) = read_directional_decision(pool, job, config, budget, cancel, shutdown).await? else {
        return Ok(recovery::Gate {
            result: json!({"best":null,"reason":"no_winner"}), accepted: false, mean: None, selected: None,
        });
    };
    let params = json!(decision.best.params);
    let batch = Persistence::default().call("replay_head", || db::directional_replay_batch(pool, job, &params)).await?
        .ok_or_else(|| JobError::new("replay_missing", "Directional outcome requires a committed batch"))?;
    if cancel.is_cancelled() { return Err(interrupted()); }
    let selected = json!(decision.selected);
    let mean = decision.selected.mean_r;
    Ok(recovery::Gate {
        result: json!({"best":decision.best,"analytics":decision.analysis,"selectedCell":selected,
            "meanExpectancy":mean,"recommendation":decision.recommendation,"setupSetId":format!("batch-{batch}")}),
        accepted: decision.recommendation.is_some(), mean: Some(mean), selected: Some(selected),
    })
}

fn validate_no_winner(result: &core::StudyOutcome, spec: &StudyRequest) -> Result<(), JobError> {
    let progress = &result.progress;
    if result.best.is_some() || progress.phase != core::StudyPhase::Cleanup || progress.scorable_candidates != 0
        || progress.elapsed_seconds < 0.0 || result.baseline.as_ref().is_some_and(|b| b.score.is_some())
        || (progress.evaluated_candidates == 0 && (result.baseline.is_some() || result.reason != TerminationReason::TimeBudget))
        || (result.reason == TerminationReason::TrialBudget && progress.evaluated_candidates != spec.max_trials) {
        return Err(JobError::new("resume_search_result_invalid", "Inconsistent directional no-winner result"));
    }
    Ok(())
}

/// Explicit opt-in only. Never accept a caller-provided outcome as authority to advance a slot.
#[allow(dead_code)]
pub(crate) async fn finalize_directional_no_winner(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
) -> Result<(), JobError> {
    finalize_directional(pool,job,config,budget,cancel,DirectionalExit::NoWinner).await
}

#[allow(dead_code)]
pub(crate) async fn finalize_directional_rejected(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
) -> Result<(), JobError> {
    finalize_directional(pool,job,config,budget,cancel,DirectionalExit::Rejected).await
}

#[allow(dead_code)]
pub(crate) async fn finalize_directional_accepted(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
) -> Result<(), JobError> {
    finalize_directional(pool,job,config,budget,cancel,DirectionalExit::Accepted).await
}

/// Unlike run_directional_chain, this entry point commits the verified outcome.
pub(crate) async fn run_and_finalize_directional_chain(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
    #[cfg(test)] now: chrono::DateTime<chrono::Utc>,
) -> Result<(), JobError> {
    finalize_directional(pool,job,config,budget,cancel,DirectionalExit::Run { shutdown, #[cfg(test)] now }).await
}

enum DirectionalExit<'a> {
    NoWinner, Rejected, Accepted,
    Run { shutdown: &'a CancellationToken, #[cfg(test)] now: chrono::DateTime<chrono::Utc> },
}

async fn finalize_directional(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, expected: DirectionalExit<'_>,
) -> Result<(), JobError> {
    if cancel.is_cancelled() { return Err(interrupted()); }
    if let DirectionalExit::Run { shutdown, .. } = expected { check_shutdown(shutdown)?; }
    let (spec, context) = super::directional_study_request(job, &config.optimizer)
        .map_err(|e| JobError::new("invalid_persisted_spec", e))?;
    let persistence = Persistence::default();
    let shutdown = match expected { DirectionalExit::Run { shutdown, .. } => shutdown, _ => cancel };
    let reserve = |wait| directional_lease(budget,1,config.optimizer.max_working_bytes,cancel,shutdown,wait);
    {
        #[cfg(not(test))]
        let now = chrono::Utc::now();
        #[cfg(test)]
        let now = match expected { DirectionalExit::Run { now, .. } => now, _ => chrono::Utc::now() };
        // An expired search may still need to restore a winner and finish replay.
        let wait = job.research_deadline.and_then(|end| (end-now).to_std().ok()).unwrap_or(DIRECTIONAL_WAIT);
        let _grant = reserve(wait).await?;
        if let Some((value,saved,accepted)) = persistence.call("completed", || recovery::completed_directional(pool,job)).await? {
            let result = decode_directional_result(value.clone(), &spec)?;
            if json!(result) != value { return Err(invalid_gate()); }
            match (expected, saved["best"].is_object(), accepted) {
                (DirectionalExit::NoWinner | DirectionalExit::Run { .. }, false, false) => validate_no_winner(&result,&spec)?,
                (DirectionalExit::Rejected, true, false) | (DirectionalExit::Accepted, true, true)
                | (DirectionalExit::Run { .. }, true, _) => {
                    let best = result.best.ok_or_else(invalid_gate)?;
                    let analysis = serde_json::from_value(saved["analytics"].clone()).map_err(|_|invalid_gate())?;
                    let selected: core::RobustCell = serde_json::from_value(saved["selectedCell"].clone()).map_err(|_|invalid_gate())?;
                    if saved["meanExpectancy"].as_f64() != Some(selected.mean_r) { return Err(invalid_gate()); }
                    let recommendation = core::recommend_directional(&spec,context,&best,&analysis,selected,accepted,
                        job.config["minMeanExpectancy"].as_f64().ok_or_else(invalid_gate)?).map_err(|_|invalid_gate())?;
                    if saved["recommendation"] != json!(recommendation) { return Err(invalid_gate()); }
                }
                _ => return Err(invalid_gate()),
            }
            return Ok(());
        }
    }
    let gate = match expected {
        DirectionalExit::Run { shutdown, #[cfg(test)] now } =>
            run_directional_chain(pool,job,config,budget,cancel,shutdown,#[cfg(test)] now,#[cfg(test)] None).await?,
        _ => directional_outcome(pool,job,config,budget,cancel,shutdown).await?,
    };
    match expected {
        DirectionalExit::NoWinner if gate.accepted || gate.mean.is_some() || gate.selected.is_some() || gate.result != json!({"best":null,"reason":"no_winner"}) =>
            return Err(JobError::new("directional_winner_present", "Only a confirmed no-winner search can be finalized")),
        DirectionalExit::Rejected if gate.accepted || gate.mean.is_none() || gate.selected.is_none() || !gate.result["best"].is_object() =>
            return Err(JobError::new("directional_not_rejected", "Expected a quality-rejected winner")),
        DirectionalExit::Accepted if !gate.accepted || !gate.result["recommendation"].is_object() =>
            return Err(JobError::new("directional_not_accepted", "Expected an accepted winner")),
        _ => (),
    }
    let _grant = reserve(DIRECTIONAL_WAIT).await?;
    if let DirectionalExit::Run { shutdown, .. } = expected { check_shutdown(shutdown)?; }
    if cancel.is_cancelled() || !persistence.call("finalize", || db::finalize(pool,job,&gate.result,gate.accepted,gate.mean,gate.selected.as_ref())).await? {
        return Err(interrupted());
    }
    Ok(())
}

/// Read only: a missing decision must not trigger the analytics path.
async fn read_directional_decision(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
) -> Result<Option<DirectionalDecision>, JobError> {
    if cancel.is_cancelled() { return Err(interrupted()); }
    let (spec, context) = super::frozen::directional::validate(pool, job, config).await?;
    let id = super::frozen::directional::stored_identity(pool,job).await?;
    let _grant = directional_lease(budget,1,config.optimizer.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
    let state = Persistence::default().call("load", || recovery::load(pool, job, &id)).await?;
    if cancel.is_cancelled() { return Err(interrupted()); }
    let value = state.search_result.ok_or_else(|| JobError::new("search_result_missing", "Directional search not completed"))?;
    if value.get("best").is_none() {
        return Err(JobError::new("resume_search_result_invalid", "Missing directional best field"));
    }
    let result = decode_directional_result(value, &spec)?;
    let Some(best) = result.best else {
        validate_no_winner(&result, &spec)?;
        let saved = json!(result);
        if !state.snapshot_committed || state.replay_committed || state.gate.is_some()
            || !Persistence::default().call("no_winner", || recovery::directional_no_winner(pool, job, &saved)).await? {
            return Err(JobError::new("invalid_search_stage", "Incompatible directional no-winner state"));
        }
        if cancel.is_cancelled() { return Err(interrupted()); }
        return Ok(None);
    };
    let gate = state.gate.ok_or_else(|| JobError::new("gate_missing", "Directional decision not committed"))?;
    if !state.replay_committed || !state.snapshot_committed { return Err(invalid_gate()); }
    let (analysis, selected) = verified_gate(&id, &best, &gate)?;
    let threshold = job.config["minMeanExpectancy"].as_f64().ok_or_else(invalid_gate)?;
    let recommendation = core::recommend_directional(&spec, context, &best, &analysis, selected, gate.accepted, threshold)
        .map_err(|_| invalid_gate())?;
    Ok(Some(DirectionalDecision { best, analysis, selected, recommendation, _grant }))
}

/// A committed quality decision is independent of the lifetime of the replay payload.
#[allow(dead_code)]
pub(crate) async fn directional_gate(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
    #[cfg(test)] after_success: Option<PersistenceFault>,
) -> Result<recovery::Gate, JobError> {
    if cancel.is_cancelled() { return Err(interrupted()); }
    let (spec, _) = super::frozen::directional::validate(pool, job, config).await?;
    let id = super::frozen::directional::stored_identity(pool,job).await?;
    let persistence = Persistence {
        #[cfg(test)]
        after_success,
        ..Default::default()
    };
    let grant = directional_lease(budget,1,config.optimizer.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
    let state = persistence.call("load", || recovery::load(pool, job, &id)).await?;
    drop(state.checkpoint);
    if !state.replay_committed || !state.snapshot_committed {
        return Err(JobError::new("replay_missing", "Directional gate requires committed replay"));
    }
    let result = decode_directional_result(state.search_result.ok_or_else(invalid_gate)?, &spec)?;
    let best = result.best.ok_or_else(invalid_gate)?;
    if let Some(gate) = state.gate {
        verified_gate(&id, &best, &gate)?;
        return Ok(gate);
    }
    drop(grant);
    let (captured, selected, accepted, _grant) = analyze_directional_replay(pool, job, config, budget, cancel, shutdown, &spec, &best).await?;
    let analysis = captured.evaluation;
    let minutes = post_chain_minutes(Some(&selected), captured.selected_minutes)?;
    let derived = post_chain_expectancy(job, &spec, &best, &analysis, Some(&selected), captured.selected_daily)?;
    let gate = recovery::Gate {
        result: json!({"analysis":analysis,"sha256":gate_digest(&id, &best, &analysis, selected, accepted)?}),
        accepted, mean: Some(selected.mean_r), selected: Some(json!(selected)),
    };
    if cancel.is_cancelled() || !persistence.call("gate", || recovery::save_gate_with_expectancy_minutes(
        pool, job, &id, &gate, derived.as_ref().map(|(source, numerical)| (source, numerical)), minutes.as_deref(),
    )).await? {
        return Err(interrupted());
    }
    Ok(gate)
}

async fn analyze_directional_replay(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
    spec: &StudyRequest, winner: &core::StudyBest,
) -> Result<(core::CapturedContinuousAnalysis, core::RobustCell, bool, crate::resources::ComputeLease), JobError> {
    use snapshot::exact::ExactSnapshot;
    if cancel.is_cancelled() { return Err(interrupted()); }
    let minimum_mean_r = job.config["minMeanExpectancy"].as_f64()
        .ok_or_else(|| JobError::new("invalid_persisted_config", "Missing directional mean threshold"))?;
    let best = winner.clone();
    let params = json!(best.params);
    let persistence = Persistence::default();
    if !persistence.call("replay_head", || db::directional_replay_committed(pool,job,&params)).await? {
        return Err(JobError::new("replay_missing", "Directional analytics requires committed replay"));
    }
    // Load the snapshot before taking the working grant; never wait for memory holding both.
    let input = super::frozen::directional::load_search(pool, job, config, budget, cancel).await?;
    let limits = config.optimizer.study_limits();
    let grant = directional_lease(budget,1,limits.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
    let raw = load_directional_replay(pool, job, spec, input.context, &best, &limits, &persistence).await?;
    let (output, _) = blocking(cancel, None, move |token| {
        Ok(core::analyze_directional_replay(&input.spec, input.context, &best, &raw, minimum_mean_r,
            input.saved.as_ref().map(|(_,digest)|digest.as_str()),
            ExactSnapshot::catalog_rows(&input.catalog), ExactSnapshot::prefixes(&input.snapshots), &limits, &token)
            ?.map(|(captured, selected, accepted)| (captured, selected, accepted, grant)))
    }).await?;
    if cancel.is_cancelled() { return Err(interrupted()); }
    super::frozen::directional::validate(pool, job, config).await?;
    output.ok_or_else(|| JobError::new("analytics_timeout", "Directional analytics interrupted"))
}

async fn load_directional_replay(
    pool: &PgPool, job: &ChainJob, spec: &StudyRequest, context: ContinuousContext,
    best: &core::StudyBest, limits: &core::StudyLimits, persistence: &Persistence,
) -> Result<core::DirectionalWinnerReplay, JobError> {
    let corrupt = || JobError::new("invalid_persisted_replay", "Directional replay differs from saved winner or scope");
    let stored = persistence.call("load_replay", || db::load_replay(pool,job,limits.max_working_bytes / 16)).await?;
    let expected = stored["directionalSha256"].as_str().ok_or_else(corrupt)?.to_owned();
    let raw: core::DirectionalWinnerReplay = serde_json::from_value(stored).map_err(|_| corrupt())?;
    let side = match spec.direction {
        setups_analytics::TradeDirection::Long => setups_domain::RecommendationDirection::Long,
        setups_analytics::TradeDirection::Short => setups_domain::RecommendationDirection::Short,
    };
    let params = json!(best.params);
    if raw.context != context || raw.from_unix != spec.from_unix || raw.to_unix != spec.to_unix
        || raw.params != best.params || raw.provenance != best.provenance
        || raw.instruments.len() != spec.instruments.len()
        || raw.instruments.iter().zip(&spec.instruments).any(|(row, instrument)| {
            row.instrument != *instrument || row.setups.iter().any(|s| s.direction != side
                || !(spec.from_unix..spec.to_unix).contains(&s.close_time_unix)
                || s.close_time_unix > context.observation_cutoff)
        }) || directional_digest(job,best,&raw)? != expected
        || !persistence.call("replay_head", || db::directional_replay_committed(pool,job,&params)).await? {
        return Err(corrupt());
    }
    Ok(raw)
}

/// No acquisition or search fallback: only the winner of this committed generation.
#[allow(dead_code)]
pub(crate) async fn replay_directional_winner(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
) -> Result<DirectionalReplay, JobError> {
    use snapshot::exact::ExactSnapshot;
    if cancel.is_cancelled() { return Err(interrupted()); }
    let (spec, context) = super::frozen::directional::validate(pool, job, config).await?;
    let result = read_directional_result(pool, job, &spec, config, budget, cancel, shutdown).await?
        .ok_or_else(|| JobError::new("search_result_missing", "Directional search not completed"))?;
    let best = result.best.ok_or_else(|| JobError::new("winner_missing", "No directional winner"))?;
    let limits = config.optimizer.study_limits();
    let persistence = Persistence::default();
    let params = json!(best.params);
    let committed = async || persistence.call("replay_head", || db::directional_replay_committed(pool,job,&params)).await;
    let corrupt = || JobError::new("invalid_persisted_replay", "Directional replay differs from saved winner or scope");
    if committed().await? {
        let grant = directional_lease(budget,1,limits.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
        let raw = load_directional_replay(pool,job,&spec,context,&best,&limits,&persistence).await?;
        if cancel.is_cancelled() { return Err(interrupted()); }
        let evaluation = core::CandidateEvaluation { summary: best.support, matrix: best.matrix };
        return Ok(DirectionalReplay { raw, evaluation, _memory: grant });
    }
    let input = super::frozen::directional::load_search(pool, job, config, budget, cancel).await?;
    let grant = directional_lease(budget,1,limits.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
    let ((output,best), _) = blocking(cancel, None, move |token| {
        Ok((input.with_groups(limits,|limits,bound|core::replay_bound_winner(&input.spec, input.context, &best,
            ExactSnapshot::catalog_rows(&input.catalog), ExactSnapshot::prefixes(&input.snapshots),
            limits, &token,bound))?.map(|(raw, evaluation)| DirectionalReplay { raw, evaluation, _memory: grant }), best))
    }).await?;
    if cancel.is_cancelled() { return Err(interrupted()); }
    let replay = output.ok_or_else(|| JobError::new("replay_timeout", "Directional replay interrupted"))?;
    super::frozen::directional::validate(pool, job, config).await?;
    let mut manifest = replay_manifest(&replay.raw);
    manifest["directionalSha256"] = json!(directional_digest(job,&best,&replay.raw)?);
    let estimate = config.optimizer.max_working_bytes.saturating_add(8 << 20) as i64;
    let admission = persistence.call("reserve", || db::reserve_storage(pool, job, estimate,
        config.max_database_bytes, &config.replay_admission)).await?.ok_or_else(interrupted)?;
    if !admission.admitted { return Err(JobError::new("resource_limit", "Directional replay storage limit")); }
    let mut remaining = config.optimizer.max_working_bytes / 16;
    let mut runs = Vec::with_capacity(replay.raw.instruments.len());
    for row in &replay.raw.instruments {
        let encoded = serde_json::to_vec(&row.setups).map_err(|e| JobError::new("serialization_failed",e.to_string()))?;
        remaining = remaining.checked_sub(encoded.len().saturating_mul(2))
            .ok_or_else(|| JobError::new("resource_limit", "Directional replay JSON exceeds working budget"))?;
        runs.push(ServiceReplayRun { exchange: row.instrument.exchange.clone(), category: row.instrument.category.clone(),
            symbol: row.instrument.symbol.clone(), setups: serde_json::from_slice(&encoded).map_err(|_| corrupt())?,
            warmup_minutes: row.warmup_minutes as i64, evaluated_minutes: row.evaluated_minutes as i64 });
    }
    if cancel.is_cancelled() { return Err(interrupted()); }
    persistence.call("replay", || db::persist_replay(pool, job, &params, manifest.clone(), &runs)).await?.ok_or_else(interrupted)?;
    if !committed().await? { return Err(corrupt()); }
    Ok(replay)
}

/// A completed study is a durable boundary, not permission to finalize its generation.
#[allow(dead_code)]
pub(crate) async fn directional_search_result(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
    #[cfg(test)] now: chrono::DateTime<chrono::Utc>,
    #[cfg(test)] after_success: Option<PersistenceFault>,
) -> Result<core::ContinuousSearchExit, JobError> {
    use super::frozen::directional;
    use core::ContinuousSearchExit::Completed;
    if cancel.is_cancelled() { return Err(interrupted()); }
    let (spec, _) = directional::validate(pool, job, config).await?;
    let persistence = Persistence::default();
    let read = async || read_directional_result(pool, job, &spec, config, budget, cancel, shutdown).await;
    if let Some(result) = read().await? { return Ok(Completed(result)); }
    let input = directional::load_search(pool, job, config, budget, cancel).await?;
    let exit = search_directional_snapshot(pool, job, Arc::new(input), config, budget, cancel, shutdown,
        #[cfg(test)] now, #[cfg(test)] None, #[cfg(test)] after_success).await?;
    let Completed(outcome) = &exit else { return Ok(exit) };
    if cancel.is_cancelled() || outcome.reason == TerminationReason::Cancelled { return Err(interrupted()); }
    let value = json!(outcome);
    persistence.call("finish_search", || db::finish_search(pool, job, &value, true)).await?;
    // finish_search also succeeds on an already advanced row; verify the authoritative result.
    if read().await?.as_ref() != Some(outcome) {
        return Err(JobError::new("resume_search_result_invalid", "Directional search commit differs"));
    }
    Ok(exit)
}

async fn read_directional_result(
    pool: &PgPool, job: &ChainJob, spec: &StudyRequest, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken, shutdown: &CancellationToken,
) -> Result<Option<core::StudyOutcome>, JobError> {
        let id = super::frozen::directional::stored_identity(pool,job).await?;
        let persistence = Persistence::default();
        // Release this grant before loading the exact input or scheduling CPU work.
        let _grant = directional_lease(budget,1,config.optimizer.max_working_bytes,cancel,shutdown,DIRECTIONAL_WAIT).await?;
        let state = persistence.call("load", || recovery::load(pool, job, &id)).await?;
        if !state.snapshot_committed || (state.replay_committed && state.search_result.is_none()) || (state.gate.is_some() && !state.replay_committed) {
            return Err(JobError::new("invalid_search_stage", "Expected frozen directional search"));
        }
        let Some(value) = state.search_result else { return Ok(None) };
        decode_directional_result(value, spec).map(Some)
}

fn decode_directional_result(value: Value, spec: &StudyRequest) -> Result<core::StudyOutcome, JobError> {
        let result: core::StudyOutcome = serde_json::from_value(value)
            .map_err(|e| JobError::new("resume_search_result_invalid", e.to_string()))?;
        if result.reason == TerminationReason::Cancelled || result.progress.max_trials != spec.max_trials
            || result.progress.evaluated_candidates > spec.max_trials
            || result.progress.best_score != result.best.as_ref().map(|best| best.score)
            || result.best.as_ref().is_some_and(|best| best.partial || best.trial_index >= result.progress.evaluated_candidates
                || best.provenance.seed != spec.seed || best.provenance.optimizer_version != core::CONTINUOUS_OPTIMIZER_VERSION
                || best.matrix.len() != spec.tp_levels.len() * spec.sl_levels.len()) {
            return Err(JobError::new("resume_search_result_invalid", "Incompatible directional search result"));
        }
        Ok(result)
}

/// Internal only. Freeze the remaining wall budget before admission and blocking dispatch.
#[allow(dead_code)]
pub(crate) async fn search_directional_snapshot(
    pool: &PgPool, job: &ChainJob, input: Arc<DirectionalSnapshot>, config: &ContinuousRuntimeConfig,
    budget: &Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
    shutdown: &CancellationToken,
    #[cfg(test)] now: chrono::DateTime<chrono::Utc>,
    #[cfg(test)] suspend_after: Option<usize>,
    #[cfg(test)] after_success: Option<PersistenceFault>,
) -> Result<core::ContinuousSearchExit, JobError> {
    use snapshot::exact::ExactSnapshot;
    let start = Instant::now();
    #[cfg(not(test))]
    let now = chrono::Utc::now();
    let (spec, context) = super::directional_study_request(job, &config.optimizer)
        .map_err(|message| JobError::new("invalid_persisted_spec", message))?;
    if input.binding != super::frozen::directional::binding(job) || input.spec != spec || input.context != context {
        return Err(JobError::new("frozen_input_corrupt", "Directional search identity mismatch"));
    }
    let remaining = job.research_deadline.expect("validated deadline").signed_duration_since(now)
        .to_std().unwrap_or_default().min(Duration::from_secs(spec.max_seconds));
    let deadline = start + remaining;
    let expired = || core::StudyOutcome {
        progress: core::StudyProgress { phase: core::StudyPhase::Cleanup, evaluated_candidates: 0,
            scorable_candidates: 0, max_trials: spec.max_trials, elapsed_seconds: spec.max_seconds as f64, best_score: None },
        best: None, reason: TerminationReason::TimeBudget, baseline: None, invalid_proposals: 0, detector_passes: 0,
    };
    if cancel.is_cancelled() { return Err(interrupted()); }
    let limits = config.optimizer.study_limits();
    let grant = directional_lease(budget,limits.cpu_threads.min(limits.batch_size),limits.max_working_bytes,
        cancel,shutdown,deadline.saturating_duration_since(Instant::now())).await?;
    let identity = super::frozen::directional::format_identity(job,input.saved.is_some());
    let state = recovery::load(pool, job, &identity).await.map_err(persistence_error)?;
    if !state.snapshot_committed || state.search_result.is_some() || state.replay_committed || state.gate.is_some() {
        return Err(JobError::new("invalid_search_stage", "Expected committed input before search completion"));
    }
    let checkpoint = state.checkpoint;
    let expected = match &checkpoint {
        Some(bytes) => core::directional_checkpoint_sequence(bytes).map_err(compute_error)?.checked_add(1),
        None => Some(0),
    };
    if expected.is_none() || expected != u64::try_from(state.checkpoint_sequence).ok() {
        return Err(JobError::new("checkpoint_incompatible", "Directional checkpoint sequence mismatch"));
    }
    let handle = tokio::runtime::Handle::current();
    let (pool, job, shutdown) = (pool.clone(), job.clone(), shutdown.clone());
    #[cfg(test)]
    let barrier = config.checkpoint_barrier.clone();
    let max_runtime = config.max_runtime_bytes;
    let persistence = Persistence {
        #[cfg(test)]
        after_success,
        ..Default::default()
    };
    let (result, _) = blocking(cancel, None, move |token| {
        let mut failure = None;
        let pause = CancelToken::new();
        if shutdown.is_cancelled() { pause.cancel(); }
        let result = input.with_groups(limits,|limits,bound|core::search_bound_continuous(&input.spec, context, ExactSnapshot::catalog_rows(&input.catalog),
            ExactSnapshot::prefixes(&input.snapshots), limits, core::ContinuousSearchControl {
                cancel: &token, pause: &pause, remaining_budget: deadline.saturating_duration_since(Instant::now()),
                resume_checkpoint: checkpoint.as_deref(), max_checkpoint_bytes: recovery::MAX_CHECKPOINT_BYTES,
            }, deadline, |info, bytes| {
                let operation = if info.sequence == 0 { "initial_checkpoint" } else { "checkpoint" };
                match handle.block_on(persistence.call(operation, ||
                    recovery::save_checkpoint(&pool, &job, &identity, bytes, max_runtime))) {
                    Ok(seq) if u64::try_from(seq).ok() == info.sequence.checked_add(1) => (),
                    Ok(_) => return Err(core::StudyError::Execution("directional checkpoint sequence mismatch".into())),
                    Err(error) => {
                        failure = Some(error);
                        return Err(core::StudyError::Execution("checkpoint_persistence_failed".into()));
                    }
                }
                #[cfg(test)]
                if info.sequence > 0 && let Some(tx) = &barrier {
                    // Observe the committed batch without substituting a synthetic Suspend action.
                    let (release,wait) = tokio::sync::oneshot::channel();
                    tx.try_send((info.sequence,release)).unwrap();
                    handle.block_on(async { tokio::select! {
                        _ = shutdown.cancelled() => (),
                        _ = wait => (),
                    }});
                }
                #[cfg(test)]
                if suspend_after == Some(info.progress.evaluated_candidates) { return Ok(core::CheckpointAction::Suspend); }
                Ok(if shutdown.is_cancelled() { core::CheckpointAction::Suspend } else { core::CheckpointAction::Continue })
            }, &|wanted, _, _| Some((wanted.min(grant.threads()), Box::new(()))),bound));
        Ok(match failure { Some(error) => Err(error), None => result.map_err(compute_error) })
    }).await?;
    if cancel.is_cancelled() { return Err(interrupted()); }
    Ok(result?.unwrap_or_else(|| core::ContinuousSearchExit::Completed(expired())))
}

// Continuous-only native dispatch; the optimizer registry remains unchanged.
#[allow(dead_code)]
#[path = "resistance_runtime.rs"]
pub(crate) mod resistance;

// Pure typed mapper; transport and lease supervision stay in this module.
#[allow(dead_code)]
#[path = "resistance_admission.rs"]
pub(crate) mod resistance_admission;

pub(super) fn resistance_resources(config: &ContinuousRuntimeConfig) -> resistance_admission::Resources {
    let mut limits = core::ResistancePostChainLimits::default();
    limits.max_working_bytes = limits.max_working_bytes.min(config.optimizer.max_working_bytes);
    // Original capture owns a separate bounded sidecar in addition to the two
    // detector working/output sets; all three stay inside the existing cap.
    let original_bytes = core::RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES.min(limits.max_working_bytes / 8);
    let buffer_bytes = (limits.max_working_bytes - original_bytes) / 4;
    limits.max_replay_bytes = limits.max_replay_bytes.min(limits.max_working_bytes / 16);
    limits.max_analysis_bytes = limits.max_analysis_bytes.min(buffer_bytes);
    limits.study.research.detector.max_working_bytes = limits.study.research.detector.max_working_bytes.min(buffer_bytes);
    limits.study.research.detector.max_output_bytes = limits.study.research.detector.max_output_bytes.min(buffer_bytes);
    // Keep frame/archive reservations below a quarter; the rest owns two cores.
    limits.study.research.detector.core.max_evidence_items = limits.study.research.detector.core.max_evidence_items.min(buffer_bytes / 8192);
    let mut archive_limits = core::ResistanceOperationArchiveLimits::default();
    archive_limits.max_metadata_bytes = archive_limits.max_metadata_bytes.min(buffer_bytes / 16);
    archive_limits.codec.max_page_bytes = archive_limits.codec.max_page_bytes.min(buffer_bytes / 32);
    archive_limits.codec.max_record_bytes = archive_limits.codec.max_record_bytes.min(buffer_bytes / 128);
    archive_limits.codec.max_seal_metadata_bytes = archive_limits.codec.max_seal_metadata_bytes.min(archive_limits.max_metadata_bytes / 4);
    resistance_admission::Resources {
        limits,
        archive_root: std::env::temp_dir(),
        archive_limits,
    }
}

pub struct ContinuousHandle {
    stop: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    pub notify: Arc<Notify>,
    pub available: Arc<AtomicBool>,
}
impl ContinuousHandle {
    pub async fn stop(self) {
        self.available.store(false,Ordering::SeqCst);
        self.stop.cancel();
        for task in self.tasks {if let Err(error)=task.await {eprintln!("continuous runtime join failed: {error}");}}
    }
}

#[derive(Default)]
struct ActiveEnrichmentSummary {attempted:u64,enriched:u64,unavailable:u64,failed:u64,cancelled:bool}

/// One startup pass, outside live commit. Fixed high-water + keyset pages retain
/// <=16 binding IDs, never raw inputs. Each binding is attempted ONCE per start;
/// malformed/missing history degrades explicitly, without retry/log storms.
async fn enrich_active_expectancy(pool:&PgPool,stop:&CancellationToken)->Result<ActiveEnrichmentSummary,setups_db::DbError> {
    let mut summary=ActiveEnrichmentSummary::default();
    let upper=tokio::select!{biased;
        _=stop.cancelled()=>{summary.cancelled=true;return Ok(summary);},
        result=setups_db::expectancy::active_enrichment_high_water(pool)=>result?,
    };
    let mut after=0;
    loop {
        let page=tokio::select!{biased;
            _=stop.cancelled()=>{summary.cancelled=true;return Ok(summary);},
            result=setups_db::expectancy::active_enrichment_page(pool,after,upper)=>result?,
        };
        if page.is_empty() {return Ok(summary);}
        for binding in page {
            after=binding.slot_id;
            let result=tokio::select!{biased;
                _=stop.cancelled()=>{summary.cancelled=true;return Ok(summary);},
                result=setups_db::expectancy::enrich_saved_generation(pool,&binding.owner_id,binding.generation_id)=>result,
            };
            summary.attempted+=1;
            match result {Ok(Some(_))=>summary.enriched+=1,Ok(None)=>summary.unavailable+=1,Err(_)=>summary.failed+=1}
        }
    }
}

async fn run_expectancy_renderer(pool:PgPool,stop:CancellationToken) {
    use setups_analytics::expectancy_chart;
    match enrich_active_expectancy(&pool,&stop).await {
        Ok(summary) if summary.attempted>0=>println!("continuous expectancy legacy enrichment: attempted={} enriched={} unavailable={} failed={} cancelled={} code=saved_history_only",summary.attempted,summary.enriched,summary.unavailable,summary.failed,summary.cancelled),
        Ok(_)=>{},
        Err(_)=>eprintln!("continuous expectancy legacy enrichment: outcome=degraded code=saved_history_unavailable"),
    }
    let worker=format!("expectancy-render-{}-{:016x}",std::process::id(),rand::random::<u64>());
    let mut degraded=false;
    while !stop.is_cancelled() {
        let started=Instant::now();
        let attempt=async {
            if crate::study_presentation::initialize_next(&pool).await? {return Ok::<_,setups_db::DbError>(true);}
            let Some(job)=setups_db::expectancy::claim_render(&pool,&worker,expectancy_chart::RENDER_VERSION).await? else {return Ok::<_,setups_db::DbError>(false);};
            let bytes=serde_json::to_vec(&job.artifact.numerical_snapshot).map_err(|error|setups_db::DbError::Json(error.to_string()))?;
            let artifact=setups_domain::expectancy::ExpectancyArtifact::from_json(&bytes).map_err(|error|setups_db::DbError::Json(error.to_string()))?;
            let study=match serde_json::from_value::<expectancy_chart::StudyTrend>(job.study_trend.clone()) {
                Ok(study)=>study,
                Err(_)=>{
                    setups_db::expectancy::finish_render(&pool,&job,None,Some("expectancy_study_trend_invalid")).await?;
                    eprintln!("continuous expectancy png: artifact={} outcome=unavailable code=expectancy_study_trend_invalid",job.artifact.id);
                    return Ok(true);
                },
            };
            // Join the one bounded renderer even on shutdown; never detach a
            // live CPU handle or retain the research Arc for an optional PNG.
            let rendered=tokio::task::spawn_blocking(move||expectancy_chart::render_png_with_trend(&artifact,study)).await;
            match rendered {
                Ok(Ok(png))=>{
                    setups_db::expectancy::finish_render(&pool,&job,Some(&png),None).await?;
                    println!("continuous expectancy png: artifact={} outcome=stored bytes={} duration_ms={}",job.artifact.id,png.len(),started.elapsed().as_millis());
                }
                Ok(Err(error))=>{
                    setups_db::expectancy::finish_render(&pool,&job,None,Some(error.code())).await?;
                    eprintln!("continuous expectancy png: artifact={} outcome=unavailable code={}",job.artifact.id,error.code());
                }
                Err(_)=>{
                    setups_db::expectancy::finish_render(&pool,&job,None,Some("expectancy_renderer_join_failed")).await?;
                    eprintln!("continuous expectancy png: artifact={} outcome=unavailable code=expectancy_renderer_join_failed",job.artifact.id);
                }
            }
            Ok(true)
        }.await;
        match attempt {
            Ok(_)=>degraded=false,
            Err(_)=>{if !degraded {eprintln!("continuous expectancy renderer: outcome=degraded code=expectancy_storage_unavailable");}degraded=true;},
        }
        tokio::select!{_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(if degraded {5}else{1}))=>{}}
    }
}

pub async fn start_continuous_runtime(pool:PgPool,market_url:String,market_key:String,config:ContinuousRuntimeConfig)->Result<ContinuousHandle,String> {
    if pool.options().get_max_connections()<2 {return Err("continuous runtime requires at least two shared database connections".into());}
    sqlx::query("select owner_id from continuous_owner_lanes limit 0").execute(&pool).await.map_err(|e|e.to_string())?;
    recovery::reclaim_orphans(&pool).await.map_err(|error|error.to_string())?;
    if config.workers==0 || config.workers>4 {return Err("continuous workers must be in 1..=4".into());}
    if config.max_concurrent_chains==0 || config.max_concurrent_chains>config.workers {return Err("continuous resident chain admission must be in 1..=workers".into());}
    let resident = Arc::new(tokio::sync::Semaphore::new(config.max_concurrent_chains));
    let stop=CancellationToken::new();
    let notify=Arc::new(Notify::new());
    let available=Arc::new(AtomicBool::new(true));
    let mut tasks=Vec::with_capacity(config.workers+1);
    // Separate single-CPU asset lane, after numeric finalization. It owns no
    // frozen input, detector state or live-commit transaction; DB claims/retries
    // and byte budgets survive process restart without retaining a RAM cache.
    tasks.push(tokio::spawn(run_expectancy_renderer(pool.clone(),stop.clone())));
    for index in 0..config.workers {
        let pool=pool.clone();let url=market_url.clone();let key=market_key.clone();let config=config.clone();
        let stop=stop.clone();let notify=notify.clone();let available=available.clone();
        let resident=resident.clone();
        let worker=format!("continuous-{}-{:016x}-{index}",std::process::id(),rand::random::<u64>());
        tasks.push(tokio::spawn(async move {
            while !stop.is_cancelled() {
                // A permit owns the entire snapshot/CPU lifecycle, through the final join.
                // Extra pollers cannot multiply resident snapshots or CPU kernels.
                let permit=tokio::select!{_=stop.cancelled()=>break,result=resident.clone().acquire_owned()=>match result {Ok(permit)=>permit,Err(_)=>break}};
                // A live triangle boundary pass owns the short CPU/IO window.
                // Do not admit a new research chain until it finishes; running
                // chains keep their state and are not cancelled.
                if setups_domain::live_priority::active() {
                    tokio::select!{_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_millis(250))=>{}}
                    drop(permit);
                    continue;
                }
                let claim_started=LeaseInstant::now();
                match db::claim_owner(&pool,&worker).await {
                    Ok(Some(lease))=>{
                        available.store(true,Ordering::SeqCst);
                        let release=match run_owner(&pool,&lease,&url,&key,&config,&stop,claim_started,&Persistence::default()).await {
                            Ok(())=>true,
                            Err(error)=>{
                                eprintln!("continuous owner failed: owner={} code={}",lease.owner_id,error.code);
                                let keep_abandoned=error.code=="persistence_defer_unavailable" || uncertain(&error);
                                if keep_abandoned {tokio::time::sleep(Duration::from_secs(1)).await;}
                                !keep_abandoned
                            },
                        };
                        // When defer could not persist, retain the non-null owner.
                        // Its expiry lets the next claim account for this failure.
                        if release && let Err(error)=db::release(&pool,&lease).await {eprintln!("continuous lease release failed: {error}");}
                    }
                    Ok(None)=>{
                        // A healthy idle claim must restore Start after a transient DB outage.
                        available.store(true,Ordering::SeqCst);
                        tokio::select!{_=stop.cancelled()=>{},_=notify.notified()=>{},_=tokio::time::sleep(config.poll)=>{}}
                    },
                    Err(error)=>{
                        available.store(false,Ordering::SeqCst);
                        eprintln!("continuous claim failed: {error}");
                        tokio::select!{_=stop.cancelled()=>{},_=tokio::time::sleep(Duration::from_secs(1))=>{}}
                    }
                }
                drop(permit);
            }
        }));
    }
    Ok(ContinuousHandle{stop,tasks,notify,available})
}

fn database(error:impl std::fmt::Display)->JobError {JobError::new("database_error",error.to_string())}
fn persistence_error(error:setups_db::DbError)->JobError {
    JobError::new(if recovery::is_transient(&error){"persistence_unconfirmed"}else{"database_error"},error.to_string())
}
/// Per-chain control owns the test hooks. Production retains no fault
/// state/history; every operation retries only typed transient errors, three
/// times total, using its idempotent durable head as the acknowledgement.
#[cfg(test)]
pub(crate) type PersistenceFault=Arc<dyn Fn(&'static str)->Result<(),setups_db::DbError>+Send+Sync>;
#[cfg(test)]
type WinnerReplayFixture = Arc<dyn Fn(&StudyRequest, &core::StudyInput, &StudyCandidate,
    ContinuousContext, &core::StudyLimits, &CancelToken) -> Result<Option<ContinuousReplay>, core::StudyError> + Send + Sync>;
#[derive(Clone,Default)]
struct Persistence {
    #[cfg(test)]
    directional_now: Option<chrono::DateTime<chrono::Utc>>,
    #[cfg(test)]
    after_success:Option<PersistenceFault>,
    #[cfg(test)]
    winner_replay_fixture: Option<WinnerReplayFixture>,
}
impl Persistence {
    fn after_success(&self,_operation:&'static str)->Result<(),setups_db::DbError> {
        #[cfg(test)]
        if let Some(hook)=&self.after_success {return hook(_operation);}
        Ok(())
    }
    async fn call<T,F,Fut>(&self,operation:&'static str,mut run:F)->Result<T,JobError>
    where F:FnMut()->Fut,Fut:std::future::Future<Output=Result<T,setups_db::DbError>> {
        for attempt in 0..3 {
            let result=run().await.and_then(|value|{self.after_success(operation)?;Ok(value)});
            match result {
                Ok(value)=>return Ok(value),
                Err(error) if recovery::is_transient(&error) && attempt<2=>tokio::time::sleep(Duration::from_millis(25*(attempt+1))).await,
                Err(error)=>return Err(persistence_error(error)),
            }
        }
        unreachable!("bounded persistence retry always returns")
    }
    async fn bridge<T,F,Fut>(&self,mut run:F)->Result<T,JobError>
    where F:FnMut()->Fut,Fut:std::future::Future<Output=Result<T,JobError>> {
        for attempt in 0..3 {
            match run().await {
                Ok(value)=>return Ok(value),
                Err(error) if error.code=="persistence_unconfirmed" && attempt<2=>tokio::time::sleep(Duration::from_millis(25*(attempt+1))).await,
                Err(error)=>return Err(error),
            }
        }
        unreachable!("bounded bridge retry always returns")
    }
}
fn interrupted()->JobError {JobError::new("chain_interrupted","Цепочка прервана; незавершённая стадия не является непрохождением")}
fn suspended()->JobError {JobError::new("chain_suspended","Continuous chain suspended at a durable boundary")}
fn uncertain(error:&JobError)->bool {matches!(error.code,"persistence_unconfirmed"|"monitor_lease_unconfirmed"|"monitor_current_unconfirmed"|"monitor_idle_stop_unconfirmed")}
fn check_shutdown(stop:&CancellationToken)->Result<(),JobError> {if stop.is_cancelled(){Err(suspended())}else{Ok(())}}
fn compute_error(error:core::StudyError)->JobError {
    let code=if matches!(error,core::StudyError::ResourceLimit{..}){"resource_limit"}else{"evaluation_failed"};
    JobError::new(code,error.to_string())
}

#[allow(clippy::too_many_arguments)]
async fn run_owner(pool:&PgPool,lease:&OwnerLease,url:&str,key:&str,config:&ContinuousRuntimeConfig,stop:&CancellationToken,claim_started:LeaseInstant,persistence:&Persistence)->Result<(),JobError> {
    persistence.call("recover_owner",||db::recover_owner(pool,lease)).await?;
    if stop.is_cancelled() {return Ok(());}
    let job=match persistence.call("active_job",||recovery::active_job(pool,lease)).await? {
        Some(job)=>job,
        None=>{let Some(job)=persistence.call("prepare_next",||db::prepare_next(pool,lease)).await? else{return Ok(());};job},
    };
    let started=Instant::now();
    println!("continuous chain start: owner={} generation={} study={} revision={} leaseToken={} phase=acquiring",lease.owner_id,job.generation_id,job.study_id,job.config_revision,lease.token);
    let cancel=CancellationToken::new();
    // Keep renewing while cooperative CPU/materialization work joins, including Stop.
    let monitor_stop=CancellationToken::new();
    let monitor=tokio::spawn(monitor_job(pool.clone(),job.clone(),cancel.clone(),monitor_stop.clone(),claim_started));
    let outcome=run_chain(pool,&job,url,key,config,&cancel,stop,persistence,#[cfg(test)] persistence.directional_now.unwrap_or_else(chrono::Utc::now)).await;
    monitor_stop.cancel();
    let monitor_reason=monitor.await.map_err(|error|JobError::new("monitor_failed",error.to_string()))?;
    // A final current=false can race a successful finalizer clearing its pointer.
    // Never replace success or another precise computation/database error.
    let outcome=chain_outcome(outcome,monitor_reason);
    let outcome_kind=if outcome.is_ok() {"completed"}else if outcome.as_ref().is_err_and(|error|error.code=="chain_suspended") {"suspended"}else if outcome.as_ref().is_err_and(uncertain) {"deferred"}else{"interrupted_or_failed"};
    if let Err(error)=outcome && error.code!="chain_suspended" {
        let error=json!({"code":if outcome_kind=="deferred"{"persistence_unconfirmed"}else{error.code},"causeCode":error.code,"message":error.message});
        if outcome_kind=="deferred" {
            // This may itself have an uncertain ACK. Its epoch marker makes a
            // retry charge at most one attempt; never fall back to terminal fail.
            let deferred=persistence.call("defer",||recovery::defer(pool,&job,&error)).await;
            // A false fence can mean the lease expired before the error marker
            // was written. Do not erase that abandoned-owner evidence unless
            // the generation is authoritatively terminal/stopped/reconfigured.
            let releasable=if matches!(deferred,Ok(false)) {
                persistence.call("defer_state",||async {sqlx::query_scalar::<_,bool>("select not exists(select 1 from continuous_generations g join continuous_processes p on p.active_generation_id=g.id where g.id=$1 and g.owner_id=$2 and g.config_revision=$3 and g.status='running' and p.desired_running and p.config_revision=g.config_revision)")
                    .bind(job.generation_id).bind(&job.lease.owner_id).bind(job.config_revision).fetch_one(pool).await.map_err(Into::into)}).await
            }else{Ok(true)};
            if deferred.is_err() || !matches!(releasable,Ok(true)) {
                let error=deferred.err().or_else(||releasable.err()).unwrap_or_else(||JobError::new("persistence_defer_unavailable","Lease expired before the recovery error could be persisted"));
                eprintln!("continuous persistence defer unavailable: generation={} code={}",job.generation_id,error.code);
                tokio::time::sleep(Duration::from_secs(1)).await;
                return Err(JobError::new("persistence_defer_unavailable",error.message));
            }
        }else{
            eprintln!("continuous chain failed: generation={} code={}",job.generation_id,error["code"]);
            persistence.call("fail",||db::fail(pool,&job,&error)).await?;
        }
    }
    db::drain_stops(pool,lease).await.map_err(database)?;
    println!("continuous chain resources released: generation={} elapsedSeconds={:.3} outcome={outcome_kind}",job.generation_id,started.elapsed().as_secs_f64());
    Ok(())
}

fn chain_outcome(outcome:Result<(),JobError>,reason:Option<JobError>)->Result<(),JobError> {
    match (outcome,reason) {
        (Err(error),Some(reason)) if error.code=="chain_interrupted"=>Err(reason),
        (outcome,_)=>outcome,
    }
}

const MONITOR_QUERY_TIMEOUT:Duration=Duration::from_secs(2);
// No longer than the existing 30s DB lease, with 5s reserved before expiry.
const MONITOR_CONFIRMED_WINDOW:Duration=Duration::from_secs(db::LEASE_SECONDS as u64-5);
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
enum MonitorOperation {Heartbeat,Current,IdleStopDrain}
impl MonitorOperation {
    fn index(self)->usize {match self {Self::Heartbeat=>0,Self::Current=>1,Self::IdleStopDrain=>2}}
    fn name(self)->&'static str {match self {Self::Heartbeat=>"heartbeat",Self::Current=>"current",Self::IdleStopDrain=>"idle_stop_drain"}}
}
#[derive(Debug)]
struct MonitorIssue {operation:MonitorOperation,stage:&'static str,cause:String,transient:bool,acquire_ms:Option<u128>,elapsed_ms:u128}
impl MonitorIssue {
    fn summary(&self)->String {format!("operation={} stage={} cause={} acquireMs={} elapsedMs={}",self.operation.name(),self.stage,self.cause,self.acquire_ms.map_or_else(||"unknown".into(),|ms|ms.to_string()),self.elapsed_ms)}
}
fn monitor_db_cause(error:setups_db::DbError)->(String,bool) {
    use setups_db::DbError;
    match error {
        DbError::Sqlx(sqlx::Error::PoolTimedOut)=>("pool_acquire_timeout".into(),true),
        DbError::Sqlx(sqlx::Error::Io(_))=>("connection_io".into(),true),
        DbError::Sqlx(sqlx::Error::PoolClosed)=>("pool_closed".into(),false),
        DbError::Sqlx(sqlx::Error::Database(error))=>{
            // SQLSTATE only: never log server detail, SQL parameters or payloads.
            let code=error.code().filter(|code|code.len()==5 && code.bytes().all(|b|b.is_ascii_alphanumeric()));
            let transient=code.as_deref().is_some_and(|code|code.starts_with("08") || code.starts_with("40") || matches!(code,"55P03"|"57014"|"53300"));
            (format!("sqlstate_{}",code.as_deref().unwrap_or("unknown")),transient)
        }
        DbError::Json(_)=>("invalid_database_state".into(),false),
        _=>("database_error".into(),false),
    }
}
struct MonitorProof {
    confirmed:[LeaseInstant;3],
    pending:[bool;3],
    issue:Option<MonitorIssue>,
    failures:u32,
}
impl MonitorProof {
    fn new(claim_started:LeaseInstant)->Self {Self{confirmed:[claim_started;3],pending:[false;3],issue:None,failures:0}}
    fn deadline(&self)->LeaseInstant {*self.confirmed.iter().min().unwrap()+MONITOR_CONFIRMED_WINDOW}
    fn confirm(&mut self,operation:MonitorOperation,request_started:LeaseInstant,ack:LeaseInstant)->bool {
        // Request START is a lower bound on clock_timestamp()+30s; ACK is not.
        // Do not revive local permission with an ACK arriving after the old bound.
        if ack>=self.deadline() || ack>=request_started+MONITOR_CONFIRMED_WINDOW {return false;}
        self.confirmed[operation.index()]=request_started;
        self.pending[operation.index()]=false;
        true
    }
    fn expired(&self)->JobError {
        let oldest=if self.confirmed[0]<=self.confirmed[1] && self.confirmed[0]<=self.confirmed[2] {MonitorOperation::Heartbeat}
            else if self.confirmed[1]<=self.confirmed[2] {MonitorOperation::Current}else{MonitorOperation::IdleStopDrain};
        JobError::new(match oldest {MonitorOperation::Heartbeat=>"monitor_lease_unconfirmed",MonitorOperation::Current=>"monitor_current_unconfirmed",MonitorOperation::IdleStopDrain=>"monitor_idle_stop_unconfirmed"},
            format!("Не удалось подтвердить {} до безопасной границы lease; lastIssue={:?}",oldest.name(),self.issue.as_ref().map(MonitorIssue::summary)))
    }
}

async fn monitor_probe(pool:&PgPool,job:&ChainJob,operation:MonitorOperation,safe_deadline:LeaseInstant)->Result<bool,MonitorIssue> {
    let started=LeaseInstant::now();
    let deadline=safe_deadline.min(started+MONITOR_QUERY_TIMEOUT);
    let issue=|stage,cause,transient,acquire_ms|MonitorIssue{operation,stage,cause,transient,acquire_ms,elapsed_ms:started.elapsed().as_millis()};
    if operation==MonitorOperation::IdleStopDrain {
        // Other idle algorithms' Stop cleanup is not proof of this job's fence.
        return match tokio::time::timeout_at(deadline,db::drain_idle_stops(pool,&job.lease,&job.algorithm_id)).await {
            Ok(Ok(()))=>Ok(true),
            Ok(Err(error))=>{let (cause,transient)=monitor_db_cause(error);Err(issue("housekeeping",cause,transient,None))},
            Err(_)=>Err(issue("housekeeping","query_timeout".into(),true,None)),
        };
    }
    let mut connection=match tokio::time::timeout_at(deadline,pool.acquire()).await {
        Ok(Ok(connection))=>connection,
        Ok(Err(error))=>{let (cause,transient)=monitor_db_cause(error.into());return Err(issue("acquire",cause,transient,Some(started.elapsed().as_millis())));},
        Err(_)=>return Err(issue("acquire","acquire_timeout".into(),true,Some(started.elapsed().as_millis()))),
    };
    let acquire_ms=Some(started.elapsed().as_millis());
    match tokio::time::timeout_at(deadline,async {
        match operation {MonitorOperation::Heartbeat=>db::heartbeat(&mut *connection,&job.lease).await,MonitorOperation::Current=>db::current(&mut *connection,job).await,MonitorOperation::IdleStopDrain=>unreachable!()}
    }).await {
        Ok(Ok(accepted))=>Ok(accepted),
        Ok(Err(error))=>{let (cause,transient)=monitor_db_cause(error);Err(issue("query",cause,transient,acquire_ms))},
        Err(_)=>Err(issue("query","query_timeout".into(),true,acquire_ms)),
    }
}
fn monitor_log(event:&str,pool:&PgPool,job:&ChainJob,proof:&MonitorProof,code:&str) {
    eprintln!("continuous monitor {event}: owner={} generation={} study={} revision={} leaseToken={} code={} poolSize={} poolIdle={} poolMax={} failures={} issue={:?}",
        job.lease.owner_id,job.generation_id,job.study_id,job.config_revision,job.lease.token,code,pool.size(),pool.num_idle(),pool.options().get_max_connections(),proof.failures,proof.issue.as_ref().map(MonitorIssue::summary));
}
fn monitor_cancel(reason:&mut Option<JobError>,error:JobError,cancel:&CancellationToken,pool:&PgPool,job:&ChainJob,proof:&MonitorProof) {
    if reason.is_none() {monitor_log("cancelled",pool,job,proof,error.code);*reason=Some(error);cancel.cancel();}
}
async fn monitor_job(pool:PgPool,job:ChainJob,cancel:CancellationToken,stop:CancellationToken,claim_started:LeaseInstant)->Option<JobError> {
    let mut interval=tokio::time::interval(Duration::from_millis(250));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut proof=MonitorProof::new(claim_started);
    let mut reason=None;
    let mut last_heartbeat=None;
    'monitor: loop {
        tokio::select!{biased;
            _=stop.cancelled()=>return reason,
            _=tokio::time::sleep_until(proof.deadline()),if reason.is_none()=>{let error=proof.expired();monitor_cancel(&mut reason,error,&cancel,&pool,&job,&proof);},
            _=interval.tick()=>{},
        }
        for operation in [MonitorOperation::Heartbeat,MonitorOperation::Current,MonitorOperation::IdleStopDrain] {
            if operation==MonitorOperation::Heartbeat && last_heartbeat.is_some_and(|last:LeaseInstant|last.elapsed()<Duration::from_secs(1)) {continue;}
            if reason.is_some() && operation!=MonitorOperation::Heartbeat {continue;}
            let started=LeaseInstant::now();
            if operation==MonitorOperation::Heartbeat {last_heartbeat=Some(started);}
            let deadline=if reason.is_some() {started+MONITOR_QUERY_TIMEOUT}else{proof.deadline()};
            let result=tokio::select!{biased;
                _=stop.cancelled()=>return reason,
                result=monitor_probe(&pool,&job,operation,deadline)=>result,
            };
            // Cancel is irreversible, but the owner must stay leased through join.
            if reason.is_some() {continue;}
            match result {
                Ok(true)=>{if !proof.confirm(operation,started,LeaseInstant::now()) {let error=proof.expired();monitor_cancel(&mut reason,error,&cancel,&pool,&job,&proof);continue 'monitor;}},
                Ok(false)=>{
                    let code=if operation==MonitorOperation::Heartbeat {"continuous_lease_lost"}else{"continuous_fence_lost"};
                    monitor_cancel(&mut reason,JobError::new(code,format!("{}: authoritative predicate rejected owner/revision/generation",operation.name())),&cancel,&pool,&job,&proof);
                    continue 'monitor;
                }
                Err(issue)=>{
                    let first=proof.issue.is_none();let transient=issue.transient;
                    proof.pending[operation.index()]=true;proof.failures=proof.failures.saturating_add(1);proof.issue=Some(issue);
                    if first {monitor_log("degraded",&pool,&job,&proof,"monitor_probe_failed");}
                    if !transient {monitor_cancel(&mut reason,JobError::new("monitor_database_error",format!("Контроль цепочки завершился ошибкой: {:?}",proof.issue.as_ref().map(MonitorIssue::summary))),&cancel,&pool,&job,&proof);continue 'monitor;}
                    if LeaseInstant::now()>=proof.deadline() {let error=proof.expired();monitor_cancel(&mut reason,error,&cancel,&pool,&job,&proof);continue 'monitor;}
                }
            }
        }
        // Current must have succeeded after uncertainty, not only heartbeat.
        if reason.is_none() && proof.issue.is_some() && proof.pending.iter().all(|pending|!*pending) {
            monitor_log("recovered",&pool,&job,&proof,"monitor_recovered");proof.issue=None;
        }
    }
}

/// Never drop a live spawn_blocking handle: cancellation requests cooperation, then joins.
async fn blocking<T:Send+'static>(cancel:&CancellationToken,deadline:Option<tokio::time::Instant>,run:impl FnOnce(Arc<CancelToken>)->Result<T,core::StudyError>+Send+'static)->Result<(T,bool),JobError> {
    let core_cancel=Arc::new(CancelToken::new());
    let worker_cancel=core_cancel.clone();
    let mut task=tokio::task::spawn_blocking(move||run(worker_cancel));
    let timer=async {if let Some(deadline)=deadline {tokio::time::sleep_until(deadline).await;}else{std::future::pending::<()>().await;}};
    let (result,timed_out)=tokio::select!{
        result=&mut task=>(result,false),
        _=cancel.cancelled()=>{core_cancel.cancel();(task.await,false)},
        _=timer=>{core_cancel.cancel();(task.await,true)},
    };
    let value=result.map_err(|_|JobError::new("worker_failed","Вычислительная задача завершилась с ошибкой"))?.map_err(compute_error)?;
    Ok((value,timed_out))
}

async fn post_lease(
    budget: &Arc<crate::resources::ComputeBudget>, working_bytes: usize, wait_limit: Duration,
    cancel: &CancellationToken, shutdown: &CancellationToken,
) -> Result<crate::resources::ComputeLease, JobError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(interrupted()),
        _ = shutdown.cancelled() => Err(suspended()),
        lease = budget.acquire_packet(1, 0, working_bytes as u64) => Ok(lease),
        _ = tokio::time::sleep(wait_limit) =>
            Err(JobError::new("resource_limit", "No CPU or memory available for continuous post-processing")),
    }
}

async fn change_phase(pool:&PgPool,job:&ChainJob,phase:&str,persistence:&Persistence)->Result<(),JobError> {
    if persistence.call("phase",||db::phase(pool,job,phase,None)).await? {
        println!("continuous chain phase: generation={} study={} phase={phase}",job.generation_id,job.study_id);
        Ok(())
    }else{Err(interrupted())}
}

#[cfg(test)]
pub(crate) async fn run_queued_owner(pool:&PgPool,lease:&OwnerLease,url:&str,config:&ContinuousRuntimeConfig) -> Result<(),JobError> {
    let (pool,lease,url,config) = (pool.clone(),lease.clone(),url.to_owned(),config.clone());
    tokio::spawn(async move {
        run_owner(&pool,&lease,&url,"fixture",&config,&CancellationToken::new(),LeaseInstant::now(),&Persistence::default()).await
    }).await.unwrap()
}

#[cfg(test)]
pub(crate) async fn run_owner_offline(pool:&PgPool,lease:&OwnerLease,config:&ContinuousRuntimeConfig,
    stop:&CancellationToken,now:chrono::DateTime<chrono::Utc>)->Result<(),JobError> {
    let persistence = Persistence {
        directional_now: Some(now),
        after_success: Some(Arc::new(|stage| {
            assert_ne!(stage,"prepare_next", "checkpoint recovery must use the active job");
            Ok(())
        })),
        ..Persistence::default()
    };
    let (pool,lease,config,stop) = (pool.clone(),lease.clone(),config.clone(),stop.clone());
    let claim_started = LeaseInstant::now();
    // Match the owner worker's task boundary rather than nesting its stack inside the fixture.
    tokio::spawn(async move {
        run_owner(&pool,&lease,"http://127.0.0.1:0","unused",&config,&stop,claim_started,&persistence).await
    }).await.unwrap()
}

#[cfg(test)]
pub(crate) async fn run_chain_fixture(pool:&PgPool,job:&ChainJob,url:&str,config:&ContinuousRuntimeConfig,cancel:&CancellationToken,
    shutdown:&CancellationToken,now:chrono::DateTime<chrono::Utc>)->Result<(),JobError> {
    let (pool,job,url,config) = (pool.clone(),job.clone(),url.to_owned(),config.clone());
    let (cancel,shutdown) = (cancel.clone(),shutdown.clone());
    tokio::spawn(async move {
        run_chain(&pool,&job,&url,"fixture",&config,&cancel,&shutdown,&Persistence::default(),now).await
    }).await.unwrap()
}

pub(crate) async fn ensure_directional_input(pool:&PgPool,job:&ChainJob,url:&str,key:&str,config:&ContinuousRuntimeConfig,
    cancel:&CancellationToken,shutdown:&CancellationToken,#[cfg(test)] now:chrono::DateTime<chrono::Utc>)->Result<(),JobError> {
    if cancel.is_cancelled() { return Err(interrupted()); }
    check_shutdown(shutdown)?;
    // Match frozen::reserve_manifest: only an unfinished initial acquisition can restart.
    // A committed manifest (even malformed) must go through the durable reader.
    let fresh: Option<bool> = sqlx::query_scalar(r#"select a.generation_id is null or a.identity=$4 from continuous_generations g
        join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id and s.owner_id=g.owner_id
        left join continuous_runtime_artifacts a on a.generation_id=g.id
        where g.id=$1 and s.id=$2 and g.status='running' and g.phase='acquiring' and g.result is null and g.accepted is null
        and s.status='running' and s.origin='continuous' and s.spec=g.spec and s.result is null
        and s.progress->>'phase'='acquiring' and s.progress->>'evaluatedCandidates'='0'
        and g.replay_batch_id is null and g.replay_manifest is null and g.expectancy_artifact_id is null
        and (a.generation_id is null or (a.identity in ($3,$4) and a.snapshot_manifest is null and a.checkpoint is null
            and a.checkpoint_hash is null and a.checkpoint_sequence=0 and a.gate_result is null and a.gate_accepted is null
            and a.gate_mean is null and a.gate_selected is null and not coalesce(a.gate_expectancy_required,false)))
        and not exists(select 1 from replay_batches where continuous_generation_id=g.id)
        and not exists(select 1 from replay_runs where continuous_generation_id=g.id)"#)
        .bind(job.generation_id).bind(job.study_id).bind(super::frozen::identity(job))
        .bind(super::frozen::directional::format_identity(job,true)).fetch_optional(pool).await.map_err(database)?;
    let Some(saved)=fresh else {return Ok(())};
    super::frozen::directional::validate(pool,job,config).await?;
    #[cfg(not(test))]
    let now = chrono::Utc::now();
    let timeout = || JobError::new("acquisition_timeout","Directional acquisition deadline elapsed");
    let remaining = job.research_deadline.ok_or_else(timeout)?.signed_duration_since(now).to_std().map_err(|_|timeout())?;
    if remaining.is_zero() { return Err(timeout()); }
    let budget = crate::resources::ComputeBudget::process();
    let io = cancel.child_token();
    let deadline = Instant::now()+remaining;
    let input = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(interrupted()),
        _ = shutdown.cancelled() => return Err(suspended()),
        _ = tokio::time::sleep(remaining) => return Err(timeout()),
        result = acquire_versioned_snapshot(job,config,url,key,budget,&io,saved) => result?,
    };
    let save = super::frozen::directional::persist_versioned(pool,job,Arc::new(input.0),config,budget,&io,deadline.saturating_duration_since(Instant::now()),input.1);
    tokio::pin!(save);
    let result = tokio::select! {
        result = &mut save => result,
        _ = shutdown.cancelled() => { io.cancel(); save.await },
    };
    if cancel.is_cancelled() { return Err(interrupted()); }
    check_shutdown(shutdown)?;
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_chain(pool:&PgPool,job:&ChainJob,url:&str,key:&str,config:&ContinuousRuntimeConfig,cancel:&CancellationToken,shutdown:&CancellationToken,persistence:&Persistence,
    #[cfg(test)] now:chrono::DateTime<chrono::Utc>)->Result<(),JobError> {
    if crate::optimization::triangle_direction(&job.algorithm_id).is_some() {
        Box::pin(ensure_directional_input(pool,job,url,key,config,cancel,shutdown,#[cfg(test)] now)).await?;
        return Box::pin(run_and_finalize_directional_chain(pool,job,config,crate::resources::ComputeBudget::process(),
            cancel,shutdown,#[cfg(test)] now)).await;
    }
    if matches!(crate::controls::continuous_adapter(&job.algorithm_id), Some(crate::controls::ContinuousAdapter::Resistance)) {
        let admitted = resistance_admission::map_job(job, config, &resistance_resources(config))?;
        return resistance::run(pool, job, admitted, url, key, config, cancel, shutdown, persistence).await;
    }
    // Unregistered persisted jobs retain the legacy decoder and validation path.
    let spec:StudyRequest=serde_json::from_value(job.spec.clone()).map_err(|e|JobError::new("invalid_persisted_spec",e.to_string()))?;
    let context=ContinuousContext{observation_cutoff:job.observation_cutoff};
    core::validate_continuous_request(&spec,context).map_err(compute_error)?;
    let identity=super::frozen::identity(job);
    let mut state=persistence.call("load",||recovery::load(pool,job,&identity)).await?;
    check_shutdown(shutdown)?;
    if let Some(gate)=state.gate {
        initialize_presentation(pool,job).await?;
        if persistence.call("finalize",||db::finalize(pool,job,&gate.result,gate.accepted,gate.mean,gate.selected.as_ref())).await? {return Ok(());}
        return Err(interrupted());
    }
    let estimated=config.optimizer.max_setups_per_candidate.saturating_mul(4096)
        .saturating_add(spec.tp_levels.len().saturating_mul(spec.sl_levels.len()).saturating_mul(4096))
        .saturating_add(config.optimizer.max_request_bytes.saturating_mul(2)).saturating_add(8*1024*1024);
    let budget=persistence.call("reserve",||db::reserve_storage(pool,job,i64::try_from(estimated).unwrap_or(i64::MAX),config.max_database_bytes,&config.replay_admission)).await?.ok_or_else(interrupted)?;
    if !budget.admitted {return Err(JobError::new("resource_limit",format!("Continuous database budget exceeded: limit={}, requested={}; completed history is preserved",budget.limit,budget.requested)));}
    let absolute_deadline=job.research_deadline.ok_or_else(||JobError::new("resume_deadline_missing","Original research deadline is missing"))?;
    let remaining=||absolute_deadline.signed_duration_since(chrono::Utc::now()).to_std().unwrap_or(Duration::ZERO);
    let deadline=tokio::time::Instant::now()+remaining();
    let input=if state.snapshot_committed {
        let io_cancel=cancel.child_token();
        let load=persistence.bridge(||super::frozen::load(pool,job,config.optimizer.max_snapshot_bytes,&io_cancel));tokio::pin!(load);
        let result=tokio::select!{
            result=&mut load=>result,
            _=shutdown.cancelled()=>{io_cancel.cancel();load.await},
        };
        if cancel.is_cancelled() {return Err(interrupted());}check_shutdown(shutdown)?;
        Arc::new(result?)
    }else{
        let input=tokio::select!{
            result=snapshot::acquire_continuous(&spec,context,url,key,&config.optimizer)=>Arc::new(result?),
            _=cancel.cancelled()=>return Err(interrupted()),
            _=shutdown.cancelled()=>return Err(suspended()),
            _=tokio::time::sleep_until(deadline)=>return Err(JobError::new("acquisition_timeout","Истёк бюджет acquisition; отсутствие снимка не считается непрохождением")),
        };
        let io_cancel=cancel.child_token();
        let persist_input=input.clone();
        let persist=persistence.bridge(||super::frozen::persist(pool,job,persist_input.clone(),config.optimizer.max_snapshot_bytes,config.max_runtime_bytes,config.max_database_bytes,&config.replay_admission,&io_cancel));tokio::pin!(persist);
        let result=tokio::select!{
            result=&mut persist=>result,
            _=shutdown.cancelled()=>{io_cancel.cancel();persist.await},
        };
        if cancel.is_cancelled() {return Err(interrupted());}check_shutdown(shutdown)?;result?;
        input
    };
    check_shutdown(shutdown)?;
    #[cfg(test)]
    let winner_replay_fixture = if state.search_result.is_some() {persistence.winner_replay_fixture.clone()} else {None};
    let outcome=if let Some(result)=state.search_result.take() {
        serde_json::from_value::<core::StudyOutcome>(result).map_err(|error|JobError::new("resume_search_result_invalid",error.to_string()))?
    }else{
        change_phase(pool,job,"searching",persistence).await?;
        search_resumable(pool,job,&spec,input.clone(),context,config,cancel,shutdown,state.checkpoint.take(),absolute_deadline,identity.clone(),persistence).await?
    };
    if cancel.is_cancelled() || outcome.reason==TerminationReason::Cancelled {return Err(interrupted());}
    if let Some(best)=&outcome.best
        && (best.provenance.snapshot_hash!=input.snapshot_hash || best.provenance.optimizer_version!=core::CONTINUOUS_OPTIMIZER_VERSION || best.provenance.seed!=spec.seed) {
        return Err(JobError::new("resume_search_identity_incompatible","Completed search differs from frozen input/optimizer/seed"));
    }
    check_shutdown(shutdown)?;
    let Some(best)=outcome.best else {
        let gate=recovery::Gate {result:json!({"best":null,"reason":"no_winner"}),accepted:false,mean:None,selected:None};
        if !persistence.call("gate",||recovery::save_gate(pool,job,&identity,&gate)).await? {return Err(interrupted());}
        if !persistence.call("finalize",||db::finalize(pool,job,&gate.result,false,None,None)).await? {return Err(interrupted());}
        return Ok(());
    };
    let candidate=StudyCandidate{params:best.params.clone(),analytics:core::AnalyticsParams{
        cluster_enabled:best.analytics.cluster_enabled,cluster_gap_minutes:best.analytics.cluster_gap_minutes.unwrap_or(spec.analytics_params.cluster_gap_minutes),
        time_shift_minutes:best.analytics.time_shift_minutes,price_change_pct:best.analytics.price_change_pct,
    }};
    if !state.replay_committed {
        change_phase(pool,job,"replay",persistence).await?;
        let cpu_spec=spec.clone();let cpu_input=input.clone();let cpu_candidate=candidate.clone();let limits=config.optimizer.study_limits();
        let lease = post_lease(crate::resources::ComputeBudget::process(), limits.max_working_bytes,
            Duration::from_secs(30), cancel, shutdown).await?;
        let (prepared,_)=blocking(cancel,None,move|token| {
            let _lease = lease;
            let materialize = core::materialize_continuous;
            #[cfg(test)]
            let materialize: &dyn Fn(&StudyRequest, &core::StudyInput, &StudyCandidate,
                ContinuousContext, &core::StudyLimits, &CancelToken) -> Result<Option<ContinuousReplay>, core::StudyError> =
                winner_replay_fixture.as_deref().unwrap_or(&materialize);
            let Some(replay)=materialize(&cpu_spec,&cpu_input,&cpu_candidate,context,&limits,&token)? else {return Ok(None);};
            let bootstrap=core::continuous_bootstrap_with_frozen_prefix(&cpu_spec,&replay,&cpu_input)?;
            Ok(Some((replay,bootstrap)))
        }).await?;
        let (replay,bootstrap)=prepared.ok_or_else(interrupted)?;
        let mut manifest=replay_manifest(&replay);
        manifest["bootstrap"]=json!(bootstrap);
        let runs=replay.instruments.iter().map(|raw|Ok(ServiceReplayRun{
            exchange:raw.instrument.exchange.clone(),category:raw.instrument.category.clone(),symbol:raw.instrument.symbol.clone(),
            setups:serde_json::to_value(&raw.setups).map_err(|e|JobError::new("serialization_failed",e.to_string()))?,
            warmup_minutes:raw.warmup_minutes as i64,evaluated_minutes:raw.evaluated_minutes as i64,
        })).collect::<Result<Vec<_>,JobError>>()?;
        let params=json!(candidate.params);
        let persisted=persistence.call("replay",||db::persist_replay(pool,job,&params,manifest.clone(),&runs)).await?;
        drop(runs);drop(replay);
        if persisted.is_none() {return Err(interrupted());}
    }
    check_shutdown(shutdown)?;
    change_phase(pool,job,"analytics",persistence).await?;
    let stored=persistence.call("load_replay",||db::load_replay(pool,job,config.optimizer.max_working_bytes)).await?;
    let bootstrap=stored.get("bootstrap").filter(|value|value.is_object()).cloned().ok_or_else(||JobError::new("resume_bootstrap_missing","Durable replay has no compact bootstrap proof"))?;
    let persisted:ContinuousReplay=serde_json::from_value(stored).map_err(|e|JobError::new("invalid_persisted_replay",e.to_string()))?;
    // Select only from the already frozen winner. Capture is post-chain only;
    // optimizer trials and the original matrix calculation stay unchanged.
    let expected_selected=if spec.forecast.is_some() {
        core::select_robust_cell_for_mode(&best.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell,spec.trend_mode)
    } else {core::select_robust_cell(&best.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell)}.map_err(compute_error)?;
    let capture=expected_selected.map(|cell|core::ContinuousCaptureCell{tp_pct:cell.tp_pct,sl_pct:cell.sl_pct});
    let cpu_spec=spec.clone();let cpu_input=input.clone();let cpu_candidate=candidate.clone();let limits=config.optimizer.study_limits();
    let lease = post_lease(crate::resources::ComputeBudget::process(), limits.max_working_bytes,
        Duration::from_secs(30), cancel, shutdown).await?;
    let (captured,_)=blocking(cancel,None,move|token| {
        let _lease = lease;
        core::analyze_continuous_with_daily(&cpu_spec,&cpu_input,&persisted,&cpu_candidate,&limits,&token,capture)
    }).await?;
    let captured=captured.ok_or_else(interrupted)?;
    drop(input); // Native outcome serialization retains no frozen input owner.
    let evaluation=captured.evaluation;
    if evaluation.evaluation.matrix!=best.matrix || evaluation.evaluation.summary.selected_setup_count!=best.support.selected_setup_count {
        return Err(JobError::new("post_chain_mismatch","Сохранённый replay/аналитика не совпали с frozen исследованием"));
    }
    let recommendation=core::recommend_continuous(&spec,&candidate,&evaluation,&best.provenance,context,job.config["minMeanExpectancy"].as_f64().ok_or_else(||JobError::new("invalid_persisted_config","Нет mean gate"))?).map_err(compute_error)?;
    let selected=if spec.forecast.is_some() {
        core::select_robust_cell_for_mode(&evaluation.evaluation.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell,spec.trend_mode)
    } else {core::select_robust_cell(&evaluation.evaluation.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell)}.map_err(compute_error)?;
    if selected!=expected_selected {return Err(JobError::new("post_chain_selected_cell_mismatch","Frozen selected pair changed during post-chain analytics"));}
    let minutes=post_chain_minutes(selected.as_ref(),captured.selected_minutes)?;
    let derived=post_chain_expectancy(job,&spec,&best,&evaluation,selected.as_ref(),captured.selected_daily)?;
    let selected=selected.map(|cell|json!(cell));
    let mean=core::score_period_mean(&evaluation.evaluation.matrix,spec.min_closed_per_cell);
    let accepted=recommendation.is_some();
    let batch=persistence.call("batch_id",||async {sqlx::query_scalar::<_,i32>("select replay_batch_id from continuous_generations where id=$1").bind(job.generation_id).fetch_one(pool).await.map_err(Into::into)}).await?;
    let result=json!({"best":best,"selectedCell":selected,"meanExpectancy":mean,"analytics":evaluation,"recommendation":recommendation,"bootstrap":bootstrap,"setupSetId":format!("batch-{batch}")});
    let gate=recovery::Gate {result,accepted,mean,selected};
    if !persistence.call("gate",||recovery::save_gate_with_expectancy_minutes(pool,job,&identity,&gate,derived.as_ref().map(|(source,numerical)|(source,numerical)),minutes.as_deref())).await? {return Err(interrupted());}
    initialize_presentation(pool,job).await?;
    check_shutdown(shutdown)?;
    if !persistence.call("finalize",||db::finalize(pool,job,&gate.result,gate.accepted,gate.mean,gate.selected.as_ref())).await? {return Err(interrupted());}
    Ok(())
}

async fn initialize_presentation(pool:&PgPool,job:&ChainJob)->Result<(),JobError> {
    let identity:String=sqlx::query_scalar("select md5(spec::text||coalesce(result::text,'null')) from optimization_studies where id=$1 and owner_id=$2")
        .bind(job.study_id).bind(&job.lease.owner_id).fetch_one(pool).await.map_err(database)?;
    crate::study_presentation::initialize_study(pool,&job.lease.owner_id,job.study_id,&identity).await.map_err(persistence_error)
}

type DerivedExpectancy=(setups_db::expectancy::ArtifactIdentity,Value);

fn post_chain_minutes(selected:Option<&core::RobustCell>,minutes:Option<core::ContinuousSelectedMinutes>)->Result<Option<Vec<setups_db::study_display::OriginalMinute>>,JobError> {
    match (selected,minutes) {
        (None,None)=>Ok(None),
        (Some(pair),Some(minutes)) if minutes.version==core::CONTINUOUS_SELECTED_MINUTES_VERSION
            && minutes.evaluator==core::CONTINUOUS_SELECTED_MINUTES_EVALUATOR
            && minutes.tp_pct==pair.tp_pct && minutes.sl_pct==pair.sl_pct => {
                if minutes.points.len()>setups_db::study_display::MAX_MINUTES {return Err(JobError::new("original_minutes_resource_limit","Native minute ledger exceeds storage admission"));}
                Ok(Some(minutes.points.into_iter().map(|p|setups_db::study_display::OriginalMinute{signal_close_unix:p.signal_close_unix,
                    sum_r:p.sum_r,closed_count:p.closed_count,tp_count:p.tp_count,sl_count:p.sl_count}).collect()))
            },
        _=>Err(JobError::new("original_minutes_source_mismatch","Native minute capture differs from original selected pair/kernel")),
    }
}

fn post_chain_expectancy(job:&ChainJob,spec:&StudyRequest,best:&core::StudyBest,evaluation:&core::ContinuousEvaluation,
    selected:Option<&core::RobustCell>,daily:Option<core::ContinuousSelectedDaily>)->Result<Option<DerivedExpectancy>,JobError> {
    use setups_domain::{RecommendationProvenance,expectancy::*};
    let Some(selected)=selected else {
        if daily.is_some() {return Err(JobError::new("post_chain_capture_mismatch","Unexpected daily capture without a selected cell"));}
        return Ok(None);
    };
    let daily=daily.ok_or_else(||JobError::new("post_chain_capture_missing","Canonical post-chain selected outcomes were not captured"))?;
    if best.forecast != spec.forecast || (spec.forecast.is_some() && best.observation_cutoff != Some(job.observation_cutoff)) {
        return Err(JobError::new("post_chain_recipe_mismatch","Frozen winning recipe/cutoff differs from the generation"));
    }
    if !spec.trend_mode.is_mean() {
        let forecast = if let Some(recipe @ setups_domain::forecast::ForecastRecipe::DecayedProbability {..}) = spec.forecast {
            let points:Vec<_> = daily.points.iter().map(|point| setups_domain::forecast::ProbabilityDay {
                day_start_unix: point.day_start_unix, tp_count: point.tp_count, sl_count: point.sl_count,
            }).collect();
            setups_domain::forecast::evaluate_probability(recipe,selected.tp_pct / selected.sl_pct,job.observation_cutoff,&points)
                .map_err(|error|JobError::new("post_chain_forecast_invalid",error.to_string()))?.as_ref().map(|estimate|estimate.forecast_r)
        } else {
        let points:Vec<_>=daily.points.iter().map(|point|Ok(setups_domain::trend::TrendInput {
            day:point.day_start_unix.div_euclid(86400) as f64,value:point.mean_r,
            weight:u32::try_from(point.row_count).map_err(|_|JobError::new("post_chain_forecast_invalid","Daily weight exceeds the forecast counter bound"))?,
        })).collect::<Result<_,JobError>>()?;
        let bend = match spec.forecast {Some(setups_domain::forecast::ForecastRecipe::Trend {bend_days,..})=>bend_days,_=>spec.trend_bend_days};
        let fit=setups_domain::trend::fit_weighted_trend(&points,bend)
            .map_err(|error|JobError::new("post_chain_forecast_invalid",error.to_string()))?;
        fit.map(|fit|fit.endpoint().value)
        };
        if forecast!=selected.forecast_r {
            return Err(JobError::new("post_chain_forecast_mismatch","Captured daily series differs from the optimizing forecast"));
        }
    }
    if daily.tp_pct!=selected.tp_pct || daily.sl_pct!=selected.sl_pct {
        return Err(JobError::new("post_chain_capture_mismatch","Captured outcomes differ from the frozen selected pair"));
    }
    let cell=evaluation.evaluation.matrix.iter().find(|cell|cell.tp_pct==selected.tp_pct && cell.sl_pct==selected.sl_pct)
        .ok_or_else(||JobError::new("post_chain_capture_mismatch","Selected pair is absent from the frozen matrix"))?;
    let identity=setups_db::expectancy::ArtifactIdentity {owner_id:job.lease.owner_id.clone(),generation_id:job.generation_id,
        study_id:job.study_id,slot_id:job.slot_id,calculation_version:if spec.forecast.is_some(){EXPECTANCY_MODEL_CALCULATION_VERSION}else{EXPECTANCY_CALCULATION_VERSION}.to_string(),historical_input_hash:None,
        forecast:spec.forecast,outcome_hash:if spec.forecast.is_some(){Some(setups_db::expectancy::captured_outcome_hash(&daily.points).map_err(|error|JobError::new("expectancy_outcome_identity_invalid",error.to_string()))?)}else{None},
        tp_pct:selected.tp_pct,sl_pct:selected.sl_pct,from_unix:spec.from_unix,to_unix:spec.to_unix,observation_cutoff:job.observation_cutoff,
        provenance:json!(best.provenance),effective_analytics:json!(best.analytics)};
    let artifact=build_expectancy_artifact(ExpectancyInput {
        source:ExpectancySource {forecast:spec.forecast,study_id:job.study_id.to_string(),derived_snapshot_id:setups_db::expectancy::artifact_key(&identity).map_err(|error|JobError::new("expectancy_identity_invalid",error.to_string()))?,
            generation_id:Some(job.generation_id.to_string()),profile_id:Some(job.slot_id.to_string()),
            provenance:RecommendationProvenance {algorithm_id:spec.algorithm_id.clone(),algorithm_version:spec.algorithm_version.clone(),
                optimizer_version:best.provenance.optimizer_version.clone(),seed:best.provenance.seed,snapshot_hash:best.provenance.snapshot_hash.clone(),
                captured_at:best.provenance.captured_at.clone(),from_unix:spec.from_unix,to_unix:spec.to_unix,observation_cutoff:job.observation_cutoff},
            direction:serde_json::from_value(json!(spec.direction)).map_err(|error|JobError::new("expectancy_direction_invalid",error.to_string()))?,
            tp_pct:selected.tp_pct,sl_pct:selected.sl_pct,analytics:ExpectancyAnalytics {cluster_enabled:best.analytics.cluster_enabled,
                cluster_gap_minutes:best.analytics.cluster_gap_minutes,time_shift_minutes:best.analytics.time_shift_minutes,
                price_change_pct:best.analytics.price_change_pct,horizon_minutes:best.analytics.horizon_minutes}},
        selected_cell:Some(SelectedCellInput {raw_r:Some(selected.raw_r),tp_count:cell.tp_count as u64,sl_count:cell.sl_count as u64}),
        matrix_mean_r:core::score_period_mean(&evaluation.evaluation.matrix,spec.min_closed_per_cell),daily:MetricAvailability::Available {value:daily.points},
    }).map_err(|error|JobError::new("post_chain_expectancy_invalid",error.to_string()))?;
    let numerical=setups_db::expectancy::encode_artifact(&artifact).map_err(|error|JobError::new("expectancy_encoding_failed",error.to_string()))?;
    Ok(Some((identity,numerical)))
}

fn extra_spike_worker(budget: &Arc<crate::resources::ComputeBudget>) -> Option<Box<dyn Send>> {
    budget.try_acquire(1, 0, 0).map(|lease| Box::new(lease) as Box<dyn Send>)
}

#[allow(clippy::too_many_arguments)]
async fn search_resumable(pool:&PgPool,job:&ChainJob,spec:&StudyRequest,input:Arc<core::StudyInput>,context:ContinuousContext,config:&ContinuousRuntimeConfig,cancel:&CancellationToken,shutdown:&CancellationToken,checkpoint:Option<Vec<u8>>,deadline:chrono::DateTime<chrono::Utc>,identity:Value,persistence:&Persistence)->Result<core::StudyOutcome,JobError> {
    let cpu_spec=spec.clone();let limits=config.optimizer.study_limits();
    let (sender,mut receiver)=watch::channel(Value::Null);
    let core_cancel=Arc::new(CancelToken::new());let cpu_cancel=core_cancel.clone();
    let core_pause=Arc::new(CancelToken::new());let cpu_pause=core_pause.clone();
    let handle=tokio::runtime::Handle::current();let checkpoint_pool=pool.clone();let checkpoint_job=job.clone();let max_runtime=config.max_runtime_bytes;
    // A single owned error slot crosses the core callback's public StudyError
    // seam without string-parsing or a process-wide registry. Read after join.
    let checkpoint_error=Arc::new(std::sync::Mutex::new(None));let saved_error=checkpoint_error.clone();
    let checkpoint_persistence=persistence.clone();
    let budget = crate::resources::ComputeBudget::process();
    let mut search=tokio::task::spawn_blocking(move||core::search_continuous_packets(&cpu_spec,&input,context,&limits,
        core::ContinuousSearchControl {cancel:&cpu_cancel,pause:&cpu_pause,remaining_budget:deadline.signed_duration_since(chrono::Utc::now()).to_std().unwrap_or(Duration::ZERO),resume_checkpoint:checkpoint.as_deref(),max_checkpoint_bytes:recovery::MAX_CHECKPOINT_BYTES},
        &|wanted, bytes, until| budget.search_packet(wanted, bytes, until, || cpu_cancel.is_cancelled() || cpu_pause.is_cancelled()),
        // The packet owns the first worker and the scratch split between both instruments.
        &|_| extra_spike_worker(budget),
        move|update|{sender.send_replace(json!(update.progress));},
        |info,bytes| {
            let operation=if info.progress.evaluated_candidates==0 {"initial_checkpoint"}else{"checkpoint"};
            if let Err(error)=handle.block_on(checkpoint_persistence.call(operation,||recovery::save_checkpoint(&checkpoint_pool,&checkpoint_job,&identity,bytes,max_runtime))) {
                *saved_error.lock().expect("owned checkpoint error slot poisoned")=Some(error);
                return Err(core::StudyError::Execution("checkpoint_persistence_failed".into()));
            }
            // Public progress is ancillary; only the checkpoint ACK gates core.
            Ok(if cpu_pause.is_cancelled() {core::CheckpointAction::Suspend}else{core::CheckpointAction::Continue})
        }));
    let mut progress_tick=tokio::time::interval(Duration::from_millis(500));
    let mut progress_error=None;
    let mut progress_degraded=false;
    let mut cancelled=false;let mut paused=false;
    progress_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let outcome=loop {
        tokio::select!{
            result=&mut search=>break result.map_err(|error|JobError::new("worker_failed",error.to_string()))?,
            _=cancel.cancelled(),if !cancelled=>{core_cancel.cancel();cancelled=true;},
            _=shutdown.cancelled(),if !paused=>{core_pause.cancel();paused=true;},
            _=progress_tick.tick()=>{
                let progress=receiver.borrow_and_update().clone();
                if !progress.is_null() && !cancel.is_cancelled() {
                    match persistence.call("progress",||db::phase(pool,job,"searching",Some(&progress))).await {
                        Ok(true)=>progress_degraded=false,Ok(false)=>cancel.cancel(),
                        Err(error) if error.code=="persistence_unconfirmed"=>{
                            if !progress_degraded {eprintln!("continuous progress update deferred: generation={}",job.generation_id);progress_degraded=true;}
                        },
                        Err(error)=>{progress_error=Some(error);cancel.cancel();}
                    }
                }
            }
        }
    };
    if let Some(error)=checkpoint_error.lock().expect("owned checkpoint error slot poisoned").take() {return Err(error);}
    if let Some(error)=progress_error {return Err(error);}
    let outcome=outcome.map_err(compute_error)?;
    match outcome {
        core::ContinuousSearchExit::Suspended(_)=>Err(suspended()),
        core::ContinuousSearchExit::Completed(outcome)=>{
            if outcome.reason==TerminationReason::Cancelled || cancel.is_cancelled() {return Err(interrupted());}
            let result=json!(outcome);
            persistence.call("finish_search",||db::finish_search(pool,job,&result,true)).await?;
            Ok(outcome)
        },
    }
}

fn replay_manifest<S>(replay:&ContinuousReplay<S>)->Value {
    json!({"fromUnix":replay.from_unix,"toUnix":replay.to_unix,"context":replay.context,"params":replay.params,"provenance":replay.provenance,
        "instruments":replay.instruments.iter().map(|raw|json!({"instrument":raw.instrument,"previousRawCloseUnix":raw.previous_raw_close_unix,"lastRawCloseUnix":raw.last_raw_close_unix,"evaluatedMinutes":raw.evaluated_minutes,"warmupMinutes":raw.warmup_minutes})).collect::<Vec<_>>()})
}

#[cfg(test)]
#[path = "runtime_saved_module.rs"]
mod saved_module;

#[cfg(test)]
mod monitor_tests {
    use super::*;

    #[test]
    fn initial_confirmation_is_anchored_before_claim_not_monitor_creation() {
        let now=LeaseInstant::now();
        let proof=MonitorProof::new(now-Duration::from_secs(24));
        assert_eq!(proof.deadline(),now+Duration::from_secs(1));
    }

    #[test]
    fn heartbeat_ack_uses_request_start_and_cannot_revive_expired_permission() {
        let start=LeaseInstant::now();let mut proof=MonitorProof::new(start);
        assert!(proof.confirm(MonitorOperation::Heartbeat,start+Duration::from_secs(1),start+Duration::from_secs(3)));
        assert_eq!(proof.confirmed[0],start+Duration::from_secs(1));
        // Current/housekeeping still have their independent earlier bounds.
        assert_eq!(proof.deadline(),start+MONITOR_CONFIRMED_WINDOW);
        let mut stale=MonitorProof::new(start);
        assert!(!stale.confirm(MonitorOperation::Heartbeat,start+Duration::from_secs(24),start+Duration::from_secs(26)));
        assert_eq!(stale.confirmed[0],start);
    }

    #[test]
    fn successful_heartbeats_do_not_extend_unknown_current_or_housekeeping() {
        for missing in [MonitorOperation::Current,MonitorOperation::IdleStopDrain] {
            let start=LeaseInstant::now();let mut proof=MonitorProof::new(start);
            for seconds in [5,10,15,20,24] {
                let at=start+Duration::from_secs(seconds);
                for operation in [MonitorOperation::Heartbeat,MonitorOperation::Current,MonitorOperation::IdleStopDrain] {
                    if operation!=missing {assert!(proof.confirm(operation,at,at));}
                }
            }
            assert_eq!(proof.deadline(),start+MONITOR_CONFIRMED_WINDOW);
            assert_eq!(proof.expired().code,if missing==MonitorOperation::Current {"monitor_current_unconfirmed"}else{"monitor_idle_stop_unconfirmed"});
        }
    }

    #[test]
    fn successful_current_checks_do_not_extend_unknown_heartbeat() {
        let start=LeaseInstant::now();let mut proof=MonitorProof::new(start);
        for seconds in [5,10,15,20,24] {
            let at=start+Duration::from_secs(seconds);
            assert!(proof.confirm(MonitorOperation::Current,at,at));
            assert!(proof.confirm(MonitorOperation::IdleStopDrain,at,at));
        }
        assert_eq!(proof.deadline(),start+MONITOR_CONFIRMED_WINDOW);
        assert_eq!(proof.expired().code,"monitor_lease_unconfirmed");
    }

    #[test]
    fn finalizer_success_and_other_precise_errors_win_monitor_races() {
        assert!(chain_outcome(Ok(()),Some(JobError::new("continuous_fence_lost","final current=false"))).is_ok());
        let error=chain_outcome(Err(JobError::new("resource_limit","original limit")),Some(JobError::new("monitor_lease_unconfirmed","later"))).unwrap_err();
        assert_eq!(error.code,"resource_limit");assert_eq!(error.message,"original limit");
        assert_eq!(chain_outcome(Err(interrupted()),Some(JobError::new("monitor_current_unconfirmed","current timeout"))).unwrap_err().code,"monitor_current_unconfirmed");
    }

    #[test]
    fn database_issue_classification_does_not_expose_payloads_or_hide_invariants() {
        assert_eq!(monitor_db_cause(setups_db::DbError::Sqlx(sqlx::Error::PoolTimedOut)),("pool_acquire_timeout".into(),true));
        assert_eq!(monitor_db_cause(setups_db::DbError::Json("private diagnostic payload".into())),("invalid_database_state".into(),false));
        assert_eq!(monitor_db_cause(setups_db::DbError::Sqlx(sqlx::Error::PoolClosed)),("pool_closed".into(),false));
    }

    #[test]
    fn only_unknown_monitor_proofs_defer_and_definite_control_errors_do_not() {
        for code in ["monitor_lease_unconfirmed","monitor_current_unconfirmed","monitor_idle_stop_unconfirmed"] {
            assert!(uncertain(&chain_outcome(Err(interrupted()),Some(JobError::new(code,"unknown proof"))).unwrap_err()));
        }
        for code in ["continuous_lease_lost","continuous_fence_lost","monitor_database_error","evaluation_failed","resource_limit","chain_suspended"] {
            assert!(!uncertain(&JobError::new(code,"definite control or computation outcome")));
        }
    }
}

#[cfg(test)]
pub(super) mod persistence_tests {
    use super::*;
    use sqlx::{Row,postgres::{PgConnectOptions,PgPoolOptions}};
    use std::{str::FromStr,sync::atomic::AtomicUsize};

    pub(in crate::continuous) async fn isolated<F,Fut>(body:F) where F:FnOnce(PgPool)->Fut+'static,Fut:std::future::Future<Output=()>+'static {
        let options=PgConnectOptions::from_str(&std::env::var("TEST_DATABASE_URL").expect("isolated TEST_DATABASE_URL required")).unwrap();
        assert!(options.get_database().is_some_and(|name|name.ends_with("_test")));
        let admin=PgPoolOptions::new().max_connections(2).connect_with(options.clone()).await.unwrap();
        let name=format!("persistence_{}_{}_test",std::process::id(),chrono::Utc::now().timestamp_nanos_opt().unwrap());
        sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
        let pool=PgPoolOptions::new().max_connections(8).connect_with(options.database(&name)).await.unwrap();let child=pool.clone();
        let result=tokio::task::LocalSet::new().run_until(async move {tokio::task::spawn_local(async move {
            let baseline=include_str!("../../../db/migrations/0010_baseline.sql").lines().filter(|line|!line.starts_with('\\')&&!line.starts_with("SET transaction_timeout")&&!line.contains("set_config('search_path'")).collect::<Vec<_>>().join("\n");
            sqlx::raw_sql(&baseline).execute(&child).await.unwrap();
            sqlx::raw_sql("set search_path to public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0009_legacy','fixture')").execute(&child).await.unwrap();
            setups_db::migrate::ensure_migrations(&child).await.unwrap();body(child).await;
        }).await}).await;
        pool.close().await;sqlx::query(&format!("drop database {name} with(force)")).execute(&admin).await.unwrap();admin.close().await;
        if let Err(error)=result {std::panic::resume_unwind(error.into_panic());}
    }

    async fn committed_input(pool:&PgPool)->(ChainJob,Arc<core::StudyInput>,ContinuousRuntimeConfig) {
        committed_input_at(pool,None).await
    }

    async fn committed_input_at(pool:&PgPool,cutoff:Option<i64>)->(ChainJob,Arc<core::StudyInput>,ContinuousRuntimeConfig) {
        commit_input(pool,cutoff,false).await
    }

    async fn commit_input(pool:&PgPool,cutoff:Option<i64>,sparse_signals:bool)->(ChainJob,Arc<core::StudyInput>,ContinuousRuntimeConfig) {
        let config=ContinuousRuntimeConfig::default();
        let request=json!({"lookbackDays":1.0/24.0,"minSetupsPerDay":[0],"minMeanExpectancy":0.15,"adaptiveEnabled":!sparse_signals,"study":{
            "algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","algorithmParams":{"priceGrowthPct":if sparse_signals {"5"} else {"0"},"windowMinutes":1,"baselineLongDays":1,"baselineShortDays":1,"volumeMultiplier":"0.000001","cooldownMinutes":1,"maxGapPercent":"1","maxConsecutiveGapMinutes":5,"requiredRecentMinutes":1},
            "algorithmSearch":{"cooldownMinutes":[1,2,3,4]},"analyticsParams":{"clusterEnabled":sparse_signals,"clusterGapMinutes":if sparse_signals {6} else {480},"timeShiftMinutes":0,"priceChangePct":null},"analyticsSearch":{},
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],"direction":"short","tpLevels":[1.3],"slLevels":[0.7],"horizonMinutes":2,"minClosedPerCell":1,"maxTrials":4,"maxSeconds":120,"seed":42}});
        let normalized=crate::continuous::normalize_config(serde_json::from_value(request).unwrap(),"price_volume_spike",&config.optimizer).unwrap();
        setups_db::continuous::configure(pool,"admin","price_volume_spike",&json!(normalized),&[0.0]).await.unwrap();
        setups_db::continuous::start(pool,"admin","price_volume_spike").await.unwrap();
        let lease=db::claim_owner(pool,"runtime-fault-fixture").await.unwrap().unwrap();let mut job=db::prepare_next(pool,&lease).await.unwrap().unwrap();
        if let Some(cutoff)=cutoff.or(sparse_signals.then_some(job.observation_cutoff)) {
            let shift=cutoff-job.observation_cutoff;
            job.observation_cutoff=cutoff;
            if sparse_signals {
                job.spec["fromUnix"] = (cutoff - 3600).into();
            }
            for key in ["fromUnix","toUnix"] {job.spec[key]=(job.spec[key].as_i64().unwrap()+shift).into();}
            sqlx::query("update continuous_generations set observation_cutoff=$2,spec=$3 where id=$1")
                .bind(job.generation_id).bind(cutoff).bind(&job.spec).execute(pool).await.unwrap();
            sqlx::query("update optimization_studies set spec=$2 where id=$1").bind(job.study_id).bind(&job.spec).execute(pool).await.unwrap();
        }
        let spec:StudyRequest=serde_json::from_value(job.spec.clone()).unwrap();let context=ContinuousContext{observation_cutoff:job.observation_cutoff};
        let bounds=core::required_continuous_input_bounds(&spec,context).unwrap();
        let is_rise = |open_time_unix| {
            let delta = open_time_unix - bounds.candles_from_unix;
            sparse_signals && matches!(delta, -300 | 0 | 600)
        };
        let bars=((bounds.detector_from_unix+59).div_euclid(60)*60..bounds.detector_to_unix).step_by(60).map(|open_time_unix| {
            let close = if is_rise(open_time_unix) {"110"} else if sparse_signals {"100"} else {"100.0000000000000001"};
            setups_domain::DetectorBar { open_time_unix, close: close.into(), quote_turnover: "1000.0000000000000000".into() }
        }).collect();
        let candles=((bounds.candles_from_unix+59).div_euclid(60)*60..bounds.candles_to_unix).step_by(60).map(|open_time_unix| {
            let close = if is_rise(open_time_unix) { 110.0 } else { 100.0 };
            setups_analytics::OhlcCandle{open_time_unix,open:100.0,high:close,low:98.0,close}
        }).collect();
        let input=Arc::new(core::StudyInput{instruments:vec![core::InstrumentInput{instrument:spec.instruments[0].clone(),detector_bars:bars,candles}],snapshot_hash:format!("{:064x}",42),captured_at:"2026-11-14T00:00:00Z".into()});
        sqlx::query("update continuous_processes set retry_count=2,error='{\"code\":\"persistence_unconfirmed\"}'").execute(pool).await.unwrap();
        super::super::frozen::persist(pool,&job,input.clone(),config.optimizer.max_snapshot_bytes,config.max_runtime_bytes,config.max_database_bytes,&config.replay_admission,&CancellationToken::new()).await.unwrap();
        assert_eq!(sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes").fetch_one(pool).await.unwrap(),0,"a new committed manifest is durable advancement");
        sqlx::query("update continuous_processes set retry_count=2,error='{\"code\":\"persistence_unconfirmed\"}'").execute(pool).await.unwrap();
        super::super::frozen::persist(pool,&job,input.clone(),config.optimizer.max_snapshot_bytes,config.max_runtime_bytes,config.max_database_bytes,&config.replay_admission,&CancellationToken::new()).await.unwrap();
        assert_eq!(sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes").fetch_one(pool).await.unwrap(),2,"an exact seal retry must not reset failed recoveries");
        sqlx::query("update continuous_processes set retry_count=0,error=null").execute(pool).await.unwrap();
        setups_db::continuous::maintenance::set_paused(pool,"admin",true).await.unwrap();
        (job,input,config)
    }

    #[tokio::test]
    #[ignore = "requires disposable TEST_DATABASE_URL and two available CPU slots"]
    async fn spike_pair_yields_and_releases_before_checkpoint() {
        isolated(|pool| async move {
            let (job, input, config) = committed_input(&pool).await;
            let mut spec: StudyRequest = serde_json::from_value(job.spec).unwrap();
            let mut input = Arc::unwrap_or_clone(input);
            let mut second = input.instruments[0].clone();
            second.instrument.symbol = "ETHUSDT".into();
            spec.instruments.push(second.instrument.clone());
            input.instruments.push(second);
            let limits = config.optimizer.study_limits();
            let cap = limits.max_working_bytes as u64;
            let budget = crate::resources::ComputeBudget::new(0, 0, cap);
            let slots = budget.try_acquire(usize::MAX, 0, 0).unwrap().threads();
            assert!(slots >= 2);
            let mut competitor = Some(budget.try_acquire(slots - 1, 0, 0).unwrap());
            let cancel = CancelToken::new();
            let grants = std::sync::Mutex::new(Vec::new());
            let mut checked = 0;
            let exit = core::search_continuous_packets(
                &spec, &input, ContinuousContext { observation_cutoff: job.observation_cutoff }, &limits,
                core::ContinuousSearchControl { cancel: &cancel, pause: &cancel, remaining_budget: Duration::from_secs(30),
                    resume_checkpoint: None, max_checkpoint_bytes: recovery::MAX_CHECKPOINT_BYTES },
                &|_, bytes, _| {
                    assert_eq!(bytes as u64, cap);
                    budget.try_acquire(1, cap, 0).map(|lease| (1, Box::new(lease) as Box<dyn Send>))
                },
                &|_| {
                    assert!(budget.try_acquire(1, 1, 0).is_none());
                    let lease = extra_spike_worker(&budget);
                    grants.lock().unwrap().push(lease.is_some());
                    lease
                }, |_| {}, |info, _| {
                    if info.progress.evaluated_candidates > 0 {
                        drop(competitor.take());
                        assert_eq!(budget.try_acquire(slots, cap, 0).unwrap().threads(), slots);
                        checked += 1;
                    }
                    Ok(core::CheckpointAction::Continue)
                },
            ).unwrap();
            assert!(matches!(exit, core::ContinuousSearchExit::Completed(_)));
            let grants = grants.into_inner().unwrap();
            assert!(checked >= 2 && grants.len() >= 2);
            assert!(!grants[0] && grants[1..].iter().all(|&granted| granted));
            assert_eq!(budget.try_acquire(slots, cap, 0).unwrap().threads(), slots);
        }).await;
    }

    mod actual_seed {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/actual_seed.rs"));
    }

    #[tokio::test]
    #[ignore = "requires disposable TEST_DATABASE_URL; run alone with two and four CPUs"]
    async fn mixed_spike_searches_and_short_match_serial_results() {
        use crate::optimization::manual_runtime::reader_checkpoints;
        isolated(|pool| async move {
            let (job, input, config) = committed_input(&pool).await;
            let mut rise: StudyRequest = serde_json::from_value(job.spec.clone()).unwrap();
            let mut input = Arc::unwrap_or_clone(input);
            let mut second = input.instruments[0].clone();
            second.instrument.symbol = "ETHUSDT".into();
            rise.instruments.push(second.instrument.clone());
            input.instruments.push(second);
            let mut fall = rise.clone();
            fall.algorithm_id = "price_drop_volume_spike".into();
            fall.direction = setups_analytics::TradeDirection::Long;
            let threshold = fall.algorithm_params.remove("priceGrowthPct").unwrap();
            fall.algorithm_params.insert("priceDropPct".into(), threshold);
            let input = Arc::new(input);
            let (search_started, gate) = tokio::sync::watch::channel(false);
            let search = |spec: StudyRequest, mixed: bool, start: std::time::Instant| {
                let search_started = search_started.clone();
                let input = input.clone();
                let limits = config.optimizer.study_limits();
                let observation_cutoff = job.observation_cutoff;
                tokio::task::spawn_blocking(move || {
                    let cancel = CancelToken::new();
                    let grants = AtomicUsize::new(0);
                    let attempts = AtomicUsize::new(0);
                    let budget = crate::resources::ComputeBudget::process();
                    let mut first = None;
                    let exit = core::search_continuous_packets(
                        &spec, &input, ContinuousContext { observation_cutoff }, &limits,
                        core::ContinuousSearchControl { cancel: &cancel, pause: &cancel,
                            remaining_budget: Duration::from_secs(30), resume_checkpoint: None,
                            max_checkpoint_bytes: recovery::MAX_CHECKPOINT_BYTES },
                        &|wanted, bytes, until| {
                            let grant = budget.search_packet(if mixed { wanted } else { 1 }, bytes, until, || false);
                            if mixed && grant.is_some() { search_started.send_if_modified(|v| !std::mem::replace(v,true)); }
                            grant
                        },
                        &|_| {
                            if !mixed { return None; }
                            attempts.fetch_add(1, Ordering::Relaxed);
                            let lease = extra_spike_worker(budget)?;
                            grants.fetch_add(1, Ordering::Relaxed);
                            Some(lease)
                        }, |_| {}, |info, _| {
                            if info.progress.evaluated_candidates > 0 && first.is_none() {
                                first = Some((start.elapsed().as_micros(), info.progress.evaluated_candidates));
                            }
                            Ok(core::CheckpointAction::Continue)
                        },
                    ).unwrap();
                    let core::ContinuousSearchExit::Completed(mut outcome) = exit else { panic!("paused") };
                    assert!(outcome.progress.evaluated_candidates > 0);
                    if mixed {
                        let attempts = attempts.into_inner();
                        let grants = grants.into_inner();
                        assert!(attempts > 0);
                        if std::thread::available_parallelism().unwrap().get() <= 2 { assert_eq!(grants, 0); }
                        eprintln!("{}: {grants}/{attempts} pairs", spec.algorithm_id);
                    }
                    outcome.progress.elapsed_seconds = 0.0;
                    (outcome, first.expect("missing evaluated checkpoint"))
                })
            };
            let rise_ref = search(rise.clone(), false, std::time::Instant::now()).await.unwrap().0;
            let fall_ref = search(fall.clone(), false, std::time::Instant::now()).await.unwrap().0;
            let short_ref = reader_checkpoints(1, 128, &[0], 1, 8).await;
            let best = rise_ref.best.as_ref().unwrap();
            let winner = StudyCandidate { params: best.params.clone(), analytics: core::AnalyticsParams {
                cluster_enabled: best.analytics.cluster_enabled,
                cluster_gap_minutes: best.analytics.cluster_gap_minutes.unwrap_or(rise.analytics_params.cluster_gap_minutes),
                time_shift_minutes: best.analytics.time_shift_minutes, price_change_pct: best.analytics.price_change_pct,
            }};
            let replay = || async {
                let limits = config.optimizer.study_limits();
                let token = CancellationToken::new();
                let lease = post_lease(crate::resources::ComputeBudget::process(), limits.max_working_bytes,
                    Duration::from_secs(30), &token, &token).await.unwrap();
                let (spec, data, candidate) = (rise.clone(), input.clone(), winner.clone());
                let context = ContinuousContext { observation_cutoff: job.observation_cutoff };
                tokio::task::spawn_blocking(move || {
                    let _lease = lease;
                    core::materialize_continuous(&spec, &data, &candidate, context, &limits, &CancelToken::new()).unwrap().unwrap()
                }).await.unwrap()
            };
            let replay_ref = Arc::new(replay().await);
            let selected = core::select_robust_cell(&best.matrix, &rise.tp_levels, &rise.sl_levels,
                rise.min_closed_per_cell).unwrap().expect("fixture needs a selected cell");
            let capture = core::ContinuousCaptureCell { tp_pct: selected.tp_pct, sl_pct: selected.sl_pct };
            // Analyze the previous winner while another replay and all three searches run.
            let analytics = || async {
                let limits = config.optimizer.study_limits();
                let token = CancellationToken::new();
                let lease = post_lease(crate::resources::ComputeBudget::process(), limits.max_working_bytes,
                    Duration::from_secs(30), &token, &token).await.unwrap();
                let (spec, data, candidate, saved) = (rise.clone(), input.clone(), winner.clone(), replay_ref.clone());
                let result = tokio::task::spawn_blocking(move || {
                    let _lease = lease;
                    core::analyze_continuous_with_daily(&spec, &data, &saved, &candidate, &limits,
                        &CancelToken::new(), Some(capture)).unwrap().unwrap()
                }).await.unwrap();
                assert_eq!(result.evaluation.evaluation.matrix, best.matrix);
                let daily = result.selected_daily.unwrap();
                assert!(!daily.points.is_empty());
                let (_, artifact) = post_chain_expectancy(&job, &rise, best, &result.evaluation,
                    Some(&selected), Some(daily.clone())).unwrap().unwrap();
                (json!(result.evaluation), daily, artifact)
            };
            let analytics_ref = analytics().await;
            let app = crate::continuous::continuous_router(Arc::new(crate::continuous::ContinuousState {
                pool: pool.clone(), config: config.clone(),
                auth: Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),
                notify: Arc::new(tokio::sync::Notify::new()),
                available: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/v1/continuous-studies/maintenance", listener.local_addr().unwrap());
            let trend_url = format!("http://{}/v1/analytics/trend", listener.local_addr().unwrap());
            let forecast_cpu = Arc::new(tokio::sync::Semaphore::new(1));
            let md = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let market_url = format!("http://{}",md.local_addr().unwrap());
            let outcome_url = format!("http://{}/v1/setups/analytics", listener.local_addr().unwrap());
            let outcome_compute = Arc::new(tokio::sync::Semaphore::new(1));
            let analytics_state = Arc::new(crate::analytics::AnalyticsState {
                pool: pool.clone(), auth: Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),
                market_url: market_url.clone(), market_key: "fixture".into(),
                reader: crate::analytics::AnalyticsCandleReader::new(&market_url, "fixture"),
                forecast_cpu: forecast_cpu.clone(), outcome_compute: outcome_compute.clone(),
            });
            let app = app.merge(crate::analytics::analytics_router(analytics_state.clone()))
                .merge(crate::setups_analytics::setups_analytics_router(analytics_state));
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let client = reqwest::Client::builder().timeout(Duration::from_secs(3)).build().unwrap();
            let points: Vec<_> = (0..90).map(|day| json!({"day":day,"value":day%11-5,"weight":1+day%3})).collect();
            let trend_body = json!({"trendBendDays":"14","points":points});
            let trend = async || {
                let start = std::time::Instant::now();
                let result: Value = client.post(&trend_url).header("x-api-key", "fixture").json(&trend_body)
                    .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
                (result, start.elapsed().as_micros())
            };
            let (trend_ref, _) = trend().await;
            assert_eq!(trend_ref["trend"]["end"]["day"].as_f64(), Some(89.0));
            let mut trend_us = Vec::new();
            let probe = async |paused: bool| {
                let start = std::time::Instant::now();
                let status: Value = client.get(&url).header("x-api-key", "fixture").send().await.unwrap()
                    .error_for_status().unwrap().json().await.unwrap();
                let http = start.elapsed().as_micros();
                assert_eq!(status["admissionPaused"], paused);
                let start = std::time::Instant::now();
                let direct = setups_db::continuous::maintenance::status(&pool, "admin").await.unwrap();
                let sql = start.elapsed().as_micros();
                assert_eq!(json!(direct)["admissionPaused"], paused);
                (http, sql)
            };
            probe(true).await;
            setups_db::continuous::maintenance::set_paused(&pool,"admin",false).await.unwrap();
            // Hold the automatic refresh at its first market read until a mixed search owns CPU.
            use axum::{Json, Router, routing::get};
            let from = chrono::Utc::now().timestamp().div_euclid(60)*60-600;
            let study = actual_seed::seed_numeric(&pool, from, Default::default()).await;
            let settings = setups_db::study_actual::continuous::ensure(&pool,"admin","price_volume_spike").await.unwrap();
            setups_db::study_actual::continuous::configure(&pool,"admin","price_volume_spike",settings.revision,true,"1970-01-01","UTC").await.unwrap();
            let reading = Arc::new(tokio::sync::Notify::new());
            let entered = reading.clone();
            let outcome_reads = Arc::new(AtomicUsize::new(0));
            let reads = outcome_reads.clone();
            let market = Router::new().route("/ready",get(|| async { "ok" }))
                .route("/v1/instruments",get(|| async { Json(json!({"instruments":[{"id":1,"exchange":"fixture","category":"linear","symbol":"FIX","status":"trading"},
                    {"id":7,"exchange":"bybit","category":"linear","symbol":"TESTUSDT","status":"active"}]})) }))
                .route("/v1/candles",get(move |axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String,i64>>| {
                    let mut gate = gate.clone();
                    let outcome = q["instrumentId"] == 7;
                    if outcome { reads.fetch_add(1, Ordering::SeqCst); } else { entered.notify_one(); }
                    async move {
                        gate.wait_for(|v| *v).await.unwrap();
                        let bars:Vec<_> = (q["fromUnix"]..q["toUnix"]).step_by(60).map(|t| {
                            if outcome {
                                return json!({"openTimeUnix":t,"open":"100","high":"107","low":"99","close":"100","volume":"1","quoteTurnover":"100"});
                            }
                            let spike = t == from+120;
                            json!({"openTimeUnix":t,"open":"100","high":"120","low":"100","close":if t>=from+120 {"120"} else {"100"},"volume":"1","quoteTurnover":if spike {"10000"} else {"100"}})
                        }).collect();
                        Json(json!({"candles":bars,"nextCursorUnix":null}))
                    }
                }));
            let md_server = tokio::spawn(async move { axum::serve(md,market).await.unwrap() });
            let rounds = 10;
            sqlx::query("with prior as (insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,execution_started_at,observation_cutoff,accepted)
                values('admin','price_volume_spike',$1,1,0,'completed','{}',clock_timestamp(),0,true) returning id)
                insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,accepted_generation_id) select $1,'admin','price_volume_spike',0,id from prior")
                .bind(job.slot_id).execute(&pool).await.unwrap();
            let terms = json!({"direction":"short","tpPct":20.0,"slPct":6.0,"meanR":0.32,"timeShiftMinutes":5,"priceChangePct":null,"studyId":study});
            sqlx::query("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,adaptive_slot_id,recommendation)
                select 'bybit','linear','TESTUSDT','price_volume_spike','1.1.1','{}',to_timestamp($1::float8-120*i-60),to_timestamp($1::float8-120*i),'100',$2,$3 from generate_series(1,$4::int) i")
                .bind(from as f64).bind(job.slot_id).bind(terms).bind(rounds).execute(&pool).await.unwrap();
            #[cfg(target_os = "linux")]
            let history = if std::env::var_os("AGGREGATION_GAPS_TEST_DATABASE_URL").is_some() {
                use std::os::unix::fs::DirBuilderExt;
                let root = std::env::temp_dir().join(format!("mixed-{:x}", rand::random::<u128>()));
                std::fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
                let ready = tokio::net::UnixListener::bind(root.join("ready")).unwrap();
                let live = if let Some(binary) = std::env::var_os("MIXED_LIVE_TEST_BIN") {
                    let socket = tokio::net::UnixListener::bind(root.join("live")).unwrap();
                    let worker = tokio::process::Command::new(binary)
                        .args(["--exact", "mixed_live_signal_probe", "--ignored", "--nocapture"])
                        .env("MIXED_LIVE_SOCKET", root.join("live")).kill_on_drop(true).spawn().unwrap();
                    let (stream, _) = tokio::time::timeout(Duration::from_secs(15), socket.accept()).await.unwrap().unwrap();
                    Some((worker, stream))
                } else { None };
                let stop = CancellationToken::new();
                let budget = crate::resources::ComputeBudget::process();
                let listener = budget.start_history_listener(Some(&root), true, stop.clone()).unwrap().unwrap();
                let node = tokio::process::Command::new("npm")
                    .args(["test", "--", "test/integration/aggregation-gaps.test.ts", "-t", "bounds a sparse gap page", "--silent=false", "--reporter=verbose"])
                    .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../market-data"))
                    .env("HISTORY_DISPATCH_DIR", &root).env("HISTORY_TEST_MEMORY", "measured")
                    .env("HISTORY_TEST_CONCURRENT", "1").env("HISTORY_TEST_BARRIER", root.join("ready"))
                    .kill_on_drop(true).spawn().unwrap();
                let (page, _) = tokio::time::timeout(Duration::from_secs(30), ready.accept()).await.unwrap().unwrap();
                Some((root, stop, listener, node, page, live))
            } else { None };
            let (mut api_us, mut db_us) = (Vec::new(), Vec::new());
            let peak_kib = || std::fs::read_to_string("/proc/self/status").ok().and_then(|status| {
                status.lines().find_map(|line| line.strip_prefix("VmHWM:")?.split_whitespace().next()?.parse::<u64>().ok())
            });
            let before = peak_kib();
            let actual = crate::study_actual::start_actual_runtime(Arc::new(crate::replay::ReplayState {
                pool:pool.clone(), auth:Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),
                market_url, market_key:"fixture".into(), limits:Default::default(),
            }),1).await.unwrap();
            tokio::time::timeout(Duration::from_secs(3),reading.notified()).await.expect("automatic refresh did not read input");
            let started = std::time::Instant::now();
            #[cfg(target_os = "linux")]
            let mut history = if let Some((root, stop, listener, node, mut page, live)) = history {
                use tokio::io::AsyncWriteExt;
                page.write_all(b"R").await.unwrap();
                Some((root, stop, listener, node, 0, 0, live, Vec::new()))
            } else { None };
            let mut outcome_us = Vec::new();
            let mut completed_at = None;
            for round in 1..=rounds {
                #[cfg(target_os = "linux")]
                if let Some((_, _, _, _, _, _, Some((_, stream)), _)) = &mut history {
                    use tokio::io::AsyncWriteExt;
                    stream.write_u8(b'L').await.unwrap();
                }
                let start = std::time::Instant::now();
                let short_packet = async {
                    let checkpoint = reader_checkpoints(4, 256, &[0, 2, 4], 1, 8).await;
                    (checkpoint, start.elapsed().as_micros())
                };
                let mut raw = Some(from - i64::from(round)*120);
                let work = async { tokio::join!(search(rise.clone(), true, start), search(fall.clone(), true, start),
                    short_packet, replay(), analytics()) };
                tokio::pin!(work);
                let (a, b, short, played, analyzed) = loop {
                    if api_us.len() >= 1000 { break work.await; }
                    let pending = async {
                        if let Some(at) = raw.take() {
                            let before = outcome_reads.load(Ordering::SeqCst);
                            let begin = std::time::Instant::now();
                            let result: Value = client.post(&outcome_url).header("x-api-key", "fixture")
                                .query(&[("algorithmId","price_volume_spike".to_owned()),("fromUnix",at.to_string()),("toUnix",(at+60).to_string())])
                                .json(&json!({})).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
                            outcome_us.push(begin.elapsed().as_micros());
                            assert!(outcome_reads.load(Ordering::SeqCst) > before);
                            assert_eq!(result["totals"],json!({"selected":1,"gatePassed":1,"closed":1,"meanR":-1.0}));
                            assert_eq!(result["setups"][0]["closePrice"],106.0);
                        }
                        let (response, elapsed) = trend().await;
                        assert_eq!(response, trend_ref);
                        trend_us.push(elapsed);
                        probe(false).await
                    };
                    tokio::pin!(pending);
                    let (result, (http, sql)) = tokio::select! {
                        biased;
                        result = &mut work => (Some(result), pending.await),
                        sample = &mut pending => (None, sample),
                    };
                    api_us.push(http);
                    db_us.push(sql);
                    if let Some(result) = result { break result; }
                };
                let (a, (rise_us, rise_count)) = a.unwrap();
                let (b, (fall_us, fall_count)) = b.unwrap();
                let (short, short_us) = short;
                assert_eq!(a, rise_ref);
                assert_eq!(b, fall_ref);
                assert_eq!(short, short_ref);
                eprintln!("first_checkpoint_us rise={rise_us} fall={fall_us} short={short_us} counts={rise_count}/{fall_count}/1");
                assert_eq!(played, *replay_ref);
                assert_eq!(analyzed, analytics_ref);
                if completed_at.is_none() {
                    let row = setups_db::study_actual::get(&pool,"admin",study).await.unwrap().unwrap();
                    assert_eq!(row["request_origin"],"automatic");
                    if row["status"] == "completed" {
                        assert_eq!(row["totals"]["total"],1);
                        assert_eq!(row["observed_through_unix"],row["last_automatic_cutoff"]);
                        completed_at = Some(round);
                    } else { assert_eq!(row["status"],"running", "{:?}",row["error"]); }
                }
                #[cfg(target_os = "linux")]
                if let Some((_, _, _, _, previous, concurrent, live, samples)) = &mut history {
                    if let Some((_, stream)) = live {
                        use tokio::io::AsyncReadExt;
                        samples.push(tokio::time::timeout(Duration::from_secs(5), stream.read_u64()).await.unwrap().unwrap());
                    }
                    let releases = crate::resources::ComputeBudget::process().history_releases();
                    if releases > *previous { *concurrent += 1; }
                    *previous = releases;
                }
            }
            let seconds = started.elapsed().as_secs_f64();
            assert_eq!(outcome_us.len(), rounds as usize);
            let saved:i64 = sqlx::query_scalar("select count(*) from live_setups where adaptive_slot_id=$1 and trade_outcome->>'status'='sl' and (trade_outcome->>'closePrice')::numeric=106")
                .bind(job.slot_id).fetch_one(&pool).await.unwrap();
            assert_eq!(saved, i64::from(rounds));
            assert_eq!(outcome_compute.available_permits(),1);
            outcome_us.sort_unstable();
            eprintln!("outcome saved={saved} us={outcome_us:?}");
            actual.stop().await;
            md_server.abort();
            assert!(completed_at.is_some_and(|round| round < rounds));
            eprintln!("automatic expectancy completed at round {completed_at:?}");
            crate::resources::ComputeBudget::process().assert_compute_released();
            server.abort();
            #[cfg(target_os = "linux")]
            if let Some((root, stop, listener, mut node, releases, concurrent, live, mut samples)) = history {
                if let Some((mut worker, _)) = live {
                    assert!(tokio::time::timeout(Duration::from_secs(10), worker.wait()).await.unwrap().unwrap().success());
                    samples.sort_unstable();
                    eprintln!("live signal us={samples:?}");
                }
                let status = tokio::time::timeout(Duration::from_secs(30), node.wait()).await;
                crate::resources::ComputeBudget::process().assert_manual_released(false);
                stop.cancel();
                listener.await.unwrap();
                std::fs::remove_dir_all(root).unwrap();
                assert!(status.unwrap().unwrap().success());
                eprintln!("history releases during load={releases} rounds with releases={concurrent}");
                assert!(concurrent >= 2);
            }
            assert_eq!(forecast_cpu.available_permits(), 1);
            for (name, mut samples) in [("http", api_us), ("db", db_us), ("trend", trend_us)] {
                samples.sort_unstable();
                let n = samples.len();
                assert!(n >= 20, "too few completed probes: {n}");
                eprintln!("{name} n={n} p50_us={} p95_us={} max_us={}",
                    samples[n.div_ceil(2)-1], samples[(95*n).div_ceil(100)-1], samples[n-1]);
            }
            eprintln!("mixed rounds={rounds} seconds={seconds:.3} rounds_per_sec={:.2} hwm_kib_before={before:?} hwm_kib_after={:?}",
                f64::from(rounds) / seconds, peak_kib());
        }).await;
    }

    #[tokio::test]
    #[ignore = "isolated TEST_DATABASE_URL; run alone with affinity 2 and 4 CPUs"]
    async fn spike_search_and_winner_replay_overlap_by_capacity() {
        use std::time::Instant;
        type Intervals = Arc<std::sync::Mutex<Vec<(Instant, Instant)>>>;
        struct Packet(Instant, Intervals);
        impl Drop for Packet {
            fn drop(&mut self) {
                self.1.lock().unwrap().push((self.0, Instant::now()));
            }
        }
        isolated(|pool| async move {
            let (job, input, config) = committed_input(&pool).await;
            let spec: StudyRequest = serde_json::from_value(job.spec).unwrap();
            let context = ContinuousContext { observation_cutoff: job.observation_cutoff };
            let mut limits = config.optimizer.study_limits();
            limits.cpu_threads = 1;
            let cancel = CancelToken::new();
            let reference = core::search_continuous(&spec, &input, context, &limits, &cancel, |_| {}).unwrap();
            let best = reference.best.as_ref().unwrap();
            let candidate = StudyCandidate { params: best.params.clone(), analytics: core::AnalyticsParams {
                cluster_enabled: best.analytics.cluster_enabled,
                cluster_gap_minutes: best.analytics.cluster_gap_minutes.unwrap_or(spec.analytics_params.cluster_gap_minutes),
                time_shift_minutes: best.analytics.time_shift_minutes, price_change_pct: best.analytics.price_change_pct,
            }};
            let budget = crate::resources::ComputeBudget::process();
            let packets: Intervals = Default::default();
            let (data, request, settings, spans) = (input.clone(), spec.clone(), limits.clone(), packets.clone());
            let (start, ready) = tokio::sync::oneshot::channel();
            let search = tokio::task::spawn_blocking(move || {
                let mut start = Some(start);
                for _ in 0..4 {
                    let admit = |n, bytes, deadline| {
                        let (width, lease) = budget.search_packet(n, bytes, deadline, || false)?;
                        // Tuple fields drop in order: stop timing before returning the slot.
                        Some((width, Box::new((Packet(Instant::now(), spans.clone()), lease)) as Box<dyn Send>))
                    };
                    if let Some(tx) = start.take() { tx.send(()).unwrap(); }
                    let exit = core::search_continuous_packets(&request, &data, context, &settings,
                        core::ContinuousSearchControl { cancel: &cancel, pause: &cancel, remaining_budget: Duration::from_secs(30),
                            resume_checkpoint: None, max_checkpoint_bytes: recovery::MAX_CHECKPOINT_BYTES },
                        &admit, &|_| None, |_| {}, |_, _| Ok(core::CheckpointAction::Continue)).unwrap();
                    let core::ContinuousSearchExit::Completed(outcome) = exit else { panic!("suspended") };
                    assert_eq!(outcome.best, reference.best);
                }
            });
            ready.await.unwrap();
            let token = CancellationToken::new();
            let mut replays = Vec::new();
            for _ in 0..16 {
                let lease = post_lease(budget, limits.max_working_bytes, Duration::from_secs(10), &token, &token).await.unwrap();
                let (data, request, settings, winner) = (input.clone(), spec.clone(), limits.clone(), candidate.clone());
                replays.push(tokio::task::spawn_blocking(move || {
                    let _lease = lease;
                    let begin = Instant::now();
                    let replay = core::materialize_continuous(&request, &data, &winner, context, &settings, &CancelToken::new()).unwrap().unwrap();
                    assert!(!replay.instruments.is_empty());
                    (begin, Instant::now())
                }).await.unwrap());
            }
            search.await.unwrap();
            let spans = packets.lock().unwrap();
            assert!(!spans.is_empty());
            let overlap: Duration = spans.iter().flat_map(|&(a, b)| replays.iter().map(move |&(c, d)|
                b.min(d).saturating_duration_since(a.max(c)))).sum();
            let cpus = std::thread::available_parallelism().unwrap().get();
            eprintln!("cpus={cpus} packets={} replays={} overlap_us={}", spans.len(), replays.len(), overlap.as_micros());
            assert_eq!(overlap.is_zero(), cpus <= 2);
        }).await;
    }

    async fn fault_after_actual_commit(operation:&'static str,failures:usize) {
        fault_after_actual_commit_at(operation,failures,None).await
    }

    async fn fault_after_actual_commit_at(operation:&'static str,failures:usize,cutoff:Option<i64>) {
        isolated(move|pool|async move {
            let (job,input,config)=committed_input_at(&pool,cutoff).await;
            let remaining=Arc::new(AtomicUsize::new(failures));let calls=Arc::new(AtomicUsize::new(0));
            let left=remaining.clone();let seen=calls.clone();
            let persistence=Persistence{after_success:Some(Arc::new(move|stage|{
                if stage==operation {
                    seen.fetch_add(1,Ordering::SeqCst);
                    // This hook runs ONLY after the real transaction helper
                    // returned success (COMMIT accepted), before its ACK is
                    // admitted to the owner/core. Subsequent DB calls are real.
                    let count=left.load(Ordering::SeqCst);
                    if count>0 && left.compare_exchange(count,count-1,Ordering::SeqCst,Ordering::SeqCst).is_ok() {
                        return Err(sqlx::Error::Io(std::io::Error::new(std::io::ErrorKind::ConnectionReset,"injected acknowledgement loss after actual COMMIT")).into());
                    }
                }
                Ok(())
            })), ..Persistence::default()};
            let stop=CancellationToken::new();
            run_owner(&pool,&job.lease,"http://127.0.0.1:1","unused",&config,&stop,LeaseInstant::now(),&persistence).await.unwrap();
            assert_eq!(remaining.load(Ordering::SeqCst),0);assert!(calls.load(Ordering::SeqCst)>0);
            if failures==3 {
                let before=sqlx::query("select g.status,g.study_id,g.research_deadline,a.checkpoint_hash,p.retry_count,p.error from continuous_generations g join continuous_processes p on p.active_generation_id=g.id join continuous_runtime_artifacts a on a.generation_id=g.id").fetch_one(&pool).await.unwrap();
                assert_eq!(before.get::<String,_>("status"),"running");assert_eq!(before.get::<i64,_>("study_id"),job.study_id);
                assert_eq!(before.get::<chrono::DateTime<chrono::Utc>,_>("research_deadline"),job.research_deadline.unwrap());
                assert_eq!(before.get::<i32,_>("retry_count"),0,"failure handler cannot charge an uncertain DB transaction");
                assert_eq!(before.get::<Value,_>("error")["code"],"persistence_unconfirmed");
                assert_eq!(before.get::<Option<String>,_>("checkpoint_hash").is_some(),operation!="phase");
                db::release(&pool,&job.lease).await.unwrap();
                assert!(db::claim_owner(&pool,"backoff").await.unwrap().is_none());
                sqlx::query("update continuous_processes set next_attempt_at=now()-interval '1 second'").execute(&pool).await.unwrap();
                let lease=db::claim_owner(&pool,"after-lost-ack").await.unwrap().unwrap();
                run_owner(&pool,&lease,"http://127.0.0.1:1","unused",&config,&stop,LeaseInstant::now(),&Persistence::default()).await.unwrap();
            }else{
                assert!(calls.load(Ordering::SeqCst)>=2,"actual committed head must be read/adopted by the idempotent retry; persisted error: {:?}",
                    sqlx::query_scalar::<_,Option<Value>>("select error from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap());
            }
            let completed=sqlx::query("select status,study_id,execution_started_at,research_deadline,observation_cutoff,spec,result,error from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!(completed.get::<String,_>("status"),"completed");assert_eq!(completed.get::<i64,_>("study_id"),job.study_id);
            assert_eq!(completed.get::<chrono::DateTime<chrono::Utc>,_>("execution_started_at"),job.execution_started_at);
            assert_eq!(completed.get::<chrono::DateTime<chrono::Utc>,_>("research_deadline"),job.research_deadline.unwrap());
            assert_eq!(completed.get::<i64,_>("observation_cutoff"),job.observation_cutoff);assert_eq!(completed.get::<Value,_>("spec"),job.spec);
            let result=completed.get::<Value,_>("result");assert_eq!(result["best"]["provenance"]["snapshotHash"],input.snapshot_hash);
            assert_eq!(result["best"]["matrix"],result["analytics"]["evaluation"]["matrix"]);
            let study=setups_db::optimization::get(&pool,job.study_id).await.unwrap().unwrap();let outcome:core::StudyOutcome=serde_json::from_value(study.result.unwrap()).unwrap();
            let sealed=setups_db::expectancy::get_for_generation(&pool,"admin",job.generation_id,&setups_domain::expectancy::EXPECTANCY_CALCULATION_VERSION.to_string()).await.unwrap().expect("actual post-chain must seal numbers before releasing input");
            let artifact=setups_domain::expectancy::ExpectancyArtifact::from_json(&serde_json::to_vec(&sealed.numerical_snapshot).unwrap()).unwrap();
            if cutoff.is_some() {
                let canonical=setups_db::expectancy::encode_artifact(&artifact).unwrap();
                assert_ne!(sealed.numerical_snapshot,canonical,"fixed fixture must retain the observed JSONB numeric-notation difference");
                let same:bool=sqlx::query_scalar("select numerical_snapshot=$2::jsonb from study_expectancy_artifacts where id=$1")
                    .bind(sealed.id).bind(&canonical).fetch_one(&pool).await.unwrap();
                assert!(same,"numeric notation differs, not the original scientific payload");
                let mut changed=canonical;changed["fromUnix"]=(artifact.from_unix-60).into();
                let changed_matches:bool=sqlx::query_scalar("select numerical_snapshot=$2::jsonb from study_expectancy_artifacts where id=$1")
                    .bind(sealed.id).bind(changed).fetch_one(&pool).await.unwrap();
                assert!(!changed_matches,"exact JSONB equality must still reject changed numerical payloads");
            }
            assert_eq!(artifact.source.provenance.snapshot_hash,input.snapshot_hash);
            assert_eq!(artifact.selected_cell.as_ref().unwrap().raw_r.as_ref().copied(),result["selectedCell"]["rawR"].as_f64());
            assert!(artifact.daily.as_ref().is_some());
            let minutes:Value=sqlx::query_scalar("select minutes from study_original_outcomes where artifact_id=$1").bind(sealed.id).fetch_one(&pool).await.unwrap();
            let minutes:Vec<setups_db::study_display::OriginalMinute>=serde_json::from_value(minutes).unwrap();
            setups_db::study_display::validate_minutes(&artifact,&minutes).unwrap();
            let selected=artifact.selected_cell.as_ref().unwrap();
            assert_eq!(minutes.iter().map(|p|p.tp_count).sum::<u64>(),selected.tp_count);
            assert_eq!(minutes.iter().map(|p|p.sl_count).sum::<u64>(),selected.sl_count);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_original_outcomes").fetch_one(&pool).await.unwrap(),1,"gate ACK retry must retain one immutable source sidecar");
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_expectancy_artifacts").fetch_one(&pool).await.unwrap(),1);
            assert_eq!(outcome.progress.evaluated_candidates,4);assert_eq!(outcome.detector_passes,4,"ACK retries must not reevaluate committed proposals");
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_generations").fetch_one(&pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_batches").fetch_one(&pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_runs").fetch_one(&pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(),0);
            assert_eq!(sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes").fetch_one(&pool).await.unwrap(),0);
        }).await;
    }
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn checkpoint_commit_ack_loss_is_adopted_by_real_owner_without_losing_frontier() {fault_after_actual_commit("checkpoint",1).await;}
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn replay_commit_ack_loss_is_adopted_by_real_owner_without_duplicate_batch() {fault_after_actual_commit("replay",1).await;}

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn saved_winner_replays_independent_events_and_recovers_committed_set() {
        use setups_domain::{DetectorBar, PushStatus, SetupDetails, SpikeSetup};

        // This fixture detects rises in the synthetic series; it does not call
        // the production detector or precompute events from its output.
        struct Rise { open: i64, close: String }
        type Boundary = (Value, Value, Vec<u8>, String, i64, i64);
        const BOUNDARY: &str = "select a.identity,a.snapshot_manifest,a.checkpoint,a.checkpoint_hash,a.checkpoint_sequence,g.observation_cutoff from continuous_runtime_artifacts a join continuous_generations g on g.id=a.generation_id where g.id=$1";

        isolated(|pool| async move {
            let (job, input, config) = commit_input(&pool, None, true).await;
            let cancel = CancellationToken::new();
            let shutdown = CancellationToken::new();
            let spec: StudyRequest = serde_json::from_value(job.spec.clone()).unwrap();
            let context = ContinuousContext { observation_cutoff: job.observation_cutoff };
            let identity = super::super::frozen::identity(&job);
            let outcome = search_resumable(&pool,&job,&spec,input.clone(),context,&config,&cancel,&shutdown,None,
                job.research_deadline.unwrap(),identity.clone(),&Persistence::default()).await.unwrap();
            let best = outcome.best.as_ref().expect("frozen search must produce a winner");
            let candidate = StudyCandidate { params: best.params.clone(), analytics: spec.analytics_params.clone() };
            let limits = config.optimizer.study_limits();
            let token = CancelToken::new();
            let legacy = core::materialize_continuous(&spec,&input,&candidate,context,&limits,&token).unwrap().unwrap();
            let bootstrap = core::continuous_bootstrap_with_frozen_prefix(&spec,&legacy,&input).unwrap();
            let raw = &legacy.instruments[0];
            assert_eq!(raw.previous_raw_close_unix, Some(spec.from_unix - 300));
            assert_eq!(raw.last_raw_close_unix, Some(spec.from_unix + 600));
            assert_eq!(raw.setups.iter().map(|setup| setup.close_time_unix).collect::<Vec<_>>(), [spec.from_unix,spec.from_unix+600]);
            assert_eq!(best.support.selected_setup_count, 1, "pre-period seed must suppress one exported event");

            let before: Boundary = sqlx::query_as(BOUNDARY).bind(job.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!(before.0, identity);
            assert!(before.4 > 0);
            let passes = Arc::new(AtomicUsize::new(0));
            let seen = passes.clone();
            let fixture: WinnerReplayFixture = Arc::new(move |spec,input,candidate,context,limits,cancel| {
                let factory = |params: &setups_domain::AlgorithmParams| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    let params = params.clone();
                    let warmup = usize::try_from(params.baseline_long_days()).unwrap() * 1440;
                    let mut minutes = 0;
                    let mut high = false;
                    Ok(move |bar: &DetectorBar| {
                        minutes += 1;
                        let rising = bar.close == "110" && !high;
                        high = bar.close == "110";
                        if minutes < warmup { return Ok((PushStatus::Warmup, None)); }
                        let event = rising.then(|| Rise { open: bar.open_time_unix, close: bar.close.clone() });
                        Ok((PushStatus::Evaluated, event.map(|rise| SpikeSetup {
                            algorithm_id: params.algorithm_id().into(), algorithm_version: params.algorithm_version().into(),
                            open_time_unix: rise.open, close_time_unix: rise.open+60, close_price: rise.close,
                            params: params.clone(), details: Some(SetupDetails { growth_pct: Some("10.0000".into()),
                                volume_long_ratio: Some("1.0000".into()), volume_short_ratio: Some("1.0000".into()),
                                over_long: true, over_short: true, missing_minutes: 0 }),
                        })))
                    })
                };
                assert!(core::materialize_continuous_fixture(spec,input,candidate,context,limits,cancel,
                    ("price_volume_spike", "0.0.0"),&factory).is_err());
                core::materialize_continuous_fixture(spec,input,candidate,context,limits,cancel,
                    ("price_volume_spike", "1.1.1"),factory)
            });
            let acks = Arc::new(AtomicUsize::new(0));
            let attempts = acks.clone();
            let lose_ack = Persistence { winner_replay_fixture: Some(fixture.clone()), after_success: Some(Arc::new(move |stage| {
                assert!(!matches!(stage, "initial_checkpoint" | "checkpoint" | "finish_search"));
                if stage == "replay" {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    return Err(sqlx::Error::PoolTimedOut.into());
                }
                Ok(())
            })), ..Persistence::default() };
            let no_market = "http://127.0.0.1:1";
            let error = run_chain(&pool,&job,no_market,"unused",&config,&cancel,&shutdown,&lose_ack,chrono::Utc::now()).await.unwrap_err();
            assert_eq!(error.code,"persistence_unconfirmed", "{error:?}");
            assert_eq!(acks.load(Ordering::SeqCst),3);
            assert_eq!(passes.load(Ordering::SeqCst),1);
            let after: Boundary = sqlx::query_as(BOUNDARY).bind(job.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!(after,before);
            let persisted = db::load_replay(&pool,&job,limits.max_working_bytes).await.unwrap();
            assert_eq!(persisted["bootstrap"],json!(bootstrap));
            let replay: ContinuousReplay = serde_json::from_value(persisted).unwrap();
            assert_eq!(json!(replay),json!(legacy));
            let batch: (i32,String,String,Value) = sqlx::query_as("select id,algorithm_id,algorithm_version,params from replay_batches where continuous_generation_id=$1")
                .bind(job.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!((&batch.1,&batch.2,&batch.3), (&spec.algorithm_id,&spec.algorithm_version,&json!(best.params)));

            db::release(&pool,&job.lease).await.unwrap();
            let lease = db::claim_owner(&pool,"winner-replay-recovery").await.unwrap().unwrap();
            let resumed = Persistence { winner_replay_fixture: Some(fixture), after_success: Some(Arc::new(|stage| {
                assert!(!matches!(stage, "initial_checkpoint" | "checkpoint" | "finish_search" | "replay"));
                Ok(())
            })), ..Persistence::default() };
            run_owner(&pool,&lease,no_market,"unused",&config,&shutdown,LeaseInstant::now(),&resumed).await.unwrap();
            assert_eq!(passes.load(Ordering::SeqCst),1);
            let done = sqlx::query("select status,study_id,observation_cutoff,research_deadline,result,error from continuous_generations where id=$1")
                .bind(job.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!(done.get::<String,_>("status"),"completed", "{:?}",done.get::<Option<Value>,_>("error"));
            assert_eq!(done.get::<i64,_>("study_id"),job.study_id);
            assert_eq!(done.get::<i64,_>("observation_cutoff"),job.observation_cutoff);
            assert_eq!(done.get::<Option<chrono::DateTime<chrono::Utc>>,_>("research_deadline"),job.research_deadline);
            let result = done.get::<Value,_>("result");
            assert_eq!(result["analytics"]["evaluation"]["matrix"],json!(best.matrix));
            assert_eq!(result["analytics"]["evaluation"]["summary"]["selectedSetupCount"],1);
            assert_eq!(result["setupSetId"],format!("batch-{}",batch.0));
            let counts: (i64,i64) = sqlx::query_as("select (select count(*) from replay_batches),(select count(*) from replay_runs)").fetch_one(&pool).await.unwrap();
            assert_eq!(counts,(1,1));
        }).await;
    }
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn exhausted_checkpoint_ack_retries_defer_then_resume_same_original_input_and_deadline() {fault_after_actual_commit("checkpoint",3).await;}
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn gate_and_expectancy_commit_ack_loss_is_adopted_without_duplicate_artifact() {fault_after_actual_commit("gate",1).await;}
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn gate_ack_retry_preserves_original_across_midnight_at_observed_failure_cutoff() {
        // Pin the original failing UTC boundary rather than retrying a moving
        // one-hour fixture until a different daily partition happens to pass.
        let cutoff=chrono::DateTime::parse_from_rfc3339("2026-12-06T00:33:00Z").unwrap().timestamp();
        fault_after_actual_commit_at("gate",1,Some(cutoff)).await;
    }
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn exhausted_gate_ack_retries_resume_sealed_gate_without_research_or_input_loss() {fault_after_actual_commit("gate",3).await;}
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn startup_hook_enriches_only_current_legacy_active_profile_without_rewriting_history_or_delivery() {
        isolated(|pool|async move {
            use setups_domain::expectancy::*;
            let (job,input,config)=committed_input(&pool).await;
            let stop=CancellationToken::new();
            run_owner(&pool,&job.lease,"http://127.0.0.1:1","unused",&config,&stop,LeaseInstant::now(),&Persistence::default()).await.unwrap();
            drop(input);
            // Emulate the pre-extension persisted state, with its exact original
            // study/post-chain results but no derived artifact or frozen candles.
            sqlx::query("update continuous_generations set expectancy_artifact_id=null where id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
            sqlx::query("update replay_batches set expectancy_artifact_id=null where continuous_generation_id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
            assert_eq!(setups_db::expectancy::collect_unreferenced(&pool,100).await.unwrap(),1);
            // Finalization only queues the handoff. Startup scans running profiles, not bare slots.
            assert_eq!(setups_db::continuous::profiles::accept_handoffs(&pool,"admin").await.unwrap(),1);
            assert_eq!(enrich_active_expectancy(&pool,&stop).await.unwrap().attempted,0,"pending/inactive history is not a startup backfill target");
            let activated=sqlx::query("update continuous_slots set active_generation_id=pending_generation_id,pending_generation_id=null,pending_status=null,status='active' where id=$1 and pending_generation_id=$2")
                .bind(job.slot_id).bind(job.generation_id).execute(&pool).await.unwrap();
            assert_eq!(activated.rows_affected(),1,"expected this generation to be pending after handoff");
            let before:(String,String)=sqlx::query_as("select g.result::text,s.result::text from continuous_generations g join optimization_studies s on s.id=g.study_id where g.id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
            let result:Value=serde_json::from_str(&before.0).unwrap();
            let old_setup:i32=sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,adaptive_slot_id,adaptive_generation_id,recommendation) values('bybit','linear','BTCUSDT','price_volume_spike','1.1.1','{}',to_timestamp($3),to_timestamp($3+60),'100','{}',$1,$2,$4) returning id")
                .bind(job.slot_id).bind(job.generation_id).bind(job.observation_cutoff as f64).bind(&result["recommendation"]).fetch_one(&pool).await.unwrap();
            sqlx::query("insert into telegram_delivery_outbox(setup_id,delivery_id,endpoint_url,settings_revision,owner_id,algorithm_id,slot_id,generation_id,config_revision,raw_close_unix,expires_at,payload,request_body,request_body_hash) values($1,'legacy-frozen','https://relay.example/',0,'admin','price_volume_spike',$2,$3,$4,$5,clock_timestamp()+interval '1 hour','{\"legacy\":true}',decode('6c6567616379','hex'),repeat('0',64))")
                .bind(old_setup).bind(job.slot_id).bind(job.generation_id).bind(job.config_revision).bind(job.observation_cutoff+60).execute(&pool).await.unwrap();
            let old_setup_text:String=sqlx::query_scalar("select to_jsonb(l)::text from live_setups l where id=$1").bind(old_setup).fetch_one(&pool).await.unwrap();
            let old_delivery_text:String=sqlx::query_scalar("select to_jsonb(o)::text from telegram_delivery_outbox o where setup_id=$1").bind(old_setup).fetch_one(&pool).await.unwrap();
            // Actual normal application startup lane, not a manually invoked DB
            // enrichment API. It must operate without raw input or market IO.
            let pump=tokio::spawn(run_expectancy_renderer(pool.clone(),stop.clone()));
            let ready=tokio::time::timeout(Duration::from_secs(20),async {
                loop {
                    if let Some(record)=setups_db::expectancy::get_for_generation(&pool,"admin",job.generation_id,&EXPECTANCY_CALCULATION_VERSION.to_string()).await.unwrap() {break record;}
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }).await;
            stop.cancel();tokio::time::timeout(Duration::from_secs(5),pump).await.unwrap().unwrap();
            let record=ready.expect("startup must enrich current active legacy binding");
            let artifact=ExpectancyArtifact::from_json(&serde_json::to_vec(&record.numerical_snapshot).unwrap()).unwrap();
            let cell=result["analytics"]["evaluation"]["matrix"].as_array().unwrap().iter().find(|cell|cell["tpPct"]==result["selectedCell"]["tpPct"] && cell["slPct"]==result["selectedCell"]["slPct"]).unwrap();
            let recovered=artifact.selected_cell.as_ref().unwrap();
            assert_eq!(Some(recovered.tp_count),cell["tpCount"].as_u64());assert_eq!(Some(recovered.sl_count),cell["slCount"].as_u64());
            assert_eq!(recovered.raw_r.as_ref().copied(),result["selectedCell"]["rawR"].as_f64());
            assert!(recovered.win_rate_pct.as_ref().is_some());
            assert!(matches!(artifact.daily,MetricAvailability::Unavailable {reason:ExpectancyUnavailableReason::MissingFrozenOutcomes}));
            assert!(artifact.trend.is_none());
            if let Some(binary) = std::env::var_os("EXPECTANCY_TEST_BIN") {
                check_historical_cli(&pool, job.generation_id, binary).await;
            }
            let again=enrich_active_expectancy(&pool,&CancellationToken::new()).await.unwrap();
            assert_eq!((again.attempted,again.enriched,again.failed),(0,0,0));
            let cancelled=CancellationToken::new();cancelled.cancel();
            assert!(enrich_active_expectancy(&pool,&cancelled).await.unwrap().cancelled);
            assert_eq!(sqlx::query_as::<_,(String,String)>("select g.result::text,s.result::text from continuous_generations g join optimization_studies s on s.id=g.study_id where g.id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(),before);
            assert_eq!(sqlx::query_scalar::<_,String>("select to_jsonb(l)::text from live_setups l where id=$1").bind(old_setup).fetch_one(&pool).await.unwrap(),old_setup_text);
            assert_eq!(sqlx::query_scalar::<_,String>("select to_jsonb(o)::text from telegram_delivery_outbox o where setup_id=$1").bind(old_setup).fetch_one(&pool).await.unwrap(),old_delivery_text);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_expectancy_artifacts").fetch_one(&pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_frozen_chunks").fetch_one(&pool).await.unwrap(),0);
        }).await;
    }

    async fn check_historical_cli(pool: &PgPool, generation: i64, binary: std::ffi::OsString) {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use std::collections::BTreeMap;
        let mut url = reqwest::Url::parse(&std::env::var("TEST_DATABASE_URL").unwrap()).unwrap();
        assert!(matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")));
        let name: String = sqlx::query_scalar("select current_database()").fetch_one(pool).await.unwrap();
        assert!(name.starts_with("persistence_") && name.ends_with("_test"));
        setups_db::continuous::profiles::set_permission(pool, "admin", "price_volume_spike", true).await.unwrap();
        assert!(setups_db::expectancy::admit_historical_recalculation(pool, "admin", generation).await.unwrap().is_some());
        url.set_path(&name);
        url.query_pairs_mut().append_pair("options", "-c default_transaction_read_only=on");
        let app = Router::new()
            .route("/v1/instruments", get(|| async { Json(json!({"instruments":[{"id":1,"exchange":"bybit","category":"linear","symbol":"BTCUSDT","status":"active"}]})) }))
            .route("/v1/candles/tail-batch", post(|Json(body): Json<Value>| async move {
                Json(json!({"checkedAt":"2026-11-15T12:00:00Z","instruments":[{"instrumentId":1,"status":"known",
                    "latestStoredOpenTimeUnix":null,"contiguousThroughOpenTimeUnix":null,"candles":[],
                    "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }))
            .route("/v1/candles", get(|Query(q): Query<BTreeMap<String,i64>>| async move {
                let candles = (q["fromUnix"]..q["toUnix"]).step_by(60).map(|t| json!({
                    "openTimeUnix":t,"open":"100","high":"100","low":"98","close":"100","volume":"1","quoteTurnover":"1000"
                })).collect::<Vec<_>>();
                Json(json!({"candles":candles,"nextCursorUnix":null}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = std::env::temp_dir().join(format!("expectancy-{:x}", rand::random::<u128>()));
        std::fs::create_dir(&dir).unwrap();
        let output = tokio::time::timeout(Duration::from_secs(30), tokio::process::Command::new(binary)
            .args(["compute", "admin", &generation.to_string()]).arg(&dir)
            .env("DATABASE_URL", url.as_str()).env("MARKET_DATA_API_BASE_URL", format!("http://{address}"))
            .env("MARKET_DATA_API_KEY", "fixture").kill_on_drop(true).output()).await;
        server.abort();
        std::fs::remove_dir_all(dir).unwrap();
        let output = output.unwrap().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let summary: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(summary["status"], "computed_matched");
        assert!(summary["candleCount"].as_u64().unwrap() > 0);
        assert_eq!(summary["missingMinutes"], 0);
    }
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn renderer_pump_uses_only_sealed_numbers_after_cleanup_then_stops_and_reuses_exact_png() {
        isolated(|pool|async move {
            let (job,input,config)=committed_input(&pool).await;
            let stop=CancellationToken::new();
            run_owner(&pool,&job.lease,"http://127.0.0.1:1","unused",&config,&stop,LeaseInstant::now(),&Persistence::default()).await.unwrap();
            assert_eq!(Arc::strong_count(&input),1,"no retained research input owner after chain completion");
            drop(input);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_frozen_chunks").fetch_one(&pool).await.unwrap(),0);
            let record=setups_db::expectancy::get_for_generation(&pool,"admin",job.generation_id,&setups_domain::expectancy::EXPECTANCY_CALCULATION_VERSION.to_string()).await.unwrap().unwrap();
            let artifact=setups_domain::expectancy::ExpectancyArtifact::from_json(&serde_json::to_vec(&record.numerical_snapshot).unwrap()).unwrap();
            let key=artifact.image_key(setups_analytics::expectancy_chart::RENDER_VERSION);
            let saved_study=serde_json::from_value::<setups_analytics::expectancy_chart::StudyTrend>(job.spec.clone()).unwrap();
            let expected_png=setups_analytics::expectancy_chart::render_png_with_trend(&artifact,saved_study).unwrap();
            let sealed_before=serde_json::to_vec(&record.numerical_snapshot).unwrap();
            let renderer=tokio::spawn(run_expectancy_renderer(pool.clone(),stop.clone()));
            let ready=tokio::time::timeout(Duration::from_secs(20),async {
                loop {
                    if let Some(png)=setups_db::expectancy::load_png_by_image_key(&pool,"admin",&key).await.unwrap() {break png;}
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }).await;
            // Always stop/join before assertion so a failing test cannot leak
            // a pump holding the child pool/database or a detached CPU render.
            stop.cancel();
            tokio::time::timeout(Duration::from_secs(5),renderer).await.unwrap().unwrap();
            let png=ready.expect("bounded renderer must populate exact-key cache from persisted numbers");
            assert_eq!(&png[..8],b"\x89PNG\r\n\x1a\n");
            assert_eq!(&png[16..20],&900_u32.to_be_bytes());assert_eq!(&png[20..24],&320_u32.to_be_bytes());
            assert!(png.len()<=setups_db::expectancy::MAX_PNG_BYTES);
            assert_eq!(png,expected_png,"startup renders sealed numbers using their original study options");
            assert_eq!(setups_db::expectancy::load_png_by_image_key(&pool,"admin",&key).await.unwrap(),Some(png.clone()));
            let second_stop=CancellationToken::new();
            let second=tokio::spawn(run_expectancy_renderer(pool.clone(),second_stop.clone()));
            tokio::time::sleep(Duration::from_millis(150)).await;
            second_stop.cancel();tokio::time::timeout(Duration::from_secs(5),second).await.unwrap().unwrap();
            assert_eq!(setups_db::expectancy::load_png_by_image_key(&pool,"admin",&key).await.unwrap(),Some(png));
            let sealed_after=setups_db::expectancy::get(&pool,"admin",record.id).await.unwrap().unwrap();
            assert_eq!(serde_json::to_vec(&sealed_after.numerical_snapshot).unwrap(),sealed_before);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_expectancy_pngs").fetch_one(&pool).await.unwrap(),1);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_expectancy_render_attempts").fetch_one(&pool).await.unwrap(),0);
        }).await;
    }
    #[tokio::test]
    #[ignore="requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn ancillary_phase_ack_failure_preserves_head_for_real_owner_recovery() {fault_after_actual_commit("phase",3).await;}
}
