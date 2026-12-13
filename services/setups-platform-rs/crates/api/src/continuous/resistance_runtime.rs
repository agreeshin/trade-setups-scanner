//! Typed native continuous controller. The admission owner supplies a native
//! spec; no legacy StudyRequest/AlgorithmParams is constructed here. One chain
//! owns input, one joined packet, one checkpoint and one bounded archive store.
use super::*;
use crate::continuous::frozen::resistance as frozen;
use crate::optimization::snapshot::resistance::ResistanceSnapshotBounds;
use serde::{Deserialize, Serialize};
use setups_db::continuous::recovery::resistance as storage;
use setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION;
use sha2::{Digest, Sha256};
use std::{
    io::{self, Write},
    path::PathBuf,
};

#[path = "resistance_runtime/original.rs"]
mod original;

/// Internal mapper seam. Derive these once from the admitted request + ChainJob,
/// not from current config/defaults on recovery. Runtime quotas/root are trusted
/// service configuration, never client-supplied filesystem paths.
pub(crate) struct Admitted {
    pub spec: core::ResistanceNativeStudySpec,
    pub instruments: Vec<core::StudyInstrument>,
    pub bounds: ResistanceSnapshotBounds,
    pub limits: core::ResistancePostChainLimits,
    pub archive_root: PathBuf,
    pub archive_limits: core::ResistanceOperationArchiveLimits,
}
impl Admitted {
    fn scope(&self) -> frozen::Scope<'_> {
        frozen::Scope {
            instruments: &self.instruments,
            bounds: self.bounds,
        }
    }
    fn identity(&self, job: &ChainJob) -> Result<Value, JobError> {
        let spec = &self.spec;
        let duration = spec.options.to_unix.checked_sub(spec.options.from_unix);
        let expected_run = format!("continuous/{}/{}", job.generation_id, job.study_id);
        if job.algorithm_id != "resistance_short"
            || job.spec["algorithmId"] != "resistance_short"
            || job.spec["algorithmVersion"] != RESISTANCE_SHORT_ALGORITHM_VERSION
            || Some(spec.started_at_unix_ms) != Some(job.execution_started_at.timestamp_millis())
            || Some(spec.deadline_unix_ms) != job.research_deadline.map(|d| d.timestamp_millis())
            || job.spec["fromUnix"].as_i64() != Some(spec.options.from_unix)
            || job.spec["toUnix"].as_i64() != Some(spec.options.to_unix)
            || spec.options.run_id != expected_run
            || spec.profile.profile_id != job.slot_id.to_string()
            || job.spec["minSetupsPerDay"].as_f64() != Some(spec.profile.min_setups_per_day)
            || duration.and_then(|d| u64::try_from(d).ok()) != Some(spec.profile.duration_seconds)
            || spec.objective.observation_cutoff != Some(job.observation_cutoff)
            || job.config["minMeanExpectancy"].as_f64() != Some(spec.objective.min_mean_expectancy)
            || spec.research.setup_maturity != 0.0
            || json!(spec.options.bootstrap)
                != json!({"kind":"causal_warmup","emission_floor":spec.options.from_unix})
            || self.bounds.observation_cutoff != job.observation_cutoff
            || self.bounds.through_unix != job.observation_cutoff
            || self.bounds.candles_to_unix != job.observation_cutoff
            || self.bounds.candles_from_unix != spec.options.from_unix.div_euclid(60) * 60
            || self.instruments.is_empty()
            || self.limits.study.max_checkpoint_bytes > recovery::MAX_CHECKPOINT_BYTES
        {
            return Err(invalid(
                "native admission differs from original chain scope/identity/deadline",
            ));
        }
        let mut base = crate::continuous::frozen::identity(job);
        base["nativeStudySha256"] = json!(spec_hash(spec)?);
        frozen::bind_identity(&base, &self.scope())
    }
}

fn invalid(message: impl std::fmt::Display) -> JobError {
    JobError::new(
        "continuous_native_incompatible",
        message.to_string().chars().take(400).collect::<String>(),
    )
}
fn engine(error: core::ResistanceStudyError) -> JobError {
    match error {
        core::ResistanceStudyError::Evaluation(core::ResistanceEvaluationError::Cancelled {
            ..
        }) => interrupted(),
        error => {
            let resource = matches!(
                error,
                core::ResistanceStudyError::ResourceLimit { .. }
                    | core::ResistanceStudyError::Evaluation(
                        core::ResistanceEvaluationError::ResourceLimit { .. }
                    )
            );
            JobError::new(
                if resource {
                    "resource_limit"
                } else {
                    "continuous_native_evaluation"
                },
                error.to_string().chars().take(400).collect::<String>(),
            )
        }
    }
}
struct HashSink {
    hash: Sha256,
    bytes: usize,
}
impl Write for HashSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= 512 * 1024)
            .ok_or_else(|| io::Error::other("native spec resource limit"))?;
        self.hash.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn spec_hash(spec: &core::ResistanceNativeStudySpec) -> Result<String, JobError> {
    let mut sink = HashSink {
        hash: Sha256::new(),
        bytes: 0,
    };
    serde_json::to_writer(&mut sink, spec).map_err(invalid)?;
    Ok(format!("{:x}", sink.hash.finalize()))
}

/// Durable native outcome, not the legacy public StudyOutcome. Exact JSON Value
/// decoding preserves f64 spelling before typed conversion on recovery.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SearchResult {
    format: String,
    native_spec_sha256: String,
    study_hash: String,
    input_hash: String,
    profile: core::ResistanceAdmittedFrequencyProfile,
    baseline: Option<core::ResistanceStudyTrialSummary>,
    best: Option<core::ResistanceStudyWinner>,
    progress: core::ResistanceNativeStudyProgress,
    reason: TerminationReason,
    failure_policy: core::ResistanceStudyFailurePolicy,
    candidate_setup_cap: Option<usize>,
    baseline_infeasible: bool,
}
impl SearchResult {
    fn from_native(outcome: core::ResistanceNativeStudyOutcome, hash: String) -> Self {
        Self {
            format: storage::FORMAT.into(),
            native_spec_sha256: hash,
            study_hash: outcome.study_hash,
            input_hash: outcome.input_hash,
            profile: outcome.profile,
            baseline: outcome.baseline,
            best: outcome.best,
            progress: outcome.progress,
            reason: outcome.reason,
            failure_policy: outcome.failure_policy,
            candidate_setup_cap: outcome.candidate_setup_cap,
            baseline_infeasible: outcome.baseline_infeasible,
        }
    }
    fn into_native(
        self,
        expected: &str,
        setup_cap: usize,
    ) -> Result<core::ResistanceNativeStudyOutcome, JobError> {
        if self.format != storage::FORMAT
            || self.native_spec_sha256 != expected
            || self.reason == TerminationReason::Cancelled
            || self.failure_policy
                != core::ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible
            || self.candidate_setup_cap != Some(setup_cap)
        {
            return Err(invalid("completed native search identity/version differs"));
        }
        Ok(core::ResistanceNativeStudyOutcome {
            study_hash: self.study_hash,
            input_hash: self.input_hash,
            profile: self.profile,
            baseline: self.baseline,
            best: self.best,
            progress: self.progress,
            reason: self.reason,
            failure_policy: self.failure_policy,
            candidate_setup_cap: self.candidate_setup_cap,
            baseline_infeasible: self.baseline_infeasible,
        })
    }
}

async fn cpu<T: Send + 'static>(
    cancel: &CancellationToken,
    run: impl FnOnce(Arc<CancelToken>) -> Result<T, JobError> + Send + 'static,
) -> Result<T, JobError> {
    let token = Arc::new(CancelToken::new());
    let worker_token = token.clone();
    let mut worker = tokio::task::spawn_blocking(move || run(worker_token));
    let result = tokio::select! {
        result = &mut worker => result,
        _ = cancel.cancelled() => { token.cancel(); worker.await },
    };
    let result = result
        .map_err(|_| JobError::new("native_worker_failed", "Native chain worker join failed"))?;
    if cancel.is_cancelled() {
        return Err(interrupted());
    }
    result
}

// Post-search work can outlive the search deadline. Wait only at a durable
// boundary and release the worker's reservation before persistence starts.
async fn post_cpu<T: Send + 'static>(
    budget: &Arc<crate::resources::ComputeBudget>,
    working_bytes: usize,
    wait_limit: Duration,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
    run: impl FnOnce(Arc<CancelToken>) -> Result<T, JobError> + Send + 'static,
) -> Result<T, JobError> {
    let lease = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(interrupted()),
        _ = shutdown.cancelled() => return Err(suspended()),
        lease = budget.acquire_packet(1, 0, working_bytes as u64) => lease,
        _ = tokio::time::sleep(wait_limit) =>
            return Err(JobError::new("resource_limit", "No CPU or memory available for continuous SHORT post-processing")),
    };
    cpu(cancel, move |token| {
        let _lease = lease;
        run(token)
    }).await
}

enum SearchWork {
    Initial { threads: usize },
    Packet,
}

async fn search_slot(
    budget: &Arc<crate::resources::ComputeBudget>,
    limits: &core::ResistanceStudyLimits,
    work: SearchWork,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
    deadline_ms: i64,
) -> Result<crate::resources::ComputeLease, JobError> {
    // Frozen rows are resident. Initial validation needs no detector output.
    let detector = &limits.research.detector;
    let shared = limits.max_retained_bytes as u64 + limits.max_checkpoint_bytes as u64;
    let (threads, shared, scratch) = match work {
        SearchWork::Initial { threads } => (threads, shared, 4 << 20),
        SearchWork::Packet => (1, shared + detector.max_output_bytes as u64, detector.max_working_bytes as u64),
    };
    let wait_ms = deadline_ms.saturating_sub(chrono::Utc::now().timestamp_millis()).max(2000);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(interrupted()),
        _ = shutdown.cancelled() => Err(suspended()),
        lease = budget.acquire_packet(threads, shared, scratch) => Ok(lease),
        _ = tokio::time::sleep(Duration::from_millis(wait_ms as u64)) =>
            Err(JobError::new("resource_limit", "No CPU or memory available for continuous SHORT packet")),
    }
}

/// Closed until the atomic producer/HTTP/native-consumer cut is verified.
/// This is trusted service code, never a request, saved spec or permission bit.
const NATIVE_HANDOFF_POLICY: storage::HandoffPolicy = storage::HandoffPolicy::Blocked;

/// Entry point for the shared native mapper. Caller owns the existing leased
/// owner lane and must keep the standard monitor alive until this future joins.
/// Pause/maintenance do not cancel the admitted chain; Stop/revision/lease do.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_admitted_chain(
    pool: &PgPool,
    job: &ChainJob,
    admitted: Admitted,
    url: &str,
    key: &str,
    config: &ContinuousRuntimeConfig,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
) -> Result<(), JobError> {
    run(
        pool,
        job,
        admitted,
        url,
        key,
        config,
        cancel,
        shutdown,
        &Persistence::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    pool: &PgPool,
    job: &ChainJob,
    admitted: Admitted,
    url: &str,
    key: &str,
    config: &ContinuousRuntimeConfig,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
    persistence: &Persistence,
) -> Result<(), JobError> {
    run_with_handoff_policy(pool, job, admitted, url, key, config, cancel, shutdown, persistence, NATIVE_HANDOFF_POLICY).await
}

#[allow(clippy::too_many_arguments)]
async fn run_with_handoff_policy(
    pool: &PgPool,
    job: &ChainJob,
    mut admitted: Admitted,
    url: &str,
    key: &str,
    config: &ContinuousRuntimeConfig,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
    persistence: &Persistence,
    handoff_policy: storage::HandoffPolicy,
) -> Result<(), JobError> {
    admitted.limits.study.research.detector.max_input_bytes = admitted
        .limits
        .study
        .research
        .detector
        .max_input_bytes
        .min(config.optimizer.max_snapshot_bytes);
    admitted.limits.study.research.detector.max_working_bytes = admitted
        .limits
        .study
        .research
        .detector
        .max_working_bytes
        .min(config.optimizer.max_working_bytes);
    admitted.limits.max_working_bytes = admitted
        .limits
        .max_working_bytes
        .min(config.optimizer.max_working_bytes);
    admitted.limits.study.research.detector.max_setups = admitted
        .limits
        .study
        .research
        .detector
        .max_setups
        .min(config.optimizer.max_setups_per_candidate);
    let identity = admitted.identity(job)?;
    let hash = identity["nativeStudySha256"]
        .as_str()
        .ok_or_else(|| invalid("native spec hash missing"))?
        .to_owned();
    let mut state = persistence
        .call("native_load", || recovery::load(pool, job, &identity))
        .await?;
    check_shutdown(shutdown)?;
    if cancel.is_cancelled() {
        return Err(interrupted());
    }
    if let Some(gate) = state.gate {
        if persistence
            .call("native_finalize", || {
                storage::finalize_with_handoff_policy(pool, job, &identity, &gate, handoff_policy)
            })
            .await?
        {
            return Ok(());
        }
        return Err(interrupted());
    }
    // Upgrade only a still-input-owning, ungated saved search. Prior committed
    // gates returned above keep their honest pre-extension unavailable state.
    if state.search_result.as_ref().is_some_and(|s|s["best"].is_object()) {
        if !persistence.call("native_original_intent",||storage::require_original(pool,job,&identity)).await? {return Err(interrupted());}
    }
    let estimate = admitted
        .limits
        .max_replay_bytes
        .saturating_mul(2)
        .saturating_add(admitted.limits.max_analysis_bytes)
        .saturating_add(admitted.limits.study.max_retained_bytes)
        .saturating_add(core::RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES)
        .saturating_add(setups_db::expectancy::MAX_NUMERICAL_BYTES);
    let budget = persistence
        .call("native_reserve", || {
            db::reserve_storage(
                pool,
                job,
                i64::try_from(estimate).unwrap_or(i64::MAX),
                config.max_database_bytes,
                &config.replay_admission,
            )
        })
        .await?
        .ok_or_else(interrupted)?;
    if !budget.admitted {
        return Err(JobError::new(
            "resource_limit",
            "Native continuous database reservation exceeded",
        ));
    }
    let scope = admitted.scope();
    let owner = frozen::Owner::Continuous {
        pool,
        job,
        max_runtime_bytes: config.max_runtime_bytes,
        max_database_bytes: config.max_database_bytes,
        admission: &config.replay_admission,
    };
    let io_cancel = cancel.child_token();
    let input = {
        let load = persistence.bridge(|| {
            frozen::acquire_or_load(
                owner,
                &identity,
                &scope,
                url,
                key,
                config.optimizer.max_snapshot_bytes,
                &io_cancel,
            )
        });
        tokio::pin!(load);
        let remaining = job
            .research_deadline
            .unwrap()
            .signed_duration_since(chrono::Utc::now())
            .to_std()
            .unwrap_or_default();
        let result = tokio::select! {
            result = &mut load => result,
            _ = shutdown.cancelled() => { io_cancel.cancel(); let _ = load.await; return Err(suspended()); },
            _ = tokio::time::sleep(remaining), if !state.snapshot_committed => {
                io_cancel.cancel(); let _ = load.await;
                return Err(JobError::new("acquisition_timeout", "Original native acquisition deadline elapsed"));
            },
        };
        if cancel.is_cancelled() {
            return Err(interrupted());
        }
        result?
    };
    check_shutdown(shutdown)?;
    let spec = Arc::new(admitted.spec);
    let limits = admitted.limits;
    let policy = core::ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible;
    let setup_cap = limits.study.research.detector.max_setups;
    let live_origin = json!({"version":1,"capturedAt":input.captured_at,"seed":spec.seed});
    let outcome = if let Some(saved) = state.search_result.take() {
        serde_json::from_value::<SearchResult>(saved)
            .map_err(invalid)?
            .into_native(&hash, setup_cap)?
    } else {
        change_phase(pool, job, "searching", persistence).await?;
        let mut checkpoint = state.checkpoint.take();
        if checkpoint.is_none() {
            let threads = config.optimizer.cpu_threads.min(input.instruments.len()).max(1);
            let lease = search_slot(
                crate::resources::ComputeBudget::process(), &limits.study, SearchWork::Initial { threads },
                cancel, shutdown, spec.deadline_unix_ms,
            ).await?;
            let cpu_spec = spec.clone();
            let cpu_input = input.clone();
            let bytes = cpu(cancel, move |token| {
                core::ResistanceStudyCheckpoint::initial_with_threads(
                    &cpu_spec,
                    &cpu_input,
                    &limits.study,
                    &token,
                    policy,
                    lease.threads(),
                )
                .map_err(engine)?
                .encode(&limits.study)
                .map(|(bytes, _)| bytes)
                .map_err(engine)
            })
            .await?;
            persistence
                .call("native_initial_checkpoint", || {
                    recovery::save_checkpoint(
                        pool,
                        job,
                        &identity,
                        &bytes,
                        config.max_runtime_bytes,
                    )
                })
                .await?;
            checkpoint = Some(bytes);
        }
        let mut store =
            core::ResistanceCompactStudyStore::new(core::ResistanceCompactStoreLimits::default())
                .map_err(|e| engine(e.into()))?;
        loop {
            check_shutdown(shutdown)?;
            let lease = search_slot(
                crate::resources::ComputeBudget::process(), &limits.study, SearchWork::Packet, cancel, shutdown,
                spec.deadline_unix_ms,
            ).await?;
            let cpu_spec = spec.clone();
            let cpu_input = input.clone();
            let resume = checkpoint.take();
            let (exit, returned, progress) = cpu(cancel, move |token| {
                let _lease = lease;
                let restored = resume
                    .as_ref()
                    .map(|bytes| {
                        core::ResistanceStudyCheckpoint::decode(
                            bytes,
                            &setups_db::continuous::frozen::checksum(bytes),
                            &limits.study,
                        )
                    })
                    .transpose()
                    .map_err(engine)?;
                let mut evaluator = core::ResistanceCompactStudyEvaluator {
                    input: &cpu_input,
                    limits: &limits.study.research,
                    store,
                };
                let mut progress = core::ResistanceNativeStudyProgress::default();
                let exit = core::run_resistance_study_with_evaluator_and_policy(
                    &cpu_spec,
                    &cpu_input,
                    &limits.study,
                    &token,
                    policy,
                    restored,
                    Some(1),
                    || chrono::Utc::now().timestamp_millis(),
                    &mut evaluator,
                    |p| progress = p,
                )
                .map_err(engine)?;
                let exit = match exit {
                    core::ResistanceNativeStudyExit::Suspended(saved) => {
                        Err(saved.encode(&limits.study).map_err(engine)?.0)
                    }
                    core::ResistanceNativeStudyExit::Finished(outcome) => Ok(outcome),
                };
                Ok((exit, evaluator.store, progress))
            })
            .await?;
            store = returned;
            match exit {
                Err(bytes) => {
                    // Payload remains owned until an idempotent ACK; no next
                    // packet can run through an uncertain write.
                    persistence
                        .call("native_checkpoint", || {
                            recovery::save_checkpoint(
                                pool,
                                job,
                                &identity,
                                &bytes,
                                config.max_runtime_bytes,
                            )
                        })
                        .await?;
                    checkpoint = Some(bytes);
                    let public = json!({"format":storage::FORMAT,"native":progress,"maxTrials":spec.max_trials});
                    match persistence
                        .call("native_progress", || {
                            db::phase(pool, job, "searching", Some(&public))
                        })
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => return Err(interrupted()),
                        Err(error) if error.code == "persistence_unconfirmed" => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(outcome) => {
                    store.close();
                    if outcome.reason == TerminationReason::Cancelled {
                        return Err(interrupted());
                    }
                    let value =
                        serde_json::to_value(SearchResult::from_native(outcome, hash.clone()))
                            .map_err(invalid)?;
                    if !persistence
                        .call("native_search", || {
                            storage::finish_search_with_original(pool, job, &identity, &value)
                        })
                        .await?
                    {
                        return Err(interrupted());
                    }
                    break serde_json::from_value::<SearchResult>(value)
                        .map_err(invalid)?
                        .into_native(&hash, setup_cap)?;
                }
            }
        }
    };
    check_shutdown(shutdown)?;
    if cancel.is_cancelled() {
        return Err(interrupted());
    }
    if outcome.best.is_none() {
        let gate = recovery::Gate {
            result: json!({"format":storage::FORMAT,"best":null,"reason":"no_winner","studyHash":outcome.study_hash,"inputHash":outcome.input_hash,"liveOrigin":live_origin,
                "failurePolicy":outcome.failure_policy,"candidateSetupCap":outcome.candidate_setup_cap,"baselineInfeasible":outcome.baseline_infeasible,"progress":outcome.progress,"terminationReason":outcome.reason}),
            accepted: false,
            mean: None,
            selected: None,
        };
        if !persistence
            .call("native_gate", || {
                recovery::save_gate(pool, job, &identity, &gate)
            })
            .await?
        {
            return Err(interrupted());
        }
        if !persistence
            .call("native_finalize", || {
                storage::finalize_with_handoff_policy(pool, job, &identity, &gate, handoff_policy)
            })
            .await?
        {
            return Err(interrupted());
        }
        return Ok(());
    }
    if !persistence.call("native_original_intent",||storage::require_original(pool,job,&identity)).await? {return Err(interrupted());}
    let original_study_identity=persistence.call("native_original_source",||storage::original_source_identity(pool,job)).await?;
    let outcome = Arc::new(outcome);
    if !state.replay_committed {
        change_phase(pool, job, "replay", persistence).await?;
        let cpu_spec = spec.clone();
        let cpu_input = input.clone();
        let cpu_outcome = outcome.clone();
        let (manifest, runs) = post_cpu(
            crate::resources::ComputeBudget::process(), limits.max_working_bytes, Duration::from_secs(30), cancel, shutdown, move |token| {
            let replay = core::materialize_resistance_winner(&cpu_spec, &cpu_outcome, &cpu_input, &limits, &token, None, |_| {}).map_err(engine)?;
            let runs = replay.instruments().iter().zip(&cpu_input.instruments).map(|(raw, data)| Ok(ServiceReplayRun {
                exchange: raw.source.instrument.exchange.clone(), category: raw.source.instrument.category.clone(), symbol: raw.source.instrument.symbol.clone(),
                setups: serde_json::to_value(&raw.setups).map_err(invalid)?,
                warmup_minutes: data.bars.partition_point(|bar| bar.open_time_unix + 60 < cpu_spec.options.from_unix) as i64,
                evaluated_minutes: raw.export_minutes as i64,
            })).collect::<Result<Vec<_>, JobError>>()?;
            let (bytes, digest) = replay.encode(&limits, &token).map_err(engine)?;
            let mut manifest = json!({"format":storage::FORMAT,"origin":replay.origin(),"instruments":replay.instruments().iter().map(|r|json!({"instrument":r.source.instrument})).collect::<Vec<_>>()});
            manifest["nativeReplay"] = serde_json::Value::String(String::from_utf8(bytes).map_err(invalid)?);
            manifest["nativeReplaySha256"] = json!(digest);
            Ok((manifest, runs))
        }).await?;
        let params = json!(outcome.best.as_ref().unwrap().trial.params);
        if persistence
            .call("native_replay", || {
                db::persist_replay(pool, job, &params, manifest.clone(), &runs)
            })
            .await?
            .is_none()
        {
            return Err(interrupted());
        }
    }
    check_shutdown(shutdown)?;
    change_phase(pool, job, "analytics", persistence).await?;
    let (bytes, digest) = persistence
        .call("native_load_replay", || {
            storage::load_replay(pool, job, limits.max_replay_bytes)
        })
        .await?;
    if bytes.len().saturating_mul(8).saturating_add(
        limits
            .study
            .research
            .detector
            .max_output_bytes
            .saturating_mul(2),
    ) > limits.max_working_bytes
    {
        return Err(JobError::new(
            "resource_limit",
            "Native persisted replay decoding/row verification exceeds working budget",
        ));
    }
    let mut stored = persistence
        .call("native_service_set", || {
            db::load_replay(pool, job, limits.max_working_bytes)
        })
        .await?;
    stored
        .as_object_mut()
        .ok_or_else(|| invalid("native service replay manifest missing"))?
        .remove("nativeReplay");
    let cpu_spec = spec.clone();
    let cpu_outcome = outcome.clone();
    let cpu_job=job.clone();
    let cpu_identity=identity.clone();
    let original_budget = core::RESISTANCE_CONTINUOUS_ORIGINAL_MAX_BYTES
        .min(limits.max_working_bytes.saturating_sub(
            limits.study.research.detector.max_working_bytes
                .saturating_add(limits.study.research.detector.max_output_bytes).saturating_mul(2)))
        .min(limits.max_working_bytes.saturating_sub(limits.study.research.detector.max_output_bytes) / 2);
    let (analysis, original) = post_cpu(
        crate::resources::ComputeBudget::process(), limits.max_working_bytes,
        Duration::from_secs(30), cancel, shutdown, move |token| {
        let replay = core::ResistanceWinnerReplay::decode(&bytes, &digest, &limits, &token)
            .map_err(engine)?;
        let rows = stored["instruments"]
            .as_array()
            .ok_or_else(|| invalid("native service replay rows missing"))?;
        if rows.len() != replay.instruments().len() {
            return Err(invalid("native service replay universe differs"));
        }
        for (row, raw) in rows.iter().zip(replay.instruments()) {
            if row["instrument"] != json!(raw.source.instrument)
                || row["setups"] != json!(raw.setups)
            {
                return Err(invalid(
                    "native saved setup set differs from authenticated replay",
                ));
            }
        }
        drop(stored);
        drop(bytes);
        let (analysis, original) = core::analyze_resistance_winner_with_original(
            &cpu_spec,
            &cpu_outcome,
            &input,
            replay,
            &limits,
            &token,
            |_| {},
            original_budget,
        )
        .map_err(engine)?;
        let publication=original::prepare(&cpu_job,&cpu_identity,original_study_identity,&analysis,original)?;
        let (bytes, _) = analysis.encode(&limits, &token).map_err(engine)?;
        Ok((serde_json::from_slice::<Value>(&bytes).map_err(invalid)?,publication))
    })
    .await?;
    let best = outcome.best.as_ref().unwrap();
    let gate = recovery::Gate {
        accepted: analysis["gatePassed"]
            .as_bool()
            .ok_or_else(|| invalid("native gate missing"))?,
        mean: best.mean_score,
        selected: best.recommendation.map(|c| json!(c)),
        result: json!({"format":storage::FORMAT,"analytics":analysis,"studyHash":outcome.study_hash,"inputHash":outcome.input_hash,"nativeAdaptiveHandoff":storage::HANDOFF_UNAVAILABLE,"liveOrigin":live_origin,
            "failurePolicy":outcome.failure_policy,"candidateSetupCap":outcome.candidate_setup_cap,"baselineInfeasible":outcome.baseline_infeasible}),
    };
    // Owned publication survives uncertain ACK retries. Gate/nonpass, exact
    // model, minute archive and durable promise commit in the same transaction.
    if !persistence
        .call("native_gate", || {
            recovery::save_gate_with_expectancy_minutes(pool, job, &identity, &gate,
                Some((&original.identity,&original.numerical)),Some(&original.minutes))
        })
        .await?
    {
        return Err(interrupted());
    }
    drop(original);
    check_shutdown(shutdown)?;
    if !persistence
        .call("native_finalize", || {
            storage::finalize_with_handoff_policy(pool, job, &identity, &gate, handoff_policy)
        })
        .await?
    {
        return Err(interrupted());
    }
    Ok(())
}

#[cfg(test)]
#[path = "resistance_runtime_tests.rs"]
mod tests;
