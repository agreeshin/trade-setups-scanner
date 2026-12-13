//! Inactive native manual controller slice. One Prepared owns input, progress and
//! at most one checkpoint. A lost checkpoint ACK blocks the next packet; dropping
//! Prepared after a confirmed boundary frees all working input before pause ACK.
use super::{config, database, identity};
use crate::{
    config::OptimizationConfig,
    optimization::{JobError, manual_frozen::resistance as frozen},
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::json;
use setups_db::optimization::manual::{self as storage, Job};
use setups_optimizer::{
    self as core, ResistanceNativeStudySpec, ResistanceStudyInput, ResistanceStudyLimits,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::{
    io::{self, Write},
    sync::Arc,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

fn invalid(message: impl std::fmt::Display) -> JobError {
    JobError::new(
        "manual_native_incompatible",
        super::bounded_text(&message.to_string(), 400),
    )
}
fn engine(error: core::ResistanceStudyError) -> JobError {
    let cancelled = matches!(
        &error,
        core::ResistanceStudyError::Evaluation(core::ResistanceEvaluationError::Cancelled { .. })
    );
    let resource = matches!(
        error,
        core::ResistanceStudyError::ResourceLimit { .. }
            | core::ResistanceStudyError::Evaluation(
                core::ResistanceEvaluationError::ResourceLimit { .. }
            )
    );
    JobError::new(
        if cancelled {
            "manual_native_cancelled"
        } else if resource {
            "resource_limit"
        } else {
            "manual_native_evaluation"
        },
        super::bounded_text(&error.to_string(), 400),
    )
}
struct SpecHash {
    digest: Sha256,
    bytes: usize,
}
impl Write for SpecHash {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= 512 * 1024)
            .ok_or_else(|| io::Error::other("native spec byte cap"))?;
        self.digest.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn spec_hash(spec: &ResistanceNativeStudySpec) -> Result<String, JobError> {
    let mut writer = SpecHash {
        digest: Sha256::new(),
        bytes: 0,
    };
    serde_json::to_writer(&mut writer, spec).map_err(invalid)?;
    Ok(format!("{:x}", writer.digest.finalize()))
}

#[derive(Clone, Copy)]
struct ActiveClock {
    original_start_ms: i64,
    spent_ms: i64,
    segment_started_at: Option<DateTime<Utc>>,
}
impl ActiveClock {
    fn now(self) -> i64 {
        let segment = self
            .segment_started_at
            .map_or(0, |at| (Utc::now() - at).num_milliseconds().max(0));
        self.original_start_ms
            .saturating_add(self.spent_ms)
            .saturating_add(segment)
    }
}
struct VerifiedCheckpoint {
    bytes: Vec<u8>,
    sha256: String,
}
struct PendingCheckpoint {
    sequence: u64,
    checkpoint: VerifiedCheckpoint,
}
enum State {
    Ready(Option<VerifiedCheckpoint>),
    Running,
    AwaitingAck(PendingCheckpoint),
    Finished,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BoundaryAction {
    Continue,
    Pause,
    Stop,
}
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    Ready,
    Running,
    CheckpointPending,
    Finished,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Progress {
    pub phase: Phase,
    pub max_trials: usize,
    pub native: core::ResistanceNativeStudyProgress,
}
pub(super) enum PacketExit {
    CheckpointReady,
    Finished(core::ResistanceNativeStudyOutcome),
}

/// Transient work only. Detector snapshots are cumulative within one trial.
#[derive(Default, Clone, Copy)]
pub(super) struct PacketWork {
    trial: Option<usize>,
    previous: core::ResistanceBatchProgress,
    pub(super) total: core::ResistanceBatchProgress,
}

impl PacketWork {
    fn observe(&mut self, trial: usize, current: core::ResistanceBatchProgress) -> bool {
        if self.trial != Some(trial) {
            self.trial = Some(trial);
            self.previous = Default::default();
        }
        if current == self.previous {
            return false;
        }
        self.total.core_steps += current.core_steps.checked_sub(self.previous.core_steps).expect("detector steps regressed");
        self.total.assessments += current.assessments.checked_sub(self.previous.assessments).expect("assessments regressed");
        self.total.setups += current.setups.checked_sub(self.previous.setups).expect("setup count regressed");
        self.previous = current;
        true
    }
}

/// No registry dispatch, terminal write or pause ACK is hidden in this object.
/// The caller controls packet admission and owns its final typed result/archive.
pub(super) struct Prepared {
    cpu_threads: usize,
    max_wave_bytes: usize,
    identity: serde_json::Value,
    input_hash: String,
    spec: Arc<ResistanceNativeStudySpec>,
    input: Arc<ResistanceStudyInput>,
    limits: ResistanceStudyLimits,
    clock: ActiveClock,
    state: State,
    progress: core::ResistanceNativeStudyProgress,
    archives: Option<core::ResistanceOperationArchives>,
    archive_stats: core::ResistanceOperationArchiveStats,
}

/// The future native admission mapper supplies the native spec and exact scope.
/// The same admitted bytes, original clock coordinates and scope are then pinned
/// in the frozen identity. Do not construct a legacy StudyRequest as an adapter.
#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare(
    pool: &PgPool,
    job: &Job,
    fallback: &OptimizationConfig,
    spec: ResistanceNativeStudySpec,
    scope: frozen::Scope<'_>,
    mut limits: ResistanceStudyLimits,
    archive_root: &std::path::Path,
    archive_limits: core::ResistanceOperationArchiveLimits,
    url: &str,
    key: &str,
    stop: &CancellationToken,
) -> Result<Prepared, JobError> {
    let config = config(job, fallback)?;
    if job.study.origin != "manual" || job.study.spec["algorithmId"] != "resistance_short" {
        return Err(invalid("native manual algorithm/origin mismatch"));
    }
    let start:Option<DateTime<Utc>>=sqlx::query_scalar("select execution_started_at from optimization_studies where id=$1 and owner_id=$2 and manual_execution_epoch=$3")
        .bind(job.study.id).bind(&job.study.owner_id).bind(job.epoch).fetch_optional(pool).await.map_err(setups_db::DbError::from).map_err(database)?.flatten();
    let start = start
        .ok_or_else(|| invalid("original execution start/fence missing"))?
        .timestamp_millis();
    let max_seconds = job.study.spec["maxSeconds"]
        .as_u64()
        .ok_or_else(|| invalid("native maxSeconds missing"))?;
    if spec.started_at_unix_ms != start
        || max_seconds
            .checked_mul(1000)
            .and_then(|ms| i64::try_from(ms).ok())
            .and_then(|ms| start.checked_add(ms))
            != Some(spec.deadline_unix_ms)
        || spec.options.from_unix >= spec.options.to_unix
        || spec.objective.observation_cutoff != Some(scope.bounds.observation_cutoff)
        || scope.bounds.through_unix < (spec.options.to_unix - 1).div_euclid(60) * 60
    {
        return Err(invalid(
            "native original deadline/cutoff/signal scope mismatch",
        ));
    }
    limits.max_checkpoint_bytes = limits
        .max_checkpoint_bytes
        .min(config.manual.max_checkpoint_bytes as usize);
    limits.research.detector.max_input_bytes = limits
        .research
        .detector
        .max_input_bytes
        .min(config.max_snapshot_bytes);
    let mut base = identity(job, &config);
    base["nativeStudyVersion"] = json!(core::RESISTANCE_STUDY_VERSION);
    base["nativeStudySha256"] = json!(spec_hash(&spec)?);
    base["executionStartedAtUnixMs"] = json!(start);
    base["nativeDeadlineUnixMs"] = json!(spec.deadline_unix_ms);
    let mut expected = frozen::bind_identity(&base, &scope)?;
    let mut artifact = storage::resistance::artifact(pool, job, &config.manual)
        .await
        .map_err(database)?;
    if let Some(hash) = artifact
        .as_ref()
        .and_then(|a| a.identity.get("nativeInputSha256"))
    {
        expected["nativeInputSha256"] = hash.clone();
    }
    if artifact
        .as_ref()
        .is_some_and(|a| a.identity != expected || (a.checkpoint.is_some() && a.manifest.is_none()))
    {
        return Err(invalid("native execution identity/checkpoint differs"));
    }
    let checkpoint = artifact
        .as_mut()
        .and_then(|a| a.checkpoint.take())
        .map(|bytes| VerifiedCheckpoint {
            sha256: setups_db::continuous::frozen::checksum(&bytes),
            bytes,
        });
    // artifact() checked these exact bytes against the trusted DB checksum.
    drop(artifact);
    let input = frozen::acquire_or_load(
        frozen::Owner::Manual {
            pool,
            job,
            limits: &config.manual,
        },
        &expected,
        &scope,
        url,
        key,
        limits.research.detector.max_input_bytes,
        stop,
    )
    .await?;
    // The root/quotas are explicit trusted runtime configuration, never an
    // environment/temp-dir fallback or durable cache identity.
    let archives = core::ResistanceOperationArchives::new(archive_root, archive_limits)
        .map_err(|error| engine(error.into()))?;
    let prepared = Prepared {
        cpu_threads: config.manual_resistance_wave.map_or(config.cpu_threads, |wave| wave.0),
        max_wave_bytes: config.manual_resistance_wave.map_or(config.max_working_bytes, |wave| wave.1),
        identity: expected,
        input_hash: String::new(),
        spec: Arc::new(spec),
        input,
        limits,
        clock: ActiveClock {
            original_start_ms: start,
            spent_ms: job.spent_ms,
            segment_started_at: job.segment_started_at,
        },
        state: State::Ready(checkpoint),
        progress: Default::default(),
        archives: Some(archives),
        archive_stats: Default::default(),
    };
    let lease = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        crate::resources::ComputeBudget::process().acquire_packet(
            config.cpu_threads.min(prepared.input.instruments.len()).max(1),
            limits.max_retained_bytes as u64 + limits.max_checkpoint_bytes as u64,
            4 << 20, // worker stack and validation scratch; frozen rows are shared
        ),
    ).await.map_err(|_| JobError::new("resource_limit", "Недостаточно ресурсов для проверки снимка SHORT".to_owned()))?;
    tokio::task::spawn_blocking(move || {
        prepared.initialize_with_threads(lease.threads())
    })
        .await
        .map_err(|e| JobError::new("manual_native_genesis_join", e.to_string()))?
}

impl Prepared {
    pub(super) fn archive_stats(&self) -> core::ResistanceOperationArchiveStats {
        self.archives
            .as_ref()
            .map_or(self.archive_stats, |archive| archive.stats())
    }
    fn close_archives(&mut self) -> Result<(), JobError> {
        if let Some(archives) = self.archives.take() {
            self.archive_stats = archives.stats();
            archives.close().map_err(|error| engine(error.into()))?;
        }
        Ok(())
    }
    pub(super) fn progress(&self) -> Progress {
        Progress {
            phase: match self.state {
                State::Ready(_) => Phase::Ready,
                State::Running => Phase::Running,
                State::AwaitingAck(_) => Phase::CheckpointPending,
                State::Finished => Phase::Finished,
            },
            max_trials: self.spec.max_trials,
            native: self.progress,
        }
    }
    /// Admission is ONE joined deterministic packet. Shutdown/Pause waits for
    /// this boundary; actual Stop uses cancel. Never abort/drop this future.
    pub(super) async fn run_packet(
        &mut self,
        cancel: Arc<core::CancelToken>,
        updates: watch::Sender<PacketWork>,
    ) -> Result<PacketExit, JobError> {
        if !matches!(self.state, State::Ready(Some(_))) {
            return Err(invalid(
                "next native packet requires a confirmed checkpoint",
            ));
        }
        // Frozen input is already resident. Reserve incremental memory before
        // consuming the confirmed cursor, never while awaiting database I/O.
        let limits = self.limits;
        updates.send_replace(PacketWork::default());
        let mut wave = limits.research.detector;
        let scratch = wave.max_working_bytes;
        wave.max_working_bytes = self.max_wave_bytes.min(scratch.saturating_mul(self.cpu_threads));
        let shared = limits.max_retained_bytes as u64 + limits.max_checkpoint_bytes as u64;
        let wanted = self.cpu_threads.min(self.archives.as_ref().map_or(1, |archives| {
            archives.reader_demand(&self.input, &self.spec.options, &wave)
        }));
        let mut lease = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            crate::resources::ComputeBudget::process().acquire_packet(
                wanted.min(2),
                shared,
                scratch as u64,
            ),
        ).await.map_err(|_| JobError::new(
            "resource_limit",
            "Недостаточно CPU или памяти для пакета ручного SHORT".to_owned(),
        ))?;
        let mut archives = self
            .archives
            .take()
            .ok_or_else(|| invalid("native operation archive released; resume through prepare"))?;
        let wave_bytes = lease.trim_manual_wave(shared, scratch as u64, wave.max_working_bytes as u64);
        archives.set_reader_budget(lease.threads(), wave_bytes as usize);
        if wanted >= 4 && lease.threads() == 2 {
            archives.set_extra_readers(wanted, wave.max_working_bytes, move |threads, extra| {
                let grant = crate::resources::ComputeBudget::process().try_acquire(threads, extra as u64, 0)?;
                (grant.threads() == threads).then(|| Box::new(grant) as Box<dyn Send>)
            });
        }
        let State::Ready(resume) = std::mem::replace(&mut self.state, State::Running) else {
            unreachable!()
        };
        let spec = self.spec.clone();
        let input = self.input.clone();
        let clock = self.clock;
        let mut latest = self.progress;
        let result = tokio::task::spawn_blocking(move || {
            let _lease = lease;
            let resume = resume
                .map(|saved| {
                    core::ResistanceStudyCheckpoint::decode(&saved.bytes, &saved.sha256, &limits)
                })
                .transpose()
                .map_err(engine)?;
            let mut output_budget_failure = None;
            let mut evaluator = core::ResistanceManualStudyEvaluator {
                detector_observer: Some(&mut |trial, counters| {
                    updates.send_if_modified(|work| work.observe(trial, counters));
                }),
                input: &input,
                limits: &limits.research,
                archives,
                output_budget_failure: Some(&mut output_budget_failure),
                visit_failure: None,
            };
            let exit = core::run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &cancel,
                resume,
                Some(1),
                move || clock.now(),
                &mut evaluator,
                |progress| {
                    latest = progress;
                },
            )
            .map_err(|error| {
                let mut error = engine(error);
                error.manual_visit_failure = evaluator.visit_failure.take().map(Box::new);
                error.manual_output_budget_failure = evaluator
                    .output_budget_failure
                    .as_deref_mut()
                    .and_then(Option::take)
                    .map(Box::new);
                error
            })?;
            let exit = match exit {
                core::ResistanceNativeStudyExit::Finished(outcome) => {
                    latest = outcome.progress;
                    PacketResult::Finished(outcome)
                }
                core::ResistanceNativeStudyExit::Suspended(checkpoint) => {
                    latest = checkpoint.progress();
                    let (bytes, sha256) = checkpoint.encode(&limits).map_err(engine)?;
                    PacketResult::Pending(PendingCheckpoint {
                        sequence: u64::try_from(latest.committed_packets).map_err(invalid)?,
                        checkpoint: VerifiedCheckpoint { bytes, sha256 },
                    })
                }
            };
            Ok::<_, JobError>((exit, latest, evaluator.archives))
        })
        .await
        .map_err(|e| JobError::new("manual_native_worker_join", e.to_string()))?;
        let (exit, progress, archives) = result?;
        self.archive_stats = archives.stats();
        self.archives = Some(archives);
        self.progress = progress;
        match exit {
            PacketResult::Finished(outcome) => {
                self.state = State::Finished;
                self.close_archives()?;
                Ok(PacketExit::Finished(outcome))
            }
            PacketResult::Pending(pending) => {
                self.state = State::AwaitingAck(pending);
                Ok(PacketExit::CheckpointReady)
            }
        }
    }
    /// Retry this method, not run_packet, after ACK loss. The pending encoded
    /// bytes remain owned by self unchanged on EVERY failed confirmation.
    pub(super) async fn commit(
        &mut self,
        pool: &PgPool,
        job: &Job,
        limits: &storage::Limits,
    ) -> Result<BoundaryAction, JobError> {
        let State::AwaitingAck(pending) = &self.state else {
            return Err(invalid("no native checkpoint pending"));
        };
        let result = storage::resistance::checkpoint(
            pool,
            job,
            &self.identity,
            &self.input_hash,
            pending.sequence,
            &pending.checkpoint.bytes,
            limits,
        )
        .await
        .map_err(database);
        self.confirm(result)
    }
    fn confirm(&mut self, result: Result<String, JobError>) -> Result<BoundaryAction, JobError> {
        let status = result?;
        let action = match status.as_str() {
            "running" => BoundaryAction::Continue,
            "pausing" => BoundaryAction::Pause,
            "cancel_requested" => BoundaryAction::Stop,
            _ => return Err(invalid("unexpected checkpoint control status")),
        };
        if !matches!(self.state, State::AwaitingAck(_)) {
            return Err(invalid(
                "native checkpoint confirmation without pending bytes",
            ));
        }
        let State::AwaitingAck(pending) = std::mem::replace(&mut self.state, State::Running) else {
            unreachable!()
        };
        self.state = State::Ready(Some(pending.checkpoint));
        self.identity["nativeInputSha256"] = json!(self.input_hash);
        if action != BoundaryAction::Continue {
            self.close_archives()?;
        }
        Ok(action)
    }
}
enum PacketResult {
    Pending(PendingCheckpoint),
    Finished(core::ResistanceNativeStudyOutcome),
}

/// Genesis is the first persisted boundary (sequence zero), not trial zero.
/// Resume verifies the same frozen input and cursor without admitting a trial.
impl Prepared {
    #[cfg(test)]
    fn initialize(self) -> Result<Self, JobError> {
        self.initialize_with_threads(1)
    }
    fn initialize_with_threads(mut self, threads: usize) -> Result<Self, JobError> {
        let genesis = core::ResistanceStudyCheckpoint::initial_manual(
            &self.spec,
            &self.input,
            &self.limits,
            &core::CancelToken::new(),
            threads,
            self.archives.as_mut().ok_or_else(|| invalid("missing native operation archives"))?,
        )
        .map_err(engine)?;
        self.input_hash = genesis.input_hash().to_owned();
        let State::Ready(saved) = std::mem::replace(&mut self.state, State::Running) else {
            return Err(invalid(
                "native initialization requires a fresh prepared owner",
            ));
        };
        self.state = if let Some(saved) = saved {
            if self.identity["nativeInputSha256"].as_str() != Some(self.input_hash.as_str()) {
                return Err(invalid("native committed input binding missing or changed"));
            }
            let checkpoint =
                core::ResistanceStudyCheckpoint::decode(&saved.bytes, &saved.sha256, &self.limits)
                    .map_err(engine)?;
            self.progress = checkpoint.progress();
            strict_partial(
                checkpoint,
                &self.spec,
                &self.input_hash,
                &self.limits,
                self.spec.started_at_unix_ms,
            )?;
            State::Ready(Some(saved))
        } else {
            let (bytes, sha256) = genesis.encode(&self.limits).map_err(engine)?;
            State::AwaitingAck(PendingCheckpoint {
                sequence: 0,
                checkpoint: VerifiedCheckpoint { bytes, sha256 },
            })
        };
        Ok(self)
    }
    /// Every packet admission starts here. Genesis/packet ACK uncertainty must
    /// be retried on this SAME owner, never by dropping and rerunning a packet.
    pub(super) async fn before_packet(
        &mut self,
        pool: &PgPool,
        job: &Job,
        limits: &storage::Limits,
    ) -> Result<BoundaryAction, JobError> {
        if matches!(self.state, State::AwaitingAck(_)) {
            return self.commit(pool, job, limits).await;
        }
        if !matches!(self.state, State::Ready(Some(_))) {
            return Err(invalid(
                "native packet admission requires a committed boundary",
            ));
        }
        let action = control_action(&storage::status(pool, job).await.map_err(database)?)?;
        if action != BoundaryAction::Continue {
            self.close_archives()?;
        }
        Ok(action)
    }
    pub(super) fn public_progress(&self) -> Result<serde_json::Value, JobError> {
        let State::Ready(Some(saved)) = &self.state else {
            return Err(invalid("public progress requires a confirmed native boundary"));
        };
        let checkpoint = core::ResistanceStudyCheckpoint::decode(
            &saved.bytes, &saved.sha256, &self.limits,
        ).map_err(engine)?;
        Ok(json!({"phase":checkpoint.last_committed_phase(), "evaluatedCandidates":self.progress.committed_trials,
            "scorableCandidates":self.progress.scorable_trials,"maxTrials":self.spec.max_trials,
            "elapsedSeconds":self.progress.elapsed_ms.max(self.clock.now()
                .saturating_sub(self.spec.started_at_unix_ms).max(0) as u64) as f64/1000.0,
            "bestScore":self.progress.best_score}))
    }
    /// Consuming the owner releases input, checkpoint and operation archives
    /// BEFORE the caller can acknowledge Pause. Retain the returned small value
    /// for pause_ack retries; false means Stop won and needs stopped_result().
    pub(super) fn into_pause(mut self) -> Result<serde_json::Value, JobError> {
        if !matches!(self.state, State::Ready(Some(_))) {
            return Err(invalid("Pause requires a confirmed native boundary"));
        }
        self.close_archives()?;
        self.public_progress()
    }
    pub(super) fn into_stopped_result(
        mut self,
    ) -> Result<core::ResistanceNativeStudyResultV1, JobError> {
        let State::Ready(Some(saved)) = &self.state else {
            return Err(invalid("Stop requires a confirmed native boundary"));
        };
        let checkpoint =
            core::ResistanceStudyCheckpoint::decode(&saved.bytes, &saved.sha256, &self.limits)
                .map_err(engine)?;
        let result = strict_partial(
            checkpoint,
            &self.spec,
            &self.input_hash,
            &self.limits,
            self.clock.now(),
        )?;
        self.close_archives()?;
        Ok(result)
    }
}
fn control_action(status: &str) -> Result<BoundaryAction, JobError> {
    match status {
        "running" => Ok(BoundaryAction::Continue),
        "pausing" => Ok(BoundaryAction::Pause),
        "cancel_requested" => Ok(BoundaryAction::Stop),
        _ => Err(invalid("unexpected native manual control status")),
    }
}
fn strict_partial(
    checkpoint: core::ResistanceStudyCheckpoint,
    spec: &ResistanceNativeStudySpec,
    input_hash: &str,
    limits: &ResistanceStudyLimits,
    stopped_at: i64,
) -> Result<core::ResistanceNativeStudyResultV1, JobError> {
    if checkpoint.failure_policy() != core::ResistanceStudyFailurePolicy::FailFast {
        return Err(invalid(
            "manual checkpoint cannot use continuous failure policy",
        ));
    }
    let result = core::ResistanceNativeStudyResultV1::from_outcome(
        checkpoint
            .into_cancelled_outcome(spec, input_hash, limits, stopped_at)
            .map_err(engine)?,
    );
    result.encode(limits).map_err(engine)?;
    Ok(result)
}

/// Explicit server-owned binding seam. No dispatcher or algorithm gate selects
/// this function. Scope must be supplied by the saved historical-scope owner.
#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_admitted(
    pool: &PgPool,
    job: &Job,
    fallback: &OptimizationConfig,
    scope: frozen::Scope<'_>,
    limits: ResistanceStudyLimits,
    archive_root: &std::path::Path,
    archive_limits: core::ResistanceOperationArchiveLimits,
    url: &str,
    key: &str,
    stop: &CancellationToken,
) -> Result<Prepared, JobError> {
    let config = config(job, fallback)?;
    let bound = bind_admitted(pool, job, &config, scope, limits).await?;
    prepare(
        pool,
        job,
        fallback,
        bound.spec,
        scope,
        bound.limits,
        archive_root,
        archive_limits,
        url,
        key,
        stop,
    )
    .await
}
async fn bind_admitted(
    pool: &PgPool,
    job: &Job,
    config: &OptimizationConfig,
    scope: frozen::Scope<'_>,
    limits: ResistanceStudyLimits,
) -> Result<crate::optimization::manual_resistance_request::BoundManualResistanceStudy, JobError> {
    if job.study.origin != "manual" {
        return Err(invalid("native owner must be manual"));
    }
    let start: Option<DateTime<Utc>> = sqlx::query_scalar(
        "select execution_started_at from optimization_studies where id=$1 and owner_id=$2 and manual_execution_epoch=$3",
    ).bind(job.study.id).bind(&job.study.owner_id).bind(job.epoch)
        .fetch_optional(pool).await.map_err(setups_db::DbError::from).map_err(database)?.flatten();
    admitted_execution(
        &job.study.spec,
        config,
        limits,
        job.study.id,
        start
            .ok_or_else(|| invalid("original execution start/fence missing"))?
            .timestamp_millis(),
        scope,
    )
}
fn admitted_execution(
    request: &serde_json::Value,
    config: &OptimizationConfig,
    limits: ResistanceStudyLimits,
    study_id: i64,
    started_at_unix_ms: i64,
    scope: frozen::Scope<'_>,
) -> Result<crate::optimization::manual_resistance_request::BoundManualResistanceStudy, JobError> {
    use crate::optimization::manual_resistance_request::{
        ManualResistanceExecution, decode_admitted_manual_request,
    };
    if study_id <= 0 {
        return Err(invalid("native manual study id must be persisted"));
    }
    let bound = decode_admitted_manual_request(
        &serde_json::to_vec(request).map_err(invalid)?,
        config,
        limits,
    )
    .map_err(super::engine)?
    .bind_execution(ManualResistanceExecution {
        run_id: format!("manual/resistance/{study_id}"),
        started_at_unix_ms,
        observation_cutoff: scope.bounds.observation_cutoff,
    })
    .map_err(super::engine)?;
    if bound.instruments.as_slice() != scope.instruments {
        return Err(invalid(
            "native frozen universe differs from admitted manual universe",
        ));
    }
    Ok(bound)
}
/// Settlement of a paused/stopped head never reacquires or decodes frozen data.
/// The same trusted historical scope and original clock rebuild its native spec.
pub(super) async fn stopped_result(
    pool: &PgPool,
    job: &Job,
    fallback: &OptimizationConfig,
    scope: frozen::Scope<'_>,
    limits: ResistanceStudyLimits,
) -> Result<Option<core::ResistanceNativeStudyResultV1>, JobError> {
    let config = config(job, fallback)?;
    let bound = bind_admitted(pool, job, &config, scope, limits).await?;
    let Some(mut artifact) = storage::resistance::artifact(pool, job, &config.manual)
        .await
        .map_err(database)?
    else {
        return Ok(None);
    };
    let Some(bytes) = artifact.checkpoint.take() else {
        return Ok(None);
    };
    let input_hash = artifact.identity["nativeInputSha256"]
        .as_str()
        .ok_or_else(|| invalid("committed native input binding missing"))?
        .to_owned();
    let mut base = identity(job, &config);
    base["nativeStudyVersion"] = json!(core::RESISTANCE_STUDY_VERSION);
    base["nativeStudySha256"] = json!(spec_hash(&bound.spec)?);
    base["executionStartedAtUnixMs"] = json!(bound.spec.started_at_unix_ms);
    base["nativeDeadlineUnixMs"] = json!(bound.spec.deadline_unix_ms);
    let mut expected = frozen::bind_identity(&base, &scope)?;
    expected["nativeInputSha256"] = json!(input_hash);
    if artifact.identity != expected
        || artifact.manifest.is_none()
        || artifact.observation_cutoff != Some(scope.bounds.observation_cutoff)
    {
        return Err(invalid("stopped native frozen identity differs"));
    }
    let sha256 = setups_db::continuous::frozen::checksum(&bytes);
    let stopped_at = bound
        .spec
        .started_at_unix_ms
        .saturating_add(job.elapsed_ms().max(0));
    tokio::task::spawn_blocking(move || {
        let checkpoint = core::ResistanceStudyCheckpoint::decode(&bytes, &sha256, &bound.limits)
            .map_err(engine)?;
        strict_partial(
            checkpoint,
            &bound.spec,
            &input_hash,
            &bound.limits,
            stopped_at,
        )
        .map(Some)
    })
    .await
    .map_err(|e| JobError::new("manual_native_partial_join", e.to_string()))?
}

#[cfg(test)]
#[path = "manual_resistance_runtime_tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) use tests::reader_checkpoints;
