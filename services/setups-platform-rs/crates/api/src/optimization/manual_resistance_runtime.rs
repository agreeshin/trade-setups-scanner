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

/// No registry dispatch, terminal write or pause ACK is hidden in this object.
/// The caller controls packet admission and owns its final typed result/archive.
pub(super) struct Prepared {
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
    let expected = frozen::bind_identity(&base, &scope)?;
    let mut artifact = storage::resistance::artifact(pool, job, &config.manual)
        .await
        .map_err(database)?;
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
        config.max_snapshot_bytes,
        stop,
    )
    .await?;
    // The root/quotas are explicit trusted runtime configuration, never an
    // environment/temp-dir fallback or durable cache identity.
    let archives = core::ResistanceOperationArchives::new(archive_root, archive_limits)
        .map_err(|error| engine(error.into()))?;
    Ok(Prepared {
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
    })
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
        updates: watch::Sender<core::ResistanceNativeStudyProgress>,
    ) -> Result<PacketExit, JobError> {
        if !matches!(self.state, State::Ready(_)) {
            return Err(invalid(
                "next native packet requires a confirmed checkpoint",
            ));
        }
        let archives = self
            .archives
            .take()
            .ok_or_else(|| invalid("native operation archive released; resume through prepare"))?;
        let State::Ready(resume) = std::mem::replace(&mut self.state, State::Running) else {
            unreachable!()
        };
        let spec = self.spec.clone();
        let input = self.input.clone();
        let limits = self.limits;
        let clock = self.clock;
        let mut latest = self.progress;
        let result = tokio::task::spawn_blocking(move || {
            let resume = resume
                .map(|saved| {
                    core::ResistanceStudyCheckpoint::decode(&saved.bytes, &saved.sha256, &limits)
                })
                .transpose()
                .map_err(engine)?;
            let mut evaluator = core::ResistanceArchivedStudyEvaluator {
                input: &input,
                limits: &limits.research,
                archives,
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
                    updates.send_replace(progress);
                },
            )
            .map_err(engine)?;
            let exit = match exit {
                core::ResistanceNativeStudyExit::Finished(outcome) => {
                    PacketResult::Finished(outcome)
                }
                core::ResistanceNativeStudyExit::Suspended(checkpoint) => {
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
        let result = storage::checkpoint(
            pool,
            job,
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
        if action == BoundaryAction::Pause {
            self.close_archives()?;
        }
        Ok(action)
    }
}
enum PacketResult {
    Pending(PendingCheckpoint),
    Finished(core::ResistanceNativeStudyOutcome),
}

// TODO(native-controller): activation requires the finalized admitted-request
// mapper, initial/pre-packet Pause checkpoint, native stopped-checkpoint partial
// export and original-outcome archive ABI. Until then this seam never pause-ACKs
// or finalizes a study, and no legacy terminal/result projection is fabricated.

#[cfg(test)]
#[path = "manual_resistance_runtime_tests.rs"]
mod tests;
