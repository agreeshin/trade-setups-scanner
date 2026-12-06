//! Native manual orchestration. Terminal projection is intentionally returned to
//! the caller: a native winner matrix is not the original minute-outcome ledger.
use super::{Job, JobError, OptimizationConfig, database, resistance};
use crate::optimization::manual_frozen::resistance as frozen;
use crate::optimization::snapshot::resistance::ResistanceSnapshotBounds;
use serde_json::{Value, json};
use setups_db::optimization::manual as storage;
use setups_optimizer::{self as core, ResistanceStudyLimits, StudyInstrument};
use sqlx::PgPool;
use std::{
    collections::VecDeque,
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// Supplied by the saved historical-scope owner, once for this claimed job.
/// Resume/settlement must reconstruct the SAME universe, cutoff and bounds, not
/// substitute today's market scope. This object never changes request or queue.
pub(in crate::optimization) struct Context {
    pub instruments: Vec<StudyInstrument>,
    pub bounds: ResistanceSnapshotBounds,
    pub limits: ResistanceStudyLimits,
    pub archive_root: PathBuf,
    pub archive_limits: core::ResistanceOperationArchiveLimits,
}
impl Context {
    fn scope(&self) -> frozen::Scope<'_> {
        frozen::Scope {
            instruments: &self.instruments,
            bounds: self.bounds,
        }
    }
}

/// No public JSON or archive is fabricated. A caller must project Terminal
/// through the native original-archive contract before fenced finalization.
pub(in crate::optimization) enum Exit {
    Terminal {
        result: core::ResistanceNativeStudyResultV1,
        events: Value,
    },
    BeforeInput {
        // Input was unavailable in THIS preparation attempt. On a resumed job
        // this is not proof that no committed checkpoint/incumbent exists; the
        // terminal owner must resolve it before projecting a budget completion.
        reason: core::TerminationReason,
        progress: Value,
        events: Value,
    },
    Paused,
    Deferred,
}
enum Interruption {
    Shutdown,
    Stop,
    TimeBudget,
    Error(JobError),
}
enum Preparation {
    Ready(resistance::Prepared),
    Interrupted(Interruption),
}

fn invalid(message: &str) -> JobError {
    JobError::new("manual_native_orchestration", message)
}
fn events(job: &Job) -> VecDeque<core::StudyEvent> {
    let mut events: VecDeque<_> =
        serde_json::from_value(job.study.events.clone()).unwrap_or_default();
    while events.len() > super::MAX_EVENTS {
        events.pop_front();
    }
    events
}
fn event(events: &mut VecDeque<core::StudyEvent>, kind: &str, message: &str) {
    if events.len() == super::MAX_EVENTS {
        events.pop_front();
    }
    events.push_back(core::StudyEvent {
        at: chrono::Utc::now().to_rfc3339(),
        kind: kind.into(),
        message: message.into(),
    });
}
fn before_input(job: &Job, reason: core::TerminationReason, events: Value) -> Exit {
    // Keep unavailable science unavailable. This is a controller completion,
    // NOT a fake native outcome with manufactured study/input hashes.
    let mut progress = job.study.progress.clone();
    progress["elapsedSeconds"] = json!(job.elapsed_ms().max(0) as f64 / 1000.0);
    Exit::BeforeInput {
        reason,
        progress,
        events,
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_preparation<T, P, Publish, PF, Status, SF>(
    future: P,
    mut publish: Publish,
    mut status: Status,
    stop: &CancellationToken,
    token: &CancellationToken,
    available: &AtomicBool,
    deadline: tokio::time::Instant,
) -> (Result<T, JobError>, Option<Interruption>)
where
    P: Future<Output = Result<T, JobError>>,
    Publish: FnMut() -> PF,
    PF: Future<Output = Result<(), setups_db::DbError>>,
    Status: FnMut() -> SF,
    SF: Future<Output = Result<String, setups_db::DbError>>,
{
    tokio::pin!(future);
    let monitor_stop = CancellationToken::new();
    // At most one observation is in flight. Its DB wait must not suspend the
    // preparation future that may itself hold that observation's fence.
    let monitor = async {
        let mut polling = tokio::time::interval(super::POLL);
        polling.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut publishing = tokio::time::interval(Duration::from_secs(1));
        publishing.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { biased;
                _ = monitor_stop.cancelled() => return None,
                _ = publishing.tick() => {
                    match publish().await {
                        Ok(())=>{},
                        Err(error) if setups_db::continuous::recovery::is_transient(&error)=>{
                            available.store(false,Ordering::SeqCst);
                        }
                        Err(error)=>return Some(Interruption::Error(database(error))),
                    }
                }
                _ = polling.tick() => {
                    match status().await {
                        Ok(status) if status == "cancel_requested" => return Some(Interruption::Stop),
                        Ok(_) => {}, // Pause still waits for frozen input/genesis.
                        Err(error) if setups_db::continuous::recovery::is_transient(&error) => {
                            available.store(false, Ordering::SeqCst);
                        }
                        Err(error) => return Some(Interruption::Error(database(error))),
                    }
                }
            }
        }
    };
    tokio::pin!(monitor);
    let mut interruption = None;
    let mut monitor_joined = false;
    let result = loop {
        tokio::select! { biased;
            result = &mut future => break result,
            _ = stop.cancelled(), if interruption.is_none() => {
                interruption = Some(Interruption::Shutdown); token.cancel(); monitor_stop.cancel();
            }
            _ = tokio::time::sleep_until(deadline), if interruption.is_none() => {
                interruption = Some(Interruption::TimeBudget); token.cancel(); monitor_stop.cancel();
            }
            cause = &mut monitor, if !monitor_joined => {
                monitor_joined = true;
                if let Some(cause) = cause {
                    interruption = Some(cause); token.cancel();
                }
            }
        }
    };
    // Stop new observations, but finish any already-started fenced transaction
    // before preparation can return or terminal/pause settlement can begin.
    monitor_stop.cancel();
    if !monitor_joined {
        if let Some(cause) = monitor.await {
            if interruption.is_none() {
                interruption = Some(cause);
            }
        }
    }
    if stop.is_cancelled() {
        interruption = Some(Interruption::Shutdown);
    }
    (result, interruption)
}

#[allow(clippy::too_many_arguments)]
async fn prepare(
    pool: &PgPool,
    job: &Job,
    fallback: &OptimizationConfig,
    context: &Context,
    url: &str,
    key: &str,
    stop: &CancellationToken,
    available: &AtomicBool,
    deadline: tokio::time::Instant,
) -> Result<Preparation, JobError> {
    loop {
        if stop.is_cancelled() {
            return Ok(Preparation::Interrupted(Interruption::Shutdown));
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(Preparation::Interrupted(Interruption::TimeBudget));
        }
        let token = stop.child_token();
        let future = resistance::prepare_admitted(
            pool,
            job,
            fallback,
            context.scope(),
            context.limits,
            &context.archive_root,
            context.archive_limits,
            url,
            key,
            &token,
        );
        let (result, interruption) = drive_preparation(
            future,
            || async {
                let mut progress = job.study.progress.clone();
                progress["phase"] = json!(core::StudyPhase::Acquiring);
                progress["elapsedSeconds"] = json!(job.elapsed_ms().max(0) as f64 / 1000.0);
                storage::save_progress(pool, job, &progress, &json!(events(job))).await
            },
            || storage::status(pool, job),
            stop,
            &token,
            available,
            deadline,
        )
        .await;
        // Never drop a frozen/codec future on cancellation. It is now joined,
        // and even an input that won the race is released before returning.
        if stop.is_cancelled() {
            drop(result);
            return Ok(Preparation::Interrupted(Interruption::Shutdown));
        }
        if let Some(interruption) = interruption {
            drop(result);
            return Ok(Preparation::Interrupted(interruption));
        }
        match result {
            Ok(prepared) => return Ok(Preparation::Ready(prepared)),
            Err(error) if error.code == "persistence_unconfirmed" => {
                available.store(false, Ordering::SeqCst);
                tokio::select! { _ = stop.cancelled() => return Ok(Preparation::Interrupted(Interruption::Shutdown)), _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
                // Retry the same job/context. The fixed acquisition deadline
                // and guarded committed frozen input are not reset.
            }
            Err(error)
                if error.code == "frozen_input_cancelled"
                    || error.code == "manual_native_cancelled" =>
            {
                if storage::status(pool, job).await.map_err(database)? == "cancel_requested" {
                    return Ok(Preparation::Interrupted(Interruption::Stop));
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute(
    pool: &PgPool,
    job: &Job,
    url: &str,
    key: &str,
    fallback: &OptimizationConfig,
    stop: &CancellationToken,
    available: &AtomicBool,
    context: &Context,
) -> Result<Exit, JobError> {
    let config = super::config(job, fallback)?;
    let seconds = job.study.spec["maxSeconds"]
        .as_u64()
        .filter(|v| (1..=86400).contains(v))
        .ok_or_else(|| invalid("admitted native maxSeconds missing/invalid"))?;
    let remaining = (seconds * 1000).saturating_sub(job.elapsed_ms().max(0) as u64);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(remaining);
    let mut events = events(job);
    let mut prepared = match prepare(
        pool, job, fallback, context, url, key, stop, available, deadline,
    )
    .await?
    {
        Preparation::Ready(prepared) => prepared,
        Preparation::Interrupted(Interruption::Shutdown) => return Ok(Exit::Deferred),
        Preparation::Interrupted(Interruption::Stop) => {
            return settle_stop(pool, job, fallback, context, stop, available).await;
        }
        Preparation::Interrupted(Interruption::TimeBudget) => {
            // A resumed job may already own a committed incumbent. Export its
            // authenticated cursor without reacquiring frozen input or running
            // a new packet; only the controller-owned termination reason changes.
            match settle_stop(pool, job, fallback, context, stop, available).await? {
                Exit::Terminal { mut result, events } => {
                    result.outcome.reason = core::TerminationReason::TimeBudget;
                    result
                        .encode(&context.limits)
                        .map_err(|error| invalid(&error.to_string()))?;
                    return Ok(Exit::Terminal { result, events });
                }
                Exit::Deferred => return Ok(Exit::Deferred),
                Exit::BeforeInput { .. } => {}
                Exit::Paused => return Err(invalid("stopped settlement returned paused")),
            }
            return Ok(before_input(
                job,
                core::TerminationReason::TimeBudget,
                json!(events),
            ));
        }
        Preparation::Interrupted(Interruption::Error(error)) => return Err(error),
    };
    loop {
        let action = match prepared.before_packet(pool, job, &config.manual).await {
            Ok(action) => action,
            Err(error) if error.code == "persistence_unconfirmed" => {
                available.store(false, Ordering::SeqCst);
                tokio::select! { _ = stop.cancelled() => { drop(prepared); return Ok(Exit::Deferred); }, _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
                continue; // Same owner retains identical pending sequence/bytes.
            }
            Err(error) => return Err(error),
        };
        // Shutdown still tries to commit the joined packet/genesis once, but
        // does not turn a running job into a user-requested paused job.
        if stop.is_cancelled() && action != resistance::BoundaryAction::Stop {
            drop(prepared);
            return Ok(Exit::Deferred);
        }
        match action {
            resistance::BoundaryAction::Pause => {
                let progress = prepared.into_pause()?;
                event(
                    &mut events,
                    "paused",
                    "Native research paused after committed boundary and joined cleanup",
                );
                let events = json!(events);
                loop {
                    if stop.is_cancelled() {
                        return Ok(Exit::Deferred);
                    }
                    match storage::pause_ack(pool, job, &progress, &events).await {
                        Ok(true) => {
                            available.store(true, Ordering::SeqCst);
                            return Ok(Exit::Paused);
                        }
                        Ok(false) => {
                            return settle_stop(pool, job, fallback, context, stop, available)
                                .await;
                        }
                        Err(error) if setups_db::continuous::recovery::is_transient(&error) => {
                            available.store(false, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                        Err(error) => return Err(database(error)),
                    }
                }
            }
            resistance::BoundaryAction::Stop => {
                let result = prepared.into_stopped_result()?;
                return Ok(Exit::Terminal {
                    result,
                    events: json!(events),
                });
            }
            resistance::BoundaryAction::Continue => {}
        }
        let committed_progress = prepared.public_progress()?;
        // Only confirmed checkpoint counters/scores are public. ACK uncertainty
        // retains this owner; it must not silently restart acquisition/search.
        loop {
            match storage::save_progress(pool, job, &committed_progress, &json!(events)).await {
                Ok(()) => break,
                Err(error) if setups_db::continuous::recovery::is_transient(&error) => {
                    available.store(false, Ordering::SeqCst);
                    tokio::select! {_=stop.cancelled()=>{drop(prepared);return Ok(Exit::Deferred);},_=tokio::time::sleep(Duration::from_millis(500))=>{}}
                }
                Err(error) => return Err(database(error)),
            }
        }
        // Progress ACK retries may have waited while a user Pause/Stop arrived.
        // Re-enter the existing boundary, never start another packet on stale
        // control state. This does not re-commit an acknowledged checkpoint.
        match storage::status(pool, job).await {
            Ok(status) if status != "running" => continue,
            Ok(_) => {}
            Err(error) if setups_db::continuous::recovery::is_transient(&error) => {
                available.store(false, Ordering::SeqCst);
                continue;
            }
            Err(error) => return Err(database(error)),
        }
        // Pausing/shutdown does not cancel an admitted packet. Actual Stop
        // cancels cooperatively; ALWAYS await the joined worker before settlement.
        let cancel = Arc::new(core::CancelToken::new());
        let (sender, _receiver) = watch::channel(core::ResistanceNativeStudyProgress::default());
        let mut polling = tokio::time::interval(super::POLL);
        polling.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut publishing = tokio::time::interval(Duration::from_secs(1));
        publishing.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut failure = None;
        let mut stopped = false;
        let result = {
            let packet = prepared.run_packet(cancel.clone(), sender);
            tokio::pin!(packet);
            loop {
                tokio::select! {
                    result = &mut packet => break result,
                    _ = publishing.tick() => {
                        // The watch channel can contain a joined but not yet
                        // acknowledged packet. Publish no speculative science.
                        let mut progress=committed_progress.clone();
                        progress["elapsedSeconds"]=json!(job.elapsed_ms().max(0) as f64/1000.0);
                        match storage::save_progress(pool,job,&progress,&json!(events)).await {
                            Ok(())=>{},
                            Err(error) if setups_db::continuous::recovery::is_transient(&error)=>{available.store(false,Ordering::SeqCst);}
                            Err(error)=>{failure=Some(database(error));cancel.cancel();}
                        }
                    }
                    _ = polling.tick() => {
                        match storage::status(pool, job).await {
                            Ok(status) if status == "cancel_requested" => { stopped = true; cancel.cancel(); }
                            Ok(_) => {},
                            Err(error) if setups_db::continuous::recovery::is_transient(&error) => { available.store(false, Ordering::SeqCst); }
                            Err(error) => { failure = Some(database(error)); cancel.cancel(); }
                        }
                    }
                }
            }
        };
        if let Some(error) = failure {
            return Err(error);
        }
        match result {
            Ok(resistance::PacketExit::Finished(outcome)) => {
                let result = core::ResistanceNativeStudyResultV1::from_outcome(outcome);
                result
                    .encode(&context.limits)
                    .map_err(|error| invalid(&error.to_string()))?;
                // Owned native result survives cleanup; no frozen input/archive
                // handle escapes to a terminal persistence retry.
                drop(prepared);
                return Ok(Exit::Terminal {
                    result,
                    events: json!(events),
                });
            }
            Ok(resistance::PacketExit::CheckpointReady) => {}
            Err(error) if stopped && error.code == "manual_native_cancelled" => {
                drop(prepared);
                return settle_stop(pool, job, fallback, context, stop, available).await;
            }
            Err(error) => return Err(error),
        }
        // before_packet commits this exact pending checkpoint, including when
        // Pause/Stop arrives. It cannot admit another packet after an ACK loss.
    }
}

pub(super) async fn settle_stop(
    pool: &PgPool,
    job: &Job,
    fallback: &OptimizationConfig,
    context: &Context,
    stop: &CancellationToken,
    available: &AtomicBool,
) -> Result<Exit, JobError> {
    loop {
        match resistance::stopped_result(pool, job, fallback, context.scope(), context.limits).await
        {
            Ok(Some(result)) => {
                return Ok(Exit::Terminal {
                    result,
                    events: json!(events(job)),
                });
            }
            Ok(None) => {
                return Ok(before_input(
                    job,
                    core::TerminationReason::Cancelled,
                    json!(events(job)),
                ));
            }
            Err(error) if error.code == "persistence_unconfirmed" => {
                available.store(false, Ordering::SeqCst);
                tokio::select! { _ = stop.cancelled() => return Ok(Exit::Deferred), _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job() -> Job {
        let now = chrono::Utc::now();
        Job {
            study: setups_db::optimization::StudyRecord {
                id: 7,
                status: "running".into(),
                // Deliberately not a legacy StudyRequest. Shutdown/budget must
                // dispatch natively before the legacy decoder can reject it.
                spec: json!({"algorithmId":"resistance_short","maxSeconds":1}),
                progress: json!({"phase":"acquiring","evaluatedCandidates":0,
                    "scorableCandidates":0,"maxTrials":3,"elapsedSeconds":0.0,"bestScore":null}),
                result: None,
                error: None,
                created_at: now,
                updated_at: now,
                events: json!([]),
                origin: "manual".into(),
                owner_id: "native-manual-test".into(),
                continuous_generation_id: None,
                continuous_slot_id: None,
                manual_control: None,
            },
            epoch: 1,
            spent_ms: 0,
            segment_started_at: None,
            limits: None,
        }
    }

    fn context() -> Context {
        Context {
            instruments: vec![StudyInstrument {
                exchange: "venue".into(),
                category: "linear".into(),
                symbol: "TEST".into(),
            }],
            bounds: ResistanceSnapshotBounds {
                through_unix: 300,
                candles_from_unix: 0,
                candles_to_unix: 300,
                observation_cutoff: 300,
            },
            limits: ResistanceStudyLimits::default(),
            archive_root: std::env::temp_dir(),
            archive_limits: Default::default(),
        }
    }

    async fn closed_pool() -> PgPool {
        // Lazy then closed: tests cannot contact any DB, including an accidental
        // shared/default instance. Unexpected acquisition fails immediately.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
        pool.close().await;
        pool
    }

    #[tokio::test]
    async fn native_preparation_polls_fence_holder_while_progress_waits_and_joins_the_write() {
        let fence = tokio::sync::Mutex::new(());
        let progress_started = tokio::sync::Notify::new();
        let held = AtomicBool::new(false);
        let progress_waiting = AtomicBool::new(false);
        let committed = AtomicBool::new(false);
        let published = AtomicBool::new(false);
        let stop = CancellationToken::new();
        let token = stop.child_token();
        let available = AtomicBool::new(true);
        let prepare = async {
            let _guard = fence.lock().await;
            held.store(true, Ordering::SeqCst);
            progress_started.notified().await;
            assert!(progress_waiting.load(Ordering::SeqCst));
            committed.store(true, Ordering::SeqCst);
            Ok(())
        };
        let publish = || async {
            assert!(held.load(Ordering::SeqCst));
            assert!(
                fence.try_lock().is_err(),
                "progress must await the preparation fence"
            );
            progress_waiting.store(true, Ordering::SeqCst);
            progress_started.notify_one();
            let _guard = fence.lock().await;
            assert!(committed.load(Ordering::SeqCst));
            published.store(true, Ordering::SeqCst);
            Ok(())
        };
        let result = tokio::time::timeout(
            Duration::from_millis(250),
            drive_preparation(
                prepare,
                publish,
                || async { Ok("running".into()) },
                &stop,
                &token,
                &available,
                tokio::time::Instant::now() + Duration::from_secs(5),
            ),
        )
        .await;
        assert!(held.load(Ordering::SeqCst));
        assert!(progress_waiting.load(Ordering::SeqCst));
        let (prepared, interruption) =
            result.expect("inline progress wait stopped polling its fence holder");
        assert!(prepared.is_ok() && interruption.is_none());
        assert!(committed.load(Ordering::SeqCst));
        assert!(
            published.load(Ordering::SeqCst),
            "in-flight progress must be joined, not abandoned"
        );
    }

    #[tokio::test]
    async fn native_preparation_shutdown_deadline_and_stop_release_fences_before_return() {
        for mode in ["shutdown", "deadline", "stop", "status_wait"] {
            let fence = tokio::sync::Mutex::new(());
            let waiting = tokio::sync::Notify::new();
            let released = AtomicBool::new(false);
            let joined = AtomicBool::new(false);
            let stop = CancellationToken::new();
            let token = stop.child_token();
            let available = AtomicBool::new(true);
            let prepare = async {
                let guard = fence.lock().await;
                token.cancelled().await;
                drop(guard);
                released.store(true, Ordering::SeqCst);
                Err::<(), _>(invalid("joined preparation cancellation"))
            };
            let publish = || async {
                if mode == "shutdown" || mode == "deadline" {
                    assert!(fence.try_lock().is_err());
                    waiting.notify_one();
                    let _guard = fence.lock().await;
                    assert!(released.load(Ordering::SeqCst));
                    joined.store(true, Ordering::SeqCst);
                }
                Ok(())
            };
            let status = || async {
                if mode == "status_wait" {
                    assert!(fence.try_lock().is_err());
                    waiting.notify_one();
                    let _guard = fence.lock().await;
                    assert!(released.load(Ordering::SeqCst));
                    joined.store(true, Ordering::SeqCst);
                }
                if mode == "stop" {
                    waiting.notify_one();
                }
                Ok(if mode == "stop" {
                    "cancel_requested"
                } else {
                    "pausing"
                }
                .into())
            };
            let deadline = tokio::time::Instant::now()
                + if mode == "deadline" {
                    Duration::from_millis(30)
                } else {
                    Duration::from_secs(5)
                };
            let trigger = async {
                waiting.notified().await;
                if mode == "shutdown" || mode == "status_wait" {
                    stop.cancel();
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
                tokio::join!(
                    drive_preparation(
                        prepare, publish, status, &stop, &token, &available, deadline
                    ),
                    trigger
                )
            })
            .await
            .unwrap_or_else(|_| panic!("{mode} stopped polling preparation or interruption"));
            assert!(result.0.is_err());
            assert!(matches!(
                (mode, result.1),
                ("shutdown" | "status_wait", Some(Interruption::Shutdown))
                    | ("deadline", Some(Interruption::TimeBudget))
                    | ("stop", Some(Interruption::Stop))
            ));
            assert!(released.load(Ordering::SeqCst));
            if mode != "stop" {
                assert!(joined.load(Ordering::SeqCst));
            }
            assert!(available.load(Ordering::SeqCst));
            assert!(fence.try_lock().is_ok());
        }
    }

    #[tokio::test]
    async fn native_preparation_transient_monitor_errors_degrade_and_fatal_errors_join_cleanup() {
        for transient in [true, false] {
            let stop = CancellationToken::new();
            let token = stop.child_token();
            let available = AtomicBool::new(true);
            let observed = tokio::sync::Notify::new();
            let completed = AtomicBool::new(false);
            let prepare = async {
                if transient {
                    observed.notified().await;
                    assert!(!token.is_cancelled());
                    assert!(!available.load(Ordering::SeqCst));
                } else {
                    token.cancelled().await;
                }
                completed.store(true, Ordering::SeqCst);
                Ok(())
            };
            let publish = || async {
                Err(if transient {
                    setups_db::DbError::Sqlx(sqlx::Error::PoolTimedOut)
                } else {
                    setups_db::DbError::Json("execution epoch lost".into())
                })
            };
            let status = || async {
                assert!(!available.load(Ordering::SeqCst));
                observed.notify_one();
                Ok("running".into())
            };
            let (result, interruption) = tokio::time::timeout(
                Duration::from_secs(1),
                drive_preparation(
                    prepare,
                    publish,
                    status,
                    &stop,
                    &token,
                    &available,
                    tokio::time::Instant::now() + Duration::from_secs(5),
                ),
            )
            .await
            .expect("monitor errors must not abandon preparation");
            assert!(result.is_ok() && completed.load(Ordering::SeqCst));
            if transient {
                assert!(interruption.is_none());
                assert!(!available.load(Ordering::SeqCst));
            } else {
                assert!(matches!(interruption, Some(Interruption::Error(_))));
                assert!(token.is_cancelled());
            }
        }
    }

    #[tokio::test]
    async fn native_manual_orchestration_dispatches_before_legacy_decode_on_shutdown() {
        let pool = closed_pool().await;
        let stop = CancellationToken::new();
        stop.cancel();
        let available = AtomicBool::new(true);
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            super::super::execute_with_native(
                &pool,
                job(),
                "",
                "",
                &OptimizationConfig::default(),
                &stop,
                &available,
                Some(&context()),
            ),
        )
        .await
        .expect("native shutdown must not enter legacy terminal retries");
        assert!(matches!(result, Some(Ok(Exit::Deferred))));
        assert!(available.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn native_manual_orchestration_expired_budget_must_check_committed_state_before_empty_result()
     {
        let pool = closed_pool().await;
        let mut job = job();
        job.spent_ms = 1000;
        let stop = CancellationToken::new();
        let available = AtomicBool::new(true);
        let config = OptimizationConfig::default();
        let context = context();
        let future = super::super::execute_with_native(
            &pool,
            job,
            "",
            "",
            &config,
            &stop,
            &available,
            Some(&context),
        );
        tokio::pin!(future);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut future)
                .await
                .is_err(),
            "unconfirmed state read must not fabricate a no-incumbent completion"
        );
        assert!(!available.load(Ordering::SeqCst));
        stop.cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), future)
                .await
                .unwrap(),
            Some(Ok(Exit::Deferred))
        ));
    }

    #[test]
    fn native_manual_orchestration_scope_and_event_journal_stay_operation_owned() {
        let context = context();
        let scope = context.scope();
        assert!(std::ptr::eq(
            scope.instruments.as_ptr(),
            context.instruments.as_ptr()
        ));
        assert_eq!(scope.bounds.observation_cutoff, 300);
        let mut journal = VecDeque::new();
        for i in 0..super::super::MAX_EVENTS + 3 {
            event(&mut journal, "boundary", &i.to_string());
        }
        assert_eq!(journal.len(), super::super::MAX_EVENTS);
        assert_eq!(journal.front().unwrap().message, "3");
        assert_eq!(
            journal.back().unwrap().message,
            (super::super::MAX_EVENTS + 2).to_string()
        );
    }
}
