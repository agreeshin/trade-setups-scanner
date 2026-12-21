//! Resumable manual executor. The DB reservation owns the research lane; the
//! detached runtime lock only authorizes takeover. No browser owns this work.
use super::*;
use setups_db::optimization::manual::{self as storage,Job};
use setups_optimizer::{self as core,ManualSearchControl,ManualSearchExit,CheckpointAction};

// Select native execution before the legacy decoder. Public admission and
// registry capability gates are unchanged by this caller integration.
#[allow(dead_code)]
#[path = "manual_resistance_runtime.rs"]
pub(super) mod resistance;
#[cfg(test)]
pub(crate) use resistance::reader_checkpoints;

#[allow(dead_code)]
#[path = "manual_resistance_orchestration.rs"]
pub(super) mod native_orchestration;

#[path = "manual_resistance_terminal.rs"]
pub(super) mod native_terminal;

#[path = "manual_resistance_caller.rs"]
mod native_caller;

fn database(error:setups_db::DbError)->JobError {
    let code=if setups_db::continuous::recovery::is_transient(&error){"persistence_unconfirmed"}
        else if error.to_string().contains("resource_limit"){"resource_limit"}else{"manual_storage_invalid"};
    JobError::new(code,error.to_string())
}
fn engine(error:core::StudyError)->JobError {JobError::new(if matches!(error,core::StudyError::ResourceLimit{..}){"resource_limit"}else{"evaluation_failed"},error.to_string())}
fn config(job:&Job,fallback:&OptimizationConfig)->Result<OptimizationConfig,JobError> {
    let config=job.limits.clone().map(serde_json::from_value).transpose()
        .map_err(|e|JobError::new("manual_limits_incompatible",e.to_string()))?
        .unwrap_or_else(||fallback.clone());
    if job.study.spec["algorithmId"]=="resistance_short" {
        config.validate_manual_resistance_limits().map_err(|e|JobError::new("manual_limits_incompatible",e))?;
    }
    Ok(config)
}
fn identity(job:&Job,config:&OptimizationConfig)->Value {
    // Keep the legacy frozen identity independent of native manual opt-ins.
    let limits = if job.study.spec["algorithmId"]=="resistance_short" { json!(config) } else {
        json!(OptimizationConfig {
            manual_resistance_max_core_steps_per_trial: None,
            manual_resistance_max_committed_core_steps: None,
            manual_resistance_max_matrix_updates: None,
            manual_resistance_wave: None,
            ..config.clone()
        })
    };
    json!({"version":1,"ownerId":job.study.owner_id,"studyId":job.study.id,
        "specHash":setups_db::continuous::frozen::checksum(&serde_json::to_vec(&job.study.spec).expect("JSON spec")),
        "optimizerVersion":core::OPTIMIZER_VERSION,"checkpointVersion":core::MANUAL_CHECKPOINT_VERSION,
        "wordBits":usize::BITS,"codec":"framed-cbor-1","limits":limits})
}
fn archive(archive:Option<core::ManualOriginalArchive>)->Option<setups_db::study_display::ManualArchive> {
    archive.map(|archive|setups_db::study_display::ManualArchive{observation_cutoff:archive.observation_cutoff,
        tp_pct:archive.minutes.tp_pct,sl_pct:archive.minutes.sl_pct,kernel:archive.minutes.evaluator,model_daily:archive.minutes.model_daily,
        minutes:archive.minutes.points.into_iter().map(|p|setups_db::study_display::OriginalMinute{
            signal_close_unix:p.signal_close_unix,sum_r:p.sum_r,closed_count:p.closed_count,tp_count:p.tp_count,sl_count:p.sl_count,
        }).collect()})
}
enum Exit {Completed(StudyOutcome,Option<core::ManualOriginalArchive>),Suspended,Deferred}

const STORAGE_RETRY_DELAY: Duration = Duration::from_millis(500);
const TRIANGLE_PROGRESS_WRITE_TIMEOUT: Duration = Duration::from_millis(250);

async fn wait_for_storage_retry(stop: &CancellationToken) -> bool {
    tokio::select! {
        _ = stop.cancelled() => false,
        _ = tokio::time::sleep(STORAGE_RETRY_DELAY) => true,
    }
}

pub(super) fn remaining_budget(max_seconds: u64, elapsed_ms: i64) -> Duration {
    Duration::from_millis(max_seconds.saturating_mul(1000).saturating_sub(elapsed_ms.max(0) as u64))
}

#[test]
fn remaining_budget_counts_saved_elapsed_and_saturates_at_zero() {
    assert_eq!(remaining_budget(5, 1250), Duration::from_millis(3750));
    assert_eq!(remaining_budget(5, 5000), Duration::ZERO);
    assert_eq!(remaining_budget(5, 6000), Duration::ZERO);
}

fn study_format(job: &Job) -> Option<ManualStudyFormat> {
    job.study.spec["algorithmId"].as_str().and_then(manual_study_format)
}

pub(crate) enum ManualOperation<'a> {
    Execute { url: &'a str, key: &'a str },
    Stop,
}

type Execution<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>;
pub(crate) type ManualExecutor = for<'a> fn(
    &'a PgPool, Job, ManualOperation<'a>, &'a OptimizationConfig, &'a CancellationToken, &'a AtomicBool,
) -> Execution<'a>;

pub(crate) fn numeric<'a>(pool: &'a PgPool, job: Job, operation: ManualOperation<'a>, fallback: &'a OptimizationConfig, stop: &'a CancellationToken, available: &'a AtomicBool) -> Execution<'a> {
    Box::pin(async move {
        match operation {
            ManualOperation::Execute { url, key } => { let _ = execute_with_native(pool, job, url, key, fallback, stop, available, None).await; }
            ManualOperation::Stop => { let _ = settle_stop_with_native(pool, job, fallback, stop, available, None).await; }
        }
    })
}

pub(crate) fn resistance_executor<'a>(pool: &'a PgPool, job: Job, operation: ManualOperation<'a>, fallback: &'a OptimizationConfig, stop: &'a CancellationToken, available: &'a AtomicBool) -> Execution<'a> {
    Box::pin(async move {
        match operation {
            ManualOperation::Execute { url, key } => native_caller::execute(pool, &job, url, key, fallback, stop, available).await,
            ManualOperation::Stop => native_caller::settle_stop(pool, &job, fallback, stop, available).await,
        }
    })
}

fn executor(job: &Job) -> ManualExecutor {
    job.study.spec["algorithmId"].as_str().and_then(crate::controls::manual_executor).unwrap_or(numeric)
}

#[cfg(test)]
pub(crate) fn dispatch_fixture<'a>(pool: &'a PgPool, job: Job, operation: ManualOperation<'a>, _: &'a OptimizationConfig, stop: &'a CancellationToken, available: &'a AtomicBool) -> Execution<'a> {
    Box::pin(async move {
        assert!(matches!(operation, ManualOperation::Stop | ManualOperation::Execute { url: "fixture-url", key: "fixture-key" }));
        let execute = matches!(operation, ManualOperation::Execute { .. });
        if pool.is_closed() {
            available.store(execute, Ordering::SeqCst);
            return;
        }
        terminal(pool, &job, TerminalPayload {
            id: job.study.id, status: if execute { "completed" } else { "cancelled" },
            progress: job.study.progress.clone(), events: job.study.events.clone(),
            result: Some(json!({"fixture": "manual-registry", "best": null})), error: None, archive: None,
        }, stop, available).await;
    })
}

pub(super) async fn execute(pool:&PgPool,job:Job,url:&str,key:&str,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    executor(&job)(pool, job, ManualOperation::Execute { url, key }, fallback, stop, available).await;
}

// Explicit test/caller seam. The actual caller above owns trusted context and
// typed finalization; None continues to preserve the legacy executor below.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_with_native(pool:&PgPool,job:Job,url:&str,key:&str,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool,native:Option<&native_orchestration::Context>)->Option<Result<native_orchestration::Exit,JobError>> {
    if study_format(&job) == Some(ManualStudyFormat::ResistanceV1) && let Some(context)=native {
        return Some(native_orchestration::execute(pool,&job,url,key,fallback,stop,available,context).await);
    }
    let spec:Result<StudyRequest,_>=serde_json::from_value(job.study.spec.clone());
    let mut latest=Latest{progress:spec.as_ref().map(initial_progress).unwrap_or(StudyProgress{phase:StudyPhase::Acquiring,evaluated_candidates:0,scorable_candidates:0,max_trials:0,elapsed_seconds:0.0,best_score:None}),events:VecDeque::new()};
    latest.events=serde_json::from_value(job.study.events.clone()).unwrap_or_default();
    while latest.events.len()>MAX_EVENTS {latest.events.pop_front();}
    let outcome=match spec {
        Ok(spec)=>loop {
            let result=inner(pool,&job,spec.clone(),url,key,fallback,stop,&mut latest).await;
            if stop.is_cancelled() {break Ok(Exit::Deferred);}
            if result.as_ref().is_err_and(|error|error.code=="persistence_unconfirmed") {
                available.store(false,Ordering::SeqCst);
                tokio::time::sleep(STORAGE_RETRY_DELAY).await;continue;
            }
            break result;
        },
        Err(error)=>Err(JobError::new("invalid_persisted_spec",error.to_string())),
    };
    latest.progress.elapsed_seconds=job.elapsed_ms() as f64/1000.0;
    match outcome {
        Ok(Exit::Deferred)=>{},
        Ok(Exit::Suspended)=>{
            latest.event("paused","Исследование приостановлено; рабочая память освобождена");
            match confirm_pause(pool,&job,&json!(latest.progress),&json!(latest.events),stop,available,PauseRetryPolicy::Legacy).await {
                Ok(PauseConfirmation::Paused | PauseConfirmation::Deferred)=>{},
                Ok(PauseConfirmation::Lost)=>{ // Stop committed after the checkpoint but before pause ACK.
                    settle_stop(pool,job,fallback,stop,available).await;
                },
                Err(error)=>{
                    let payload=TerminalPayload{id:job.study.id,status:"failed",progress:json!(latest.progress),result:None,archive:None,error:Some(json!({"code":"manual_pause_invalid","message":bounded_text(&error.to_string(),400)})),events:json!(latest.events)};
                    terminal(pool,&job,payload,stop,available).await;
                },
            }
        },
        result=>{
            let(status,result,error,original)=match result {
                Ok(Exit::Completed(mut outcome,original))=>{
                    outcome.progress=latest.progress.clone();let status=if outcome.reason==TerminationReason::Cancelled{"cancelled"}else{"completed"};
                    latest.event(status,if status=="cancelled"{"Исследование остановлено; сохранён завершённый частичный результат"}else{"Исследование завершено"});
                    (status,Some(json!(outcome)),None,archive(original))
                },
                Err(error)=>{
                    latest.event("failed",&error.message);
                    ("failed",None,Some(json!({"code":error.code,"message":error.message})),None)
                },
                _=>unreachable!(),
            };
            terminal(pool,&job,TerminalPayload{id:job.study.id,status,progress:json!(latest.progress),result,error,archive:original,events:json!(latest.events)},stop,available).await;
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn inner(pool:&PgPool,job:&Job,spec:StudyRequest,url:&str,key:&str,fallback:&OptimizationConfig,stop:&CancellationToken,latest:&mut Latest)->Result<Exit,JobError> {
    let config=config(job,fallback)?;
    if setups_domain::triangles::manual_triangle_identity(&spec.algorithm_id).is_some() {
        return frozen_triangles(pool,job,&spec,&config,stop,latest,Some((url,key))).await;
    }
    let expected_identity=identity(job,&config);
    let mut existing=storage::artifact(pool,job,&config.manual).await.map_err(database)?;
    if existing.as_ref().is_some_and(|a|a.identity!=expected_identity) {return Err(JobError::new("manual_identity_incompatible","Private execution identity changed"));}
    let checkpoint=existing.as_mut().and_then(|a|a.checkpoint.take());
    let input=if let Some(snapshot)=existing.as_ref().and_then(|a|a.manifest.as_ref()) {
        match super::manual_frozen::load(pool,job,snapshot,config.max_snapshot_bytes,stop).await {
            Ok(input)=>input,
            Err(error) if error.code=="manual_snapshot_cancelled"=>return Ok(Exit::Suspended),
            Err(error)=>return Err(error),
        }
    }else {
        // Reserve checkpoint replacement headroom BEFORE any search can begin.
        storage::reserve(pool,job,&expected_identity,config.max_snapshot_bytes.saturating_mul(3),&config.manual).await.map_err(database)?;
        let remaining=remaining_budget(spec.max_seconds,job.elapsed_ms());
        if remaining.is_zero() {return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::TimeBudget),None));}
        let deadline=tokio::time::Instant::now()+remaining;
        let acquiring=snapshot::acquire(&spec,url,key,&config);tokio::pin!(acquiring);
        let input=loop {
            tokio::select!{biased;
                _=stop.cancelled()=>return Ok(Exit::Deferred),
                _=tokio::time::sleep_until(deadline)=>return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::TimeBudget),None)),
                result=&mut acquiring=>break result?,
                _=tokio::time::sleep(POLL)=>{
                    let status=storage::status(pool,job).await.map_err(database)?;
                    if status=="cancel_requested" {return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::Cancelled),None));}
                    // Pause waits for complete acquisition; it never silently
                    // replaces a committed snapshot with a later market read.
                    latest.progress.elapsed_seconds=job.elapsed_ms() as f64/1000.0;
                }
            }
        };
        let input=Arc::new(input);let cutoff=core::manual_forecast_observation_cutoff(&spec,&input).map_err(engine)?;
        if let Err(error)=super::manual_frozen::persist(pool,job,input.clone(),&expected_identity,cutoff,config.max_snapshot_bytes,&config.manual,stop).await {
            if error.code=="manual_snapshot_cancelled"{return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::Cancelled),None));}
            return Err(error);
        }
        Arc::try_unwrap(input).map_err(|_|JobError::new("manual_input_ownership","Frozen codec retained input after join"))?
    };
    latest.event("snapshot_ready","Неизменный снимок подтверждён; продолжение поиска");
    let cancel=Arc::new(CancelToken::new());let pause=Arc::new(CancelToken::new());
    let state=storage::status(pool,job).await.map_err(database)?;
    if state=="cancel_requested" {cancel.cancel();}else if state=="pausing" || stop.is_cancelled(){pause.cancel();}
    let remaining=remaining_budget(spec.max_seconds,job.elapsed_ms());
    let runtime=tokio::runtime::Handle::current();let db_pool=pool.clone();let db_job=job.clone();
    let callback_cancel=cancel.clone();let callback_pause=pause.clone();let cpu_cancel=cancel.clone();let cpu_pause=pause.clone();
    let limits=config.study_limits();let storage_limits=config.manual.clone();let max_checkpoint_bytes=config.manual.max_checkpoint_bytes as usize;
    let mut progress_state=latest.clone();let progress_job=job.clone();let(sender,receiver)=watch::channel(progress_state.clone());
    let shutdown=stop.clone();
    let mut cpu=tokio::task::spawn_blocking(move|| {
        let control=ManualSearchControl{cancel:&cpu_cancel,pause:&cpu_pause,remaining_budget:remaining,resume_checkpoint:checkpoint.as_deref(),max_checkpoint_bytes};
        let progress=move|update|{progress_state.merge(update,0.0);progress_state.progress.elapsed_seconds=progress_job.elapsed_ms() as f64/1000.0;sender.send_replace(progress_state.clone());};
        let checkpoint=|info: &core::ManualCheckpointInfo,bytes: &[u8]|{
                let saved=loop {
                    match runtime.block_on(storage::checkpoint(&db_pool,&db_job,info.sequence,bytes,&storage_limits)) {
                        Ok(status)=>break status,
                        Err(error) if setups_db::continuous::recovery::is_transient(&error)=>{
                            if shutdown.is_cancelled(){return Err(core::StudyError::Execution("manual_checkpoint_shutdown_deferred".into()));}
                            std::thread::sleep(Duration::from_millis(500));
                        },
                        Err(error)=>return Err(core::StudyError::Execution(format!("manual_checkpoint_persistence: {error}"))),
                    }
                };
                match saved.as_str(){"cancel_requested"=>callback_cancel.cancel(),"pausing"=>callback_pause.cancel(),_=>{}}
                Ok(if callback_pause.is_cancelled(){CheckpointAction::Suspend}else{CheckpointAction::Continue})
            };
        let admit = |wanted, bytes, deadline| crate::resources::ComputeBudget::process()
            .search_packet(wanted, bytes, deadline, || cpu_cancel.is_cancelled() || cpu_pause.is_cancelled());
        core::search_manual_budgeted(&spec,&input,&limits,control,progress,checkpoint,
            crate::controls::manual_numeric_module(&spec.algorithm_id), &admit)
    });
    let mut polling=tokio::time::interval(POLL);polling.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut persistence_error=None;
    let result=loop {
        tokio::select!{
            result=&mut cpu=>break result,
            _=polling.tick()=>{
                if stop.is_cancelled(){pause.cancel();}
                match storage::status(pool,job).await {
                    Ok(status) if status=="cancel_requested"=>cancel.cancel(),
                    Ok(status) if status=="pausing"=>pause.cancel(),
                    Ok(_)=>{},Err(error)=>{if !setups_db::continuous::recovery::is_transient(&error){persistence_error=Some(database(error));cancel.cancel();}},
                }
                *latest=receiver.borrow().clone();
                if persistence_error.is_none(){if let Err(error)=storage::save_progress_unfenced(pool,job,&json!(latest.progress),&json!(latest.events)).await {if !setups_db::continuous::recovery::is_transient(&error){persistence_error=Some(database(error));cancel.cancel();}}}
            }
        }
    };
    *latest=receiver.borrow().clone();
    if let Some(error)=persistence_error {return Err(error);}
    match result.map_err(|e|JobError::new("manual_worker_join",e.to_string()))?.map_err(engine)? {
        ManualSearchExit::Completed{outcome,original_archive}=>Ok(Exit::Completed(outcome,original_archive)),
        ManualSearchExit::Suspended(_)=>Ok(if stop.is_cancelled(){Exit::Deferred}else{Exit::Suspended}),
    }
}

async fn frozen_triangles(pool:&PgPool,job:&Job,spec:&StudyRequest,config:&OptimizationConfig,stop:&CancellationToken,latest:&mut Latest,source:Option<(&str,&str)>)->Result<Exit,JobError> {
    if job.limits.is_none() || !super::supported_triangle_version(spec) {
        return Err(JobError::new("manual_limits_incompatible","Expected pinned triangle configuration"));
    }
    if stop.is_cancelled(){return Ok(Exit::Deferred);}
    let state=storage::artifact(pool,job,&config.manual).await.map_err(database)?;
    let settling=job.study.status=="cancel_requested";
    if settling && state.as_ref().is_none_or(|a|a.checkpoint.is_none()) {
        return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::Cancelled),None));
    }
    // The full input cutoff need not equal the last observed outcome minute.
    let cutoff=if state.as_ref().is_some_and(|a|a.manifest.is_some()) {
        let state=state.unwrap();
        state.identity["cutoff"].as_i64().ok_or_else(||JobError::new("manual_frozen_input","Missing triangle cutoff"))?
    } else {
        // A Play claim has already committed an input and a checkpoint.
        if job.study.manual_control.as_ref().is_none_or(|control|control.revision!=1) {
            return Err(JobError::new("manual_frozen_input","Missing saved triangle input after Play"));
        }
        let (url,key)=source.ok_or_else(||JobError::new("manual_frozen_input","Missing triangle source"))?;
        if spec.instruments.len()>config.max_instruments || !config.manual.validate() {
            return Err(JobError::new("resource_limit","Triangle scope or storage limit"));
        }
        let start:chrono::DateTime<chrono::Utc>=sqlx::query_scalar("select execution_started_at from optimization_studies where id=$1 and owner_id=$2 and manual_execution_epoch=$3 and manual_execution_reserved and algorithm_id=spec->>'algorithmId' and spec=$4 and manual_limits=$5")
            .bind(job.study.id).bind(&job.study.owner_id).bind(job.epoch).bind(&job.study.spec).bind(&job.limits)
            .fetch_one(pool).await.map_err(setups_db::DbError::from).map_err(database)?;
        let closed=start.timestamp().div_euclid(60)*60;
        let cutoff=core::triangle_input_codec::acquisition_cutoff(spec,closed).map_err(engine)?;
        use super::manual_frozen::triangles as frozen;
        let mut expected=frozen::identity(job,spec,cutoff,config.max_snapshot_bytes,&config.manual)?;
        // An interrupted v2 reservation must keep its original codec.
        let directional=spec.algorithm_id!=setups_domain::triangles::TRIANGLES_IDENTITY.algorithm_id
            && state.as_ref().is_none_or(|a|a.identity["codec"]==storage::triangles::FRAME_CODEC);
        if directional { expected["codec"]=storage::triangles::FRAME_CODEC.into(); }
        if state.is_some_and(|a|job.epoch<=1 || a.identity!=expected || a.checkpoint.is_some() || a.observation_cutoff.is_some()) {
            return Err(JobError::new("manual_frozen_input","Incompatible unfinished triangle input"));
        }
        let deadline=tokio::time::Instant::now()+remaining_budget(spec.max_seconds,job.elapsed_ms());
        let (input,frames)={
            let acquiring=async {
                let input=snapshot::exact::acquire_scope(spec,cutoff,url,key,config.max_snapshot_bytes,stop).await?;
                let frames=if directional {
                    Some(snapshot::exact::acquire_study_frames(spec,&input.0,cutoff,url,key,config.max_snapshot_bytes,stop).await?)
                } else {None};
                Ok::<_,JobError>((input,frames))
            };
            tokio::pin!(acquiring);
            let mut poll=tokio::time::interval(POLL);
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;
                    _=stop.cancelled()=>return Ok(Exit::Deferred),
                    _=tokio::time::sleep_until(deadline)=>return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::TimeBudget),None)),
                    result=&mut acquiring=>break result?,
                    _=poll.tick()=>{
                        if storage::status(pool,job).await.map_err(database)?=="cancel_requested" {
                            return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::Cancelled),None));
                        }
                        latest.progress.elapsed_seconds=job.elapsed_ms() as f64/1000.;
                    }
                }
            }
        };
        // Move the sole input into the joined encoder before reloading the sealed stream.
        let persisted=match frames {
            Some(frames)=>frozen::persist_bundle(pool,job,input,frames,spec,config.max_snapshot_bytes,&config.manual,stop).await,
            None=>frozen::persist(pool,job,Arc::new(input),spec,config.max_snapshot_bytes,&config.manual,stop).await,
        };
        if let Err(e)=persisted {
            if e.code=="manual_snapshot_cancelled" {return Ok(Exit::Completed(empty_outcome(latest,TerminationReason::Cancelled),None));}
            return Err(e);
        }
        latest.event("snapshot_ready","Неизменный снимок подтверждён; продолжение поиска");
        cutoff
    };
    let compute=config.study_limits();
    let mut progress=latest.clone();
    let (sender,receiver)=watch::channel(progress.clone());
    let search=super::manual_frozen::triangles::search_claimed(pool,job,cutoff,&compute,&config.manual,stop,move|update| {
        progress.merge(update,0.0);
        sender.send_replace(progress.clone());
    });
    tokio::pin!(search);
    let mut progress_write:Option<tokio::task::JoinHandle<()>>=None;
    let result=loop {
        tokio::select! {
            result=&mut search=>break result,
            _=tokio::time::sleep(POLL), if !settling && !stop.is_cancelled()=>{
                *latest=receiver.borrow().clone();
                latest.progress.elapsed_seconds=job.elapsed_ms() as f64/1000.;
                // Keep the pinned search future being polled. A progress write
                // is non-critical and must never await the same owner lane inline.
                if progress_write.as_ref().is_none_or(|task| task.is_finished()) {
                    let pool=pool.clone();
                    let job=job.clone();
                    let progress=json!(latest.progress);
                    let events=json!(latest.events);
                    progress_write=Some(tokio::spawn(async move {
                        match tokio::time::timeout(TRIANGLE_PROGRESS_WRITE_TIMEOUT,storage::save_progress_unfenced(&pool,&job,&progress,&events)).await {
                            Ok(Ok(()))=>{},
                            Ok(Err(error))=>eprintln!("manual progress write failed: id={} {error}",job.study.id),
                            Err(_)=>eprintln!("manual progress write timed out: id={}",job.study.id),
                        }
                    }));
                }
            }
        }
    };
    if let Some(task)=progress_write {if let Err(error)=task.await {eprintln!("manual progress writer join failed: id={} {error}",job.study.id);}}
    if stop.is_cancelled(){return Ok(Exit::Deferred);}
    *latest=receiver.borrow().clone();
    match result {
        Err(e) if e.code=="manual_snapshot_cancelled" && !settling=>Ok(Exit::Suspended),
        Err(e)=>Err(e),
        Ok(Some(ManualSearchExit::Completed{outcome,original_archive}))=>{
            latest.progress=outcome.progress.clone();
            Ok(Exit::Completed(outcome,original_archive))
        }
        Ok(Some(ManualSearchExit::Suspended(info)))=>{latest.progress=info.progress;Ok(Exit::Suspended)}
        Ok(None)=>{
            let reason=if storage::status(pool,job).await.map_err(database)?=="cancel_requested" {TerminationReason::Cancelled}else{TerminationReason::TimeBudget};
            Ok(Exit::Completed(empty_outcome(latest,reason),None))
        }
    }
}

pub(super) async fn settle_one_stop(pool:&PgPool,config:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    match storage::pending_stop(pool).await {
        Ok(Some(job))=>settle_stop(pool,job,config,stop,available).await,
        Ok(None)=>{},Err(error)=>eprintln!("manual stopped-head lookup failed: {error}"),
    }
}
pub(super) async fn settle_stops(pool:&PgPool,config:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    while !stop.is_cancelled(){
        settle_one_stop(pool,config,stop,available).await;
        tokio::select!{_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_millis(250))=>{}}
    }
}
async fn settle_stop(pool:&PgPool,job:Job,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    executor(&job)(pool, job, ManualOperation::Stop, fallback, stop, available).await;
}

// Explicit opt-in settlement also dispatches BEFORE the v1 request/artifact
// reader. A caller receives native output and owns its fenced finalization.
pub(super) async fn settle_stop_with_native(pool:&PgPool,job:Job,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool,native:Option<&native_orchestration::Context>)->Option<Result<native_orchestration::Exit,JobError>> {
    if study_format(&job) == Some(ManualStudyFormat::ResistanceV1) && let Some(context)=native {
        return Some(native_orchestration::settle_stop(pool,&job,fallback,context,stop,available).await);
    }
    // The joined executor remains responsible when Stop beats pause ACK. In
    // that race its reservation is still true, so handing a transient read to
    // the non-reserved settlement scanner would permanently strand the lane.
    loop {
    let result=async {
        let config=config(&job,fallback)?;let spec:StudyRequest=serde_json::from_value(job.study.spec.clone()).map_err(|e|JobError::new("invalid_persisted_spec",e.to_string()))?;
        if setups_domain::triangles::manual_triangle_identity(&spec.algorithm_id).is_some() {
            let mut stopped=job.clone();
            stopped.study.status="cancel_requested".into();
            let mut latest=Latest{progress:initial_progress(&spec),events:VecDeque::new()};
            return match frozen_triangles(pool,&stopped,&spec,&config,stop,&mut latest,None).await? {
                Exit::Completed(outcome,archive)=>Ok((outcome,archive)),
                Exit::Deferred=>Err(JobError::new("persistence_unconfirmed","Shutdown during Stop")),
                Exit::Suspended=>Err(JobError::new("manual_stop_invalid","Unexpected suspension during Stop")),
            };
        }
        let state=storage::artifact(pool,&job,&config.manual).await.map_err(database)?;
        if let Some(state)=state {
            if state.identity!=identity(&job,&config){return Err(JobError::new("manual_identity_incompatible","Private identity changed"));}
            if let (Some(bytes),Some(manifest),Some(cutoff))=(state.checkpoint,state.manifest,state.observation_cutoff) {
                let limits=config.study_limits();let max=config.manual.max_checkpoint_bytes as usize;
                let module=crate::controls::manual_numeric_module(&spec.algorithm_id);
                return tokio::task::spawn_blocking(move||core::export_registered_manual_partial(&spec,core::ManualCheckpointIdentity{snapshot_hash:&manifest.snapshot_hash,captured_at:&manifest.captured_at,observation_cutoff:cutoff},&limits,&bytes,max,module))
                    .await.map_err(|e|JobError::new("manual_partial_join",e.to_string()))?.map_err(engine);
            }
        }
        let mut progress=initial_progress(&spec);progress.elapsed_seconds=job.elapsed_ms() as f64/1000.0;
        Ok((StudyOutcome{progress,best:None,reason:TerminationReason::Cancelled,baseline:None,invalid_proposals:0,detector_passes:0},None))
    }.await;
    let(status,result,error,archive)=match result {
        Ok((mut outcome,original))=>{outcome.progress.elapsed_seconds=job.elapsed_ms() as f64/1000.0;("cancelled",Some(json!(outcome)),None,archive(original))},
        Err(error) if error.code=="persistence_unconfirmed"=>{
            if stop.is_cancelled(){return None;}
            tokio::time::sleep(STORAGE_RETRY_DELAY).await;continue;
        },
        Err(error)=>("failed",None,Some(json!({"code":error.code,"message":error.message})),None),
    };
    let progress=result.as_ref().map(|v|v["progress"].clone()).unwrap_or_else(||job.study.progress.clone());
    terminal(pool,&job,TerminalPayload{id:job.study.id,status,progress,result,error,archive,events:job.study.events.clone()},stop,available).await;
    return None;
    }
}
enum PauseConfirmation { Paused, Lost, Deferred }
enum PauseRetryPolicy { Legacy, TransientOnly }

async fn confirm_pause(pool: &PgPool, job: &Job, progress: &Value, events: &Value, stop: &CancellationToken, available: &AtomicBool, policy: PauseRetryPolicy) -> Result<PauseConfirmation, setups_db::DbError> {
    let legacy = matches!(policy, PauseRetryPolicy::Legacy);
    loop {
        if !legacy && stop.is_cancelled() {
            return Ok(PauseConfirmation::Deferred);
        }
        match storage::pause_ack(pool, job, progress, events).await {
            Ok(true) => {
                available.store(true, Ordering::SeqCst);
                return Ok(PauseConfirmation::Paused);
            }
            Ok(false) => return Ok(PauseConfirmation::Lost),
            Err(error) => {
                let retry = setups_db::continuous::recovery::is_transient(&error)
                    || (legacy && matches!(error, setups_db::DbError::Sqlx(_)));
                if legacy {
                    available.store(false, Ordering::SeqCst);
                    if stop.is_cancelled() { return Ok(PauseConfirmation::Deferred); }
                }
                if !retry { return Err(error); }
                TerminalRetry::backoff(available).await;
            }
        }
    }
}

async fn terminal(pool:&PgPool,job:&Job,mut payload:TerminalPayload,stop:&CancellationToken,available:&AtomicBool) {
    if payload.result.as_ref().is_some_and(|v|serde_json::to_vec(v).map_or(true,|b|b.len()>8*1024*1024)){
        payload.status="failed";payload.result=None;payload.archive=None;payload.error=Some(json!({"code":"resource_limit","message":"Manual result exceeds byte cap"}));
    }
    let failure = write_terminal(pool, job, stop, available, (payload, 0u64), |(mut payload, mut attempt)| async move {
        let result=db::finish_fenced(pool,payload.id,Some(job.epoch),payload.status,&payload.progress,payload.result.as_ref(),payload.error.as_ref(),&payload.events,payload.archive.as_ref()).await;
        let step = match result {
            Ok(())=>TerminalStep::Committed { status: payload.status, has_archive: payload.archive.is_some() },
            Err(error)=>{
                if error.to_string().contains("execution epoch lost") { TerminalStep::Fenced }
                else if settle_archive_failure(&mut payload,&error) { TerminalStep::RetryNow }
                else {
                    if attempt.is_multiple_of(60){eprintln!("manual finalization retry: id={} attempt={} {error}",payload.id,attempt+1);}
                    attempt=attempt.saturating_add(1);
                    TerminalStep::Retry
                }
            }
        };
        ((payload, attempt), step)
    }).await;
    debug_assert!(failure.is_none(), "legacy terminal writes handle failures in place");
}

enum TerminalStep {
    Committed { status: &'static str, has_archive: bool },
    Retry,
    RetryNow,
    Fenced,
    Failed(JobError),
}

async fn write_terminal<S, F>(
    pool: &PgPool, job: &Job, stop: &CancellationToken, available: &AtomicBool,
    mut state: S, mut write: impl FnMut(S) -> F,
) -> Option<JobError>
where F: std::future::Future<Output = (S, TerminalStep)> {
    let mut retry = TerminalRetry::default();
    while retry.can_write(stop) {
        let (next, step) = write(state).await;
        state = next;
        match step {
            TerminalStep::Committed { status, has_archive } => {
                terminal_committed(pool, job, status, has_archive, available).await;
                return None;
            }
            TerminalStep::Retry => TerminalRetry::backoff(available).await,
            TerminalStep::RetryNow => continue,
            TerminalStep::Fenced => return None,
            TerminalStep::Failed(error) => return Some(error),
        }
    }
    None
}

#[derive(Default)]
struct TerminalRetry {
    shutdown_deadline: Option<tokio::time::Instant>,
}

impl TerminalRetry {
    fn can_write(&mut self, stop: &CancellationToken) -> bool {
        let now = tokio::time::Instant::now();
        if stop.is_cancelled() {
            self.shutdown_deadline.get_or_insert(now + Duration::from_secs(2));
        }
        self.shutdown_deadline.is_none_or(|deadline| now < deadline)
    }

    async fn backoff(available: &AtomicBool) {
        available.store(false, Ordering::SeqCst);
        tokio::time::sleep(STORAGE_RETRY_DELAY).await;
    }
}

async fn terminal_committed(pool: &PgPool, job: &Job, status: &str, has_archive: bool, available: &AtomicBool) {
    if status == "completed" && has_archive {
        initialize_presentation(pool, &job.study.owner_id, job.study.id).await;
    }
    available.store(true, Ordering::SeqCst);
}

async fn initialize_presentation(pool:&PgPool,owner:&str,id:i64) {
    let identity=sqlx::query_scalar::<_,String>("select md5(spec::text||coalesce(result::text,'null')) from optimization_studies where id=$1").bind(id).fetch_one(pool).await;
    if let Ok(identity)=identity && let Err(error)=crate::study_presentation::initialize_study(pool,owner,id,&identity).await {
        eprintln!("study_presentation event=manual_initial_deferred study_id={id} cause={error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_resistance_core_steps_preserve_pinned_and_legacy_identities() {
        let old_pin = json!({
            "cpu_threads":2,"batch_size":4,"max_snapshot_bytes":8_u64*1024*1024*1024,
            "max_working_bytes":268435456,"max_setups_per_candidate":100000,"max_instruments":1000,
            "max_request_bytes":262144,"max_domain_values":4096,"manual":storage::Limits::default(),
        });
        let old: OptimizationConfig = serde_json::from_value(old_pin.clone()).unwrap();
        let active = OptimizationConfig {
            manual_resistance_max_core_steps_per_trial: Some(300_000_000),
            manual_resistance_max_committed_core_steps: Some(2_700_000_000),
            manual_resistance_max_matrix_updates: Some(8_200_000),
            ..old.clone()
        };
        let now = chrono::Utc::now();
        let mut job = Job {
            study: db::StudyRecord {
                id: 136, origin: "manual".into(), owner_id: "fixture".into(), status: "running".into(),
                spec: json!({"algorithmId":"resistance_short"}), progress: json!({}),
                result: None, error: None, events: json!([]), created_at: now, updated_at: now,
                continuous_generation_id: None, continuous_slot_id: None, manual_control: None,
            },
            epoch: 1, spent_ms: 0, segment_started_at: None, limits: Some(old_pin.clone()),
        };
        let decoded = config(&job, &active).unwrap();
        assert_eq!(json!(decoded), old_pin);
        assert_eq!(decoded.manual_resistance_limits().research.max_matrix_updates, 1_000_000);
        assert_eq!(decoded.manual_resistance_limits().research.detector.max_core_steps, 5_000_000);
        assert_eq!(decoded.manual_resistance_limits().max_committed_core_steps, 100_000_000);
        assert_eq!(identity(&job, &decoded)["limits"], old_pin);
        assert_eq!(identity(&job, &decoded), identity(&job, &old));

        job.limits = None;
        let fresh = config(&job, &active).unwrap();
        assert_eq!(fresh.manual_resistance_limits().research.max_matrix_updates, 8_200_000);
        job.limits = Some(json!(fresh));
        let resumed = config(&job, &old).unwrap();
        assert_eq!(resumed.manual_resistance_limits().research.max_matrix_updates, 8_200_000);
        assert_eq!(resumed.manual_resistance_limits().research.detector.max_core_steps, 300_000_000);
        assert_eq!(resumed.manual_resistance_limits().max_committed_core_steps, 2_700_000_000);
        let native_identity = identity(&job, &resumed);
        assert_eq!(native_identity, identity(&job, &active));
        assert_eq!(native_identity["limits"], json!(active));
        assert_ne!(native_identity, identity(&job, &old));

        job.study.spec["algorithmId"] = json!("price_volume_spike");
        assert_eq!(identity(&job, &resumed), identity(&job, &old));
        assert_eq!(identity(&job, &resumed)["limits"], old_pin);

        job.study.spec["algorithmId"] = json!("resistance_short");
        for invalid in [0, 8_200_001] {
            job.limits.as_mut().unwrap()["manual_resistance_max_matrix_updates"] = json!(invalid);
            assert!(config(&job, &old).is_err());
        }
        job.limits = Some(json!(active));
        job.limits.as_mut().unwrap()["manual_resistance_max_committed_core_steps"] = json!(100_000_000);
        assert!(config(&job, &old).is_err());
    }
}
