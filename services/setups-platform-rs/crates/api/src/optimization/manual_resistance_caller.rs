//! Actual manual caller integration. Public registry/admission stay unchanged.
//! The saved request/start own scope; no current live universe or caller clock.
use super::*;

fn invalid(message: impl std::fmt::Display) -> JobError {
    JobError::new("manual_native_caller_invalid", bounded_text(&message.to_string(),400))
}

pub(super) async fn execute(pool:&PgPool,job:&Job,url:&str,key:&str,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    run(pool,job,Some((url,key)),fallback,stop,available).await;
}
pub(super) async fn settle_stop(pool:&PgPool,job:&Job,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    run(pool,job,None,fallback,stop,available).await;
}

async fn context(pool:&PgPool,job:&Job,config:&OptimizationConfig)->Result<Option<native_orchestration::Context>,JobError> {
    if job.study.origin!="manual" || job.study.spec["algorithmId"]!="resistance_short" {
        return Err(invalid("native caller origin/algorithm mismatch"));
    }
    let admitted=super::super::manual_resistance_request::decode_admitted_manual_request(
        &serde_json::to_vec(&job.study.spec).map_err(invalid)?,config,config.manual_resistance_limits(),
    ).map_err(engine)?;
    // Read only bounded owner metadata, not a second checkpoint/snapshot clone.
    let row:Option<(Option<chrono::DateTime<chrono::Utc>>,bool)>=sqlx::query_as(
        "select execution_started_at,exists(select 1 from manual_runtime_artifacts a where a.study_id=s.id) from optimization_studies s where id=$1 and owner_id=$2 and origin='manual' and manual_execution_epoch=$3 and status in ('running','pausing','cancel_requested')",
    ).bind(job.study.id).bind(&job.study.owner_id).bind(job.epoch)
        .fetch_optional(pool).await.map_err(setups_db::DbError::from).map_err(database)?;
    let(start,has_artifact)=row.ok_or_else(||invalid("original native owner/fence missing"))?;
    let Some(start)=start else {
        if has_artifact {return Err(invalid("native artifact without original execution start"));}
        return Ok(None); // Queued Stop before the first claim, not a fake execution.
    };
    let cutoff=start.timestamp().div_euclid(60)*60;
    let bound=admitted.bind_execution(super::super::manual_resistance_request::ManualResistanceExecution{
        run_id:format!("manual/resistance/{}",job.study.id),started_at_unix_ms:start.timestamp_millis(),observation_cutoff:cutoff,
    }).map_err(engine)?;
    let spec=&bound.spec;
    let max_shift=spec.analytics_search.get("timeShiftMinutes").into_iter().flatten()
        .filter_map(Value::as_i64).chain(std::iter::once(spec.research.analytics.time_shift_minutes)).max().unwrap();
    let through=spec.options.to_unix.checked_sub(60).ok_or_else(||invalid("native signal bound overflow"))?;
    let candles_to=spec.research.horizon_minutes.checked_add(max_shift)
        .and_then(|n|n.checked_mul(60)).and_then(|n|through.checked_add(n))
        .ok_or_else(||invalid("native analytics bound overflow"))?.min(cutoff);
    // Detector still reads the complete canonical prefix. The independent OHLC
    // range covers every admitted entry/horizon, capped at the original C.
    Ok(Some(native_orchestration::Context{
        instruments:bound.instruments,
        bounds:snapshot::resistance::ResistanceSnapshotBounds{
            through_unix:through,candles_from_unix:spec.options.from_unix,
            candles_to_unix:candles_to,observation_cutoff:cutoff,
        },
        limits:bound.limits,archive_root:std::env::temp_dir(),archive_limits:Default::default(),
    }))
}

fn before_input(job:&Job,reason:TerminationReason,mut progress:Value)->Result<native_terminal::Projection,JobError> {
    if !matches!(reason,TerminationReason::Cancelled|TerminationReason::TimeBudget)
        || progress["evaluatedCandidates"].as_u64()!=Some(0)
        || progress["scorableCandidates"].as_u64()!=Some(0)
        || progress.get("bestScore")!=Some(&Value::Null)
    {return Err(invalid("input-free completion cannot contain committed science"));}
    progress["phase"]=json!(StudyPhase::Cleanup);
    progress["elapsedSeconds"]=json!(job.elapsed_ms().max(0) as f64/1000.0);
    // This is a versioned public controller envelope, not a manufactured native
    // outcome. No input/study hash, matrix, support or original ledger exists.
    let result=json!({"progress":progress,"best":null,"reason":reason,
        "nativeResultVersion":1,"nativeCompletion":"before_input"});
    Ok(native_terminal::Projection{status:if reason==TerminationReason::Cancelled{"cancelled"}else{"completed"},progress,result,archive:None})
}

async fn run(pool:&PgPool,job:&Job,endpoint:Option<(&str,&str)>,fallback:&OptimizationConfig,stop:&CancellationToken,available:&AtomicBool) {
    let outcome=loop {
        if stop.is_cancelled(){return;}
        let result=async {
            let config=config(job,fallback)?;
            let Some(context)=context(pool,job,&config).await? else {
                if endpoint.is_some(){return Err(invalid("claimed native execution has no original start"));}
                return Ok((native_orchestration::Exit::BeforeInput{reason:TerminationReason::Cancelled,
                    progress:job.study.progress.clone(),events:job.study.events.clone()},core::ResistanceStudyLimits::default()));
            };
            let result=if let Some((url,key))=endpoint {
                native_orchestration::execute(pool,job,url,key,fallback,stop,available,&context).await
            }else {
                native_orchestration::settle_stop(pool,job,fallback,&context,stop,available).await
            }?;
            Ok((result,context.limits))
        }.await;
        if result.as_ref().is_err_and(|e:&JobError|e.code=="persistence_unconfirmed") {
            available.store(false,Ordering::SeqCst);
            if !wait_for_storage_retry(stop).await {return;}
            continue;
        }
        break result;
    };
    let projected=match outcome {
        Ok((native_orchestration::Exit::Terminal{result,events},limits))=>native_terminal::project(job,result,&limits).map(|p|(p,events)),
        Ok((native_orchestration::Exit::BeforeInput{reason,progress,events},_))=>before_input(job,reason,progress).map(|p|(p,events)),
        Ok((native_orchestration::Exit::Paused|native_orchestration::Exit::Deferred,_))=>return,
        Err(error)=>Err(error),
    };
    let(projection,events)=match projected {
        Ok(values)=>values,
        Err(error)=>{fail(pool,job,error,stop,available).await;return;},
    };
    publish_with(pool,job,&projection,stop,available,||native_terminal::persist(pool,job,&projection,&events)).await;
}

// The write closure also permits isolated post-COMMIT ACK-loss validation of
// this exact production retry loop, without a process-wide fault-injection flag.
pub(super) async fn publish_with<W,F>(pool:&PgPool,job:&Job,projection:&native_terminal::Projection,stop:&CancellationToken,available:&AtomicBool,mut write:W)
where W:FnMut()->F,F:std::future::Future<Output=Result<(),JobError>> {
    // Drop all scientific owners before publication. Keep exactly this typed
    // projection/events through ACK retries; never call orchestration/project
    // again, update its elapsed clock, reacquire input or choose another pair.
    let failure = write_terminal(pool, job, stop, available, (), |()| {
        let pending = write();
        async move { ((), match pending.await {
            Ok(())=>TerminalStep::Committed { status: projection.status, has_archive: projection.archive.is_some() },
            Err(error) if error.message.contains("execution epoch lost")=>TerminalStep::Fenced,
            Err(error) if error.code=="persistence_unconfirmed"=>TerminalStep::Retry,
            Err(error)=>TerminalStep::Failed(error),
        }) }
    }).await;
    if let Some(error) = failure {
        fail(pool,job,error,stop,available).await;
    }
}

fn failure_log(id: i64, error: &JobError) -> String {
    use std::fmt::Write as _;

    let mut line = format!("manual native caller failed: id={id} code={} cause={}", error.code, bounded_text(&error.message, 400));
    if let Some(v) = error.manual_visit_failure.as_deref() {
        let stage = if v.in_original { "original" } else { "matrix" };
        let _ = write!(line, concat!(
            " visit_stage={} matrix_rows_started={} matrix_paid={} matrix_distinct={}",
            " original_rows_started={} original_paid={} original_distinct={} failed_window_paid={}"
        ), stage, v.matrix.rows_started, v.matrix.paid, v.matrix.distinct,
            v.original.rows_started, v.original.paid, v.original.distinct, v.failed_window_paid);
    }
    if let Some(budget) = error.manual_output_budget_failure.as_deref() {
        let _ = write!(line, concat!(
            " resource={} stage={} requested={} limit={} setups={} nonempty_vectors={}",
            " fixed_bytes={} reserved_slots={} slot_bytes={} heap_bytes={} accepted_bytes={} rejected_bytes={}"
        ), budget.resource, budget.stage, budget.requested, budget.limit, budget.emitted_setups,
            budget.nonempty_vectors, budget.fixed_overhead_bytes, budget.reserved_setup_slots,
            budget.setup_slot_bytes, budget.accepted_setup_heap_bytes, budget.accepted_prefix_budget_bytes,
            budget.pending_failed_charge_bytes);
    }
    line
}

async fn fail(pool:&PgPool,job:&Job,error:JobError,stop:&CancellationToken,available:&AtomicBool) {
    eprintln!("{}", failure_log(job.study.id, &error));
    // The claim's progress can be older than several committed packets. Never
    // overwrite confirmed public counters with that initial/stale projection.
    let(progress,events)=loop {
        if stop.is_cancelled(){return;}
        let latest:Result<Option<(Value,Value)>,setups_db::DbError>=sqlx::query_as(
            "select progress,events from optimization_studies where id=$1 and owner_id=$2 and manual_execution_epoch=$3 and status in ('running','pausing','cancel_requested')",
        ).bind(job.study.id).bind(&job.study.owner_id).bind(job.epoch).fetch_optional(pool).await.map_err(setups_db::DbError::from);
        match latest {
            Ok(Some(values))=>break values,
            Ok(None)=>return, // Already terminal or fenced: immutable history wins.
            Err(error) if setups_db::continuous::recovery::is_transient(&error)=>{
                available.store(false,Ordering::SeqCst);
                tokio::select!{_=stop.cancelled()=>return,_=tokio::time::sleep(Duration::from_millis(500))=>{}}
            }
            Err(error)=>{eprintln!("manual native failure metadata unavailable: id={} cause={}",job.study.id,bounded_text(&error.to_string(),400));available.store(false,Ordering::SeqCst);return;}
        }
    };
    super::terminal(pool,job,TerminalPayload{id:job.study.id,status:"failed",progress,result:None,archive:None,
        error:Some(json!({"code":error.code,"message":bounded_text(&error.message,400)})),events},stop,available).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_manual_visit_log_preserves_error_and_separates_passes() {
        let mut error = JobError::new("resource_limit", "original error");
        let original = failure_log(7, &error);
        error.manual_visit_failure = Some(Box::new(core::ResistanceManualVisitFailure {
            in_original: true,
            matrix: core::VisitPrefix { rows_started: 5, paid: 12, distinct: 7 },
            original: core::VisitPrefix { rows_started: 2, paid: 4, distinct: 3 },
            failed_window_paid: 1,
        }));
        let line = failure_log(7, &error);
        assert!(line.starts_with(&original));
        assert!(line.contains("visit_stage=original matrix_rows_started=5 matrix_paid=12 matrix_distinct=7"));
        assert!(line.ends_with("original_rows_started=2 original_paid=4 original_distinct=3 failed_window_paid=1"));
        assert_eq!(line.lines().count(), 1);
        assert_eq!(error.message, "original error");
    }

    #[test]
    fn native_manual_output_budget_log_is_single_line_and_correlated() {
        let mut error = JobError::new("resource_limit", "original\nerror");
        let original = failure_log(7, &error);
        assert_eq!(original, "manual native caller failed: id=7 code=resource_limit cause=original error");
        error.manual_output_budget_failure = Some(Box::new(core::ResistanceManualOutputBudgetFailure {
            resource: "output_bytes", stage: "output_bytes_initial", requested: 17, limit: 16,
            emitted_setups: 0, nonempty_vectors: 0, fixed_overhead_bytes: 17, used_setup_slots: 0,
            reserved_setup_slots: 0, setup_slot_bytes: 128, accepted_setup_heap_bytes: 0,
            accepted_prefix_budget_bytes: 0, pending_failed_charge_bytes: 17,
        }));
        let line = failure_log(7, &error);
        assert_eq!(line.lines().count(), 1);
        assert!(line.starts_with(&original));
        assert!(line.contains(" resource=output_bytes stage=output_bytes_initial requested=17 limit=16 "));
        assert!(line.ends_with(" accepted_bytes=0 rejected_bytes=17"));
        assert_eq!(error.message, "original\nerror");
    }

    fn job()->Job {
        let now=chrono::Utc::now();
        Job{
            study:setups_db::optimization::StudyRecord{
                id:7,status:"running".into(),origin:"manual".into(),owner_id:"native-caller-test".into(),
                spec:json!({"algorithmId":"resistance_short","maxTrials":3}),
                progress:json!({"phase":"acquiring","evaluatedCandidates":0,"scorableCandidates":0,"maxTrials":3,"elapsedSeconds":0.0,"bestScore":null}),
                result:None,error:None,events:json!([]),created_at:now,updated_at:now,
                continuous_generation_id:None,continuous_slot_id:None,manual_control:None,
            },epoch:1,spent_ms:0,segment_started_at:None,limits:None,
        }
    }

    #[test]
    fn native_manual_caller_input_free_completion_has_no_fabricated_science() {
        let job=job();
        for reason in [TerminationReason::Cancelled,TerminationReason::TimeBudget] {
            let projection=before_input(&job,reason,job.study.progress.clone()).unwrap();
            assert!(projection.archive.is_none());
            assert_eq!(projection.progress["phase"],"cleanup");
            assert_eq!(projection.result["best"],Value::Null);
            assert_eq!(projection.result["nativeCompletion"],"before_input");
            for key in ["nativeStudyHash","nativeInputHash","matrix","baseline","support","provenance"] {
                assert!(projection.result.get(key).is_none(),"unavailable science: {key}");
            }
        }
        let mut progress=job.study.progress.clone();progress["evaluatedCandidates"]=json!(1);
        assert!(before_input(&job,TerminationReason::Cancelled,progress).is_err());
        assert!(before_input(&job,TerminationReason::SpaceExhausted,job.study.progress.clone()).is_err());
    }

    #[tokio::test]
    async fn manual_registry_dispatches_fixture_execute_and_stop() {
        let pool=sqlx::postgres::PgPoolOptions::new().connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
        pool.close().await;
        let stop=CancellationToken::new();
        let available=AtomicBool::new(false);
        let config=OptimizationConfig::default();
        let mut job=job();
        job.study.spec["algorithmId"]=json!("manual-dispatch-fixture");
        super::super::execute(&pool,job.clone(),"fixture-url","fixture-key",&config,&stop,&available).await;
        assert!(available.load(Ordering::SeqCst));
        super::super::settle_stop(&pool,job,&config,&stop,&available).await;
        assert!(!available.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn native_manual_actual_caller_dispatches_before_legacy_parsing_on_shutdown() {
        let pool=sqlx::postgres::PgPoolOptions::new().connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
        pool.close().await;
        let stop=CancellationToken::new();stop.cancel();
        let available=AtomicBool::new(true);
        // This is the ACTUAL runtime caller and an intentionally non-legacy
        // spec, not the previously verified explicit opt-in test seam.
        tokio::time::timeout(Duration::from_secs(1),super::super::execute(
            &pool,job(),"","",&OptimizationConfig::default(),&stop,&available,
        )).await.expect("native shutdown must not enter legacy terminal retries");
        assert!(available.load(Ordering::SeqCst));
    }
}
