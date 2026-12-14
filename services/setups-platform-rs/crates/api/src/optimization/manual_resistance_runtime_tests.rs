use super::*;
use setups_analytics::OhlcCandle;
use setups_optimizer::{
    ResistanceInputBar, ResistanceInstrumentInput, ResistanceSourceDescriptor, StudyInstrument,
};

fn uncommitted_fixture() -> Prepared {
    let bars: Vec<_> = (0..5)
        .map(|i| ResistanceInputBar {
            open_time_unix: i * 60,
            high: if i == 1 { "200" } else { "100" }.into(),
            low: if i == 1 { "1" } else { "100" }.into(),
            close: "100".into(),
        })
        .collect();
    let candles = bars
        .iter()
        .map(|b| OhlcCandle {
            open_time_unix: b.open_time_unix,
            open: 100.0,
            high: b.high.parse().unwrap(),
            low: b.low.parse().unwrap(),
            close: 100.0,
        })
        .collect();
    let input = core::ResistanceStudyInput {
        snapshot_hash: "native-original-hlc".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
        instruments: vec![ResistanceInstrumentInput {
            source: ResistanceSourceDescriptor {
                instrument: StudyInstrument {
                    exchange: "venue".into(),
                    category: "linear".into(),
                    symbol: "TEST".into(),
                },
                instrument_id: 7,
                source: "saved-canonical-1m-v1".into(),
                canonical_start_unix: 0,
                through_unix: 300,
                observation_cutoff: 300,
                read_epoch: "epoch-1".into(),
                read_revision: "3".into(),
            },
            bars,
            candles,
        }],
    };
    let spec=ResistanceNativeStudySpec{
        plan:core::ResistanceBatchPlan{base:serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":0,"requireDivergence":false,
            "pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},"imbalance":{"timeframes":["15m"],"minWidthPercent":10000},
            "divergenceTimeframes":["1m"],"divergence":{"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1}})).unwrap(),
            search:serde_json::from_value(json!({"minScore":[1,2,3]})).unwrap()},
        options:core::ResistanceBatchOptions{run_id:"manual/native/7".into(),from_unix:180,to_unix:300,
            bootstrap:serde_json::from_value(json!({"kind":"independent_replay","emission_floor":180})).unwrap()},
        research:core::ResistanceResearchSpec{analytics:core::AnalyticsParams{cluster_enabled:false,..Default::default()},setup_maturity:0.0,
            tp_levels:vec![1.0],sl_levels:vec![1.0],horizon_minutes:1,min_closed_per_cell:1,required_setup_count:0},
        objective:core::ResistanceResearchObjective{observation_cutoff:Some(300),..Default::default()},
        analytics_search:Default::default(),profile:core::ResistanceAdmittedFrequencyProfile{profile_id:"manual/frequency/0".into(),min_setups_per_day:0.0,duration_seconds:120,required_setup_count:Some(0)},
        seed:42,max_trials:3,packet_size:1,started_at_unix_ms:1000,deadline_unix_ms:61000,
    };
    Prepared {
        cpu_threads: 2,
        max_wave_bytes: 256 << 20,
        identity: json!({}),
        input_hash: String::new(),
        spec: Arc::new(spec),
        input: Arc::new(input),
        limits: ResistanceStudyLimits::default(),
        clock: ActiveClock {
            original_start_ms: 1000,
            spent_ms: 0,
            segment_started_at: None,
        },
        state: State::Ready(None),
        progress: Default::default(),
        archives: Some(
            core::ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default())
                .unwrap(),
        ),
        archive_stats: Default::default(),
    }
}

fn fixture() -> Prepared {
    let mut prepared = uncommitted_fixture().initialize().unwrap();
    assert_eq!(
        prepared.confirm(Ok("running".into())).unwrap(),
        BoundaryAction::Continue
    );
    prepared
}

fn winning_uncommitted() -> Prepared {
    let mut prepared=uncommitted_fixture();
    let input=Arc::get_mut(&mut prepared.input).unwrap();
    // Same proven detector warmup/data as resistance_research_tests: the tiny
    // five-minute controller fixture intentionally has no ready native signal.
    let data=&mut input.instruments[0];
    data.bars=(0..45).map(|i|core::ResistanceInputBar{open_time_unix:i*60,high:if i==1{"200"}else{"100"}.into(),low:if i==1{"1"}else{"100"}.into(),close:"100".into()}).collect();
    for (i,(close,high)) in [(99,99),(101,101),(103,103),(106,106),(108,108),(107,107),(107,109)].into_iter().enumerate(){
        data.bars.push(core::ResistanceInputBar{open_time_unix:(45+i as i64)*60,high:high.to_string(),low:close.to_string(),close:close.to_string()});
    }
    data.candles=data.bars.iter().map(|b|OhlcCandle{open_time_unix:b.open_time_unix,open:b.close.parse().unwrap(),high:b.high.parse().unwrap(),low:b.low.parse().unwrap(),close:b.close.parse().unwrap()}).collect();
    data.source.through_unix=3120;data.source.observation_cutoff=3120;
    let spec=Arc::get_mut(&mut prepared.spec).unwrap();
    spec.options.from_unix=2820;spec.options.to_unix=3120;
    spec.options.bootstrap=serde_json::from_value(json!({"kind":"independent_replay","emission_floor":2820})).unwrap();
    spec.profile.duration_seconds=300;spec.objective.observation_cutoff=Some(3120);spec.objective.min_mean_expectancy=100.0;
    prepared
}
fn native_request(prepared:&Prepared)->serde_json::Value {
    let s=&prepared.spec;
    json!({"algorithmId":"resistance_short","algorithmVersion":setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION,"direction":"short",
        "algorithmParams":s.plan.base,"algorithmSearch":s.plan.search,"analyticsParams":s.research.analytics,"analyticsSearch":{},
        "instruments":prepared.input.instruments.iter().map(|d|d.source.instrument.clone()).collect::<Vec<_>>(),"fromUnix":s.options.from_unix,"toUnix":s.options.to_unix,
        "setupMaturity":s.research.setup_maturity,"horizonMinutes":s.research.horizon_minutes,"tpLevels":s.research.tp_levels,"slLevels":s.research.sl_levels,
        "minClosedPerCell":s.research.min_closed_per_cell,"minSetupsPerDay":0,"seed":s.seed,"maxTrials":s.max_trials,"maxSeconds":60})
}

#[tokio::test]
async fn native_manual_original_is_kernel_captured_and_survives_committed_stop() {
    for mode in [core::TrendMode::Mean,core::TrendMode::Forecast,core::TrendMode::Blend] {
    let mut raw=winning_uncommitted();
    let spec=Arc::get_mut(&mut raw.spec).unwrap();spec.objective.trend_mode=mode;
    if mode!=core::TrendMode::Mean {spec.objective.forecast=Some(core::ForecastRecipe::engineering_baseline());spec.objective.min_forecast_expectancy=100.0;}
    let mut prepared=raw.initialize().unwrap();
    prepared.confirm(Ok("running".into())).unwrap();
    assert!(matches!(prepared.run_packet(Arc::new(core::CancelToken::new()),watch::channel(Default::default()).0).await.unwrap(),PacketExit::CheckpointReady));
    prepared.confirm(Ok("running".into())).unwrap();
    let State::Ready(Some(saved))=&prepared.state else{panic!("checkpoint required");};
    let bytes=saved.bytes.clone();let sha=saved.sha256.clone();let limits=prepared.limits;
    let result=prepared.into_stopped_result().unwrap();let best=result.outcome.best.as_ref().expect("fixture must have a genuine scorable native winner");
    let original=best.original.as_ref().expect("native winner must carry captured original outcomes");
    assert_eq!(original.kernel,core::RESISTANCE_MANUAL_ORIGINAL_KERNEL);
    assert!(!original.minutes.is_empty());assert!(!original.model_daily.is_empty());
    assert!(best.recommendation.is_none(),"negative/gate-failed numeric winner still retains its original ledger");
    let cell=best.matrix.iter().find(|c|c.tp_pct==original.tp_pct && c.sl_pct==original.sl_pct).unwrap();
    original.validate(cell,limits.max_retained_bytes).unwrap();
    assert_eq!(original.minutes.iter().map(|p|p.closed_count).sum::<u64>(),cell.closed_count as u64);
    let mut corrupt=original.clone();corrupt.minutes[0].sum_r+=1.0;assert!(corrupt.validate(cell,limits.max_retained_bytes).is_err());
    let saved=core::ResistanceStudyCheckpoint::decode(&bytes,&sha,&limits).unwrap();
    assert_eq!(saved.progress().committed_trials,1);
    let(encoded,checksum)=result.encode(&limits).unwrap();
    assert_eq!(core::ResistanceNativeStudyResultV1::decode(&encoded,&checksum,&limits).unwrap(),result);
    }
}

#[allow(dead_code)]
#[path = "../../../db/tests/resistance_manifest_support/mod.rs"]
mod native_terminal_fixture;

async fn actual_caller_fixture(pool:&sqlx::PgPool,owner:&str,config:&OptimizationConfig,freeze:bool)->(Job,Vec<StudyInstrument>,crate::optimization::snapshot::resistance::ResistanceSnapshotBounds) {
    let mut raw=winning_uncommitted();let request=native_request(&raw);
    let data=&mut Arc::get_mut(&mut raw.input).unwrap().instruments[0];
    // Independent expected bounds for the caller: last signal close is 3060,
    // its one-minute outcome can observe through the original C=3120.
    data.bars.retain(|b|b.open_time_unix<3060);
    data.candles.retain(|c|c.open_time_unix>=2820 && c.open_time_unix<3120);
    data.source.through_unix=3060;
    let input=raw.input.clone();drop(raw);
    let admitted=crate::optimization::manual_resistance_request::decode_admitted_manual_request(
        &serde_json::to_vec(&request).unwrap(),config,ResistanceStudyLimits::default(),
    ).unwrap();
    let spec=admitted.into_normalized_spec();
    let progress=json!({"phase":"acquiring","evaluatedCandidates":0,"scorableCandidates":0,"maxTrials":3,"elapsedSeconds":0.0,"bestScore":null});
    let setups_db::optimization::Admission::Created(created)=storage::create(pool,owner,"resistance_short",&spec,&progress,None,&config.manual).await.unwrap() else{panic!("native caller admission required");};
    let job=storage::claim(pool,Some(&json!(config))).await.unwrap().unwrap();assert_eq!(job.study.id,created.id);
    sqlx::query("update optimization_studies set execution_started_at=to_timestamp(3120) where id=$1").bind(job.study.id).execute(pool).await.unwrap();
    let instruments=vec![input.instruments[0].source.instrument.clone()];
    let bounds=crate::optimization::snapshot::resistance::ResistanceSnapshotBounds{through_unix:3060,candles_from_unix:2820,candles_to_unix:3120,observation_cutoff:3120};
    if freeze {
        let scope=frozen::Scope{instruments:&instruments,bounds};
        let bound=bind_admitted(pool,&job,config,scope,ResistanceStudyLimits::default()).await.unwrap();
        let mut base=identity(&job,config);base["nativeStudyVersion"]=json!(core::RESISTANCE_STUDY_VERSION);base["nativeStudySha256"]=json!(spec_hash(&bound.spec).unwrap());
        base["executionStartedAtUnixMs"]=json!(bound.spec.started_at_unix_ms);base["nativeDeadlineUnixMs"]=json!(bound.spec.deadline_unix_ms);
        let expected=frozen::bind_identity(&base,&scope).unwrap();
        frozen::persist(frozen::Owner::Manual{pool,job:&job,limits:&config.manual},&expected,&scope,input,bound.limits.research.detector.max_input_bytes,&CancellationToken::new()).await.unwrap();
    }
    (job,instruments,bounds)
}

#[tokio::test]
#[ignore = "Requires disposable resistance-manifest Unix-socket PG via TEST_DATABASE_URL"]
async fn private_native_manual_actual_caller_lifecycle_confirmed_progress_and_commit_ack() {
    native_terminal_fixture::isolated(|pool|async move {
        let mut config=OptimizationConfig::default();config.batch_size=1;
        let stop=CancellationToken::new();let available=std::sync::atomic::AtomicBool::new(true);
        // A small isolated trace observes real committed public rows, rather
        // than relying on timing a millisecond-sized native packet from polling.
        sqlx::raw_sql("create table native_caller_progress_trace(study_id bigint,progress jsonb,result_visible boolean,sequence bigint,status text);create table native_caller_failure_target(id bigint primary key);
            create function native_caller_trace() returns trigger language plpgsql as $$begin
              insert into native_caller_progress_trace values(new.id,new.progress,new.result is not null,(select checkpoint_sequence from manual_runtime_artifacts where study_id=new.id),new.status);return new;end$$;
            create trigger native_caller_trace after update of progress on optimization_studies for each row execute function native_caller_trace();
            create function native_caller_reject_progress() returns trigger language plpgsql as $$begin
              if exists(select 1 from native_caller_failure_target where id=new.id) and (new.progress->>'evaluatedCandidates')::integer=2 then raise exception 'injected_manual_progress_rejection';end if;return new;end$$;
            create trigger native_caller_reject_progress before update of progress on optimization_studies for each row execute function native_caller_reject_progress();")
            .execute(&pool).await.unwrap();

        let(job,_,_)=actual_caller_fixture(&pool,"native-actual-complete",&config,true).await;
        let original_spec:String=sqlx::query_scalar("select md5(spec::text) from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10),super::super::execute(&pool,job.clone(),"http://127.0.0.1:1","unused",&config,&stop,&available)).await.unwrap();
        let(status,result,progress):(String,serde_json::Value,serde_json::Value)=sqlx::query_as("select status,result,progress from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(status,"completed");assert_eq!(result["reason"],"trial_budget");assert!(result["best"].is_object());
        assert_eq!(progress["evaluatedCandidates"],3);assert_eq!(progress["phase"],"cleanup");
        assert_eq!(sqlx::query_scalar::<_,String>("select md5(spec::text) from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap(),original_spec);
        // The real actual caller already published the terminal native winner
        // and original archive. Viewing must use that saved pair/science and
        // must not make native post-study execution eligible or queue a job.
        let(saved_spec,saved_archive,identity):(serde_json::Value,serde_json::Value,String)=sqlx::query_as("select s.spec,o.source,md5(s.spec::text||coalesce(s.result::text,'null')) from optimization_studies s join study_manual_original_outcomes o on o.study_id=s.id and o.owner_id=s.owner_id where s.id=$1")
            .bind(job.study.id).fetch_one(&pool).await.unwrap();
        let frozen_before:(String,String,String)=sqlx::query_as("select md5(s.spec::text||coalesce(s.result::text,'null')),o.source_key,o.payload_sha256 from optimization_studies s join study_manual_original_outcomes o on o.study_id=s.id and o.owner_id=s.owner_id where s.id=$1")
            .bind(job.study.id).fetch_one(&pool).await.unwrap();
        let jobs_before:(i64,i64)=sqlx::query_as("select (select count(*) from study_actualizations),(select count(*) from replay_batches)").fetch_one(&pool).await.unwrap();
        let original_view=crate::study_actual::model::original_view(&pool,job.study.id,&job.study.owner_id).await.unwrap();
        assert_eq!(original_view.source_identity,identity);
        assert_eq!(original_view.tp_pct,saved_archive["tpPct"].as_f64().unwrap());
        assert_eq!(original_view.sl_pct,saved_archive["slPct"].as_f64().unwrap());
        assert_eq!(original_view.research_period_end_unix,saved_spec["toUnix"].as_i64());
        let selected=result["best"]["matrix"].as_array().unwrap().iter().find(|c|c["tpPct"]==saved_archive["tpPct"]&&c["slPct"]==saved_archive["slPct"]).unwrap();
        let selected_mean=selected["meanRiskExpectancy"].as_f64().or_else(||selected["riskExpectancy"].as_f64().filter(|_|original_view.objective.trend_mode.is_mean())).unwrap();
        let native_params: setups_domain::resistance::ResistanceShortParams=serde_json::from_value(result["best"]["params"].clone()).unwrap();
        assert_eq!(original_view.native_params.as_ref(),Some(&native_params));
        let artifact=original_view.artifact.as_ref().expect("supported mean fixture keeps original model ready");
        assert_eq!(artifact.source.provenance.observation_cutoff,saved_archive["observationCutoff"].as_i64().unwrap());
        assert_eq!(artifact.selected_cell.as_ref().unwrap().raw_r.as_ref(),Some(&selected_mean));
        let saved_weights=artifact.daily.as_ref().unwrap().iter().map(|p|json!({"dayStartUnix":p.day_start_unix,"rowCount":p.row_count,"tpCount":p.tp_count,"slCount":p.sl_count,"meanR":p.mean_r})).collect::<Vec<_>>();
        assert_eq!(json!(saved_weights),saved_archive["modelDaily"],"preserve exact native scientific weights, including non-closed rows");
        crate::study_presentation::initialize_study(&pool,&job.study.owner_id,job.study.id,&identity).await.unwrap();
        let presentation=setups_db::study_presentation::summary(&pool,&job.study.owner_id,job.study.id).await.unwrap();
        assert_eq!(presentation["status"],"available","{presentation}");
        assert_eq!(presentation["snapshot"]["source"],"initial");
        for field in ["tpPct","slPct","observationCutoff"] {assert_eq!(presentation["snapshot"][field],saved_archive[field]);}
        for field in ["closedCount","tpCount","slCount"] {assert_eq!(presentation["snapshot"][field],selected[field]);}
        assert_eq!(presentation["snapshot"]["meanR"].as_f64(),Some(selected_mean));
        assert_eq!(presentation["snapshot"]["selectedObjectiveR"],selected["riskExpectancy"]);
        assert_eq!(crate::study_actual::model::source(&pool,job.study.id,&job.study.owner_id,3180).await.unwrap_err(),"study_actual_native_refresh_unsupported");
        for zone in ["UTC","Europe/Moscow"] {
            let display=crate::study_actual::display::detail(&pool,&job.study.owner_id,job.study.id,zone).await.unwrap();
            assert_eq!(display["eligibility"],json!({"eligible":false,"reason":"study_actual_native_refresh_unsupported"}));
            assert_eq!(display["originalReport"]["display"]["historical"]["availability"]["status"],"available");
            assert_eq!(display["originalReport"]["projection"]["availability"]["status"],"available");
            assert_eq!(display["originalReport"]["originalEndpoint"]["meanR"]["value"].as_f64(),Some(selected_mean));
        }
        let frozen_after:(String,String,String)=sqlx::query_as("select md5(s.spec::text||coalesce(s.result::text,'null')),o.source_key,o.payload_sha256 from optimization_studies s join study_manual_original_outcomes o on o.study_id=s.id and o.owner_id=s.owner_id where s.id=$1")
            .bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(frozen_after,frozen_before,"original viewing never rewrites science/archive");
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from study_actualizations),(select count(*) from replay_batches)").fetch_one(&pool).await.unwrap(),jobs_before,"viewing does not queue native actual/replay");
        let trace:Vec<(serde_json::Value,bool,Option<i64>,String)>=sqlx::query_as("select progress,result_visible,sequence,status from native_caller_progress_trace where study_id=$1 order by ctid").bind(job.study.id).fetch_all(&pool).await.unwrap();
        assert!(trace.len()<32);let mut previous=0;
        for(p,visible,sequence,status)in &trace {
            let count=p["evaluatedCandidates"].as_u64().unwrap();assert!(count>=previous);previous=count;
            assert!(["acquiring","initial","sensitivity","refinement","cleanup"].contains(&p["phase"].as_str().unwrap()));
            assert!(p.get("bestScore").is_some());assert!(p["elapsedSeconds"].as_f64().unwrap()>=0.0);
            if status=="running" {assert!(!visible);assert!(count<=sequence.unwrap_or(0) as u64);}
        }
        assert!(trace.iter().any(|(p,_,_,_)|p["evaluatedCandidates"]==1));
        assert!(trace.iter().any(|(p,_,_,_)|p["evaluatedCandidates"]==2));
        let utc=setups_db::study_display::display_snapshot(&pool,&job.study.owner_id,job.study.id,"UTC",None,None,None).await.unwrap();
        let local=setups_db::study_display::display_snapshot(&pool,&job.study.owner_id,job.study.id,"Europe/Moscow",None,None,None).await.unwrap();
        assert_eq!(utc.original_fidelity.as_deref(),Some("native_original"));assert_eq!(utc.original_identity,local.original_identity);
        assert!(!utc.original_daily.is_empty());
        assert_eq!(utc.original_daily.iter().map(|d|d.closed_count).sum::<u64>(),local.original_daily.iter().map(|d|d.closed_count).sum::<u64>());

        // Actual caller handles Pause and same-ID Play with an exhausted active
        // budget. The immutable chunks are deliberately unreadable by name on
        // export: terminal cleanup can still cascade through their intact FK.
        for (owner, cancel, legacy) in [
            ("native-actual-pause", false, false),
            ("native-actual-old-budget", false, true),
            ("native-actual-paused-stop", true, false),
        ] {
        let mut config = config.clone();
        if legacy { config.manual_resistance_max_matrix_updates = None; }
        let auto_wave = Some((8, 512 << 20));
        let pinned_wave = if legacy { None } else { auto_wave };
        config.manual_resistance_wave = pinned_wave;
        let(job,instruments,bounds)=actual_caller_fixture(&pool,owner,&config,true).await;
        assert_eq!(job.limits, Some(json!(config)));
        let scope=frozen::Scope{instruments:&instruments,bounds};
        let mut prepared=prepare_admitted(&pool,&job,&config,scope,config.manual_resistance_limits(),&std::env::temp_dir(),Default::default(),"http://127.0.0.1:1","unused",&stop).await.unwrap();
        let deadline = prepared.spec.deadline_unix_ms;
        assert_eq!(prepared.before_packet(&pool,&job,&config.manual).await.unwrap(),BoundaryAction::Continue);
        assert!(matches!(prepared.run_packet(Arc::new(core::CancelToken::new()),watch::channel(Default::default()).0).await.unwrap(),PacketExit::CheckpointReady));
        assert_eq!(prepared.before_packet(&pool,&job,&config.manual).await.unwrap(),BoundaryAction::Continue);drop(prepared);
        let pin:serde_json::Value=sqlx::query_scalar("select identity from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        let revision:i64=sqlx::query_scalar("select manual_control_revision from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert!(matches!(storage::control(&pool,&job.study.owner_id,job.study.id,revision,false).await.unwrap(),storage::Control::Changed(_)));
        super::super::execute(&pool,job.clone(),"http://127.0.0.1:1","unused",&config,&stop,&available).await;
        let(status,progress):(String,serde_json::Value)=sqlx::query_as("select status,progress from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(status,"paused");assert_eq!(progress["evaluatedCandidates"],1);assert_eq!(progress["phase"],"initial");
        assert_eq!(sqlx::query_scalar::<_,serde_json::Value>("select identity from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap(),pin);
        let resumed=if cancel {
            storage::cancel(&pool,job.study.id).await.unwrap();None
        }else {
            sqlx::query("update optimization_studies set manual_spent_ms=60000 where id=$1").bind(job.study.id).execute(&pool).await.unwrap();
            assert!(matches!(storage::control(&pool,&job.study.owner_id,job.study.id,revision+1,true).await.unwrap(),storage::Control::Changed(_)));
            // A different server default must not replace the first claim's budget.
            config.manual_resistance_max_matrix_updates = if legacy { Some(8_200_000) } else { None };
            config.manual_resistance_wave = if legacy { auto_wave } else { None };
            let resumed=storage::claim(&pool,Some(&json!(config))).await.unwrap().unwrap();
            assert_eq!(resumed.study.id,job.study.id);
            assert!(resumed.epoch>job.epoch);
            assert_eq!(resumed.limits, job.limits);
            let saved = super::super::config(&resumed, &config).unwrap();
            assert_eq!(saved.manual_resistance_wave, pinned_wave);
            let bound = bind_admitted(&pool, &resumed, &saved, scope, saved.manual_resistance_limits()).await.unwrap();
            assert_eq!(bound.limits.research.max_matrix_updates, if legacy { 1_000_000 } else { 8_200_000 });
            assert_eq!(bound.spec.deadline_unix_ms, deadline);
            Some(resumed)
        };
        sqlx::raw_sql("alter table manual_frozen_chunks rename to held_manual_frozen_chunks").execute(&pool).await.unwrap();
        if let Some(resumed)=resumed {
            tokio::time::timeout(std::time::Duration::from_secs(10),super::super::execute(&pool,resumed,"http://127.0.0.1:1","unused",&config,&stop,&available)).await.unwrap();
        }else {
            tokio::time::timeout(std::time::Duration::from_secs(10),super::super::settle_one_stop(&pool,&config,&stop,&available)).await.unwrap();
        }
        sqlx::raw_sql("alter table held_manual_frozen_chunks rename to manual_frozen_chunks").execute(&pool).await.unwrap();
        let result:serde_json::Value=sqlx::query_scalar("select result from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(result["reason"],if cancel{"cancelled"}else{"time_budget"});assert_eq!(result["progress"]["evaluatedCandidates"],1);
        assert_eq!(result["best"]["partial"],cancel);
        assert_eq!(result["nativeInputHash"],pin["nativeInputSha256"]);assert!(result["best"].is_object());
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_manual_original_outcomes where study_id=$1 and owner_id=$2 and kernel='original-resistance-manual-close-1'")
            .bind(job.study.id).bind(&job.study.owner_id).fetch_one(&pool).await.unwrap(),1);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap(),0);
        }

        // Real writer commits first, then the injected transport outcome loses
        // its ACK. The same production publication loop retries identical bytes.
        let(job,instruments,bounds)=actual_caller_fixture(&pool,"native-actual-ack",&config,true).await;
        let scope=frozen::Scope{instruments:&instruments,bounds};
        let mut prepared=prepare_admitted(&pool,&job,&config,scope,ResistanceStudyLimits::default(),&std::env::temp_dir(),Default::default(),"http://127.0.0.1:1","unused",&stop).await.unwrap();
        prepared.before_packet(&pool,&job,&config.manual).await.unwrap();
        assert!(matches!(prepared.run_packet(Arc::new(core::CancelToken::new()),watch::channel(Default::default()).0).await.unwrap(),PacketExit::CheckpointReady));
        prepared.before_packet(&pool,&job,&config.manual).await.unwrap();
        let native=prepared.into_stopped_result().unwrap();
        let projection=super::super::native_terminal::project(&job,native,&ResistanceStudyLimits::default()).unwrap();
        let expected=serde_json::to_vec(&projection.result).unwrap();let events=json!([]);
        let attempts=&std::cell::Cell::new(0usize);let projection=&projection;let pool_ref=&pool;let job_ref=&job;let events=&events;let expected=&expected;
        super::super::native_caller::publish_with(&pool,&job,projection,&stop,&available,||{
            let attempt=attempts.get()+1;attempts.set(attempt);
            async move {
                assert_eq!(&serde_json::to_vec(&projection.result).unwrap(),expected);
                super::super::native_terminal::persist(pool_ref,job_ref,projection,events).await?;
                if attempt==1 {Err(JobError::new("persistence_unconfirmed","injected post-COMMIT ACK loss"))}else{Ok(())}
            }
        }).await;
        assert_eq!(attempts.get(),2);assert!(available.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_manual_original_outcomes where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap(),1);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap(),0);
        assert!(sqlx::query_scalar::<_,bool>("select result=$2::jsonb from optimization_studies where id=$1").bind(job.study.id).bind(&projection.result).fetch_one(&pool).await.unwrap());

        // A real progress-write rejection after packet two must not reset the
        // public count to the claim's original zero or invent a partial result.
        let(job,_,_)=actual_caller_fixture(&pool,"native-actual-failure",&config,true).await;
        sqlx::query("insert into native_caller_failure_target values($1)").bind(job.study.id).execute(&pool).await.unwrap();
        super::super::execute(&pool,job.clone(),"http://127.0.0.1:1","unused",&config,&stop,&available).await;
        let(status,progress,empty,error):(String,serde_json::Value,bool,serde_json::Value)=sqlx::query_as("select status,progress,result is null,error from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(status,"failed");assert_eq!(progress["evaluatedCandidates"],1);assert!(empty);
        assert_eq!(error["code"],"manual_storage_invalid");

        // No snapshot/checkpoint exists. Exhausted budget and a concurrent Stop
        // must publish only a controller envelope, never fabricated science.
        for cancel in [false,true] {
            let(mut job,_,_)=actual_caller_fixture(&pool,if cancel{"native-before-stop"}else{"native-before-budget"},&config,false).await;
            sqlx::query("update optimization_studies set manual_spent_ms=60000 where id=$1").bind(job.study.id).execute(&pool).await.unwrap();job.spent_ms=60000;
            if cancel {storage::cancel(&pool,job.study.id).await.unwrap();}
            super::super::execute(&pool,job.clone(),"http://127.0.0.1:1","unused",&config,&stop,&available).await;
            let(status,result):(String,serde_json::Value)=sqlx::query_as("select status,result from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
            assert_eq!(status,if cancel{"cancelled"}else{"completed"});assert_eq!(result["reason"],if cancel{"cancelled"}else{"time_budget"});
            assert_eq!(result["nativeCompletion"],"before_input");assert!(result["best"].is_null());assert!(result.get("nativeStudyHash").is_none());assert!(result.get("nativeInputHash").is_none());
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_manual_original_outcomes where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap(),0);
        }
    }).await;
}

#[tokio::test]
#[ignore = "Requires disposable resistance-manifest Unix-socket PG via TEST_DATABASE_URL"]
async fn private_native_manual_terminal_pause_resume_budget_stop_race_and_archive_atomicity() {
    native_terminal_fixture::isolated(|pool|async move {
        let config=OptimizationConfig::default();let limits=ResistanceStudyLimits::default();
        let raw=winning_uncommitted();let request=native_request(&raw);let input=raw.input.clone();drop(raw);
        let admitted=crate::optimization::manual_resistance_request::decode_admitted_manual_request(&serde_json::to_vec(&request).unwrap(),&config,limits).unwrap();
        let spec=admitted.into_normalized_spec();
        let setups_db::optimization::Admission::Created(created)=storage::create(&pool,"native-original-terminal-test","resistance_short",&spec,&json!({"phase":"acquiring"}),None,&config.manual).await.unwrap() else{panic!("native manual admission required");};
        let job=storage::claim(&pool,Some(&json!(config))).await.unwrap().unwrap();assert_eq!(job.study.id,created.id);
        let instruments=[input.instruments[0].source.instrument.clone()];
        let bounds=crate::optimization::snapshot::resistance::ResistanceSnapshotBounds{through_unix:3120,candles_from_unix:0,candles_to_unix:3120,observation_cutoff:3120};
        let scope=frozen::Scope{instruments:&instruments,bounds};
        let bound=bind_admitted(&pool,&job,&config,scope,limits).await.unwrap();
        let mut base=identity(&job,&config);base["nativeStudyVersion"]=json!(core::RESISTANCE_STUDY_VERSION);base["nativeStudySha256"]=json!(spec_hash(&bound.spec).unwrap());
        base["executionStartedAtUnixMs"]=json!(bound.spec.started_at_unix_ms);base["nativeDeadlineUnixMs"]=json!(bound.spec.deadline_unix_ms);
        let expected=frozen::bind_identity(&base,&scope).unwrap();let stop=CancellationToken::new();
        frozen::persist(frozen::Owner::Manual{pool:&pool,job:&job,limits:&config.manual},&expected,&scope,input.clone(),bound.limits.research.detector.max_input_bytes,&stop).await.unwrap();
        let mut prepared=prepare_admitted(&pool,&job,&config,scope,limits,&std::env::temp_dir(),Default::default(),"http://127.0.0.1:1","unused",&stop).await.unwrap();
        assert_eq!(prepared.before_packet(&pool,&job,&config.manual).await.unwrap(),BoundaryAction::Continue);
        assert!(matches!(prepared.run_packet(Arc::new(core::CancelToken::new()),watch::channel(Default::default()).0).await.unwrap(),PacketExit::CheckpointReady));
        assert_eq!(prepared.before_packet(&pool,&job,&config.manual).await.unwrap(),BoundaryAction::Continue);
        let revision:i64=sqlx::query_scalar("select manual_control_revision from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        let input_pin:String=sqlx::query_scalar("select identity->>'nativeInputSha256' from manual_runtime_artifacts where study_id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        let original_spec:String=sqlx::query_scalar("select md5(spec::text) from optimization_studies where id=$1").bind(job.study.id).fetch_one(&pool).await.unwrap();
        assert!(matches!(storage::control(&pool,&job.study.owner_id,job.study.id,revision,false).await.unwrap(),storage::Control::Changed(_)));
        assert_eq!(prepared.before_packet(&pool,&job,&config.manual).await.unwrap(),BoundaryAction::Pause);
        let progress=prepared.into_pause().unwrap();assert!(storage::pause_ack(&pool,&job,&progress,&json!([])).await.unwrap());
        // A persisted exhausted active budget must preserve the same committed
        // incumbent on Play, without decoding frozen chunks or HTTP acquisition.
        sqlx::query("update optimization_studies set manual_spent_ms=60000 where id=$1").bind(job.study.id).execute(&pool).await.unwrap();
        assert!(matches!(storage::control(&pool,&job.study.owner_id,job.study.id,revision+1,true).await.unwrap(),storage::Control::Changed(_)));
        let resumed=storage::claim(&pool,None).await.unwrap().unwrap();assert_eq!(resumed.study.id,job.study.id);assert!(resumed.epoch>job.epoch);
        let context=super::super::native_orchestration::Context{instruments:instruments.to_vec(),bounds,limits,archive_root:std::env::temp_dir(),archive_limits:Default::default()};
        let exit=super::super::native_orchestration::execute(&pool,&resumed,"http://127.0.0.1:1","unused",&config,&stop,&std::sync::atomic::AtomicBool::new(true),&context).await.unwrap();
        let super::super::native_orchestration::Exit::Terminal{result,events}=exit else{panic!("resumed budget must export committed native incumbent");};
        assert_eq!(result.outcome.reason,core::TerminationReason::TimeBudget);assert_eq!(result.outcome.progress.committed_trials,1);
        assert_eq!(result.outcome.input_hash,input_pin);
        let mut projection=super::super::native_terminal::project(&resumed,result,&bound.limits).unwrap();
        assert_eq!(projection.result["best"]["partial"],false);assert_eq!(projection.result["best"]["params"]["requireDivergence"],false);
        projection.archive.as_mut().unwrap().minutes[0].sum_r+=1.0;
        assert!(super::super::native_terminal::persist(&pool,&resumed,&projection,&events).await.is_err());
        assert_eq!(sqlx::query_scalar::<_,String>("select status from optimization_studies where id=$1").bind(resumed.study.id).fetch_one(&pool).await.unwrap(),"running");
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from manual_runtime_artifacts where study_id=$1").bind(resumed.study.id).fetch_one(&pool).await.unwrap(),1);
        projection.archive.as_mut().unwrap().minutes[0].sum_r-=1.0;
        let mut stale=resumed.clone();stale.epoch+=1;assert!(super::super::native_terminal::persist(&pool,&stale,&projection,&events).await.is_err());
        storage::cancel(&pool,resumed.study.id).await.unwrap();
        super::super::native_terminal::persist(&pool,&resumed,&projection,&events).await.unwrap();
        super::super::native_terminal::persist(&pool,&resumed,&projection,&events).await.unwrap();
        let mut conflicting=projection.result.clone();conflicting["best"]["score"]=json!(999);
        std::mem::swap(&mut projection.result,&mut conflicting);
        assert!(super::super::native_terminal::persist(&pool,&resumed,&projection,&events).await.is_err(),"uncertain ACK retry must verify the same immutable terminal payload");
        std::mem::swap(&mut projection.result,&mut conflicting);
        let stored:serde_json::Value=sqlx::query_scalar("select result from optimization_studies where id=$1").bind(resumed.study.id).fetch_one(&pool).await.unwrap();
        assert_eq!(stored["reason"],"cancelled");assert_eq!(stored["best"]["partial"],true);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_manual_original_outcomes where study_id=$1 and kernel='original-resistance-manual-close-1'").bind(resumed.study.id).fetch_one(&pool).await.unwrap(),1);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from manual_runtime_artifacts where study_id=$1").bind(resumed.study.id).fetch_one(&pool).await.unwrap(),0);
        assert_eq!(sqlx::query_scalar::<_,String>("select md5(spec::text) from optimization_studies where id=$1").bind(resumed.study.id).fetch_one(&pool).await.unwrap(),original_spec);
        let utc=setups_db::study_display::display_snapshot(&pool,&resumed.study.owner_id,resumed.study.id,"UTC",None,None,None).await.unwrap();
        let local=setups_db::study_display::display_snapshot(&pool,&resumed.study.owner_id,resumed.study.id,"Europe/Moscow",None,None,None).await.unwrap();
        assert_eq!(utc.original_fidelity.as_deref(),Some("native_original"));assert_eq!(utc.original_identity,local.original_identity);
        assert!(!utc.original_daily.is_empty());
        assert_eq!(utc.original_daily.iter().map(|d|d.closed_count).sum::<u64>(),local.original_daily.iter().map(|d|d.closed_count).sum::<u64>());
        assert_eq!(utc.original_daily.iter().map(|d|d.tp_count).sum::<u64>(),projection.archive.as_ref().unwrap().minutes.iter().map(|p|p.tp_count).sum::<u64>());
        assert_eq!(local.original_daily.iter().map(|d|d.sl_count).sum::<u64>(),projection.archive.as_ref().unwrap().minutes.iter().map(|p|p.sl_count).sum::<u64>());
    }).await;
}

#[tokio::test]
#[ignore = "requires four available compute slots and sufficient host RAM"]
async fn native_manual_four_reader_lease_preserves_checkpoint() {
    let mut reference = None;
    for (threads, mib, expected) in [(1, 128, 0), (2, 256, 2), (4, 128, 2), (4, 256, 4)] {
        let checkpoints = reader_checkpoints(threads, mib, &[expected], 3, 4).await;
        assert_eq!(reference.get_or_insert_with(|| checkpoints.clone()), &checkpoints);
    }
}

#[tokio::test]
#[ignore = "run alone with at least four compute slots and sufficient RAM"]
async fn short_distinct_keys_share_one_packet_budget() {
    let budget = crate::resources::ComputeBudget::process();
    let slots = budget.try_acquire(usize::MAX, 0, 0).unwrap().threads();
    assert!(slots >= 4);
    let mut reference = None;
    for (threads, occupied, expected) in [(1, 0, 0), (4, slots-1, 0), (4, slots-2, 2), (4, 0, 4)] {
        let mut prepared = uncommitted_fixture();
        let spec = Arc::get_mut(&mut prepared.spec).unwrap();
        spec.packet_size = 3;
        spec.max_trials = 5;
        spec.plan.search = serde_json::from_value(json!({"pivot.rightMinutes":[1,2,3,4,5]})).unwrap();
        prepared.cpu_threads = 1;
        let input = Arc::get_mut(&mut prepared.input).unwrap();
        for i in 1..4 {
            let mut row = input.instruments[0].clone();
            row.source.instrument_id += i;
            row.source.instrument.symbol.push_str(&i.to_string());
            input.instruments.push(row);
        }
        let mut prepared = prepared.initialize().unwrap();
        prepared.confirm(Ok("running".into())).unwrap();
        // The scheduler emits the baseline alone. Keep it serial so it cannot inflate widest_wave.
        prepared.run_packet(Arc::new(core::CancelToken::new()), watch::channel(Default::default()).0).await.unwrap();
        let baseline = prepared.archive_stats().builds;
        prepared.confirm(Ok("running".into())).unwrap();
        prepared.cpu_threads = threads;
        let competitor = (occupied > 0).then(|| budget.try_acquire(occupied, 0, 0).unwrap());
        prepared.run_packet(Arc::new(core::CancelToken::new()), watch::channel(Default::default()).0).await.unwrap();
        let stats = prepared.archive_stats();
        assert_eq!(stats.builds - baseline, 12, "three detector keys across four instruments");
        assert_eq!(stats.widest_wave, expected);
        assert_eq!(prepared.progress().native.committed_trials, 4);
        let State::AwaitingAck(pending) = &prepared.state else { panic!("missing packet checkpoint") };
        assert_eq!(pending.sequence, 2);
        // Waiting for durability must not retain the packet's compute slots.
        assert_eq!(budget.try_acquire(slots, 0, 0).unwrap().threads(), slots-occupied);
        drop(competitor);
        budget.assert_compute_released();
        assert_eq!(budget.try_acquire(slots, 0, 0).unwrap().threads(), slots);
        let saved = &pending.checkpoint;
        core::ResistanceStudyCheckpoint::decode(&saved.bytes, &saved.sha256, &prepared.limits).unwrap();
        let mut wire: serde_json::Value = serde_json::from_slice(&saved.bytes).unwrap();
        assert!(wire["progress"].as_object_mut().unwrap().remove("elapsed_ms").unwrap().is_u64());
        assert_eq!(reference.get_or_insert_with(|| wire.clone()), &wire);
    }
}

const MIXED_PROFILES: &[(usize, usize, &[usize])] = &[
    (1, 128, &[0]), (4, 128, &[2]), (4, 256, &[4]), (8, 512, &[4, 8]),
];

async fn check_reader_parity(mut reference: Option<serde_json::Value>) -> serde_json::Value {
    for &(threads, mib, expected) in MIXED_PROFILES {
        let expected = if threads == 8 && std::env::var("HISTORY_TEST_LARGE_CPU").as_deref() == Ok("1") {
            &[8][..]
        } else { expected };
        let wire = reader_checkpoints(threads, mib, expected, 1, 8).await.pop().unwrap();
        assert_eq!(reference.get_or_insert_with(|| wire.clone()), &wire);
    }
    reference.unwrap()
}

pub(crate) async fn reader_checkpoints(threads: usize, mib: usize, expected: &[usize], count: u64, instruments: i64) -> Vec<serde_json::Value> {
    let mut prepared = uncommitted_fixture();
    assert_eq!(prepared.spec.packet_size, 1);
    // The final trial returns Finished rather than a resumable checkpoint.
    if count == 3 {
        let spec = Arc::get_mut(&mut prepared.spec).unwrap();
        spec.max_trials = 4;
        spec.plan.search = serde_json::from_value(json!({"minScore":[1,2,3,4]})).unwrap();
    }
    prepared.cpu_threads = threads;
    prepared.max_wave_bytes = mib << 20;
    let input = Arc::get_mut(&mut prepared.input).unwrap();
    for i in 1..instruments {
        let mut row = input.instruments[0].clone();
        row.source.instrument_id += i;
        row.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(row);
    }
    let mut prepared = prepared.initialize().unwrap();
    let mut checkpoints = Vec::new();
    for sequence in 1..=count {
        prepared.confirm(Ok("running".into())).unwrap();
        prepared.run_packet(Arc::new(core::CancelToken::new()), watch::channel(Default::default()).0).await.unwrap();
        let width = prepared.archive_stats().widest_wave;
        assert!(expected.contains(&width), "expected {expected:?}, got {width}");
        if threads == 8 { eprintln!("SHORT adaptive width: {width}"); }
        let State::AwaitingAck(pending) = &prepared.state else { panic!("missing checkpoint") };
        assert_eq!(pending.sequence, sequence);
        assert_eq!(prepared.progress().native.committed_trials, sequence as usize);
        let saved = &pending.checkpoint;
        core::ResistanceStudyCheckpoint::decode(&saved.bytes, &saved.sha256, &prepared.limits).unwrap();
        let mut wire: serde_json::Value = serde_json::from_slice(&saved.bytes).unwrap();
        // The monotonic runtime is measured separately for each execution.
        assert!(wire["progress"].as_object_mut().unwrap().remove("elapsed_ms").unwrap().is_u64());
        checkpoints.push(wire);
    }
    checkpoints
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires disposable AGGREGATION_GAPS_TEST_DATABASE_URL, Node, flock and four CPU slots"]
async fn mixed_manual_history_checkpoint_parity() -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    use tokio::io::AsyncWriteExt;
    use tokio::time::{Duration, timeout};
    assert!(std::env::var_os("AGGREGATION_GAPS_TEST_DATABASE_URL").is_some());
    let baseline = check_reader_parity(None).await;
    let root = std::env::temp_dir().join(format!("mixed-{:x}", rand::random::<u128>()));
    std::fs::DirBuilder::new().mode(0o700).create(&root)?;
    let ready = tokio::net::UnixListener::bind(root.join("ready"))?;
    let pool = crate::resources::ComputeBudget::process();
    let stop = tokio_util::sync::CancellationToken::new();
    let server = pool.start_history_listener(Some(&root), true, stop.clone())?.unwrap();
    let concurrent = std::env::var("HISTORY_TEST_CONCURRENT").as_deref() == Ok("1");
    let mut command = tokio::process::Command::new("npm");
    if !concurrent { command.env("HISTORY_TEST_BARRIER", root.join("ready")); }
    else { command.env_remove("HISTORY_TEST_BARRIER"); }
    let mut node = command
        .args(["test", "--", "test/integration/aggregation-gaps.test.ts", "-t", "bounds a sparse gap page"])
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../market-data"))
        .env("HISTORY_DISPATCH_DIR", &root).env("HISTORY_TEST_MEMORY", "measured")
        .kill_on_drop(true).spawn()?;
    let result = timeout(Duration::from_secs(30), async {
        if concurrent {
            while pool.history_releases() == 0 {
                assert!(node.try_wait()?.is_none(), "history exited before first release");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let mut completed = 0;
            let mut confirmed = 0;
            while node.try_wait()?.is_none() {
                let before = pool.history_releases();
                check_reader_parity(Some(baseline.clone())).await;
                if pool.history_releases() > before { confirmed = completed; }
                completed += MIXED_PROFILES.len();
            }
            eprintln!("History releases: {}, SHORT packets between releases: at least {confirmed}", pool.history_releases());
            assert!(confirmed > 0);
        } else {
            let (mut page, _) = ready.accept().await?;
            pool.assert_manual_released(true);
            check_reader_parity(Some(baseline)).await;
            pool.assert_manual_released(true);
            page.write_all(b"R").await?;
            page.shutdown().await?;
        }
        let status = node.wait().await?;
        pool.assert_manual_released(false);
        Ok::<_, std::io::Error>(status)
    }).await;
    stop.cancel();
    server.await.unwrap();
    drop(ready);
    std::fs::remove_dir_all(root)?;
    assert!(result??.success());
    Ok(())
}

#[test]
fn native_manual_packet_work_counts_repeated_snapshots_once_across_trials() {
    let mut work = PacketWork::default();
    let snapshot = |core_steps, assessments, setups| core::ResistanceBatchProgress {
        core_steps, assessments, setups,
    };
    assert!(work.observe(4, snapshot(10, 3, 1)));
    assert!(!work.observe(4, snapshot(10, 3, 1)));
    assert!(work.observe(4, snapshot(15, 5, 2)));
    assert_eq!(work.total, snapshot(15, 5, 2));
    assert!(work.observe(5, snapshot(0, 2, 1)));
    assert_eq!(work.total, snapshot(15, 7, 3));
}

#[tokio::test]
async fn native_manual_packet_requires_same_checkpoint_ack_and_keeps_original_active_deadline() {
    let mut prepared = fixture();
    let hash = spec_hash(&prepared.spec).unwrap();
    let original_deadline = prepared.spec.deadline_unix_ms;
    let input = Arc::downgrade(&prepared.input);
    let (sender, receiver) = watch::channel(Default::default());
    assert!(matches!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender.clone())
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    assert_eq!(prepared.progress().native.committed_trials, 1);
    assert!(receiver.borrow().total.core_steps > 0);
    assert_eq!(prepared.progress().native.committed_packets, 1);
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("checkpoint required");
    };
    let bytes = pending.checkpoint.bytes.clone();
    let sha = pending.checkpoint.sha256.clone();
    let sequence = pending.sequence;
    assert_eq!(sequence, 1);
    assert_eq!(setups_db::continuous::frozen::checksum(&bytes), sha);
    assert_eq!(Arc::strong_count(&prepared.input), 1);
    let first = prepared.archive_stats();
    assert!(first.builds > 0);
    assert!(first.core_steps > 0);
    assert!(
        prepared
            .confirm(Err(JobError::new(
                "persistence_unconfirmed",
                "simulated COMMIT ACK loss"
            )))
            .is_err()
    );
    assert!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender.clone())
            .await
            .is_err()
    );
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("ACK loss must retain bytes");
    };
    assert_eq!(pending.sequence, sequence);
    assert_eq!(pending.checkpoint.bytes, bytes);
    assert_eq!(pending.checkpoint.sha256, sha);
    assert_eq!(
        prepared.confirm(Ok("running".into())).unwrap(),
        BoundaryAction::Continue
    );
    assert!(matches!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender.clone())
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    let second = prepared.archive_stats();
    assert_eq!(second.builds, first.builds);
    assert_eq!(second.core_steps, first.core_steps);
    assert!(second.hits > first.hits);
    assert_eq!(prepared.progress().native.committed_trials, 2);
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("second checkpoint required");
    };
    assert_eq!(pending.sequence, 2);
    let archived: serde_json::Value = serde_json::from_slice(&pending.checkpoint.bytes).unwrap();
    let mut cold = core::ResistanceColdStudyEvaluator {
        input: &prepared.input,
        limits: &prepared.limits.research,
    };
    let core::ResistanceNativeStudyExit::Suspended(reference) =
        core::run_resistance_study_with_evaluator(
            &prepared.spec,
            &prepared.input,
            &prepared.limits,
            &core::CancelToken::new(),
            None,
            Some(2),
            || 1000,
            &mut cold,
            |_| {},
        )
        .unwrap()
    else {
        panic!("reference packet boundary required");
    };
    let (reference, _) = reference.encode(&prepared.limits).unwrap();
    let reference: serde_json::Value = serde_json::from_slice(&reference).unwrap();
    let sequence = |value: &serde_json::Value| {
        value["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| json!([record["trial"], record["key"], record["coordinates"]]))
            .collect::<Vec<_>>()
    };
    assert_eq!(sequence(&archived), sequence(&reference));
    let directory = prepared.archives.as_ref().unwrap().directory().to_owned();
    assert_eq!(
        prepared.confirm(Ok("pausing".into())).unwrap(),
        BoundaryAction::Pause
    );
    assert!(!directory.exists());
    assert!(prepared.archives.is_none());
    assert_eq!(prepared.spec.deadline_unix_ms, original_deadline);
    assert_eq!(spec_hash(&prepared.spec).unwrap(), hash);
    // User-paused/queued wall time is not added. The original virtual deadline
    // remains fixed; consuming the remaining active budget does not reset it.
    assert_eq!(prepared.clock.now(), 1000);
    // A resumed operation reconstructs performance-only files, not science.
    let State::Ready(checkpoint) = std::mem::replace(&mut prepared.state, State::Finished) else {
        panic!("confirmed checkpoint required");
    };
    let mut resumed = fixture();
    resumed.state = State::Ready(checkpoint);
    resumed.clock.spent_ms = 60000;
    let resumed_directory = resumed.archives.as_ref().unwrap().directory().to_owned();
    let PacketExit::Finished(outcome) = resumed
        .run_packet(Arc::new(core::CancelToken::new()), sender)
        .await
        .unwrap()
    else {
        panic!("budget completion expected");
    };
    assert_eq!(outcome.reason, core::TerminationReason::TimeBudget);
    assert_eq!(outcome.progress.committed_trials, 2);
    assert!(outcome.baseline.is_some());
    assert_eq!(resumed.spec.deadline_unix_ms, original_deadline);
    assert!(!resumed_directory.exists());
    assert_eq!(
        serde_json::to_value(resumed.progress()).unwrap()["phase"],
        "finished"
    );
    drop(prepared);
    assert!(input.upgrade().is_none());
    let abandoned = fixture();
    let directory = abandoned.archives.as_ref().unwrap().directory().to_owned();
    drop(abandoned);
    assert!(!directory.exists());
    let mut cancelled = fixture();
    let directory = cancelled.archives.as_ref().unwrap().directory().to_owned();
    let cancel = Arc::new(core::CancelToken::new());
    cancel.cancel();
    let (updates, observed) = watch::channel(*receiver.borrow());
    assert!(
        cancelled
            .run_packet(cancel, updates)
            .await
            .is_err()
    );
    assert_eq!(observed.borrow().total, core::ResistanceBatchProgress::default());
    assert_eq!(cancelled.progress().native.committed_trials, 0);
    assert!(!directory.exists());
    let mut failed = fixture();
    failed.limits.max_checkpoint_bytes = 1;
    let directory = failed.archives.as_ref().unwrap().directory().to_owned();
    assert!(
        failed
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .is_err()
    );
    assert!(!directory.exists());
}

#[tokio::test]
async fn native_manual_genesis_blocks_cpu_and_retains_zero_cursor_through_ack_loss_and_pause() {
    let mut prepared = uncommitted_fixture().initialize().unwrap();
    let input = Arc::downgrade(&prepared.input);
    let directory = prepared.archives.as_ref().unwrap().directory().to_owned();
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("genesis pending");
    };
    assert_eq!(pending.sequence, 0);
    let bytes = pending.checkpoint.bytes.clone();
    let sha = pending.checkpoint.sha256.clone();
    let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(wire["ledger"], json!([]));
    assert_eq!(prepared.archive_stats().builds, 0);
    assert!(
        prepared
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .is_err()
    );
    assert!(
        prepared
            .confirm(Err(JobError::new("persistence_unconfirmed", "ACK lost")))
            .is_err()
    );
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("same genesis pending");
    };
    assert_eq!(pending.checkpoint.bytes, bytes);
    assert_eq!(pending.checkpoint.sha256, sha);
    assert_eq!(
        prepared.confirm(Ok("pausing".into())).unwrap(),
        BoundaryAction::Pause
    );
    assert!(!directory.exists());
    let progress = prepared.into_pause().unwrap();
    assert_eq!(progress["evaluatedCandidates"], 0);
    assert_eq!(progress["bestScore"], serde_json::Value::Null);
    assert!(input.upgrade().is_none());
}
#[tokio::test]
async fn native_manual_stop_exports_only_committed_partial_and_releases_input() {
    let mut prepared = fixture();
    let input = Arc::downgrade(&prepared.input);
    let directory = prepared.archives.as_ref().unwrap().directory().to_owned();
    let (sender, _) = watch::channel(Default::default());
    assert!(matches!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender)
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    assert_eq!(
        prepared.confirm(Ok("cancel_requested".into())).unwrap(),
        BoundaryAction::Stop
    );
    let hash = prepared.input_hash.clone();
    let steps = prepared.progress.committed_core_steps;
    let result = prepared.into_stopped_result().unwrap();
    assert_eq!(result.outcome.reason, core::TerminationReason::Cancelled);
    assert_eq!(
        result.outcome.failure_policy,
        core::ResistanceStudyFailurePolicy::FailFast
    );
    assert_eq!(result.outcome.input_hash, hash);
    assert_eq!(result.outcome.progress.committed_trials, 1);
    assert_eq!(result.outcome.progress.committed_core_steps, steps);
    assert!(result.outcome.baseline.is_some());
    assert!(!directory.exists());
    assert!(input.upgrade().is_none());
    let limits = ResistanceStudyLimits::default();
    let (bytes, sha) = result.encode(&limits).unwrap();
    assert_eq!(
        core::ResistanceNativeStudyResultV1::decode(&bytes, &sha, &limits).unwrap(),
        result
    );
}
#[tokio::test]
async fn native_manual_resume_restores_progress_before_cpu_and_checks_independent_input_pin() {
    let mut first = fixture();
    assert!(matches!(
        first
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    first.confirm(Ok("running".into())).unwrap();
    let State::Ready(Some(saved)) = &first.state else {
        panic!("committed cursor");
    };
    let bytes = saved.bytes.clone();
    let sha = saved.sha256.clone();
    let identity = first.identity.clone();
    let hash = first.input_hash.clone();
    let deadline = first.spec.deadline_unix_ms;
    drop(first);
    let mut resumed = uncommitted_fixture();
    resumed.identity = identity.clone();
    resumed.state = State::Ready(Some(VerifiedCheckpoint {
        bytes: bytes.clone(),
        sha256: sha.clone(),
    }));
    let mut resumed = resumed.initialize().unwrap();
    assert_eq!(resumed.progress.committed_trials, 1);
    assert_eq!(resumed.input_hash, hash);
    assert_eq!(resumed.spec.deadline_unix_ms, deadline);
    assert_eq!(resumed.archive_stats().builds, 0);
    assert!(matches!(
        resumed
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    let State::AwaitingAck(pending) = &resumed.state else {
        panic!("second packet pending");
    };
    assert_eq!(pending.sequence, 2);
    let mut wrong = uncommitted_fixture();
    wrong.identity = identity;
    wrong.identity["nativeInputSha256"] = json!("0".repeat(64));
    wrong.state = State::Ready(Some(VerifiedCheckpoint { bytes, sha256: sha }));
    assert!(wrong.initialize().is_err());
}
#[test]
fn native_manual_server_binding_uses_original_clock_study_id_and_exact_scope() {
    let prepared = uncommitted_fixture();
    let instruments = prepared
        .input
        .instruments
        .iter()
        .map(|i| i.source.instrument.clone())
        .collect::<Vec<_>>();
    let scope = frozen::Scope {
        instruments: &instruments,
        bounds: crate::optimization::snapshot::resistance::ResistanceSnapshotBounds {
            through_unix: 300,
            candles_from_unix: 0,
            candles_to_unix: 300,
            observation_cutoff: 300,
        },
    };
    let request = json!({"algorithmId":"resistance_short","algorithmVersion":"1.0.0","direction":"short",
        "algorithmParams":prepared.spec.plan.base,"algorithmSearch":prepared.spec.plan.search,
        "analyticsParams":prepared.spec.research.analytics,"analyticsSearch":{},"instruments":instruments,
        "fromUnix":180,"toUnix":300,"setupMaturity":0,"horizonMinutes":1,"tpLevels":[1],"slLevels":[1],
        "minClosedPerCell":1,"minSetupsPerDay":0,"seed":42,"maxTrials":3,"maxSeconds":60});
    let config = OptimizationConfig::default();
    let bound = admitted_execution(
        &request,
        &config,
        ResistanceStudyLimits::default(),
        7,
        300000,
        scope,
    )
    .unwrap();
    assert_eq!(bound.spec.options.run_id, "manual/resistance/7");
    assert_eq!(bound.spec.started_at_unix_ms, 300000);
    assert_eq!(bound.spec.deadline_unix_ms, 360000);
    assert_eq!(bound.spec.objective.observation_cutoff, Some(300));
    assert!(
        admitted_execution(
            &request,
            &config,
            ResistanceStudyLimits::default(),
            0,
            300000,
            scope
        )
        .is_err()
    );
    let mut injected = request.clone();
    injected["startedAtUnixMs"] = json!(0);
    assert!(
        admitted_execution(
            &injected,
            &config,
            ResistanceStudyLimits::default(),
            7,
            300000,
            scope
        )
        .is_err()
    );
    let mut mismatch = instruments.clone();
    mismatch[0].symbol = "OTHER".into();
    assert!(
        admitted_execution(
            &request,
            &config,
            ResistanceStudyLimits::default(),
            7,
            300000,
            frozen::Scope {
                instruments: &mismatch,
                ..scope
            }
        )
        .is_err()
    );
}
#[test]
fn native_manual_cancelled_error_is_distinct_from_strict_resource_failure() {
    let cancelled = engine(core::ResistanceStudyError::Evaluation(
        core::ResistanceEvaluationError::Cancelled { core_steps: 7 },
    ));
    assert_eq!(cancelled.code, "manual_native_cancelled");
    let resource = engine(core::ResistanceStudyError::Evaluation(
        core::ResistanceEvaluationError::ResourceLimit {
            resource: "setups",
            requested: 2,
            limit: 1,
        },
    ));
    assert_eq!(resource.code, "resource_limit");
    assert!(resource.manual_output_budget_failure.is_none());
    assert!(resource.manual_visit_failure.is_none());
}

#[tokio::test]
async fn native_manual_visit_failure_survives_packet_join() {
    let mut prepared = winning_uncommitted();
    prepared.limits.research.max_reserved_candle_visits = 0;
    let mut prepared = prepared.initialize().unwrap();
    prepared.confirm(Ok("running".into())).unwrap();
    let Err(error) = prepared
        .run_packet(Arc::new(core::CancelToken::new()), watch::channel(Default::default()).0)
        .await
    else {
        panic!("the first candle must exceed its budget");
    };
    assert_eq!(error.code, "resource_limit");
    assert!(error.message.contains("reserved_candle_visits"));
    assert!(error.manual_output_budget_failure.is_none());
    let v = error.manual_visit_failure.unwrap();
    assert!(!v.in_original);
    assert_eq!((v.matrix.rows_started, v.matrix.paid, v.matrix.distinct), (1, 0, 0));
}

#[tokio::test]
async fn native_manual_output_budget_failure_survives_packet_join() {
    let mut prepared = uncommitted_fixture();
    prepared.limits.research.detector.max_output_bytes = 1;
    let mut prepared = prepared.initialize().unwrap();
    prepared.confirm(Ok("running".into())).unwrap();
    let Err(error) = prepared
        .run_packet(Arc::new(core::CancelToken::new()), watch::channel(Default::default()).0)
        .await
    else {
        panic!("the first packet must exceed its output budget");
    };
    assert!(error.manual_visit_failure.is_none());
    let budget = error.manual_output_budget_failure.as_deref().unwrap();
    assert_eq!(budget.stage, "output_bytes_initial");
    assert_eq!(budget.resource, "output_bytes");
    assert_eq!(budget.limit, 1);
    assert!(budget.requested > budget.limit);
    assert_eq!(budget.accepted_prefix_budget_bytes, 0);
    assert_eq!(budget.pending_failed_charge_bytes as u128, budget.requested);
    let expected = engine(core::ResistanceStudyError::Evaluation(
        core::ResistanceEvaluationError::ResourceLimit {
            resource: "output_bytes",
            requested: budget.requested,
            limit: 1,
        },
    ));
    assert_eq!((error.code, error.message), (expected.code, expected.message));
}
