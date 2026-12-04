use super::*;
use setups_db::continuous::scheduler::OwnerLease;

fn resources() -> Resources {
    Resources {
        limits: Default::default(),
        archive_root: PathBuf::from("trusted-native-archives"),
        archive_limits: Default::default(),
    }
}
fn config() -> ContinuousConfig {
    serde_json::from_value(json!({"lookbackDays":1.5,"minSetupsPerDay":[4,0,0.6],"minMeanExpectancy":-0.25,"adaptiveEnabled":true,
        "study":{"algorithmId":ID,"algorithmVersion":VERSION,"direction":"short",
            "algorithmParams":serde_json::to_value(ResistanceShortParams::default()).unwrap(),
            "algorithmSearch":{},"analyticsParams":{"clusterEnabled":true,"clusterGapMinutes":480,"timeShiftMinutes":3,"priceChangePct":null},
            "analyticsSearch":{"clusterEnabled":[false,true],"priceChangePct":[null,0,1]},
            "instruments":[{"exchange":"venue","category":"linear","symbol":"SECOND"},{"exchange":"venue","category":"spot","symbol":"FIRST"}],
            "tpLevels":[4,8],"slLevels":[4,8],"horizonMinutes":10080,"minClosedPerCell":1,"seed":42,"maxTrials":32,"maxSeconds":3600}}
    )).unwrap()
}
fn job() -> ChainJob {
    let c = normalize(config(), &Default::default(), &resources()).unwrap();
    // Deliberately non-minute-aligned seconds and sub-millisecond original
    // clock. The deadline is long expired but must not be extended or rejected.
    let start = chrono::DateTime::from_timestamp(1_700_000_037, 123_456_000).unwrap();
    let mut spec = c.study.clone();
    spec["fromUnix"] = json!(start.timestamp() - 129600);
    spec["toUnix"] = json!(start.timestamp());
    spec["setupMaturity"] = json!(0);
    spec["minSetupsPerDay"] = json!(0.6);
    ChainJob {
        lease: OwnerLease {
            owner_id: "owner".into(),
            worker: "worker".into(),
            token: 7,
        },
        algorithm_id: ID.into(),
        generation_id: 31,
        slot_id: 17,
        study_id: 53,
        config_revision: 11,
        observation_cutoff: start.timestamp().div_euclid(60) * 60,
        config: serde_json::to_value(c).unwrap(),
        spec,
        execution_started_at: start,
        research_deadline: Some(start + chrono::Duration::seconds(3600)),
    }
}
fn rejected(config: ContinuousConfig) {
    assert!(normalize(config, &Default::default(), &resources()).is_err());
}

#[test]
fn native_continuous_admission_normalizes_all_sixteen_typed_coordinates_without_product() {
    let mut c = config();
    let fields = setups_domain::resistance::resistance_short_fields();
    let search = fields
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["key"].as_str().unwrap().to_string(),
                field["optimization"]["values"].clone(),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    assert_eq!(search.len(), 16);
    c.study["algorithmSearch"] = Value::Object(search);
    c.study["algorithmParams"]["imbalance"]["timeframes"] = json!(["15m", "2h"]);
    c.study["algorithmParams"]["divergenceTimeframes"] = json!(["2m", "1M"]);
    let c = normalize(c, &Default::default(), &resources()).unwrap();
    let plan: ResistanceSearchDomains =
        serde_json::from_value(c.study["algorithmSearch"].clone()).unwrap();
    assert_eq!(plan.dimensions().len(), 16);
    assert!(plan.combination_count() > 4096);
    assert!(
        c.study["algorithmSearch"]["requireDivergence"]
            .as_array()
            .unwrap()
            .iter()
            .all(Value::is_boolean)
    );
    for field in fields
        .as_array()
        .unwrap()
        .iter()
        .filter(|f| f["type"] == "timeframe_set")
    {
        assert!(
            c.study["algorithmSearch"][field["key"].as_str().unwrap()]
                .as_array()
                .unwrap()
                .iter()
                .all(Value::is_array)
        );
    }
    assert_eq!(c.min_setups_per_day, vec![4.0, 0.0, 0.6]);
    for key in [
        "fromUnix",
        "toUnix",
        "minSetupsPerDay",
        "setupMaturity",
        "bootstrap",
        "failurePolicy",
    ] {
        assert!(c.study.get(key).is_none());
    }
    assert_eq!(
        normalize(c.clone(), &Default::default(), &resources()).unwrap(),
        c
    );
}

#[test]
fn native_continuous_admission_maps_original_non_aligned_scope_clock_cutoff_and_frequency() {
    let job = job();
    let a = map_job(&job, &Default::default(), &resources()).unwrap();
    assert_eq!(a.spec.options.run_id, "continuous/31/53");
    assert_eq!(
        a.spec.options.from_unix,
        job.spec["fromUnix"].as_i64().unwrap()
    );
    assert_eq!(a.spec.options.to_unix, job.spec["toUnix"].as_i64().unwrap());
    assert_ne!(a.spec.options.to_unix % 60, 0);
    assert_eq!(
        a.spec.started_at_unix_ms,
        job.execution_started_at.timestamp_millis()
    );
    assert_eq!(
        a.spec.deadline_unix_ms,
        job.research_deadline.unwrap().timestamp_millis()
    );
    assert_eq!(
        a.spec.objective.observation_cutoff,
        Some(job.observation_cutoff)
    );
    assert_eq!(a.spec.objective.min_mean_expectancy, -0.25);
    assert_eq!(a.spec.profile.profile_id, "17");
    assert_eq!(a.spec.profile.min_setups_per_day, 0.6);
    assert_eq!(a.spec.profile.duration_seconds, 129600);
    assert_eq!(a.spec.profile.required_setup_count, Some(1));
    assert_eq!(a.spec.research.required_setup_count, 0);
    assert_eq!(a.spec.research.setup_maturity, 0.0);
    assert_eq!(
        json!(a.spec.options.bootstrap),
        json!({"kind":"causal_warmup","emission_floor":a.spec.options.from_unix})
    );
    assert_eq!(
        a.bounds.candles_from_unix,
        a.spec.options.from_unix.div_euclid(60) * 60
    );
    assert_eq!(a.bounds.candles_to_unix, job.observation_cutoff);
    assert_eq!(a.bounds.through_unix, job.observation_cutoff);
    assert_eq!(a.instruments[0].symbol, "SECOND");
    assert_eq!(a.instruments[1].symbol, "FIRST");
    assert_eq!(a.archive_root, resources().archive_root);
    let repeated = map_job(&job, &Default::default(), &resources()).unwrap();
    assert_eq!(
        serde_json::to_value(&a.spec).unwrap(),
        serde_json::to_value(&repeated.spec).unwrap()
    );
    core::validate_resistance_study_spec_with_policy(
        &a.spec,
        &a.limits.study,
        core::ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible,
    )
    .unwrap();
}

#[test]
fn native_continuous_admission_rejects_tampered_materialized_job_and_missing_deadline() {
    let original = job();
    for (key, value) in [
        ("fromUnix", json!(1)),
        ("toUnix", json!(1)),
        ("minSetupsPerDay", json!(9)),
        ("setupMaturity", json!(0.1)),
        ("algorithmVersion", json!("bad")),
        ("seed", json!(43)),
        ("instruments", json!([])),
        ("maxSeconds", json!(4000)),
        ("bootstrap", json!({"kind":"independent_replay"})),
    ] {
        let mut job = original.clone();
        job.spec[key] = value;
        assert!(
            map_job(&job, &Default::default(), &resources()).is_err(),
            "{key}"
        );
    }
    let mut job = original.clone();
    job.research_deadline = None;
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
    let mut job = original.clone();
    job.research_deadline = job
        .research_deadline
        .map(|d| d + chrono::Duration::milliseconds(1));
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
    let mut job = original.clone();
    job.observation_cutoff += 60;
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
    let mut job = original.clone();
    job.execution_started_at += chrono::Duration::seconds(1);
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
    let mut job = original.clone();
    job.config["study"]["algorithmParams"]["minScore"] = json!(4);
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
    let mut job = original.clone();
    job.algorithm_id = "price_volume_spike".into();
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
    let mut job = original;
    job.lease.token = 0;
    assert!(map_job(&job, &Default::default(), &resources()).is_err());
}

#[test]
fn native_continuous_admission_rejects_client_execution_resource_and_frequency_fields() {
    for key in [
        "fromUnix",
        "toUnix",
        "minSetupsPerDay",
        "setupMaturity",
        "runId",
        "startedAtUnixMs",
        "deadlineUnixMs",
        "observationCutoff",
        "bootstrap",
        "failurePolicy",
        "limits",
        "archiveRoot",
        "packetSize",
        "ownerId",
    ] {
        let mut c = config();
        c.study[key] = json!(0);
        rejected(c);
    }
    let mut c = config();
    c.study["algorithmSearch"] = json!({"minSetupsPerDay":[0,4]});
    rejected(c);
    let mut c = config();
    c.study["analyticsSearch"] = json!({"setupMaturity":[0,0.1]});
    rejected(c);
}

#[test]
fn native_continuous_admission_rejects_legacy_coercions_sequence_defaults_and_bad_tf_sets() {
    let mut c = config();
    c.study["algorithmId"] = json!("price_volume_spike");
    rejected(c);
    let mut c = config();
    c.study["algorithmVersion"] = json!("0.0.0");
    rejected(c);
    let mut c = config();
    c.study["direction"] = json!("long");
    rejected(c);
    let mut c = config();
    c.study["algorithmParams"] = json!([]);
    rejected(c);
    let mut c = config();
    c.study["algorithmParams"]["pivot"] = json!([]);
    rejected(c);
    let mut c = config();
    c.study["algorithmParams"]["requireDivergence"] = json!("true");
    rejected(c);
    let mut c = config();
    c.study["algorithmSearch"] = json!({"requireDivergence":["true"]});
    rejected(c);
    let mut c = config();
    c.study["algorithmSearch"] = json!({"requireDivergence":[]});
    rejected(c);
    let mut c = config();
    c.study["algorithmParams"]["imbalance"]["timeframes"] = json!(["1h", "1h"]);
    rejected(c);
    let mut c = config();
    c.study["algorithmParams"]["divergenceTimeframes"] = json!(["invalid"]);
    rejected(c);
    let mut c = config();
    c.study["analyticsParams"]
        .as_object_mut()
        .unwrap()
        .remove("priceChangePct");
    rejected(c);
    let mut c = config();
    c.study["analyticsSearch"] = json!({"clusterEnabled":["true"]});
    rejected(c);
    let mut c = config();
    c.study["analyticsSearch"] = json!({"timeShiftMinutes":["1"]});
    rejected(c);
    let mut c = config();
    c.study["analyticsSearch"] = json!({"priceChangePct":null});
    rejected(c);
    let mut c = config();
    c.study["forecast"] = Value::Null;
    rejected(c);
    let mut c = config();
    c.study["forecast"] = json!({"method":"trend_sum_r"});
    rejected(c);
    let mut c = config();
    c.study["instruments"] = json!([["venue", "linear", "SYMBOL"]]);
    rejected(c);
}

#[test]
fn native_continuous_admission_keeps_mean_forecast_blend_gates_separate() {
    for mode in ["mean", "forecast", "blend"] {
        let mut c = config();
        c.study["trendMode"] = json!(mode);
        c.study["trendBlendLambda"] = json!(0.7);
        c.study["minForecastExpectancy"] = json!(0.2);
        let c = normalize(c, &Default::default(), &resources()).unwrap();
        let mut j = job();
        j.config = serde_json::to_value(&c).unwrap();
        let mut s = c.study;
        for key in ["fromUnix", "toUnix", "minSetupsPerDay", "setupMaturity"] {
            s[key] = j.spec[key].clone();
        }
        j.spec = s;
        let a = map_job(&j, &Default::default(), &resources()).unwrap();
        assert_eq!(a.spec.objective.min_mean_expectancy, -0.25);
        assert_eq!(a.spec.objective.min_forecast_expectancy, 0.2);
        assert_eq!(
            a.spec.objective.observation_cutoff,
            Some(j.observation_cutoff)
        );
        assert_eq!(
            serde_json::to_value(a.spec.objective.trend_mode).unwrap(),
            json!(mode)
        );
    }
}

#[test]
fn native_continuous_admission_rejects_bad_window_queue_scope_and_native_constraints() {
    for days in [0.0, -1.0, 3661.0, 60.5 / 86400.0] {
        let mut c = config();
        c.lookback_days = days;
        rejected(c);
    }
    for frequencies in [vec![], vec![-1.0], vec![0.0, 0.0], vec![1.0; 65]] {
        let mut c = config();
        c.min_setups_per_day = frequencies;
        rejected(c);
    }
    let mut c = config();
    c.min_mean_expectancy = f64::INFINITY;
    rejected(c);
    let mut c = config();
    c.study["instruments"] = json!([]);
    rejected(c);
    let mut c = config();
    let i = c.study["instruments"][0].clone();
    c.study["instruments"] = json!([i.clone(), i]);
    rejected(c);
    let mut c = config();
    c.study["instruments"][0]["symbol"] = json!("bad/name");
    rejected(c);
    let mut c = config();
    c.study["maxTrials"] = json!(4097);
    rejected(c);
    let mut c = config();
    c.study["maxSeconds"] = json!(86401);
    rejected(c);
    let mut c = config();
    c.study["minForecastExpectancy"] = json!(-1);
    rejected(c);
    let mut c = config();
    c.study["tpLevels"] = json!([4, 4]);
    rejected(c);
    let mut c = config();
    c.study["analyticsSearch"] = json!({"clusterEnabled":[true,true]});
    rejected(c);
}

#[test]
fn native_continuous_admission_enforces_request_domain_working_and_server_owned_budgets() {
    let mut runtime = ContinuousRuntimeConfig::default();
    runtime.optimizer.max_request_bytes = 32;
    assert_eq!(
        normalize(config(), &runtime, &resources())
            .unwrap_err()
            .code,
        "resource_limit"
    );
    let mut runtime = ContinuousRuntimeConfig::default();
    runtime.optimizer.max_domain_values = 1;
    assert_eq!(
        normalize(config(), &runtime, &resources())
            .unwrap_err()
            .code,
        "resource_limit"
    );
    let mut runtime = ContinuousRuntimeConfig::default();
    runtime.optimizer.max_instruments = 1;
    assert_eq!(
        normalize(config(), &runtime, &resources())
            .unwrap_err()
            .code,
        "resource_limit"
    );
    let mut r = resources();
    r.limits.study.max_retained_bytes = 1024;
    assert_eq!(
        normalize(config(), &Default::default(), &r)
            .unwrap_err()
            .code,
        "resource_limit"
    );
    let mut r = resources();
    r.archive_root = PathBuf::new();
    assert!(normalize(config(), &Default::default(), &r).is_err());
    let mut r = resources();
    r.archive_limits.max_entries = 0;
    assert!(normalize(config(), &Default::default(), &r).is_err());
    let mut runtime = ContinuousRuntimeConfig::default();
    runtime.optimizer.max_setups_per_candidate = 7;
    runtime.optimizer.max_snapshot_bytes = 123456;
    runtime.optimizer.max_working_bytes = 32 * 1024 * 1024;
    let a = map_job(&job(), &runtime, &resources()).unwrap();
    assert_eq!(a.limits.study.research.detector.max_setups, 7);
    assert_eq!(a.limits.study.research.detector.max_input_bytes, 123456);
    assert!(
        a.limits.study.research.detector.max_working_bytes <= runtime.optimizer.max_working_bytes
    );
    assert!(a.limits.study.max_checkpoint_bytes <= recovery::MAX_CHECKPOINT_BYTES);
    assert_eq!(
        a.archive_limits.max_entries,
        resources().archive_limits.max_entries
    );
}
