//! Deterministic native-wire validation fixtures, not a reconstruction or a
//! claim of native optimizer/PG execution. The original science is never a
//! Manual/legacy best. Full persisted-row/SQL acceptance remains with its owner.
use super::*;
use setups_domain::expectancy::*;

fn objective() -> ExpectancyObjective {
    ExpectancyObjective {
        version: 1,
        trend_mode: setups_domain::trend::TrendMode::Mean,
        trend_bend_days: setups_domain::trend::TrendBendDays::Linear,
        trend_blend_lambda: setups_domain::trend::TrendBlendLambda::default(),
        forecast: None,
    }
}

fn fixture(accepted: bool) -> Documents {
    let objective = objective();
    let analytics = ExpectancyAnalytics {
        cluster_enabled: false,
        cluster_gap_minutes: Some(480),
        time_shift_minutes: 0,
        price_change_pct: None,
        horizon_minutes: 10,
    };
    let analytics_value = serde_json::to_value(&analytics).unwrap();
    let daily = vec![UtcDailyInput {
        day_start_unix: 86400,
        row_count: 5,
        tp_count: 1,
        sl_count: 0,
        mean_r: Some(1.0),
    }];
    let params = serde_json::to_value(setups_domain::ResistanceShortParams::default()).unwrap();
    let profile = json!({"profile_id":"3","min_setups_per_day":0.0,"required_setup_count":0});
    let origin = json!({"version":1,"algorithmId":"resistance_short","algorithmVersion":setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION,
        "studyHash":"a".repeat(64),"inputHash":"b".repeat(64),"candidateId":"candidate","researchHash":"c".repeat(64),"dependencyHash":"d".repeat(64),
        "profile":profile,"params":params,"options":{"run_id":"continuous/11/7","from_unix":0,"to_unix":172800,"bootstrap":{"kind":"causal_warmup","emission_floor":0}},
        "research":{"analytics":analytics_value,"setup_maturity":0.0,"horizon_minutes":10},
        "objective":{"observation_cutoff":172800,"trend_mode":objective.trend_mode,"trend_bend_days":objective.trend_bend_days,
            "trend_blend_lambda":objective.trend_blend_lambda,"forecast":objective.forecast}});
    let selection = json!({"tpPct":1.0,"slPct":1.0,"rawR":1.0});
    let cell = json!({"tpPct":1.0,"slPct":1.0,"riskExpectancy":1.0,"meanRiskExpectancy":1.0,"forecastRiskExpectancy":null,"avgMovePct":null,
        "closedCount":1,"tpCount":1,"slCount":0,"unclosedCount":4,"noDataCount":0,"priceChangeFilteredCount":0});
    let winner = json!({"trial":{"candidate_id":"candidate","params":params},"research_hash":"c".repeat(64),"mean_score":1.0,
        "matrix":[cell],"recommendation":if accepted{selection.clone()}else{Value::Null}});
    let proof = NativeOriginalProof {
        version: 1,
        kernel: resistance::KERNEL.into(),
        study_identity: "e".repeat(32),
        native_spec_sha256: "f".repeat(64),
        winner_sha256: resistance::scientific_hash(&winner).unwrap(),
        origin: origin.clone(),
        selection,
        selected_cell: cell,
        objective,
        model_daily_sha256: expectancy::captured_outcome_hash(&daily).unwrap(),
        minutes_sha256: "1".repeat(64),
    };
    let identity = ArtifactIdentity {
        owner_id: "owner".into(),
        generation_id: 11,
        study_id: 7,
        slot_id: 3,
        calculation_version: EXPECTANCY_CALCULATION_VERSION.to_string(),
        tp_pct: 1.0,
        sl_pct: 1.0,
        from_unix: 0,
        to_unix: 172800,
        observation_cutoff: 172800,
        provenance: json!({"snapshotHash":"2".repeat(64),"capturedAt":"1970-01-03T00:00:00Z","nativeContinuousOriginal":proof}),
        effective_analytics: analytics_value,
        historical_input_hash: None,
        forecast: None,
        outcome_hash: None,
    };
    let key = expectancy::artifact_key(&identity).unwrap();
    let artifact = build_expectancy_artifact(ExpectancyInput {
        source: ExpectancySource {
            study_id: "7".into(),
            derived_snapshot_id: key.clone(),
            generation_id: Some("11".into()),
            profile_id: Some("3".into()),
            provenance: setups_domain::RecommendationProvenance {
                algorithm_id: "resistance_short".into(),
                algorithm_version: setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION
                    .into(),
                optimizer_version: "resistance-native-study-1".into(),
                seed: 7,
                snapshot_hash: "2".repeat(64),
                captured_at: "1970-01-03T00:00:00Z".into(),
                from_unix: 0,
                to_unix: 172800,
                observation_cutoff: 172800,
            },
            direction: setups_domain::RecommendationDirection::Short,
            tp_pct: 1.0,
            sl_pct: 1.0,
            forecast: None,
            analytics,
        },
        selected_cell: Some(SelectedCellInput {
            raw_r: Some(1.0),
            tp_count: 1,
            sl_count: 0,
        }),
        matrix_mean_r: Some(1.0),
        daily: MetricAvailability::Available { value: daily },
    })
    .unwrap();
    Documents {
        identity,
        numerical: expectancy::encode_artifact(&artifact).unwrap(),
        spec: json!({"algorithmId":"resistance_short","algorithmVersion":setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION,"direction":"short",
            "fromUnix":0,"toUnix":172800,"minSetupsPerDay":0.0,"seed":7,"trendMode":objective.trend_mode,"forecast":null}),
        search: json!({"format":"resistance-continuous-v1","nativeSpecSha256":"f".repeat(64),"studyHash":"a".repeat(64),"inputHash":"b".repeat(64),"profile":profile,"best":winner}),
        replay: json!({"format":"resistance-continuous-v1","origin":origin,"nativeOriginal":{"version":1,"kernel":resistance::KERNEL,"artifactKey":key,"minutesSha256":"1".repeat(64)}}),
        gate: json!({"format":"resistance-continuous-v1","studyHash":"a".repeat(64),"inputHash":"b".repeat(64),"analytics":{"winner":winner,"origin":origin,"gatePassed":accepted}}),
    }
}
fn check(docs: &Documents, accepted: bool) -> Result<NativeOriginalProof, Error> {
    validate_documents(
        "owner",
        7,
        11,
        3,
        172800,
        &"e".repeat(32),
        &expectancy::artifact_key(&docs.identity).unwrap(),
        accepted,
        docs,
    )
}

#[test]
fn valid_bounded_saved_native_documents_preserve_science_and_nonpass() {
    for accepted in [true, false] {
        let docs = fixture(accepted);
        let before = serde_json::to_vec(&docs.gate).unwrap();
        let proof = check(&docs, accepted).unwrap();
        assert_eq!(proof.selected_cell["tpPct"], 1.0);
        assert_eq!(proof.objective, objective());
        assert_eq!(docs.numerical["daily"]["value"][0]["rowCount"], 5);
        assert_eq!(serde_json::to_vec(&docs.gate).unwrap(), before);
        assert_eq!(
            docs.gate["analytics"]["winner"]["recommendation"].is_object(),
            accepted
        );
    }
}

#[test]
fn original_absence_is_not_a_broken_promise_or_an_incomplete_source() {
    assert_eq!(
        availability("completed", "completed", false, false).unwrap(),
        Some(Reason::LegacyUnavailable)
    );
    assert_eq!(
        availability("completed", "completed", true, true).unwrap(),
        None
    );
    assert!(matches!(
        availability("completed", "completed", false, true),
        Err(Error::Invalid(Reason::ReferenceMissing))
    ));
    for status in ["queued", "running", "cancelled", "failed"] {
        assert_eq!(
            availability(status, "completed", true, true).unwrap(),
            Some(Reason::SourceNotCompleted)
        );
        assert_eq!(
            availability("completed", status, true, true).unwrap(),
            Some(Reason::SourceNotCompleted)
        );
    }
}

#[test]
fn foreign_owner_study_generation_slot_source_and_reference_never_fall_back() {
    let docs = fixture(true);
    let key = expectancy::artifact_key(&docs.identity).unwrap();
    for (owner, study, generation, slot) in [
        ("foreign", 7, 11, 3),
        ("owner", 8, 11, 3),
        ("owner", 7, 12, 3),
        ("owner", 7, 11, 4),
    ] {
        assert!(matches!(
            validate_documents(
                owner,
                study,
                generation,
                slot,
                172800,
                &"e".repeat(32),
                &key,
                true,
                &docs
            ),
            Err(Error::Invalid(Reason::SourceMismatch))
        ));
    }
    assert!(
        validate_documents(
            "owner",
            7,
            11,
            3,
            172740,
            &"e".repeat(32),
            &key,
            true,
            &docs
        )
        .is_err()
    );
    assert!(
        validate_documents(
            "owner",
            7,
            11,
            3,
            172800,
            &"0".repeat(32),
            &key,
            true,
            &docs
        )
        .is_err()
    );
    for value in [
        Value::Null,
        json!({}),
        json!({"version":1,"kernel":"original-historical-close-1","artifactKey":key,"minutesSha256":"1".repeat(64)}),
    ] {
        let mut bad = fixture(true);
        bad.replay["nativeOriginal"] = value;
        assert!(check(&bad, true).is_err());
    }
    let mut bad = fixture(true);
    bad.replay["nativeOriginal"]["minutesSha256"] = json!("2".repeat(64));
    assert!(matches!(
        check(&bad, true),
        Err(Error::Invalid(Reason::ReferenceInvalid))
    ));
}

#[test]
fn wrong_pair_weights_cutoff_recipe_or_original_hash_is_rejected() {
    let mutations: [fn(&mut Documents); 6] = [
        |d: &mut Documents| d.numerical["source"]["tpPct"] = json!(2.0),
        |d: &mut Documents| d.numerical["daily"]["value"][0]["rowCount"] = json!(6),
        |d: &mut Documents| {
            d.numerical["source"]["provenance"]["observationCutoff"] = json!(172740)
        },
        |d: &mut Documents| d.spec["trendMode"] = json!("forecast"),
        |d: &mut Documents| d.search["best"]["mean_score"] = json!(0.9),
        |d: &mut Documents| d.gate["analytics"]["origin"]["inputHash"] = json!("9".repeat(64)),
    ];
    for mutate in mutations {
        let mut bad = fixture(true);
        mutate(&mut bad);
        assert!(check(&bad, true).is_err());
    }
}

#[test]
fn time_zone_byte_shape_is_bounded_and_does_not_substitute_a_current_zone() {
    for zone in ["UTC", "Europe/Berlin", "America/New_York", "Etc/GMT+5"] {
        assert!(zone_shape(zone).is_ok());
    }
    for zone in [
        "".to_owned(),
        "x".repeat(129),
        String::from_utf8(vec![0xc3, 0xa9]).unwrap(),
    ] {
        assert!(matches!(
            zone_shape(&zone),
            Err(Error::Invalid(Reason::InvalidTimeZone))
        ));
    }
    // Shape is not catalog admission: load checks the exact PostgreSQL name.
    assert!(zone_shape("Definitely/NotAZone").is_ok());
}

#[test]
fn observed_projection_conserves_closed_support_without_becoming_scientific_weights() {
    let docs = fixture(false);
    let artifact: ExpectancyArtifact = serde_json::from_value(docs.numerical).unwrap();
    let day = DisplayDay {
        day_unix: 86400,
        date: "1970-01-02".into(),
        sum_r: 1.0,
        mean_r: Some(1.0),
        closed_count: 1,
        tp_count: 1,
        sl_count: 0,
    };
    assert!(validate_days(&[day.clone()], &artifact).is_ok());
    let mut invalid = day.clone();
    invalid.sum_r = 0.0;
    assert!(validate_days(&[invalid], &artifact).is_err());
    let mut invalid = day.clone();
    invalid.mean_r = None;
    assert!(validate_days(&[invalid], &artifact).is_err());
    assert!(validate_days(&[day.clone(), day.clone()], &artifact).is_err());
    assert!(validate_days(&[], &artifact).is_err());
    assert_eq!(
        artifact.daily.as_ref().unwrap()[0].row_count,
        5,
        "closed observed support is not row-count/model input"
    );
}

#[test]
fn empty_validated_observed_payload_is_available_data_not_absence() {
    let docs = fixture(false);
    let mut artifact: ExpectancyArtifact = serde_json::from_value(docs.numerical).unwrap();
    // This test covers projection conservation at zero expected support only;
    // it does NOT claim an empty archive is a scorable native optimizer winner.
    let MetricAvailability::Available { value: cell } = &mut artifact.selected_cell else {
        panic!("fixture requires available selected-cell metrics");
    };
    cell.tp_count = 0;
    cell.sl_count = 0;
    cell.closed_count = 0;
    assert!(validate_days(&[], &artifact).is_ok());
    assert_ne!(
        Reason::LegacyUnavailable.code(),
        Reason::ArchiveMissing.code()
    );
}
