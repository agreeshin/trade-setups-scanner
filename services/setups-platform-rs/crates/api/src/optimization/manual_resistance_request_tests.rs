use super::*;
use serde_json::{Value, json};
use setups_domain::resistance::{ResistanceCoordinate, resistance_short_fields};

const BODY_BYTES: usize = 262_144;
const DOMAIN_VALUES: usize = 4096;

// Matches optimization-form.test.ts's all-16 manual request, including the
// unrelated study fields that a later full mapper must independently validate.
fn frontend_request() -> Value {
    let mut params = serde_json::to_value(ResistanceShortParams::default()).unwrap();
    params["requireDivergence"] = json!(false);
    params["pivot"]["leftMinutes"] = json!(1440);
    params["imbalance"]["timeframes"] = json!(["15m", "2h"]);
    params["divergenceTimeframes"] = json!(["2m", "1M"]);
    let search: serde_json::Map<String, Value> = resistance_short_fields()
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["key"].as_str().unwrap().into(),
                field["optimization"]["values"].clone(),
            )
        })
        .collect();
    json!({
        "algorithmId":"resistance_short", "algorithmVersion":"1.0.0",
        "algorithmParams":params, "algorithmSearch":search,
        "direction":"short", "fromUnix":1790812800_i64, "toUnix":1790899200_i64,
        "instruments":[{"exchange":"bybit","category":"linear","symbol":"OLDUSDT"}],
        "analyticsParams":{"clusterEnabled":true,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},
        "analyticsSearch":{"clusterEnabled":[false,true],"clusterGapMinutes":[240,480],"timeShiftMinutes":[0,5],"priceChangePct":[null,0,1]},
        "setupMaturity":0,"minSetupsPerDay":4,"horizonMinutes":10080,
        "tpLevels":[4,6,8,10,12,14,16,18,20],"slLevels":[4,6,8,10,12,14,16,18,20],
        "minClosedPerCell":1,"seed":42,"maxTrials":256,"maxSeconds":3600,
        "trendMode":"mean","trendBendDays":"linear","minForecastExpectancy":0
    })
}
fn decode(value: &Value) -> Result<ResistanceBatchPlan, StudyError> {
    decode_algorithm_plan(
        &serde_json::to_vec(value).unwrap(),
        BODY_BYTES,
        DOMAIN_VALUES,
    )
}

#[test]
fn frontend_all_sixteen_axes_map_to_native_plan_without_legacy_parameters() {
    let request = frontend_request();
    let plan = decode(&request).unwrap();
    let base = serde_json::to_value(&plan.base).unwrap();
    assert_eq!(base, request["algorithmParams"]);
    assert_eq!(base["requireDivergence"], false);
    assert!(base.get("pivot.leftMinutes").is_none());
    assert!(base.get("maxGapPercent").is_none());
    assert_eq!(plan.search.dimensions().len(), 16);
    let keys: Vec<_> = plan.search.dimensions().map(|(key, _)| key.key()).collect();
    assert_eq!(keys, ResistanceCoordinate::ALL.map(|c| c.key()));
    let search = serde_json::to_value(&plan.search).unwrap();
    assert_eq!(search["requireDivergence"], json!([false, true]));
    assert_eq!(
        search["imbalance.timeframes"],
        json!([["15m", "2h"], ["1h", "4h", "1d", "1w"], ["1h"]])
    );
    for (coordinate, values) in plan.search.dimensions() {
        let mut expected = request["algorithmSearch"][coordinate.key()]
            .as_array()
            .unwrap()
            .clone();
        let mut actual = values.to_vec();
        expected.sort_by_key(Value::to_string);
        actual.sort_by_key(Value::to_string);
        assert_eq!(actual, expected, "{}", coordinate.key());
    }
    assert!(plan.search.combination_count() > 64);
}

#[test]
fn fixed_defaults_are_expanded_and_dormant_divergence_axes_are_preserved() {
    let mut request = frontend_request();
    request["algorithmParams"] = json!({"requireDivergence":false});
    request.as_object_mut().unwrap().remove("algorithmSearch");
    let plan = decode(&request).unwrap();
    assert!(!plan.base.require_divergence);
    assert_eq!(plan.base.pivot.left_minutes, 720);
    assert_eq!(plan.search.combination_count(), 1);
    assert_eq!(plan.search.dimensions().len(), 0);

    request["algorithmSearch"] =
        json!({"divergence.length":[7,14],"divergenceTimeframes":[["1M","2m"],["1h"]]});
    let plan = decode(&request).unwrap();
    assert!(!plan.base.require_divergence);
    assert_eq!(plan.search.combination_count(), 4);
    let search = serde_json::to_value(&plan.search).unwrap();
    assert!(
        search["divergenceTimeframes"]
            .as_array()
            .unwrap()
            .contains(&json!(["2m", "1M"]))
    );
}

#[test]
fn boolean_and_subset_choices_are_not_coerced_and_precision_is_exact() {
    let mut request = frontend_request();
    request["algorithmParams"]["approachDistancePct"] = json!(0.00000001);
    request["algorithmParams"]["imbalance"]["timeframes"] = json!(["2h", "15m"]);
    request["algorithmSearch"] =
        json!({"requireDivergence":[false],"approachDistancePct":[0.00000001,0.5]});
    let plan = decode(&request).unwrap();
    assert_eq!(plan.base.approach_distance_pct.units(), 1);
    assert_eq!(
        serde_json::to_value(plan.base).unwrap()["imbalance"]["timeframes"],
        json!(["15m", "2h"])
    );
    assert_eq!(
        serde_json::to_value(plan.search).unwrap()["requireDivergence"],
        json!([false])
    );
}

#[test]
fn rejects_unknown_leaves_wrong_types_invalid_ranges_and_search_axes() {
    for (pointer, value) in [
        ("/algorithmParams/requireDivergence", json!("false")),
        ("/algorithmParams/approachDistancePct", json!("1")),
        ("/algorithmParams/approachDistancePct", json!(0)),
        ("/algorithmParams/approachDistancePct", json!(0.000000001)),
        ("/algorithmParams/minScore", json!(0)),
        ("/algorithmParams/minScore", json!(1.5)),
        ("/algorithmParams/cooldownMinutes", json!(10081)),
        ("/algorithmParams/pivot/leftMinutes", json!(0)),
        ("/algorithmParams/pivot/confirmationMinutes", json!(1441)),
        ("/algorithmParams/imbalance/timeframes", json!([])),
        ("/algorithmParams/imbalance/timeframes", json!(["1h", "1h"])),
        ("/algorithmParams/divergenceTimeframes", json!(["3m"])),
        ("/algorithmSearch", json!({"requireDivergence":[0,1]})),
        ("/algorithmSearch", json!({"requireDivergence":["false"]})),
        ("/algorithmSearch", json!({"minScore":[0]})),
        ("/algorithmSearch", json!({"minScore":[]})),
        ("/algorithmSearch", json!({"minScore":[1,1]})),
        ("/algorithmSearch", json!({"imbalance.timeframes":["1h"]})),
        ("/algorithmSearch", json!({"divergenceTimeframes":[[]]})),
        (
            "/algorithmSearch",
            json!({"divergenceTimeframes":[["1h","4h"],["4h","1h"]]}),
        ),
        ("/algorithmSearch", json!({"maxGapPercent":[1]})),
        ("/algorithmSearch", json!({"pivot.leftMinutes":[10081]})),
        ("/algorithmSearch", json!({"divergence.length":[0]})),
        ("/algorithmSearch", json!({"divergence.maxLag":[9]})),
    ] {
        let mut request = frontend_request();
        *request.pointer_mut(pointer).unwrap() = value;
        assert!(
            decode(&request).is_err(),
            "accepted {pointer}: {}",
            request.pointer(pointer).unwrap()
        );
    }
    for extra in ["maxGapPercent", "pivot.leftMinutes", "unknown"] {
        let mut request = frontend_request();
        request["algorithmParams"][extra] = json!(1);
        assert!(decode(&request).is_err(), "accepted {extra}");
    }
}

#[test]
fn enforces_algorithm_version_and_explicit_short_only_direction() {
    for (key, value) in [
        ("algorithmId", json!("price_volume_spike")),
        ("algorithmVersion", json!("1")),
        ("direction", json!("long")),
        ("direction", json!("SHORT")),
        ("direction", Value::Null),
    ] {
        let mut request = frontend_request();
        request[key] = value;
        assert!(decode(&request).is_err(), "accepted {key}");
    }
    for key in [
        "algorithmId",
        "algorithmVersion",
        "direction",
        "algorithmParams",
    ] {
        let mut request = frontend_request();
        request.as_object_mut().unwrap().remove(key);
        assert!(decode(&request).is_err(), "defaulted {key}");
    }
}

#[test]
fn request_and_axis_budgets_are_checked_without_product_expansion() {
    let mut request = frontend_request();
    request["algorithmSearch"]["minScore"] = json!((1..=64).collect::<Vec<_>>());
    let body = serde_json::to_vec(&request).unwrap();
    let plan = decode_algorithm_plan(&body, body.len(), DOMAIN_VALUES).unwrap();
    let count = plan
        .search
        .dimensions()
        .map(|(_, values)| values.len())
        .sum::<usize>();
    assert_eq!(count, 109);
    assert!(plan.search.combination_count() > count as u128);
    assert!(decode_algorithm_plan(&body, body.len(), count).is_ok());
    assert!(
        matches!(decode_algorithm_plan(&body, body.len(), count-1), Err(StudyError::ResourceLimit { resource, limit, requested }) if resource=="domain_values" && limit==count-1 && requested==count)
    );
    assert!(
        matches!(decode_algorithm_plan(b"not json", 7, DOMAIN_VALUES), Err(StudyError::ResourceLimit { resource, .. }) if resource=="request_bytes")
    );
    assert!(decode_algorithm_plan(&body, body.len() - 1, DOMAIN_VALUES).is_err());
    request["algorithmSearch"]["minScore"] = json!((1..=65).collect::<Vec<_>>());
    assert!(decode(&request).is_err());
    request["algorithmSearch"] = Value::Null;
    assert!(decode(&request).is_err());
}

#[test]
fn duplicate_known_fields_and_duplicate_search_keys_are_rejected() {
    let body = serde_json::to_string(&frontend_request()).unwrap();
    let duplicate = format!("{{\"direction\":\"short\",{}", &body[1..]);
    assert!(decode_algorithm_plan(duplicate.as_bytes(), BODY_BYTES, DOMAIN_VALUES).is_err());
    let duplicate = body.replace(
        "\"requireDivergence\":[false,true]",
        "\"requireDivergence\":[false],\"requireDivergence\":[true]",
    );
    assert_ne!(body, duplicate);
    assert!(decode_algorithm_plan(duplicate.as_bytes(), BODY_BYTES, DOMAIN_VALUES).is_err());
}

fn admit(value: &Value) -> Result<AdmittedManualResistanceRequest, StudyError> {
    decode_admitted_manual_request(
        &serde_json::to_vec(value).unwrap(),
        &OptimizationConfig::default(),
        core::ResistanceStudyLimits::default(),
    )
}
fn execution() -> ManualResistanceExecution {
    ManualResistanceExecution {
        run_id: "manual/native/42".into(),
        started_at_unix_ms: 1790899260123,
        observation_cutoff: 1790899200,
    }
}

#[test]
fn admitted_frontend_full_request_preserves_all_axes_and_binds_native_manual_scope() {
    let request = frontend_request();
    let admitted = admit(&request).unwrap();
    let bound = admitted.bind_execution(execution()).unwrap();
    let spec = bound.spec;
    assert_eq!(
        serde_json::to_value(&spec.plan.base).unwrap(),
        request["algorithmParams"]
    );
    assert_eq!(spec.plan.search.dimensions().len(), 16);
    assert!(spec.plan.search.combination_count() > 1_000_000);
    for (coordinate, values) in spec.plan.search.dimensions() {
        let mut expected = request["algorithmSearch"][coordinate.key()]
            .as_array()
            .unwrap()
            .clone();
        let mut actual = values.to_vec();
        expected.sort_by_key(Value::to_string);
        actual.sort_by_key(Value::to_string);
        assert_eq!(actual, expected, "{}", coordinate.key());
    }
    let expected_search: ManualAnalyticsSearch =
        serde_json::from_value(request["analyticsSearch"].clone()).unwrap();
    assert_eq!(spec.analytics_search, expected_search.native().unwrap());
    assert_eq!(
        serde_json::to_value(&spec.research.analytics).unwrap(),
        request["analyticsParams"]
    );
    assert_eq!(spec.options.from_unix, 1790812800);
    assert_eq!(spec.options.to_unix, 1790899200);
    assert_eq!(spec.options.run_id, "manual/native/42");
    assert_eq!(
        serde_json::to_value(spec.options.bootstrap).unwrap(),
        json!({"kind":"independent_replay","emission_floor":1790812800})
    );
    assert_eq!(spec.research.setup_maturity, 0.0);
    assert_eq!(spec.research.horizon_minutes, 10080);
    assert_eq!(spec.research.min_closed_per_cell, 1);
    assert_eq!(
        spec.research.tp_levels,
        vec![4., 6., 8., 10., 12., 14., 16., 18., 20.]
    );
    assert_eq!(spec.research.sl_levels, spec.research.tp_levels);
    // Native study admission takes the exact count from profile, not this slot.
    assert_eq!(spec.research.required_setup_count, 0);
    assert_eq!(spec.profile.required_setup_count, Some(4));
    assert_eq!(spec.seed, 42);
    assert_eq!(spec.max_trials, 256);
    assert_eq!(spec.packet_size, OptimizationConfig::default().batch_size);
    assert_eq!(spec.deadline_unix_ms - spec.started_at_unix_ms, 3_600_000);
    assert_eq!(spec.started_at_unix_ms, 1790899260123);
    assert_eq!(spec.objective.observation_cutoff, Some(1790899200));
    assert_eq!(spec.objective.min_mean_expectancy, 0.15);
    assert_eq!(spec.objective.min_forecast_expectancy, 0.0);
    assert!(spec.objective.trend_mode.is_mean());
    assert!(spec.objective.forecast.is_none());
    assert_eq!(bound.instruments, admitted.instruments());
    assert_eq!(bound.instruments[0].symbol, "OLDUSDT");
    core::validate_resistance_study_spec(&spec, &bound.limits).unwrap();
    assert!(
        core::validate_resistance_study_spec_with_policy(
            &spec,
            &bound.limits,
            core::ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible
        )
        .is_err()
    );
    let normalized = admitted.normalized_spec();
    assert_eq!(normalized["direction"], "short");
    assert_eq!(normalized["maxSeconds"], 3600);
    assert!(normalized.get("runId").is_none());
    assert!(normalized.get("observationCutoff").is_none());
    assert!(normalized.get("failurePolicy").is_none());
    let bytes = serde_json::to_vec(normalized).unwrap();
    let roundtrip =
        decode_admitted_manual_request(&bytes, &OptimizationConfig::default(), bound.limits)
            .unwrap();
    assert_eq!(roundtrip.normalized_spec(), normalized);
    assert_eq!(roundtrip.into_normalized_spec(), *normalized);
}

#[test]
fn admitted_exact_frequency_uses_shortest_normalized_decimal_and_overflow_is_unavailable() {
    let mut request = frontend_request();
    request["toUnix"] = json!(request["fromUnix"].as_i64().unwrap() + 10 * 86400);
    for (rate, required) in [
        (0.6_f64, Some(6)),
        (0.6000000000000001, Some(7)),
        (0.0, Some(0)),
        (1e308, None),
    ] {
        request["minSetupsPerDay"] = json!(rate);
        let admitted = admit(&request).unwrap();
        assert_eq!(
            admitted.frequency_profile().required_setup_count,
            required,
            "{rate}"
        );
        assert_eq!(
            admitted.frequency_profile().min_setups_per_day.to_bits(),
            rate.to_bits()
        );
        assert_eq!(admitted.frequency_profile().duration_seconds, 864000);
        assert_eq!(
            admitted.normalized_spec()["minSetupsPerDay"]
                .as_f64()
                .unwrap()
                .to_bits(),
            rate.to_bits()
        );
    }
    request["toUnix"] = json!(request["fromUnix"].as_i64().unwrap() + 864060);
    request["minSetupsPerDay"] = json!(4);
    assert_eq!(
        admit(&request)
            .unwrap()
            .frequency_profile()
            .required_setup_count,
        Some(41)
    );
}

#[test]
fn admitted_defaults_are_normalized_without_changing_absent_recipe_semantics() {
    let mut request = frontend_request();
    request["algorithmParams"] = json!({"requireDivergence":false});
    let object = request.as_object_mut().unwrap();
    for key in [
        "algorithmSearch",
        "analyticsSearch",
        "setupMaturity",
        "horizonMinutes",
        "tpLevels",
        "slLevels",
        "minClosedPerCell",
        "minSetupsPerDay",
        "maxTrials",
        "maxSeconds",
        "trendMode",
        "trendBendDays",
        "minForecastExpectancy",
    ] {
        object.remove(key);
    }
    let admitted = admit(&request).unwrap();
    let n = admitted.normalized_spec();
    assert_eq!(n["algorithmParams"]["pivot"]["leftMinutes"], 720);
    assert_eq!(n["algorithmParams"]["requireDivergence"], false);
    assert_eq!(n["algorithmSearch"], json!({}));
    assert_eq!(n["analyticsSearch"], json!({}));
    assert_eq!(n["minSetupsPerDay"], 4.0);
    assert_eq!(n["maxTrials"], 256);
    assert_eq!(n["maxSeconds"], 3600);
    assert_eq!(n["horizonMinutes"], 10080);
    assert_eq!(n["minClosedPerCell"], 1);
    assert!(n.get("forecast").is_none());
    assert!(
        admitted
            .bind_execution(execution())
            .unwrap()
            .spec
            .objective
            .forecast
            .is_none()
    );
}

#[test]
fn admitted_accepts_the_ninety_day_horizon_ceiling() {
    let mut request = frontend_request();
    request["horizonMinutes"] = json!(129_600);
    let admitted = admit(&request).unwrap();
    assert_eq!(admitted.normalized_spec()["horizonMinutes"], json!(129_600));
    assert_eq!(
        admitted
            .bind_execution(execution())
            .unwrap()
            .spec
            .research
            .horizon_minutes,
        129_600
    );
}

#[test]
fn admitted_forecast_blend_recipe_and_fixed_nonzero_manual_maturity_survive_mapping() {
    let mut request = frontend_request();
    request["setupMaturity"] = json!(0.7);
    request["trendMode"] = json!("blend");
    request["trendBendDays"] = json!("14");
    request["trendBlendLambda"] = json!(0.63);
    request["minForecastExpectancy"] = json!(0.125);
    // Use the canonical recipe serializer rather than constructing a new format.
    let recipe = core::ForecastRecipe::engineering_baseline();
    request["forecast"] = serde_json::to_value(recipe).unwrap();
    let admitted = admit(&request).unwrap();
    let bound = admitted.bind_execution(execution()).unwrap();
    assert_eq!(bound.spec.research.setup_maturity, 0.7);
    assert_eq!(
        serde_json::to_value(bound.spec.objective.trend_mode).unwrap(),
        "blend"
    );
    assert_eq!(
        serde_json::to_value(bound.spec.objective.trend_bend_days).unwrap(),
        "14"
    );
    assert_eq!(
        serde_json::to_value(bound.spec.objective.trend_blend_lambda).unwrap(),
        0.63
    );
    assert_eq!(bound.spec.objective.min_forecast_expectancy, 0.125);
    assert_eq!(bound.spec.objective.forecast, Some(recipe));
    assert_eq!(admitted.normalized_spec()["forecast"], request["forecast"]);
    request.as_object_mut().unwrap().remove("forecast");
    request["trendMode"] = json!("forecast");
    assert!(
        admit(&request)
            .unwrap()
            .bind_execution(execution())
            .unwrap()
            .spec
            .objective
            .forecast
            .is_none()
    );
}

#[test]
fn admitted_rejects_invalid_remaining_study_fields_before_returning_persistable_spec() {
    for (key, value) in [
        ("fromUnix", json!(-60)),
        ("fromUnix", json!(1790812801_i64)),
        ("toUnix", json!(1790812800_i64)),
        ("toUnix", json!(253402300800_i64)),
        ("toUnix", json!(1790899201_i64)),
        ("seed", json!(-1)),
        ("seed", json!(0.5)),
        ("seed", json!("42")),
        ("maxTrials", json!(0)),
        ("maxTrials", json!(4097)),
        ("maxSeconds", json!(0)),
        ("maxSeconds", json!(86401)),
        ("maxSeconds", json!(u64::MAX)),
        ("horizonMinutes", json!(0)),
        ("horizonMinutes", json!(129601)),
        ("minClosedPerCell", json!(0)),
        ("minClosedPerCell", json!(1.5)),
        ("minSetupsPerDay", json!(-0.1)),
        ("minSetupsPerDay", json!("0.6")),
        ("minSetupsPerDay", Value::Null),
        ("setupMaturity", json!(-0.1)),
        ("setupMaturity", json!(1.1)),
        ("setupMaturity", json!(0.15)),
        ("tpLevels", json!([])),
        ("tpLevels", json!([1, 1])),
        ("tpLevels", json!([0])),
        ("slLevels", json!([101])),
        ("slLevels", json!((1..=65).collect::<Vec<_>>())),
        ("tpLevels", json!(["4"])),
        ("trendMode", json!("median")),
        ("trendBendDays", json!("8")),
        ("trendBendDays", json!(7)),
        ("trendBlendLambda", json!(0.64_1)),
        ("trendBlendLambda", json!(0.96)),
        ("minForecastExpectancy", json!(-0.1)),
        ("minForecastExpectancy", json!(101)),
        ("forecast", Value::Null),
        ("forecast", json!({"method":"unknown"})),
        (
            "analyticsParams",
            json!({"clusterEnabled":false,"clusterGapMinutes":0,"timeShiftMinutes":0,"priceChangePct":null}),
        ),
        (
            "analyticsParams",
            json!({"clusterEnabled":true,"clusterGapMinutes":480,"timeShiftMinutes":43201,"priceChangePct":null}),
        ),
        (
            "analyticsParams",
            json!({"clusterEnabled":true,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":1001}),
        ),
        (
            "analyticsParams",
            json!({"clusterEnabled":true,"clusterGapMinutes":480,"timeShiftMinutes":0}),
        ),
        ("analyticsSearch", json!({"setupMaturity":[0,1]})),
        ("analyticsSearch", json!({"minSetupsPerDay":[0,4]})),
        ("analyticsSearch", json!({"clusterEnabled":[0,1]})),
        ("analyticsSearch", json!({"clusterEnabled":null})),
        ("analyticsSearch", json!({"clusterGapMinutes":[0]})),
        ("analyticsSearch", json!({"timeShiftMinutes":[43201]})),
        ("analyticsSearch", json!({"priceChangePct":[-101]})),
        ("analyticsSearch", json!({"timeShiftMinutes":[]})),
        ("analyticsSearch", json!({"timeShiftMinutes":[1,1]})),
        ("analyticsSearch", Value::Null),
    ] {
        let mut request = frontend_request();
        request[key] = value;
        assert!(admit(&request).is_err(), "accepted {key}: {}", request[key]);
    }
}

#[test]
fn admitted_rejects_wrong_algorithm_version_long_policy_injection_and_shape() {
    for (key, value) in [
        ("algorithmId", json!("price_volume_spike")),
        ("algorithmVersion", json!("1.0.1")),
        ("direction", json!("long")),
        ("direction", json!("SHORT")),
        ("direction", Value::Null),
        ("failurePolicy", json!("continuous_setup_cap_infeasible")),
        ("observationCutoff", json!(1790899200)),
        ("startedAtUnixMs", json!(1)),
        ("runId", json!("injected")),
        ("origin", json!("continuous")),
        ("unexpected", json!(true)),
    ] {
        let mut request = frontend_request();
        request[key] = value;
        assert!(admit(&request).is_err(), "accepted {key}");
    }
    for key in [
        "algorithmId",
        "algorithmVersion",
        "algorithmParams",
        "direction",
        "analyticsParams",
        "instruments",
        "fromUnix",
        "toUnix",
        "seed",
    ] {
        let mut request = frontend_request();
        request.as_object_mut().unwrap().remove(key);
        assert!(admit(&request).is_err(), "defaulted {key}");
    }
    for bad in [Value::Null, json!([]), json!(false)] {
        assert!(admit(&bad).is_err());
    }
    let request = serde_json::to_string(&frontend_request()).unwrap();
    for duplicate in [
        format!("{{\"seed\":1,{}", &request[1..]),
        request.replace(
            "\"clusterEnabled\":[false,true]",
            "\"clusterEnabled\":[false],\"clusterEnabled\":[true]",
        ),
    ] {
        assert_ne!(duplicate, request);
        assert!(
            decode_admitted_manual_request(
                duplicate.as_bytes(),
                &OptimizationConfig::default(),
                core::ResistanceStudyLimits::default()
            )
            .is_err()
        );
    }
    let nonfinite = request.replace("\"minSetupsPerDay\":4", "\"minSetupsPerDay\":1e400");
    assert_ne!(nonfinite, request);
    assert!(
        decode_admitted_manual_request(
            nonfinite.as_bytes(),
            &OptimizationConfig::default(),
            core::ResistanceStudyLimits::default()
        )
        .is_err()
    );
}

#[test]
fn admitted_validates_historical_universe_and_all_server_resource_caps() {
    let request = frontend_request();
    for instruments in [
        json!([]),
        json!([{"exchange":"","category":"linear","symbol":"OLDUSDT"}]),
        json!([{"exchange":"bybit","category":"linear","symbol":"BAD\nUSDT"}]),
        json!([{"exchange":"bybit","category":"linear","symbol":"X".repeat(121)}]),
        json!([{"exchange":"bybit","category":"linear","symbol":"OLDUSDT","instrumentId":1}]),
        json!([{"exchange":"bybit","category":"linear","symbol":"OLDUSDT"},{"exchange":"bybit","category":"linear","symbol":"OLDUSDT"}]),
    ] {
        let mut changed = request.clone();
        changed["instruments"] = instruments;
        assert!(admit(&changed).is_err());
    }
    let body = serde_json::to_vec(&request).unwrap();
    let config = OptimizationConfig::default();
    let limits = core::ResistanceStudyLimits::default();
    let mut small = config.clone();
    small.max_request_bytes = 7;
    assert!(
        matches!(decode_admitted_manual_request(b"not json",&small,limits),Err(StudyError::ResourceLimit{resource,..}) if resource=="request_bytes")
    );
    let mut small = config.clone();
    small.max_instruments = 0;
    assert!(
        matches!(decode_admitted_manual_request(&body,&small,limits),Err(StudyError::ResourceLimit{resource,..}) if resource=="instruments")
    );
    let choices = decode(&request)
        .unwrap()
        .search
        .dimensions()
        .map(|(_, v)| v.len())
        .sum::<usize>();
    let mut small = config.clone();
    small.max_domain_values = choices;
    assert!(
        matches!(decode_admitted_manual_request(&body,&small,limits),Err(StudyError::ResourceLimit{resource,..}) if resource=="domain_values")
    );
    let mut native = limits;
    native.max_retained_bytes = 1;
    assert!(
        matches!(decode_admitted_manual_request(&body,&config,native),Err(StudyError::ResourceLimit{resource,..}) if resource=="native_retained_bytes")
    );
    let mut native = limits;
    native.max_checkpoint_bytes = 1;
    // Admission must not silently raise even a deliberately tiny runtime cap.
    // Actual checkpoint size depends on the later frozen input and incumbent.
    assert_eq!(
        decode_admitted_manual_request(&body, &config, native)
            .unwrap()
            .native_limits()
            .max_checkpoint_bytes,
        1
    );
    let mut small = config.clone();
    small.manual.max_spec_bytes = 64;
    assert!(
        matches!(decode_admitted_manual_request(&body,&small,limits),Err(StudyError::ResourceLimit{resource,..}) if resource=="normalized_request_bytes")
    );
    for size in [0, 65] {
        let mut small = config.clone();
        small.batch_size = size;
        assert!(decode_admitted_manual_request(&body, &small, limits).is_err());
    }
    let mut small = config.clone();
    small.max_snapshot_bytes = 12345;
    small.max_working_bytes = 64 * 1024 * 1024;
    small.max_setups_per_candidate = 17;
    small.manual.max_checkpoint_bytes = 65536;
    let admitted = decode_admitted_manual_request(&body, &small, limits).unwrap();
    assert_eq!(
        admitted.native_limits().research.detector.max_input_bytes,
        12345
    );
    assert_eq!(
        admitted.native_limits().research.detector.max_working_bytes,
        64 * 1024 * 1024
    );
    assert_eq!(admitted.native_limits().research.detector.max_setups, 17);
    assert_eq!(admitted.native_limits().max_checkpoint_bytes, 65536);
}

#[test]
fn manual_resistance_snapshot_budget_survives_admission_and_execution_binding() {
    let body = serde_json::to_vec(&frontend_request()).unwrap();
    for cap in [8 * 1024 * 1024 * 1024, 12345] {
        let config = OptimizationConfig {
            max_snapshot_bytes: cap,
            ..Default::default()
        };
        let admitted =
            decode_admitted_manual_request(&body, &config, config.manual_resistance_limits())
                .unwrap();
        assert_eq!(
            admitted.native_limits().research.detector.max_input_bytes,
            cap
        );
        let rebound = decode_admitted_manual_request(
            &serde_json::to_vec(admitted.normalized_spec()).unwrap(),
            &config,
            config.manual_resistance_limits(),
        )
        .unwrap()
        .bind_execution(execution())
        .unwrap();
        assert_eq!(rebound.limits.research.detector.max_input_bytes, cap);
        assert_eq!(rebound.limits.research.max_matrix_updates, 8_200_000);
        assert_eq!(rebound.limits.research.max_reserved_candle_visits, 50_000_000);
        assert_eq!(rebound.limits.research.detector.max_setups, 100_000);
    }
}

#[test]
fn admitted_execution_binding_rejects_untrusted_time_identity_and_deadline_overflow() {
    let admitted = admit(&frontend_request()).unwrap();
    let mut empty = execution();
    empty.run_id.clear();
    assert!(admitted.bind_execution(empty).is_err());
    let mut control = execution();
    control.run_id = "manual\n42".into();
    assert!(admitted.bind_execution(control).is_err());
    let mut long = execution();
    long.run_id = "x".repeat(257);
    assert!(admitted.bind_execution(long).is_err());
    let mut negative = execution();
    negative.started_at_unix_ms = -1;
    assert!(admitted.bind_execution(negative).is_err());
    let mut future = execution();
    future.observation_cutoff += 120;
    assert!(admitted.bind_execution(future).is_err());
    let mut fractional = execution();
    fractional.observation_cutoff += 1;
    assert!(admitted.bind_execution(fractional).is_err());
    let mut early = execution();
    early.observation_cutoff = 1790812800;
    assert!(admitted.bind_execution(early).is_err());
    let mut overflow = execution();
    overflow.started_at_unix_ms = i64::MAX;
    assert!(admitted.bind_execution(overflow).is_err());
    let admitted = admit(&frontend_request()).unwrap();
    assert!(admitted.normalized_spec().get("startedAtUnixMs").is_none());
}
