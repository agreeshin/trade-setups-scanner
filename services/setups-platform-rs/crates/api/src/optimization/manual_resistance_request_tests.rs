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
