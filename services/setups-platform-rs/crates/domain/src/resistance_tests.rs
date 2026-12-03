use super::*;
use serde_json::{Value, json};

fn params(value: Value) -> ResistanceShortParams {
    serde_json::from_value(value).expect("valid resistance params")
}

#[test]
fn defaults_expand_all_calculation_parameters_and_match_the_core() {
    let default = ResistanceShortParams::default();
    default.validate().unwrap();
    assert_eq!(params(json!({})), default);
    assert_eq!(
        serde_json::to_value(&default).unwrap(),
        json!({
            "approachDistancePct":1, "minScore":3, "cooldownMinutes":5, "requireDivergence":true,
            "pivot":{"leftMinutes":720,"rightMinutes":720,"confirmationMinutes":60},
            "imbalance":{"timeframes":["1h","4h","1d","1w"],"minWidthPercent":1},
            "divergenceTimeframes":["1h"],
            "divergence":{"length":14,"leftBars":3,"rightBars":2,"maxLag":1,"maxDistance":60,"minMultiplicity":2}
        })
    );
    assert_eq!(default.core_params().unwrap(), ResistanceParams::default());
    assert_eq!(
        RESISTANCE_DEPENDENCIES,
        [
            ("pivot-high-ray", 2),
            ("imbalance", 1),
            ("rsi-divergence", 2)
        ]
    );
    assert_eq!(RESISTANCE_SHORT_ALGORITHM_VERSION, "1.0.0");
}

#[test]
fn nondefault_parameters_map_without_loss_to_the_actual_core_types() {
    let p: ResistanceShortParams = serde_json::from_str(r#"{
      "approachDistancePct":0.12500001,"minScore":7,"cooldownMinutes":0,"requireDivergence":false,
      "pivot":{"leftMinutes":80,"rightMinutes":90,"confirmationMinutes":7},
      "imbalance":{"timeframes":["2h","15m","30m"],"minWidthPercent":0.00000001},
      "divergenceTimeframes":["1M","1w","2m"],
      "divergence":{"length":20,"leftBars":4,"rightBars":5,"maxLag":2,"maxDistance":100,"minMultiplicity":3}
    }"#).unwrap();
    let core = p.core_params().unwrap();
    assert_eq!(core.approach_distance_pct.units(), 12_500_001);
    assert_eq!(core.imbalance_min_width_percent.units(), 1);
    assert_eq!(
        core.pivot,
        PivotParams {
            left_minutes: 80,
            right_minutes: 90
        }
    );
    assert_eq!(core.pivot_confirmation_minutes, 7);
    assert_eq!(core.imbalance_timeframes, ["15m", "30m", "2h"]);
    assert_eq!(
        core.divergence_timeframes,
        [
            Timeframe::Fixed {
                seconds: 120,
                alignment_offset_seconds: 0
            },
            Timeframe::MONDAY_WEEK,
            Timeframe::UtcCalendarMonth
        ]
    );
    assert!(!core.require_divergence);
    assert_eq!(core.divergence, p.divergence);
    assert_eq!(p.min_score, 7);
    assert_eq!(p.cooldown_minutes, 0);
    let wire = serde_json::to_string(&p).unwrap();
    assert!(wire.contains("\"approachDistancePct\":0.12500001"));
    assert!(wire.contains("\"minWidthPercent\":0.00000001"));
    assert_eq!(
        serde_json::from_str::<ResistanceShortParams>(&wire).unwrap(),
        p
    );
}

#[test]
fn supported_timeframe_sets_are_not_limited_to_defaults() {
    let divergence = ResistanceTimeframes::new(ResistanceTimeframe::ALL.to_vec()).unwrap();
    let all = params(json!({
        "divergenceTimeframes":divergence,
        "imbalance":{"timeframes":["15m","30m","1h","2h","4h","1d","1w"]}
    }));
    all.validate().unwrap();
    assert_eq!(all.core_params().unwrap().divergence_timeframes.len(), 12);
    for tf in ResistanceTimeframe::ALL {
        let p = params(json!({"divergenceTimeframes":[tf]}));
        assert_eq!(
            p.core_params().unwrap().divergence_timeframes,
            [tf.core_timeframe()]
        );
        assert_eq!(serde_json::to_value(tf).unwrap(), tf.label());
    }
    for invalid in [
        json!([]),
        json!(["1h", "1h"]),
        json!(["3m"]),
        json!(["1mo"]),
        json!("[\"1h\"]"),
    ] {
        assert!(serde_json::from_value::<ResistanceTimeframes>(invalid).is_err());
    }
    assert!(
        serde_json::from_value::<ResistanceShortParams>(json!({"imbalance":{"timeframes":["1m"]}}))
            .is_err()
    );
    assert!(
        serde_json::from_value::<ResistanceShortParams>(json!({"imbalance":{"timeframes":["1M"]}}))
            .is_err()
    );
}

#[test]
fn exact_decimal_normalization_never_uses_binary_floats() {
    for (raw, canonical, units) in [
        ("1.00000000", "1", 100_000_000),
        ("0.10000000", "0.1", 10_000_000),
        ("1e-8", "0.00000001", 1),
        ("1e4", "10000", 1_000_000_000_000),
        ("0.00000000", "0", 0),
    ] {
        let decimal = raw.parse::<ResistanceDecimal>().unwrap();
        assert_eq!(decimal.units(), units);
        assert_eq!(serde_json::to_string(&decimal).unwrap(), canonical);
        assert_eq!(
            serde_json::from_str::<ResistanceDecimal>(canonical).unwrap(),
            decimal
        );
    }
    for raw in [
        "1e-9",
        "0.100000001",
        "10000.00000001",
        "-1",
        "-0",
        "NaN",
        "inf",
        "1e1000",
        "1e-1000",
        "0efoo",
        "0e1e2",
        "+1",
        "1.",
    ] {
        assert!(raw.parse::<ResistanceDecimal>().is_err(), "{raw}");
    }
    assert!(serde_json::from_str::<ResistanceDecimal>("\"1.25\"").is_err());
    let a =
        params(json!({"imbalance":{"timeframes":["1w","1h"]},"divergenceTimeframes":["1d","1m"]}));
    let b =
        params(json!({"imbalance":{"timeframes":["1h","1w"]},"divergenceTimeframes":["1m","1d"]}));
    assert_eq!(a, b);
    assert_eq!(
        serde_json::to_string(&a).unwrap(),
        serde_json::to_string(&b).unwrap()
    );
}

#[test]
fn effective_validation_reuses_the_core_and_rejects_invalid_wire_types() {
    let mut invalid = vec![
        json!({"approachDistancePct":0}),
        json!({"minScore":0}),
        json!({"cooldownMinutes":10081}),
        json!({"minScore":-1}),
        json!({"minScore":4294967296u64}),
        json!({"minScore":1.5}),
        json!({"requireDivergence":"true"}),
        json!({"requireDivergence":1}),
        json!({"imbalance":{"timeframes":["1h","1h"]}}),
        json!({"divergenceTimeframes":[]}),
        json!({"long":true}),
        json!({"pivot":{"color":"red"}}),
        json!({"divergence":{"bogus":1}}),
    ];
    for (group, key, value) in [
        ("pivot", "leftMinutes", 0),
        ("pivot", "leftMinutes", 10081),
        ("pivot", "rightMinutes", 0),
        ("pivot", "rightMinutes", 10081),
        ("pivot", "confirmationMinutes", 0),
        ("pivot", "confirmationMinutes", 1441),
        ("divergence", "length", 0),
        ("divergence", "length", 10081),
        ("divergence", "leftBars", 0),
        ("divergence", "leftBars", 257),
        ("divergence", "rightBars", 0),
        ("divergence", "rightBars", 257),
        ("divergence", "maxLag", 9),
        ("divergence", "maxDistance", 0),
        ("divergence", "maxDistance", 10081),
        ("divergence", "minMultiplicity", 0),
        ("divergence", "minMultiplicity", 33),
    ] {
        let mut item = json!({});
        item[group] = json!({});
        item[group][key] = json!(value);
        invalid.push(item);
    }
    for value in invalid {
        assert!(
            serde_json::from_value::<ResistanceShortParams>(value.clone()).is_err(),
            "{value}"
        );
    }
    let extreme = params(json!({
        "approachDistancePct":10000,"minScore":4294967295u64,"cooldownMinutes":10080,
        "pivot":{"leftMinutes":10080,"rightMinutes":10080,"confirmationMinutes":1440},
        "imbalance":{"minWidthPercent":10000},
        "divergence":{"length":10080,"leftBars":256,"rightBars":256,"maxLag":8,"maxDistance":10080,"minMultiplicity":32}
    }));
    extreme.validate().unwrap();
    let mut bad = ResistanceShortParams::default();
    bad.divergence.max_lag = 9;
    assert!(bad.core_params().is_err());
    assert!(bad.validate().is_err());
    // Disabling the runtime gate does not erase or exempt invalid saved params.
    bad.require_divergence = false;
    assert!(bad.validate().is_err());
}

#[test]
fn finite_search_candidates_keep_native_booleans_and_selected_sets() {
    let first = ResistanceShortParams::default();
    let second = params(
        json!({"requireDivergence":false,"imbalance":{"timeframes":["15m","2h"]},"divergenceTimeframes":["2m","1M"],"pivot":{"leftMinutes":60},"minScore":2}),
    );
    let space = ResistanceShortSearchSpace::new(vec![first.clone(), second.clone()]).unwrap();
    assert_eq!(
        space,
        ResistanceShortSearchSpace::new(vec![second, first]).unwrap()
    );
    let wire = serde_json::to_value(&space).unwrap();
    assert_eq!(wire["candidates"].as_array().unwrap().len(), 2);
    for candidate in wire["candidates"].as_array().unwrap() {
        assert!(candidate["requireDivergence"].is_boolean());
        assert!(candidate["imbalance"]["timeframes"].is_array());
        assert!(candidate["divergenceTimeframes"].is_array());
        assert!(candidate["approachDistancePct"].is_number());
        params(candidate.clone()).validate().unwrap();
    }
    assert_eq!(
        serde_json::from_value::<ResistanceShortSearchSpace>(wire).unwrap(),
        space
    );
    assert_eq!(
        ResistanceShortSearchSpace::default().candidates(),
        [ResistanceShortParams::default()]
    );
}

#[test]
fn search_limits_and_duplicate_normalization_are_enforced_on_both_entry_paths() {
    assert!(ResistanceShortSearchSpace::new(vec![]).is_err());
    let a = params(json!({"imbalance":{"timeframes":["1w","1h"]}}));
    let b = params(json!({"approachDistancePct":1,"imbalance":{"timeframes":["1h","1w"]}}));
    assert!(ResistanceShortSearchSpace::new(vec![a, b]).is_err());
    let candidates: Vec<_> = (1..=MAX_DOMAIN_CHOICES as u32)
        .map(|min_score| ResistanceShortParams {
            min_score,
            ..Default::default()
        })
        .collect();
    let space = ResistanceShortSearchSpace::new(candidates.clone()).unwrap();
    assert_eq!(space.candidates().len(), 64);
    assert_eq!(
        serde_json::from_value::<ResistanceShortSearchSpace>(serde_json::to_value(space).unwrap())
            .unwrap()
            .candidates()
            .len(),
        64
    );
    let mut too_many = candidates;
    too_many.push(ResistanceShortParams {
        min_score: 65,
        ..Default::default()
    });
    assert!(ResistanceShortSearchSpace::new(too_many.clone()).is_err());
    assert!(
        serde_json::from_value::<ResistanceShortSearchSpace>(json!({"candidates":too_many}))
            .is_err()
    );
    assert!(
        serde_json::from_value::<ResistanceShortSearchSpace>(json!({"candidates":[]})).is_err()
    );
    assert!(
        serde_json::from_value::<ResistanceShortSearchSpace>(
            json!({"candidates":[{"minScore":0}]})
        )
        .is_err()
    );
    let oversized = vec![ResistanceTimeframe::H1; 13];
    assert!(ResistanceTimeframes::new(oversized.clone()).is_err());
    assert!(serde_json::from_value::<ResistanceTimeframes>(json!(oversized)).is_err());
}
