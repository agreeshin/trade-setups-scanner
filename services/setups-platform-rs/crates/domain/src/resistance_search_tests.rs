use super::*;
use std::collections::BTreeSet;

fn domains(value: Value) -> ResistanceSearchDomains {
    serde_json::from_value(value).expect("valid resistance domains")
}
fn pointers(value: &Value, parent: &str, result: &mut BTreeSet<String>) {
    if let Value::Object(object) = value {
        for (key, value) in object {
            pointers(value, &format!("{parent}/{key}"), result);
        }
    } else {
        result.insert(parent.to_owned());
    }
}

#[test]
fn metadata_covers_every_serialized_coordinate_with_valid_defaults_bounds_and_hints() {
    let defaults = serde_json::to_value(ResistanceShortParams::default()).unwrap();
    let fields = resistance_short_fields();
    let fields = fields.as_array().unwrap();
    assert_eq!(fields.len(), 16);
    let mut actual = BTreeSet::new();
    pointers(&defaults, "", &mut actual);
    let declared: BTreeSet<_> = fields
        .iter()
        .map(|f| f["pointer"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(actual, declared);
    let mut hints = BTreeMap::new();
    for (field, coordinate) in fields.iter().zip(ResistanceCoordinate::ALL) {
        assert_eq!(field["key"], coordinate.key());
        assert_eq!(field["pointer"], coordinate.pointer());
        assert_eq!(
            field["default"],
            *defaults.pointer(coordinate.pointer()).unwrap()
        );
        assert!(field["label"].as_str().is_some_and(|s| !s.is_empty()));
        assert_eq!(field["optimization"]["maxChoices"], MAX_COORDINATE_CHOICES);
        let values = field["optimization"]["values"].as_array().unwrap().clone();
        assert!(!values.is_empty());
        hints.insert(coordinate, values);
        for bound in ["min", "max"] {
            if let Some(value) = field.get(bound) {
                ResistanceSearchDomains::new(BTreeMap::from([(coordinate, vec![value.clone()])]))
                    .unwrap();
            }
        }
        match coordinate.kind() {
            Kind::Decimal => {
                assert_eq!(field["type"], "decimal");
                assert_eq!(field["wireType"], "number");
                assert!(field["default"].is_number());
                assert!(
                    field["optimization"]["values"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(Value::is_number)
                );
                assert_eq!(
                    field["step"],
                    serde_json::from_str::<Value>("0.00000001").unwrap()
                );
                for outside in [
                    if coordinate == ResistanceCoordinate::ApproachDistancePct {
                        json!(0)
                    } else {
                        serde_json::from_str::<Value>("-0.00000001").unwrap()
                    },
                    serde_json::from_str::<Value>("10000.00000001").unwrap(),
                ] {
                    assert!(
                        ResistanceSearchDomains::new(BTreeMap::from([(coordinate, vec![outside])]))
                            .is_err()
                    );
                }
            }
            Kind::Integer => {
                assert_eq!(field["type"], "integer");
                assert_eq!(field["step"], 1);
                for outside in [
                    json!(field["min"].as_i64().unwrap() - 1),
                    json!(field["max"].as_u64().unwrap() + 1),
                ] {
                    assert!(
                        ResistanceSearchDomains::new(BTreeMap::from([(coordinate, vec![outside])]))
                            .is_err()
                    );
                }
            }
            Kind::Boolean => {
                assert_eq!(field["type"], "boolean");
                assert_eq!(field["options"], json!([false, true]));
                assert_eq!(field["optimization"]["values"], json!([false, true]));
                assert!(field.get("min").is_none() && field.get("max").is_none());
            }
            Kind::TimeframeSet => {
                assert_eq!(field["type"], "timeframe_set");
                assert_eq!(field["wireType"], "array");
                assert_eq!(field["minItems"], 1);
                assert_eq!(field["uniqueItems"], true);
                assert_eq!(
                    field["maxItems"].as_u64().unwrap() as usize,
                    field["options"].as_array().unwrap().len()
                );
            }
        }
    }
    let search = ResistanceSearchDomains::new(hints).unwrap();
    assert_eq!(search.dimensions().len(), 16);
    assert!(search.combination_count() > 64);
    for index in [0, search.combination_count() - 1] {
        search
            .candidate_at(&ResistanceShortParams::default(), index)
            .unwrap()
            .validate()
            .unwrap();
    }
    assert!(crate::algorithm_fields(super::super::RESISTANCE_SHORT_ALGORITHM_ID).is_none());
}

#[test]
fn options_cover_supported_timeframes_and_arbitrary_subsets_beyond_defaults() {
    use ResistanceCoordinate::*;
    let fields = resistance_short_fields();
    for coordinate in [ImbalanceTimeframes, DivergenceTimeframes] {
        let field = fields
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["key"] == coordinate.key())
            .unwrap();
        let expected = if coordinate == ImbalanceTimeframes {
            json!(["15m", "30m", "1h", "2h", "4h", "1d", "1w"])
        } else {
            serde_json::to_value(ResistanceTimeframe::ALL).unwrap()
        };
        assert_eq!(field["options"], expected);
        let options = field["options"].as_array().unwrap();
        let mut choices = vec![Value::Array(options.clone())];
        choices.extend(options.iter().map(|tf| json!([tf])));
        let search = ResistanceSearchDomains::new(BTreeMap::from([(coordinate, choices)])).unwrap();
        for index in 0..search.combination_count() {
            search
                .candidate_at(&ResistanceShortParams::default(), index)
                .unwrap()
                .validate()
                .unwrap();
        }
    }
    let search = domains(
        json!({"imbalance.timeframes":[["2h","15m","30m"]],"divergenceTimeframes":[["1M","2m","1w"]]}),
    );
    let candidate =
        serde_json::to_value(search.candidate_at(&Default::default(), 0).unwrap()).unwrap();
    assert_eq!(
        candidate["imbalance"]["timeframes"],
        json!(["15m", "30m", "2h"])
    );
    assert_eq!(candidate["divergenceTimeframes"], json!(["2m", "1w", "1M"]));
}

#[test]
fn choices_and_coordinate_maps_normalize_deterministically_without_float_sorting() {
    let a: ResistanceSearchDomains = serde_json::from_str(
        r#"{
      "divergenceTimeframes":[["1M","2m"],["1h"]],
      "approachDistancePct":[10,2,1.00000000,0.5],"requireDivergence":[true,false],
      "minScore":[4294967295,2,1]
    }"#,
    )
    .unwrap();
    let b = domains(
        json!({"minScore":[1,2,4294967295u64],"requireDivergence":[false,true],"approachDistancePct":[1,2,10,serde_json::from_str::<Value>("0.5").unwrap()],"divergenceTimeframes":[["1h"],["2m","1M"]]}),
    );
    assert_eq!(a, b);
    assert_eq!(
        serde_json::to_string(&a).unwrap(),
        serde_json::to_string(&b).unwrap()
    );
    let wire = serde_json::to_value(&a).unwrap();
    assert_eq!(
        wire["approachDistancePct"],
        serde_json::from_str::<Value>("[0.5,1,2,10]").unwrap()
    );
    assert_eq!(wire["minScore"], json!([1, 2, 4294967295u64]));
    assert_eq!(wire["requireDivergence"], json!([false, true]));
    assert_eq!(
        serde_json::from_value::<ResistanceSearchDomains>(wire).unwrap(),
        a
    );
}

#[test]
fn invalid_duplicate_and_stringified_choices_are_rejected_on_every_entry_path() {
    for raw in [
        r#"{"requireDivergence":[false,false]}"#,
        r#"{"approachDistancePct":[1,1.000]}"#,
        r#"{"approachDistancePct":[0.10000000,1e-1]}"#,
        r#"{"imbalance.timeframes":[["4h","1h"],["1h","4h"]]}"#,
        r#"{"imbalance.timeframes":[["1h","1h"]]}"#,
        r#"{"divergenceTimeframes":[[]]}"#,
        r#"{"imbalance.timeframes":[["1m"]]}"#,
        r#"{"divergenceTimeframes":[["3m"]]}"#,
        r#"{"requireDivergence":["false"]}"#,
        r#"{"requireDivergence":[0]}"#,
        r#"{"divergenceTimeframes":["[\"1h\"]"]}"#,
        r#"{"imbalance.minWidthPercent":["1"]}"#,
        r#"{"minScore":[1.5]}"#,
        r#"{"minScore":[0]}"#,
        r#"{"minScore":[4294967296]}"#,
        r#"{"cooldownMinutes":[10081]}"#,
        r#"{"pivot.leftMinutes":[0]}"#,
        r#"{"pivot.rightMinutes":[10081]}"#,
        r#"{"pivot.confirmationMinutes":[1441]}"#,
        r#"{"divergence.maxLag":[9]}"#,
        r#"{"divergence.minMultiplicity":[33]}"#,
        r#"{"approachDistancePct":[0]}"#,
        r#"{"approachDistancePct":[0.000000001]}"#,
        r#"{"imbalance.minWidthPercent":[10000.00000001]}"#,
        r#"{"minScore":[]}"#,
        r#"{"minScore":1}"#,
        r#"{"pivot":[{}]}"#,
        r#"{"unregistered":[1]}"#,
        r#"{"minScore":[1],"minScore":[2]}"#,
    ] {
        assert!(
            serde_json::from_str::<ResistanceSearchDomains>(raw).is_err(),
            "{raw}"
        );
    }
    for (coordinate, values) in [
        (
            ResistanceCoordinate::RequireDivergence,
            vec![json!("false")],
        ),
        (ResistanceCoordinate::ApproachDistancePct, vec![json!(0)]),
        (
            ResistanceCoordinate::ImbalanceTimeframes,
            vec![json!(["1h", "1h"])],
        ),
    ] {
        assert!(ResistanceSearchDomains::new(BTreeMap::from([(coordinate, values)])).is_err());
    }
    assert!(
        serde_json::from_value::<ResistanceSearchDomains>(
            json!({"minScore":(1..=65).collect::<Vec<_>>()})
        )
        .is_err()
    );
    assert!(
        ResistanceSearchDomains::new(BTreeMap::from([(
            ResistanceCoordinate::MinScore,
            (1..=65).map(|n| json!(n)).collect()
        )]))
        .is_err()
    );
    assert!(
        serde_json::from_value::<ResistanceSearchDomains>(
            json!({"divergenceTimeframes":[vec!["1h";13]]})
        )
        .is_err()
    );
}

#[test]
fn independent_products_exceed_64_and_random_access_keeps_fixed_base_fields() {
    let search = domains(
        json!({"minScore":(1..=64).collect::<Vec<_>>(),"cooldownMinutes":(0..64).collect::<Vec<_>>()}),
    );
    assert_eq!(search.combination_count(), 4096);
    let mut base = ResistanceShortParams::default();
    base.pivot.left_minutes = 80;
    for (index, score, cooldown) in [(0, 1, 0), (63, 1, 63), (64, 2, 0), (4095, 64, 63)] {
        let candidate = search.candidate_at(&base, index).unwrap();
        assert_eq!(
            (candidate.min_score, candidate.cooldown_minutes),
            (score, cooldown)
        );
        assert_eq!(candidate.pivot.left_minutes, 80);
    }
    assert_eq!(
        search.candidate(&base, &[1, 0]).unwrap(),
        search.candidate_at(&base, 64).unwrap()
    );
    assert!(search.candidate(&base, &[0]).is_err());
    assert!(search.candidate(&base, &[0, 64]).is_err());
    assert!(search.candidate_at(&base, 4096).is_err());
    let none = ResistanceSearchDomains::default();
    assert_eq!(none.combination_count(), 1);
    assert_eq!(none.candidate_at(&base, 0).unwrap(), base);
    assert_eq!(none.candidate(&base, &[]).unwrap(), base);
    assert!(none.candidate_at(&base, 1).is_err());
    base.divergence.max_lag = 9;
    assert!(search.candidate_at(&base, 0).is_err());
}

#[test]
fn small_mixed_product_covers_boolean_false_and_each_tf_subset_once() {
    let search = domains(
        json!({"minScore":[1,3],"requireDivergence":[true,false],"imbalance.timeframes":[["15m","2h"],["1w"]]}),
    );
    assert_eq!(search.combination_count(), 8);
    let candidates: Vec<_> = (0..search.combination_count())
        .map(|i| search.candidate_at(&Default::default(), i).unwrap())
        .collect();
    assert_eq!(
        candidates.iter().filter(|p| !p.require_divergence).count(),
        4
    );
    assert_eq!(
        candidates
            .iter()
            .map(|p| serde_json::to_string(p).unwrap())
            .collect::<BTreeSet<_>>()
            .len(),
        8
    );
    for candidate in candidates {
        candidate.validate().unwrap();
    }
}

#[test]
fn huge_exact_count_and_last_candidate_need_only_bounded_coordinate_storage() {
    use ResistanceCoordinate::*;
    let mut axes = BTreeMap::new();
    for coordinate in ResistanceCoordinate::ALL {
        let choices = match coordinate {
            RequireDivergence => vec![json!(false), json!(true)],
            DivergenceMaxLag => (0..=8).map(|n| json!(n)).collect(),
            DivergenceMinMultiplicity => (1..=32).map(|n| json!(n)).collect(),
            ImbalanceTimeframes | DivergenceTimeframes => {
                let tfs = ["15m", "30m", "1h", "2h", "4h", "1d", "1w"];
                (1..=64)
                    .map(|mask| {
                        json!(
                            tfs.iter()
                                .enumerate()
                                .filter(|(bit, _)| mask & (1 << bit) != 0)
                                .map(|(_, tf)| *tf)
                                .collect::<Vec<_>>()
                        )
                    })
                    .collect()
            }
            _ => (1..=64).map(|n| json!(n)).collect(),
        };
        axes.insert(coordinate, choices);
    }
    let search = ResistanceSearchDomains::new(axes).unwrap();
    let expected = 64_u128.pow(13) * 2 * 9 * 32;
    assert_eq!(search.combination_count(), expected);
    assert!(expected > u64::MAX as u128);
    assert_eq!(search.dimensions().len(), 16);
    assert!(
        search.dimensions().map(|(_, v)| v.len()).sum::<usize>() <= 16 * MAX_COORDINATE_CHOICES
    );
    search
        .candidate_at(&Default::default(), expected - 1)
        .unwrap()
        .validate()
        .unwrap();
}

#[test]
fn old_numeric_metadata_shape_and_wire_order_are_untouched() {
    for (id, key, label, max, window) in [
        (
            crate::SPIKE_ALGORITHM_ID,
            "priceGrowthPct",
            "Рост цены",
            1000,
            "Окно роста цены и оборота",
        ),
        (
            crate::SPIKE_DROP_ALGORITHM_ID,
            "priceDropPct",
            "Падение цены",
            100,
            "Окно падения цены и оборота",
        ),
    ] {
        let expected = json!([
            {"key":key,"label":label,"type":"decimal","min":0,"max":max,"unit":"%","optimization":{"enabledByDefault":true,"values":["4","8","12","16","20"]}},
            {"key":"windowMinutes","label":window,"type":"integer","min":1,"max":1440,"unit":"мин","optimization":{"enabledByDefault":true,"values":[3,5,10,15]}},
            {"key":"volumeMultiplier","label":"Множитель оборота","type":"decimal","min":0.000001,"max":1000,"unit":"×","optimization":{"enabledByDefault":true,"values":["2","3","4","6"]}},
            {"key":"baselineLongDays","label":"Длинная база","type":"integer","min":1,"max":90,"unit":"дней","optimization":{"enabledByDefault":true,"values":[14,30,60]}},
            {"key":"baselineShortDays","label":"Короткая база","type":"integer","min":1,"max":90,"unit":"дней","optimization":{"enabledByDefault":true,"values":[3,7,14]}},
            {"key":"cooldownMinutes","label":"Интервал между сетапами","type":"integer","min":0,"max":10080,"unit":"мин","optimization":{"enabledByDefault":true,"values":[0,5,15,60]}},
            {"key":"maxGapPercent","label":"Допустимая доля пропусков","type":"decimal","min":0,"max":100,"unit":"%","optimization":{"enabledByDefault":false,"values":["0","1","2"]}},
            {"key":"maxConsecutiveGapMinutes","label":"Максимальный непрерывный пропуск","type":"integer","min":0,"max":1440,"unit":"мин","optimization":{"enabledByDefault":false,"values":[0,5,10]}},
            {"key":"requiredRecentMinutes","label":"Последние минуты без пропусков","type":"integer","min":0,"max":1440,"unit":"мин","optimization":{"enabledByDefault":false,"values":[5,10,30]}}
        ]);
        let actual = crate::algorithm_fields(id).unwrap();
        let mut without_descriptions = actual.clone();
        for field in without_descriptions.as_array_mut().unwrap() {
            assert!(field["description"].as_str().is_some_and(|text| !text.is_empty()), "{id}");
            field.as_object_mut().unwrap().remove("description");
        }
        assert_eq!(without_descriptions, expected);
        assert_eq!(
            serde_json::to_vec(&without_descriptions).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
    }
}
