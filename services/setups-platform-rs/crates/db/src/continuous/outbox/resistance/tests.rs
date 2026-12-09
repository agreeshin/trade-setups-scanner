use super::*;
use crate::resistance_live::{PreparedState, Scope};
use setups_detector::{ResistanceBootstrap, ResistanceShortDetector};
use setups_domain::ResistanceShortParams;

fn instrument() -> Instrument {
    Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "TEST".into(),
    }
}
fn native() -> (Identity, ResistanceShortSetup) {
    let (state, setup) = native_at(0);
    (state.identity().clone(), setup)
}
pub(super) fn native_at(canonical_start: i64) -> (PreparedState, ResistanceShortSetup) {
    native_fenced_at(canonical_start, None, 45)
}
pub(super) fn native_fenced_at(
    canonical_start: i64,
    admitted: Option<&fixed::Fence>,
    minutes: i64,
) -> (PreparedState, ResistanceShortSetup) {
    let mut identity: setups_detector::ResistanceDetectorIdentity = serde_json::from_value(json!({"consumer":"source-fixture","source":{
        "venue":"bybit","instrument":"TEST","source":"canonical-1m","snapshot":"live-source-1",
        "timeframe":{"kind":"fixed","seconds":60,"alignment_offset_seconds":0},"canonical_start":canonical_start}})).unwrap();
    let token = admitted
        .cloned()
        .unwrap_or_else(|| fixture_fence(&identity, 1));
    identity.consumer = token.consumer_id("admin").unwrap();
    let params: ResistanceShortParams = serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,
        "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap();
    let mut detector = ResistanceShortDetector::new(
        identity,
        params,
        ResistanceBootstrap::CausalWarmup { emission_floor: 0 },
        Default::default(),
    )
    .unwrap();
    let mut emitted = None;
    for minute in 0..minutes {
        let high = if minute == 1 { "200" } else { "100" };
        let input = serde_json::from_value(json!({"high":high,"low":"100","close":"100"})).unwrap();
        let result = detector
            .push(
                canonical_start + minute * 60,
                Some(input),
                canonical_start + (minute + 1) * 60,
            )
            .unwrap();
        if result.setup.is_some() {
            emitted = result.setup;
        }
    }
    let state = PreparedState::capture(
        "admin".into(),
        "bybit/linear/TEST".into(),
        Scope::Fixed {
            generation: token.generation,
        },
        &detector,
    )
    .unwrap();
    (
        state,
        emitted.expect("real detector emits an active pivot signal"),
    )
}
fn fixture_fence(
    identity: &setups_detector::ResistanceDetectorIdentity,
    generation: i64,
) -> fixed::Fence {
    fixed::Fence {
        version: 1,
        algorithm_version: VERSION.into(),
        generation,
        instrument_key: "bybit/linear/TEST".into(),
        source: fixed::SourceHead {
            generation: 1,
            hash: fixed::Source::from_detector(identity)
                .unwrap()
                .hash()
                .into(),
        },
    }
}
fn transition<'a>(state: &'a Identity, instrument: &'a Instrument) -> Transition<'a> {
    Transition {
        state,
        instrument,
        from_open_unix: 0,
        next_open_unix: 2700,
        observation_cutoff: 2700,
        config_revision: None,
        fixed_fence: match state.scope {
            Scope::Fixed { generation } => Some(fixture_fence(&state.detector, generation)),
            _ => None,
        },
        external_name: "Native resistance",
        recommendation: None,
    }
}
fn recommendation(state: &Identity) -> Value {
    json!({"ownerId":state.owner_id,"slotId":7,"generationId":9,"studyId":3,"externalName":"Native resistance",
        "params":state.params,"direction":"short","tpPct":4,"slPct":6,"rawR":0.3,"meanR":0.2,"robustScore":0.1,
        "timeShiftMinutes":5,"priceChangePct":-1,"clusterEnabled":false,"clusterGapMinutes":null,
        "provenance":{"algorithmId":ALGORITHM,"algorithmVersion":VERSION,"optimizerVersion":"native-test-1",
            "seed":1,"snapshotHash":"research-source-distinct-from-live","capturedAt":"2026-12-04T00:00:00Z",
            "fromUnix":0,"toUnix":1200,"observationCutoff":1200}})
}
fn saved(event: &PreparedEvent) -> Existing {
    Existing {
        algorithm_id: ALGORITHM.into(),
        algorithm_version: VERSION.into(),
        params: event.params.clone(),
        close: event.close,
        price: event.price.clone(),
        generation_id: event.generation_id,
        details: event.details.clone(),
    }
}

#[test]
fn native_fixed_requires_exact_token_scope_source_and_consumer_binding() {
    let (state, setup) = native();
    let route = instrument();
    let mut context = transition(&state, &route);
    context.fixed_fence = None;
    assert!(PreparedEvent::new(&context, &setup).is_err());
    context = transition(&state, &route);
    context.fixed_fence.as_mut().unwrap().source.hash = "0".repeat(64);
    assert!(PreparedEvent::new(&context, &setup).is_err());
    context = transition(&state, &route);
    context.fixed_fence.as_mut().unwrap().source.generation += 1;
    assert!(PreparedEvent::new(&context, &setup).is_err());
    context = transition(&state, &route);
    context.fixed_fence.as_mut().unwrap().instrument_key = "bybit/linear/OTHER".into();
    assert!(PreparedEvent::new(&context, &setup).is_err());
    let mut different = state.clone();
    different.scope = Scope::Fixed { generation: 2 };
    // Both scope and token name generation 2, but the native event's immutable
    // consumer still belongs to generation 1 and must not be relabelled.
    assert!(PreparedEvent::new(&transition(&different, &route), &setup).is_err());
}

#[test]
fn native_fixed_preserves_detector_id_exact_fixed_price_short_params_and_source() {
    let (state, mut setup) = native();
    // The native ID binds source/config/close, not presentation rounding.
    setup.close_price = serde_json::from_value(json!("9007199254740993.00000001")).unwrap();
    let before = serde_json::to_vec(&setup).unwrap();
    let route = instrument();
    let event = PreparedEvent::new(&transition(&state, &route), &setup).unwrap();
    assert_eq!(event.price, "9007199254740993.00000001");
    assert_eq!(event.payload()["rawKind"], RAW_KIND);
    assert_eq!(event.payload()["raw"]["direction"], "short");
    assert_eq!(event.payload()["raw"]["id"], setup.id);
    assert_eq!(event.payload()["raw"]["identity"], json!(setup.identity));
    assert_eq!(event.payload()["raw"]["params"], json!(state.params));
    assert_eq!(event.fixed_config().unwrap()["params"], json!(state.params));
    assert_eq!(
        event.fixed_config().unwrap()["resistanceFence"],
        json!(transition(&state, &route).fixed_fence)
    );
    assert_eq!(
        event.fixed_config().unwrap()["detectorIdentity"],
        json!(setup.identity)
    );
    assert_eq!(
        event.details()["resistanceShort"]["raw"],
        event.payload()["raw"]
    );
    assert!(event.payload()["recommendation"].is_null());
    assert!(
        serde_json::from_value::<setups_domain::SpikeSetup>(event.payload()["raw"].clone())
            .is_err()
    );
    assert_eq!(serde_json::to_vec(&setup).unwrap(), before);
    assert!(event.matches_existing(&saved(&event)));
}

#[test]
fn native_adaptive_binds_ownership_revision_generation_params_and_short_recommendation() {
    let (mut state, setup) = native();
    state.owner_id = "owner".into();
    state.scope = Scope::Adaptive {
        profile_id: 7,
        generation_id: 9,
    };
    let route = instrument();
    let good = recommendation(&state);
    let mut context = transition(&state, &route);
    context.config_revision = Some(13);
    context.recommendation = Some(&good);
    let event = PreparedEvent::new(&context, &setup).unwrap();
    assert_eq!(event.slot_id, Some(7));
    assert_eq!(event.generation_id, Some(9));
    assert_eq!(event.config_revision, Some(13));
    assert!(event.fixed_config().is_none());
    assert_eq!(event.payload()["recommendation"], good);
    assert_eq!(event.payload()["resistanceContext"]["configRevision"], 13);
    assert_ne!(
        event.payload()["raw"]["identity"]["source"]["snapshot"],
        good["provenance"]["snapshotHash"]
    );
    for (field, bad) in [
        ("ownerId", json!("other")),
        ("slotId", json!(8)),
        ("generationId", json!(10)),
        ("direction", json!("long")),
        ("params", json!({"priceGrowthPct":"12"})),
        ("externalName", json!("later name")),
        ("timeShiftMinutes", json!(-1)),
        ("timeShiftMinutes", json!(i64::MAX)),
    ] {
        let mut changed = good.clone();
        changed[field] = bad;
        let mut changed_context = transition(&state, &route);
        changed_context.config_revision = Some(13);
        changed_context.recommendation = Some(&changed);
        assert!(
            PreparedEvent::new(&changed_context, &setup).is_err(),
            "{field}"
        );
    }
    context.recommendation = None;
    assert!(PreparedEvent::new(&context, &setup).is_err());
    context.recommendation = Some(&good);
    context.config_revision = Some(0);
    assert!(PreparedEvent::new(&context, &setup).is_err());
}

#[test]
fn identity_time_floor_score_and_routing_mismatch_are_rejected_without_mutation() {
    let (state, setup) = native();
    let route = instrument();
    let original = serde_json::to_vec(&setup).unwrap();
    let mut changed = setup.clone();
    changed.identity.source.snapshot = "repaired".into();
    assert!(PreparedEvent::new(&transition(&state, &route), &changed).is_err());
    changed = setup.clone();
    changed.params.cooldown_minutes += 1;
    assert!(PreparedEvent::new(&transition(&state, &route), &changed).is_err());
    changed = setup.clone();
    changed.id = "0".repeat(64);
    assert!(PreparedEvent::new(&transition(&state, &route), &changed).is_err());
    changed = setup.clone();
    changed.score = 0;
    assert!(PreparedEvent::new(&transition(&state, &route), &changed).is_err());
    changed = setup.clone();
    changed.open_time_unix -= 60;
    assert!(PreparedEvent::new(&transition(&state, &route), &changed).is_err());
    changed = setup.clone();
    changed.close_price = serde_json::from_value(json!("0")).unwrap();
    assert!(PreparedEvent::new(&transition(&state, &route), &changed).is_err());
    let mut context = transition(&state, &route);
    context.observation_cutoff = 2699;
    assert!(PreparedEvent::new(&context, &setup).is_err());
    context = transition(&state, &route);
    context.from_open_unix = 2700;
    context.next_open_unix = 2760;
    context.observation_cutoff = 2760;
    assert!(PreparedEvent::new(&context, &setup).is_err());
    let mut future = state.clone();
    future.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2760,
    };
    assert!(PreparedEvent::new(&transition(&future, &route), &setup).is_err());
    let mut wrong = route.clone();
    wrong.symbol = "OTHER".into();
    assert!(PreparedEvent::new(&transition(&state, &wrong), &setup).is_err());
    let mut owner = state.clone();
    owner.owner_id = "other".into();
    assert!(PreparedEvent::new(&transition(&owner, &route), &setup).is_err());
    assert_eq!(serde_json::to_vec(&setup).unwrap(), original);
}

#[test]
fn retry_keeps_first_presentation_but_coarser_unique_key_never_hides_another_native_event() {
    let (state, setup) = native();
    let route = instrument();
    let first = PreparedEvent::new(&transition(&state, &route), &setup).unwrap();
    let mut later = transition(&state, &route);
    later.external_name = "Renamed later";
    later.observation_cutoff = 2760;
    let retry = PreparedEvent::new(&later, &setup).unwrap();
    assert!(retry.matches_existing(&saved(&first)));
    assert_eq!(first.payload()["externalName"], "Native resistance");
    let mut record = saved(&first);
    record.details["resistanceShort"]["raw"]["identity"]["consumer"] = json!("other");
    assert!(!retry.matches_existing(&record));
    record = saved(&first);
    record.details["resistanceShort"]["raw"]["identity"]["source"]["snapshot"] = json!("repaired");
    assert!(!retry.matches_existing(&record));
    record = saved(&first);
    record.details["resistanceShort"]["binding"]["scope"]["generation"] = json!(2);
    assert!(!retry.matches_existing(&record));
    record = saved(&first);
    record.price = "100.00000001".into();
    assert!(!retry.matches_existing(&record));
    record = saved(&first);
    record.details = Value::Null;
    assert!(!retry.matches_existing(&record));
    record = saved(&first);
    record.close += chrono::Duration::seconds(60);
    assert!(!retry.matches_existing(&record));
    record = saved(&first);
    record.params["minScore"] = json!(99);
    assert!(!retry.matches_existing(&record));
}

#[test]
fn json_depth_nodes_escaped_strings_and_numeric_expansion_are_bounded_without_truncation() {
    for value in [
        json!({"huge":"x".repeat(33000)}),
        json!({"escaped":"\u{1}".repeat(6000)}),
    ] {
        assert!(matches!(
            bounded_json(&value, MAX_PAYLOAD_BYTES),
            Err(Error::ResourceLimit)
        ));
    }
    let many = Value::Array(vec![Value::Null; 4097]);
    assert!(bounded_json(&many, MAX_PAYLOAD_BYTES).is_err());
    let mut deep = Value::Null;
    for _ in 0..34 {
        deep = json!([deep]);
    }
    assert!(bounded_json(&deep, MAX_PAYLOAD_BYTES).is_err());
    let huge: Value = serde_json::from_str("{\"number\":1e100000}").unwrap();
    assert!(bounded_json(&huge, MAX_PAYLOAD_BYTES).is_err());
    bounded_json(
        &json!({"exact":"9007199254740993.00000001","finite":1e-8}),
        MAX_DETAILS_BYTES,
    )
    .unwrap();
}

pub(super) fn adaptive_delivery_event(start: i64, owner: &str, slot: i64, generation: i64, revision: i64) -> PreparedEvent {
    let (state, raw) = native_at(start);
    let mut identity = state.identity().clone();
    identity.owner_id = owner.into();
    identity.scope = Scope::Adaptive { profile_id: slot, generation_id: generation };
    let route = instrument();
    let mut captured = recommendation(&identity);
    captured["slotId"] = json!(slot);
    captured["generationId"] = json!(generation);
    PreparedEvent::new(&Transition {
        state: &identity, instrument: &route, from_open_unix: start,
        next_open_unix: raw.close_time_unix, observation_cutoff: raw.close_time_unix,
        config_revision: Some(revision), fixed_fence: None,
        external_name: "Native resistance", recommendation: Some(&captured),
    }, &raw).unwrap()
}

#[test]
fn native_adaptive_delivery_binds_original_owner_profile_generation_revision_and_close() {
    let event = adaptive_delivery_event(0, "owner", 7, 9, 13);
    let close = event.close.timestamp();
    assert!(adaptive_payload_matches("owner", Some(7), Some(9), Some(13), close, event.payload()));
    for (owner, slot, generation, revision, at) in [
        ("other", Some(7), Some(9), Some(13), close),
        ("owner", Some(8), Some(9), Some(13), close),
        ("owner", Some(7), Some(10), Some(13), close),
        ("owner", Some(7), Some(9), Some(14), close),
        ("owner", Some(7), Some(9), Some(13), close + 60),
        ("owner", None, Some(9), Some(13), close),
        ("owner", Some(7), Some(0), Some(13), close),
    ] {
        assert!(!adaptive_payload_matches(owner, slot, generation, revision, at, event.payload()));
    }
}

#[test]
fn native_adaptive_delivery_rejects_spliced_raw_scope_route_and_recommendation() {
    let event = adaptive_delivery_event(0, "owner", 7, 9, 13);
    for (pointer, value) in [
        ("/rawKind", json!("other/v1")),
        ("/raw/algorithmId", json!(setups_domain::SPIKE_ALGORITHM_ID)),
        ("/raw/algorithmVersion", json!("unsupported")),
        ("/raw/identity/source/snapshot", json!("different-source")),
        ("/raw/params/cooldownMinutes", json!(6)),
        ("/resistanceContext/ownerId", json!("other")),
        ("/resistanceContext/configRevision", json!(14)),
        ("/resistanceContext/scope", json!({"kind":"fixed","generation":9})),
        ("/instrument/symbol", json!("OTHER")),
        ("/recommendation/ownerId", json!("other")),
        ("/recommendation/slotId", json!(8)),
        ("/recommendation/generationId", json!(10)),
        ("/recommendation/params/minScore", json!(2)),
        ("/recommendation/direction", json!("long")),
        ("/recommendation/provenance/algorithmVersion", json!("unsupported")),
        ("/externalName", json!("not-admitted")),
    ] {
        let mut payload = event.payload().clone();
        *payload.pointer_mut(pointer).unwrap() = value;
        assert!(!adaptive_payload_matches("owner", Some(7), Some(9), Some(13), event.close.timestamp(), &payload), "{pointer}");
    }
}

#[test]
fn native_adaptive_delivery_is_bounded_and_never_treats_fixed_or_legacy_as_adaptive() {
    let event = adaptive_delivery_event(0, "owner", 7, 9, 13);
    let mut oversized = event.payload().clone();
    oversized["extra"] = json!("x".repeat(MAX_PAYLOAD_BYTES));
    assert!(!adaptive_payload_matches("owner", Some(7), Some(9), Some(13), event.close.timestamp(), &oversized));
    let (identity, raw) = native();
    let route = instrument();
    let fixed = PreparedEvent::new(&transition(&identity, &route), &raw).unwrap();
    assert!(!adaptive_payload_matches("admin", Some(7), Some(9), Some(13), raw.close_time_unix, fixed.payload()));
    assert!(!adaptive_payload_matches("owner", Some(7), Some(9), Some(13), 60, &json!({"raw":{"algorithmId":setups_domain::SPIKE_ALGORITHM_ID}})));
}
