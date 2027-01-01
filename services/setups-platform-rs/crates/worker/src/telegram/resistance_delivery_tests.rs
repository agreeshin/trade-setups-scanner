use super::*;
use serde_json::json;
use setups_db::{
    continuous::outbox::resistance as carrier,
    resistance_live::{self, Scope, fixed},
};
use setups_detector::{ResistanceBootstrap, ResistanceShortDetector};
use setups_domain::resistance::{
    RESISTANCE_SHORT_ALGORITHM_ID as ALGORITHM, RESISTANCE_SHORT_ALGORITHM_VERSION as VERSION,
};

pub(crate) fn fixture(adaptive: bool) -> (TelegramJob, carrier::PreparedEvent) {
    fixture_admitted(adaptive, None)
}
fn fixture_admitted(
    adaptive: bool,
    admitted: Option<(&fixed::Fence, i64)>,
) -> (TelegramJob, carrier::PreparedEvent) {
    let owner = if adaptive { "owner" } else { "admin" };
    // Three complete 15m buckets, not a partial current-clock first bucket.
    let start = admitted
        .map(|(_, start)| start)
        .unwrap_or_else(|| chrono::Utc::now().timestamp().div_euclid(900) * 900 - 45 * 60);
    let mut identity: setups_detector::ResistanceDetectorIdentity = serde_json::from_value(json!({
        "consumer":"fixture", "source":{"venue":"bybit","instrument":"TEST","source":"canonical-1m",
            "snapshot":"native-delivery-source","timeframe":{"kind":"fixed","seconds":60,"alignment_offset_seconds":0},"canonical_start":start}
    })).unwrap();
    let source = fixed::Source::from_detector(&identity).unwrap();
    let fence = admitted
        .map(|(fence, _)| fence.clone())
        .unwrap_or_else(|| fixed::Fence {
            version: 1,
            algorithm_version: VERSION.into(),
            generation: 3,
            instrument_key: "bybit/linear/TEST".into(),
            source: fixed::SourceHead {
                generation: 1,
                hash: source.hash().into(),
            },
        });
    identity.consumer = if adaptive {
        "adaptive-owner-7-9".into()
    } else {
        fence.consumer_id(owner).unwrap()
    };
    let params = serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,
        "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap();
    let mut detector = ResistanceShortDetector::new(
        identity,
        params,
        ResistanceBootstrap::CausalWarmup {
            emission_floor: start,
        },
        Default::default(),
    )
    .unwrap();
    let mut setup = None;
    for minute in 0..45 {
        let high = if minute == 1 { "200" } else { "100" };
        let input = serde_json::from_value(json!({"high":high,"low":"100","close":"100"})).unwrap();
        let result = detector
            .push(start + minute * 60, Some(input), start + (minute + 1) * 60)
            .unwrap();
        if result.setup.is_some() {
            setup = result.setup;
        }
    }
    let mut raw = setup.expect("real native detector emits a pivot setup");
    raw.close_price = serde_json::from_value(json!("9007199254740993.00000001")).unwrap();
    let scope = if adaptive {
        Scope::Adaptive {
            profile_id: 7,
            generation_id: 9,
        }
    } else {
        Scope::Fixed {
            generation: fence.generation,
        }
    };
    let state = resistance_live::PreparedState::capture(
        owner.into(),
        "bybit/linear/TEST".into(),
        scope,
        &detector,
    )
    .unwrap();
    let recommendation = json!({"ownerId":owner,"slotId":7,"generationId":9,"studyId":21,
        "externalName":"Captured <literal> name","params":raw.params,"direction":"short","tpPct":14,"slPct":4,
        "rawR":0.3,"meanR":0.2,"robustScore":0.1,"timeShiftMinutes":3,"priceChangePct":-1,
        "clusterEnabled":false,"clusterGapMinutes":null,"rawSignalAt":raw.close_time_unix,
        "recommendedEntryAt":raw.close_time_unix+180,
        "provenance":{"algorithmId":ALGORITHM,"algorithmVersion":VERSION,"optimizerVersion":"native-fixture-1",
            "seed":1,"snapshotHash":"separate-research-source","capturedAt":"2026-12-04T00:00:00Z",
            "fromUnix":start-86400,"toUnix":start-60,"observationCutoff":start-60}});
    let instrument = carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "TEST".into(),
    };
    let event = carrier::PreparedEvent::new(
        &carrier::Transition {
            state: state.identity(),
            instrument: &instrument,
            from_open_unix: start,
            next_open_unix: detector.next_open_at(),
            observation_cutoff: detector.next_open_at(),
            config_revision: adaptive.then_some(13),
            fixed_fence: (!adaptive).then(|| fence.clone()),
            external_name: "Captured <literal> name",
            recommendation: adaptive.then_some(&recommendation),
        },
        &raw,
    )
    .unwrap();
    let config = event.fixed_config().cloned();
    (
        TelegramJob {
            channel_id:None,target:None,waiting:false,
            id: 1,
            setup_id: 42,
            delivery_id: "source:setup:resistance:42".into(),
            endpoint_url: "https://relay.example/".into(),
            settings_revision: 1,
            owner_id: owner.into(),
            algorithm_id: ALGORITHM.into(),
            slot_id: adaptive.then_some(7),
            fixed_profile_id: None,
            generation_id: adaptive.then_some(9),
            config_revision: adaptive.then_some(13),
            fixed_config: config,
            lease_token: 1,
            wire_version: 2,
            raw_close_unix: raw.close_time_unix,
            expires_at_unix: raw.close_time_unix + 3600,
            attempts: 1,
            payload: event.payload().clone(),
            request_body: None,
        },
        event,
    )
}

#[test]
fn fixed_message_native_preserves_exact_zero_gate() {
    let (mut job, _) = fixture(false);
    job.payload["fixedRecommendation"] = json!({"direction":"short","tpPct":10,"slPct":2,
        "timeShiftMinutes":0,"priceChangePct":0});
    let body = render_message(&job, job.raw_close_unix).unwrap();
    let text = protocol::RelayMessage::parse(&body, job.raw_close_unix).unwrap().text;
    assert!(text.contains("не ниже 9007199254740993,00000001 USDT"), "{text}");
    assert!(text.contains("Captured <literal> name"));
    assert!(!text.contains("Исследование"));
}

#[test]
fn native_delivery_fixed_is_short_exact_price_and_score_without_watch_coercion() {
    let (job, _) = fixture(false);
    let body = render_message(&job, job.raw_close_unix).unwrap();
    let message = protocol::RelayMessage::parse(&body, job.raw_close_unix).unwrap();
    assert!(
        message
            .text
            .starts_with("SHORT TEST · Captured <literal> name\nbybit · ")
    );
    assert!(message.text.contains("Цена: 9007199254740993.00000001"));
    assert!(
        message
            .text
            .contains(&format!("Score: {}", job.payload["raw"]["score"]))
    );
    assert!(!message.text.contains("WATCH"));
    assert_eq!(message.expires_at, job.expires_at_unix);
    assert_eq!(render_message(&job, job.raw_close_unix + 1).unwrap(), body);
    assert!(
        serde_json::from_value::<setups_domain::SpikeSetup>(job.payload["raw"].clone()).is_err()
    );
}

#[tokio::test]
async fn native_delivery_saved_short_recommendation_is_text_only_without_chart_or_database_reads() {
    let (job, _) = fixture(true);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(20))
        .connect_lazy("postgres://127.0.0.1:1/unreachable_test")
        .unwrap();
    let content = saved_presentation_with_lane(&pool, &job, None, None, None)
        .await
        .unwrap();
    assert!(content.png.is_none());
    assert_eq!(
        content.unavailable_reason,
        Some("png_native_contract_unavailable")
    );
    assert!(
        content
            .text
            .contains("TP = 14%, SL = 4% (от фактической цены входа)")
    );
    assert!(content.text.contains("изменение цены от сигнала > -1%"));
    assert!(
        content.text.contains(
            &chrono::DateTime::from_timestamp(job.raw_close_unix + 180, 0)
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S UTC")
                .to_string()
        )
    );
    assert!(
        !content.text.contains("WATCH")
            && !content.text.contains("LONG")
            && !content.text.contains("матожидания")
    );
    let rendered = render_v2_message(&job, job.raw_close_unix, content, true).unwrap();
    assert_eq!(
        rendered.diagnostic.as_ref().unwrap().code,
        "png_native_contract_unavailable"
    );
    let message = v2::RelayMessage::parse(&rendered.body, job.expires_at_unix).unwrap();
    assert!(message.attachment.is_none());
    assert_eq!(message.expires_at, job.expires_at_unix);
    let repeated = render_v2_message(
        &job,
        job.raw_close_unix + 1,
        saved_presentation_with_lane(&pool, &job, None, None, None)
            .await
            .unwrap(),
        false,
    )
    .unwrap();
    assert_eq!(repeated.body, rendered.body);
    pool.close().await;
}

#[test]
fn native_delivery_fixed_requires_bound_durable_token_not_legacy_params_equality() {
    let (job, _) = fixture(false);
    assert!(
        db::resistance_fixed_fence(
            &job.owner_id,
            job.raw_close_unix,
            &job.payload,
            job.fixed_config.as_ref().unwrap()
        )
        .is_some()
    );
    let mut missing = job.clone();
    missing
        .fixed_config
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("resistanceFence");
    assert!(render_message(&missing, job.raw_close_unix).is_err());
    for (field, value) in [
        ("generation", json!(5)),
        ("version", json!(2)),
        ("instrumentKey", json!("bybit/linear/OTHER")),
    ] {
        let mut bad = job.clone();
        bad.fixed_config.as_mut().unwrap()["resistanceFence"][field] = value;
        assert!(render_message(&bad, job.raw_close_unix).is_err(), "{field}");
    }
    let mut bad = job.clone();
    bad.fixed_config.as_mut().unwrap()["resistanceFence"]["source"]["hash"] = json!("0".repeat(64));
    assert!(render_message(&bad, job.raw_close_unix).is_err());
    let mut bad = job.clone();
    bad.payload["raw"]["identity"]["source"]["snapshot"] = json!("repaired");
    assert!(render_message(&bad, job.raw_close_unix).is_err());
}

#[test]
fn native_delivery_rejects_mixed_modes_forged_recommendations_and_legacy_chart_markers() {
    let (job, _) = fixture(true);
    for (field, value) in [
        ("direction", json!("long")),
        ("ownerId", json!("other")),
        ("slotId", json!(8)),
        ("generationId", json!(10)),
        ("externalName", json!("Renamed")),
        ("params", json!({"priceGrowthPct":"12"})),
        ("rawSignalAt", json!(0)),
        ("recommendedEntryAt", json!(0)),
        ("timeShiftMinutes", json!(-1)),
    ] {
        let mut bad = job.clone();
        bad.payload["recommendation"][field] = value;
        assert!(render_message(&bad, job.raw_close_unix).is_err(), "{field}");
    }
    let mut bad = job.clone();
    bad.payload["chartPresentation"] = json!("observed-v2");
    assert!(render_message(&bad, job.raw_close_unix).is_err());
    let mut bad = job.clone();
    bad.raw_close_unix += 60;
    assert!(render_message(&bad, job.raw_close_unix).is_err());
    let mut bad = job.clone();
    bad.algorithm_id = "price_volume_spike".into();
    assert!(render_message(&bad, job.raw_close_unix).is_err());
    let mut bad = job.clone();
    bad.payload.as_object_mut().unwrap().remove("rawKind");
    assert!(render_message(&bad, job.raw_close_unix).is_err());
    let mut bad = job;
    bad.fixed_config = Some(json!({}));
    assert!(render_message(&bad, bad.raw_close_unix).is_err());
}

#[tokio::test]
async fn native_delivery_fixed_v2_is_ordinary_text_not_an_adaptive_chart_fallback() {
    let (job, _) = fixture(false);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(20))
        .connect_lazy("postgres://127.0.0.1:1/unreachable_test")
        .unwrap();
    let content = saved_presentation_with_lane(&pool, &job, None, None, None)
        .await
        .unwrap();
    assert!(content.png.is_none());
    assert!(content.unavailable_reason.is_none());
    let rendered = render_v2_message(&job, job.raw_close_unix, content, true).unwrap();
    assert!(rendered.diagnostic.is_none());
    assert!(
        v2::RelayMessage::parse(&rendered.body, job.raw_close_unix)
            .unwrap()
            .text
            .starts_with("SHORT")
    );
    pool.close().await;
}

#[tokio::test]
async fn native_delivery_postgres_permission_freeze_and_stop_start_without_transport() {
    use futures::FutureExt;
    use sqlx::{
        Connection,
        postgres::{PgConnectOptions, PgPoolOptions},
    };
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; isolated native delivery DB test skipped");
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "resistance_delivery_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let task_pool = pool.clone();
    let result = std::panic::AssertUnwindSafe(async move {
        let pool = task_pool;
        let baseline = include_str!("../../../db/migrations/0010_baseline.sql").lines()
            .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public; create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null); insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        let (fixture, _) = fixture(false);
        setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":3600})).await.unwrap();
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        setups_db::settings_set(&pool,"algorithm:resistance_short",&json!({"enabled":true,"params":fixture.payload["raw"]["params"]})).await.unwrap();
        let config = db::get_config(&pool).await.unwrap();
        db::set_config(&pool,config.revision,true,"https://relay.example").await.unwrap();
        super::tests::route_fixture(&pool,"resistance_short").await;
        let control = fixed::read_control(&pool).await.unwrap(); assert_eq!(control.generation,3);
        let raw: setups_detector::ResistanceShortSetup = serde_json::from_value(fixture.payload["raw"].clone()).unwrap();
        let source = fixed::Source::from_detector(&raw.identity).unwrap();
        let mut tx = pool.begin().await.unwrap();
        let admitted = fixed::bind_source_in(&mut tx,&control,"bybit/linear/TEST",None,&source).await.unwrap().unwrap();
        let (_,event) = fixture_admitted(false,Some((&admitted,raw.identity.source.canonical_start)));
        carrier::persist_in(&mut tx,&event).await.unwrap();
        tx.commit().await.unwrap();
        let job = db::claim(&pool,"native-delivery-fixture",1).await.unwrap().remove(0);
        assert_eq!(job.fixed_config.as_ref().unwrap()["resistanceFence"],json!(admitted));
        let stored_push: serde_json::Value = sqlx::query_scalar("select fixed_config from adaptive_notification_outbox where setup_id=$1")
            .bind(job.setup_id as i32).fetch_one(&pool).await.unwrap();
        assert_eq!(stored_push,job.fixed_config.clone().unwrap());
        assert!(db::permitted(&pool,"native-delivery-fixture",&job).await.unwrap());
        let content = saved_presentation_with_lane(&pool,&job, None, None, None).await.unwrap();
        let body = render_v2_message(&job,job.raw_close_unix,content,true).unwrap().body;
        let mut value:serde_json::Value=serde_json::from_slice(&body).unwrap();
        value["version"]=json!(3);value["channelId"]=json!(job.channel_id);
        let body=serde_json::to_vec(&value).unwrap();
        assert_eq!(db::freeze_message(&pool,"native-delivery-fixture",&job,&body).await.unwrap(),Some(body.clone()));
        assert_eq!(db::freeze_message(&pool,"native-delivery-fixture",&job,&body).await.unwrap(),Some(body.clone()));
        setups_db::settings_set(&pool,"live",&json!({"enabled":false})).await.unwrap();
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        assert!(!db::permitted(&pool,"native-delivery-fixture",&job).await.unwrap());
        let saved: (Vec<u8>,i64) = sqlx::query_as("select request_body,extract(epoch from expires_at)::bigint from telegram_delivery_outbox where id=$1")
            .bind(job.id).fetch_one(&pool).await.unwrap();
        assert_eq!(saved,(body,job.expires_at_unix));
    }).catch_unwind().await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
