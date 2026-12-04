use super::*;
use crate::resistance_live::{self, Limits};
use setups_detector::ResistanceShortDetector;

const INSTRUMENT: &str = "bybit/linear/TEST";

async fn isolated<F, Fut>(test: F)
where
    F: FnOnce(PgPool) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    crate::resistance_live::tests::isolated(|pool| async move {
        sqlx::raw_sql(include_str!(
            "../../../migrations/0035_resistance_fixed_fence.sql"
        ))
        .execute(&pool)
        .await
        .unwrap();
        test(pool).await;
    })
    .await;
}

fn source(snapshot: &str) -> Source {
    let run = crate::resistance_live::tests::detector("source-fixture", snapshot);
    Source::from_detector(run.identity()).unwrap()
}

async fn admit(pool: &PgPool) -> (Control, Fence, Source) {
    let run = crate::resistance_live::tests::detector("source-fixture", "source-A");
    crate::settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    crate::settings_set(
        pool,
        "algorithm:resistance_short",
        &json!({
            "enabled":true,"params":run.params(),"externalName":"Original"
        }),
    )
    .await
    .unwrap();
    let control = read_control(pool).await.unwrap();
    let source = Source::from_detector(run.identity()).unwrap();
    let mut tx = pool.begin().await.unwrap();
    let fence = bind_source_in(&mut tx, &control, INSTRUMENT, None, &source)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    (control, fence, source)
}

fn prepared(control: &Control, fence: &Fence, source: &Source) -> PreparedState {
    let identity = serde_json::from_value(json!({"source":source.document(),
        "consumer":fence.consumer_id("owner").unwrap()}))
    .unwrap();
    let run = ResistanceShortDetector::new(
        identity,
        control.params.clone(),
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 3600,
        },
        Default::default(),
    )
    .unwrap();
    PreparedState::capture(
        "owner".into(),
        INSTRUMENT.into(),
        Scope::Fixed {
            generation: fence.generation,
        },
        &run,
    )
    .unwrap()
}

async fn permitted(pool: &PgPool, fence: &Fence) -> bool {
    let mut tx = pool.begin().await.unwrap();
    let result = notification_permitted_in(&mut tx, fence).await.unwrap();
    tx.commit().await.unwrap();
    result
}

#[tokio::test]
async fn resistance_fixed_initial_projection_preserves_existing_settings() {
    crate::resistance_live::tests::isolated(|pool| async move {
        crate::settings_set(&pool, "live", &json!({"enabled":true,"sentinel":[1,2]}))
            .await
            .unwrap();
        crate::settings_set(
            &pool,
            "algorithm:resistance_short",
            &json!({"enabled":false,"params":{},"externalName":"Kept"}),
        )
        .await
        .unwrap();
        let before: Vec<Value> =
            sqlx::query_scalar("select to_jsonb(s) from settings s order by key")
                .fetch_all(&pool)
                .await
                .unwrap();
        sqlx::raw_sql(include_str!(
            "../../../migrations/0035_resistance_fixed_fence.sql"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let initial = read_control(&pool).await.unwrap();
        assert_eq!(initial.generation, 1);
        assert!(!initial.enabled);
        assert_eq!(initial.params, ResistanceShortParams::default());
        assert_eq!(
            sqlx::query_scalar::<_, Value>("select to_jsonb(s) from settings s where key='live'")
                .fetch_one(&pool)
                .await
                .unwrap()["value"],
            json!({"enabled":true,"sentinel":[1,2]})
        );
        let after: Vec<Value> =
            sqlx::query_scalar("select to_jsonb(s) from settings s order by key")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(before, after);
        crate::settings_set(
            &pool,
            "algorithm:resistance_short",
            &json!({"enabled":true,"params":{}}),
        )
        .await
        .unwrap();
        assert_eq!(read_control(&pool).await.unwrap().generation, 2);
    })
    .await;
}

#[tokio::test]
async fn resistance_fixed_stop_start_rejects_old_state_and_notification_tokens() {
    isolated(|pool| async move {
        let (control, original, source) = admit(&pool).await;
        let state = prepared(&control, &original, &source);
        let frozen: Fence =
            serde_json::from_value(serde_json::to_value(&original).unwrap()).unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            state_permitted_in(&mut tx, &original, &state)
                .await
                .unwrap()
        );
        tx.rollback().await.unwrap();
        crate::settings_set(&pool, "live", &json!({"enabled":false}))
            .await
            .unwrap();
        assert!(!permitted(&pool, &frozen).await);
        crate::settings_set(&pool, "live", &json!({"enabled":true}))
            .await
            .unwrap();
        let current = read_control(&pool).await.unwrap();
        assert!(current.enabled);
        assert_eq!(current.generation, control.generation + 2);
        assert_eq!(current.params, control.params);
        assert!(!permitted(&pool, &frozen).await);
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !state_permitted_in(&mut tx, &original, &state)
                .await
                .unwrap()
        );
        let fresh = read_fence_in(&mut tx, INSTRUMENT).await.unwrap().unwrap();
        let fresh_state = prepared(&current, &fresh.fence, &source);
        assert_ne!(
            fresh.fence.consumer_id("owner").unwrap(),
            original.consumer_id("owner").unwrap()
        );
        assert!(
            state_permitted_in(&mut tx, &fresh.fence, &fresh_state)
                .await
                .unwrap()
        );
        resistance_live::compare_and_swap_in(&mut tx, &fresh_state, None, Limits::default())
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn resistance_fixed_direct_merge_parameter_aba_and_algorithm_stop_are_fenced() {
    isolated(|pool| async move {
        let (control, original, _) = admit(&pool).await;
        let a = serde_json::to_value(&control.params).unwrap();
        let mut b = control.params.clone(); b.min_score += 1;
        // Exact writer shape used by API update_algorithm, bypassing settings_set.
        for params in [serde_json::to_value(b).unwrap(), a] {
            sqlx::query("insert into settings(key,value,updated_at) values('algorithm:resistance_short',$1,now()) on conflict(key) do update set value=settings.value||excluded.value,updated_at=now()")
                .bind(json!({"params":params})).execute(&pool).await.unwrap();
        }
        let current = read_control(&pool).await.unwrap();
        assert_eq!(current.params, control.params);
        assert_eq!(current.generation, control.generation + 2);
        assert!(!permitted(&pool, &original).await);
        let mut tx = pool.begin().await.unwrap();
        let before_stop = read_fence_in(&mut tx, INSTRUMENT).await.unwrap().unwrap().fence;
        tx.commit().await.unwrap();
        sqlx::query("update settings set value=jsonb_set(value,'{enabled}','false') where key='algorithm:resistance_short'").execute(&pool).await.unwrap();
        sqlx::query("update settings set value=jsonb_set(value,'{enabled}','true') where key='algorithm:resistance_short'").execute(&pool).await.unwrap();
        assert!(!permitted(&pool, &before_stop).await);
        assert_eq!(read_control(&pool).await.unwrap().generation, current.generation + 2);
    }).await;
}

#[tokio::test]
async fn resistance_fixed_unrelated_noop_and_rename_writes_preserve_generation() {
    isolated(|pool| async move {
        let (initial, fence, _) = admit(&pool).await;
        for (key, value) in [
            ("ui", json!({"theme":"dark"})),
            ("live-status", json!({"running":true})),
            ("algorithm:price_volume_spike", json!({"enabled":false,"params":{"x":1}})),
            ("instrument-list:history", json!({"configured":true})),
            ("live-checkpoint:99", json!({"nextUnix":60})),
        ] { crate::settings_set(&pool, key, &value).await.unwrap(); }
        sqlx::query("update settings set value=value||'{\"externalName\":\"Renamed\",\"displaySentinel\":3}'::jsonb where key='algorithm:resistance_short'").execute(&pool).await.unwrap();
        sqlx::query("update settings set updated_at=clock_timestamp(),value=value||'{}'::jsonb where key in ('live','algorithm:resistance_short')").execute(&pool).await.unwrap();
        sqlx::query("insert into instrument_lists(list_type,exchange_code,category,symbol) values('history','bybit','linear','OTHER')").execute(&pool).await.unwrap();
        assert_eq!(read_control(&pool).await.unwrap(), initial);
        assert!(permitted(&pool, &fence).await);
        assert_eq!(crate::settings_get(&pool, "algorithm:resistance_short").await.unwrap().unwrap()["externalName"], "Renamed");
    }).await;
}

#[tokio::test]
async fn resistance_fixed_same_transaction_aba_and_rollback_are_exact() {
    isolated(|pool| async move {
        let (initial, original, source_a) = admit(&pool).await;
        let source_b = source("source-B");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("update settings set value='{\"enabled\":false}' where key='live'")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("update settings set value='{\"enabled\":true}' where key='live'")
            .execute(&mut *tx)
            .await
            .unwrap();
        let within = lock_control_in(&mut tx).await.unwrap();
        assert_eq!(within.generation, initial.generation + 2);
        let replaced = bind_source_in(
            &mut tx,
            &within,
            INSTRUMENT,
            Some(&original.source),
            &source_b,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(replaced.source.generation, original.source.generation + 1);
        tx.rollback().await.unwrap();
        assert_eq!(read_control(&pool).await.unwrap(), initial);
        assert!(permitted(&pool, &original).await);
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(
            read_fence_in(&mut tx, INSTRUMENT)
                .await
                .unwrap()
                .unwrap()
                .source,
            source_a
        );
        sqlx::query("update settings set value='{\"enabled\":false}' where key='live'")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("update settings set value='{\"enabled\":true}' where key='live'")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            read_control(&pool).await.unwrap().generation,
            initial.generation + 2
        );
        assert!(!permitted(&pool, &original).await);
    })
    .await;
}

#[tokio::test]
async fn resistance_fixed_source_aba_stale_cas_and_capacity_fail_closed() {
    isolated(|pool| async move {
        let (control, original, source_a) = admit(&pool).await;
        let source_b = source("source-B");
        let state = prepared(&control, &original, &source_a);
        let mut tx = pool.begin().await.unwrap();
        assert!(bind_source_in(&mut tx, &control, INSTRUMENT, None, &source_b).await.unwrap().is_none());
        let second = bind_source_in(&mut tx, &control, INSTRUMENT, Some(&original.source), &source_b).await.unwrap().unwrap();
        assert!(bind_source_in(&mut tx, &control, INSTRUMENT, Some(&original.source), &source_a).await.unwrap().is_none());
        let third = bind_source_in(&mut tx, &control, INSTRUMENT, Some(&second.source), &source_a).await.unwrap().unwrap();
        assert_eq!(third.source.hash, original.source.hash);
        assert_eq!(third.source.generation, original.source.generation + 2);
        assert!(!state_permitted_in(&mut tx, &original, &state).await.unwrap());
        tx.commit().await.unwrap();
        assert!(!permitted(&pool, &original).await);
        assert!(permitted(&pool, &third).await);
        sqlx::query("insert into resistance_fixed_sources(instrument_key,generation,source_identity,source_hash) select 'bybit/linear/S'||n,1,$1,$2 from generate_series(1,$3) n")
            .bind(source_a.document()).bind(source_a.hash()).bind(MAX_SOURCES - 1).execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(matches!(bind_source_in(&mut tx, &control, "bybit/linear/OVER", None, &source_a).await, Err(Error::ResourceLimit)));
        tx.rollback().await.unwrap();
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from resistance_fixed_sources").fetch_one(&pool).await.unwrap(), MAX_SOURCES);
    }).await;
}

#[tokio::test]
async fn resistance_fixed_source_absence_race_has_one_winner() {
    isolated(|pool| async move {
        crate::settings_set(&pool, "live", &json!({"enabled":true}))
            .await
            .unwrap();
        let control = read_control(&pool).await.unwrap();
        let source = source("source-A");
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let pool = pool.clone();
            let control = control.clone();
            let source = source.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                let mut tx = pool.begin().await.unwrap();
                barrier.wait().await;
                let result = bind_source_in(&mut tx, &control, INSTRUMENT, None, &source)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                result
            }));
        }
        let mut wins = 0;
        for task in tasks {
            wins += usize::from(task.await.unwrap().is_some());
        }
        assert_eq!(wins, 1);
    })
    .await;
}

#[tokio::test]
async fn resistance_fixed_control_lock_linearizes_writer_commit_without_settings_row_locks() {
    isolated(|pool| async move {
        let (_, fence, _) = admit(&pool).await;
        let mut reader = pool.begin().await.unwrap();
        assert!(
            notification_permitted_in(&mut reader, &fence)
                .await
                .unwrap()
        );
        let (ready, received) = tokio::sync::oneshot::channel();
        let writer_pool = pool.clone();
        let mut writer = tokio::spawn(async move {
            let mut tx = writer_pool.begin().await.unwrap();
            sqlx::query("update settings set value='{\"enabled\":false}' where key='live'")
                .execute(&mut *tx)
                .await
                .unwrap();
            ready.send(()).unwrap();
            tx.commit().await.unwrap();
        });
        received.await.unwrap();
        tokio::select! {
            result = &mut writer => panic!("writer committed through a held fence: {result:?}"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(40)) => {},
        }
        assert!(
            notification_permitted_in(&mut reader, &fence)
                .await
                .unwrap()
        );
        reader.commit().await.unwrap();
        writer.await.unwrap();
        assert!(!permitted(&pool, &fence).await);
    })
    .await;
}

#[tokio::test]
async fn resistance_fixed_live_selection_and_delete_reinsert_cannot_aba() {
    isolated(|pool| async move {
        let (_, initial, _) = admit(&pool).await;
        crate::controls::replace_instrument_list(
            &pool,
            "live",
            &[("bybit".into(), "linear".into(), "TEST".into())],
        )
        .await
        .unwrap();
        crate::settings_set(&pool, "instrument-list:live", &json!({"configured":true}))
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let selected = read_fence_in(&mut tx, INSTRUMENT)
            .await
            .unwrap()
            .unwrap()
            .fence;
        tx.commit().await.unwrap();
        assert!(!permitted(&pool, &initial).await);
        assert!(permitted(&pool, &selected).await);
        crate::controls::replace_instrument_list(&pool, "live", &[])
            .await
            .unwrap();
        assert!(!permitted(&pool, &selected).await);
        crate::controls::replace_instrument_list(
            &pool,
            "live",
            &[("bybit".into(), "linear".into(), "TEST".into())],
        )
        .await
        .unwrap();
        assert!(!permitted(&pool, &selected).await);
        let mut tx = pool.begin().await.unwrap();
        let before_delete = read_fence_in(&mut tx, INSTRUMENT)
            .await
            .unwrap()
            .unwrap()
            .fence;
        tx.commit().await.unwrap();
        sqlx::query("delete from settings where key='live'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("insert into settings(key,value) values('live','{\"enabled\":true}')")
            .execute(&pool)
            .await
            .unwrap();
        assert!(!permitted(&pool, &before_delete).await);
    })
    .await;
}
