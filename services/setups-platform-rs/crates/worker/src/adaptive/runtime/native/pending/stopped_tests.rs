//! Schema-only fixture documents below are NOT sealed proofs/admissions.
//! Runtime epochs/tags stay absent; sealer/budget/lineage belong to 0040.
use super::*;

fn code(error: sqlx::Error) -> String {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .unwrap()
        .into_owned()
}
async fn insert(pool: &PgPool, row: &Value) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    sqlx::query("insert into native_stopped_predecessors(owner_id,profile_id,epoch_revision,authority_revision,target_generation_id,dormant_generation_id,manifest_hash,scope_count,body_count,proof) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) on conflict do nothing")
        .bind(row["owner"].as_str().unwrap()).bind(row["profile"].as_i64().unwrap()).bind(row["epoch"].as_i64().unwrap()).bind(row["authority"].as_i64().unwrap())
        .bind(row["target"].as_i64().unwrap()).bind(row["dormant"].as_i64()).bind(row["hash"].as_str().unwrap()).bind(row["scope"].as_i64().unwrap() as i32)
        .bind(row["count"].as_i64().unwrap() as i32).bind(&row["proof"]).execute(pool).await
}
async fn pin(pool: &PgPool, row: &Value) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    sqlx::query("insert into native_stopped_body_pins(state_id,owner_id,profile_id,lane_key,instrument_key,first_epoch_revision,state_retired,source_generation_id) values($1,$2,$3,$4,$5,$6,$7,$8) on conflict do nothing")
        .bind(row["state"].as_i64().unwrap()).bind(row["owner"].as_str().unwrap()).bind(row["profile"].as_i64().unwrap()).bind(row["lane"].as_str().unwrap())
        .bind(row["key"].as_str().unwrap()).bind(row["epoch"].as_i64().unwrap()).bind(row["retired"].as_bool().unwrap()).bind(row["source"].as_i64().unwrap()).execute(pool).await
}
async fn inventory(pool: &PgPool) -> Value {
    sqlx::query_scalar("select jsonb_build_object('manifests',(select coalesce(jsonb_agg(to_jsonb(m) order by epoch_revision),'[]') from native_stopped_predecessors m),'pins',(select coalesce(jsonb_agg(to_jsonb(p) order by state_id),'[]') from native_stopped_body_pins p))").fetch_one(pool).await.unwrap()
}
async fn no_epochs(pool: &PgPool) {
    assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "select count(*) from adaptive_profiles where native_activation is not null"
        )
        .fetch_one(pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_generations g cross join lateral jsonb_array_elements(g.live_readiness) e where e ? 'nativeProgressEpochRevision' or e ? 'nativeActivationEpochRevision'").fetch_one(pool).await.unwrap(),0);
}
pub(super) async fn exercise(
    pool: &PgPool,
    base: i64,
    active: &continuous::ActiveAdaptiveSlot,
    ready: &native_store::Progress,
    waiting: &native_store::Progress,
) {
    use continuous::profiles::{self, CommandOutcome, ProfileCommand};
    let slot = active.slot_id;
    let generation = active.generation_id;
    no_epochs(pool).await;
    let saved_ready = state::load_head(pool, &ready.head).await.unwrap();
    let saved_waiting = state::load_head(pool, &waiting.head).await.unwrap();
    let original = authority_snapshot(pool, slot, generation).await;
    let roles = references(pool, slot).await;
    assert_eq!(inventory(pool).await, json!({"manifests":[],"pins":[]}));
    // Establish the exact pre-0039 schema while retaining real controller,
    // native bytes/checkpoints and references. Only empty extension is removed.
    sqlx::raw_sql("drop table native_stopped_body_pins;drop table native_stopped_generation_dependencies;drop table native_stopped_predecessors;drop function native_stopped_manifest_immutable();delete from kysely_migration where name in('0039_native_stopped_predecessor.sql','0040_native_stopped_sealer.sql');").execute(pool).await.unwrap();
    assert!(
        setups_db::migrate::ensure_migrations(pool)
            .await
            .unwrap()
            .starts_with("2 applied,")
    );
    assert_eq!(authority_snapshot(pool, slot, generation).await, original);
    assert_eq!(references(pool, slot).await, roles);
    assert_eq!(inventory(pool).await, json!({"manifests":[],"pins":[]}));
    assert!(
        setups_db::migrate::ensure_migrations(pool)
            .await
            .unwrap()
            .starts_with("0 applied,")
    );
    assert_eq!(profiles::accept_handoffs(pool, "admin").await.unwrap(), 0);
    assert_eq!(authority_snapshot(pool, slot, generation).await, original);
    // These two non-accepted generation rows isolate the new target/dormant FKs
    // from existing live pointers. They are schema fixtures, never candidates.
    let mut auxiliary = Vec::new();
    for _ in 0..2 {
        auxiliary.push(sqlx::query_scalar::<_,i64>("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,execution_started_at,observation_cutoff) values('admin','resistance_short',$1,1,1,'completed','{}',clock_timestamp(),0) returning id").bind(slot).fetch_one(pool).await.unwrap());
    }
    let proof = json!({"version":1,"fixture":"unsealed-schema-only","keys":["bybit/linear/TEST","bybit/linear/OTHER"],"bodies":[
        {"generation":generation,"head":ready.head,"source":saved_ready.identity.detector.source,"readToken":ready.read_token},
        {"generation":generation,"head":waiting.head,"source":saved_waiting.identity.detector.source,"readToken":waiting.read_token}]});
    let row = json!({"owner":"admin","profile":slot,"epoch":1,"authority":1,"target":auxiliary[0],"dormant":auxiliary[1],"hash":"a".repeat(64),"scope":2,"count":2,"proof":proof});
    assert_eq!(insert(pool, &row).await.unwrap().rows_affected(), 1);
    let before = inventory(pool).await;
    assert_eq!(insert(pool, &row).await.unwrap().rows_affected(), 0);
    assert_eq!(inventory(pool).await, before);
    let mut invalid = Vec::new();
    for (field, value) in [
        ("owner", json!("")),
        ("epoch", json!(0)),
        ("authority", json!(0)),
        ("profile", json!(slot + 100000)),
        ("target", json!(auxiliary[1] + 100000)),
        ("dormant", json!(auxiliary[1] + 100000)),
        ("hash", json!("A".repeat(64))),
        ("scope", json!(0)),
        ("scope", json!(4001)),
        ("count", json!(-1)),
        ("count", json!(8193)),
    ] {
        let mut r = row.clone();
        r[field] = value;
        invalid.push(r);
    }
    for bad in [
        Value::Null,
        json!([]),
        json!({}),
        json!({"version":null,"keys":[],"bodies":[]}),
        json!({"version":2,"keys":[],"bodies":[]}),
        json!({"version":1,"keys":"not-array","bodies":[]}),
        json!({"version":1,"keys":[],"bodies":[]}),
    ] {
        let mut r = row.clone();
        r["proof"] = bad;
        invalid.push(r);
    }
    let mut huge = row.clone();
    huge["proof"]["oversizedFixture"] = json!("x".repeat(16 * 1024 * 1024 + 1));
    invalid.push(huge);
    let invalid_count = invalid.len();
    for (index, mut bad) in invalid.into_iter().enumerate() {
        if bad["epoch"] == row["epoch"] {
            bad["epoch"] = json!(index as i64 + 10);
            if bad["authority"] == row["authority"] {
                bad["authority"] = bad["epoch"].clone();
            }
        }
        if bad["hash"] == row["hash"] {
            bad["hash"] = json!(format!("{:064x}", index + 10));
        }
        let expected = if ["profile", "target", "dormant"]
            .iter()
            .any(|field| bad[*field] != row[*field])
        {
            "23503"
        } else {
            "23514"
        };
        assert_eq!(code(insert(pool, &bad).await.unwrap_err()), expected);
    }
    for query in [
        "update native_stopped_predecessors set proof=proof where owner_id='admin' and epoch_revision=1",
        "delete from native_stopped_predecessors where owner_id='admin' and epoch_revision=1",
    ] {
        assert_eq!(
            code(sqlx::query(query).execute(pool).await.unwrap_err()),
            "23514"
        );
    }
    for target in &auxiliary {
        assert_eq!(
            code(
                sqlx::query("delete from continuous_generations where id=$1")
                    .bind(target)
                    .execute(pool)
                    .await
                    .unwrap_err()
            ),
            "23503"
        );
    }
    let mut second = row.clone();
    second["epoch"] = json!(2);
    second["authority"] = json!(2);
    second["hash"] = json!("b".repeat(64));
    assert_eq!(insert(pool, &second).await.unwrap().rows_affected(), 1);
    // Schema-only lineage fixture, not a sealer/custody acceptance receipt.
    sqlx::query("insert into native_stopped_generation_dependencies(owner_id,profile_id,epoch_revision,generation_id) values('admin',$1,1,$2),('admin',$1,2,$2)").bind(slot).bind(generation).execute(pool).await.unwrap();
    let pin_row = json!({"state":waiting.head.id,"owner":"admin","profile":slot,"lane":format!("adaptive:{slot}"),"key":"bybit/linear/OTHER","epoch":1,"retired":false,"source":generation});
    assert_eq!(pin(pool, &pin_row).await.unwrap().rows_affected(), 1);
    let pinned = inventory(pool).await;
    let mut duplicate = pin_row.clone();
    duplicate["epoch"] = json!(2);
    assert_eq!(pin(pool, &duplicate).await.unwrap().rows_affected(), 0);
    assert_eq!(inventory(pool).await, pinned);
    // Use the unpinned Ready state for negative pin inserts so ON CONFLICT on
    // an already pinned state cannot hide a different invalid relationship.
    let mut valid_ready = pin_row.clone();
    valid_ready["state"] = json!(ready.head.id);
    valid_ready["key"] = json!("bybit/linear/TEST");
    for (field, value, expected) in [
        ("owner", json!("foreign"), "23503"),
        ("profile", json!(slot + 100000), "23514"),
        ("lane", json!("adaptive:999999"), "23514"),
        ("key", json!("bybit/linear/FOREIGN"), "23503"),
        ("epoch", json!(999), "23503"),
        ("retired", json!(true), "23514"),
        ("state", json!(ready.head.id + 100000), "23503"),
    ] {
        let mut bad = valid_ready.clone();
        bad[field] = value;
        assert_eq!(code(pin(pool, &bad).await.unwrap_err()), expected);
    }
    assert_eq!(pin(pool, &valid_ready).await.unwrap().rows_affected(), 1);
    assert_eq!(
        code(
            sqlx::query("delete from adaptive_profiles where id=$1")
                .bind(slot)
                .execute(pool)
                .await
                .unwrap_err()
        ),
        "23503"
    );
    // Only a rolled-back fixture detach, NOT a committed role transfer. The
    // retention FK must independently block retirement after the role is gone.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        state::set_reference_in(
            &mut tx,
            &saved_waiting.identity,
            state::Role::Pending,
            Some(&waiting.head),
            None
        )
        .await
        .unwrap()
    );
    match state::retire_in(&mut tx, &saved_waiting.identity, &waiting.head)
        .await
        .unwrap_err()
    {
        state::Error::Sqlx(error) => assert_eq!(code(error), "23503"),
        other => panic!("unexpected retirement error: {other}"),
    };
    tx.rollback().await.unwrap();
    assert_eq!(references(pool, slot).await, roles);
    let mut tx = pool.begin().await.unwrap();
    assert!(
        state::set_reference_in(
            &mut tx,
            &saved_waiting.identity,
            state::Role::Pending,
            Some(&waiting.head),
            None
        )
        .await
        .unwrap()
    );
    assert_eq!(
        code(
            sqlx::query("delete from resistance_live_states where id=$1")
                .bind(waiting.head.id)
                .execute(&mut *tx)
                .await
                .unwrap_err()
        ),
        "23503"
    );
    tx.rollback().await.unwrap();
    // A pin retains the latest body, not an immutable historical payload copy.
    // Prove ordinary genuine codec CAS remains possible, then roll it back.
    let detector = setups_detector::ResistanceShortDetector::from_checkpoint(
        &saved_waiting.payload,
        &saved_waiting.identity.detector,
        saved_waiting.identity.params.clone(),
        saved_waiting.identity.bootstrap,
        serde_json::from_value(saved_waiting.identity.codec_limits.clone()).unwrap(),
    )
    .unwrap();
    let prepared = state::PreparedState::capture(
        saved_waiting.identity.owner_id.clone(),
        saved_waiting.identity.instrument_key.clone(),
        saved_waiting.identity.scope.clone(),
        &detector,
    )
    .unwrap();
    assert_eq!(prepared.bytes(), saved_waiting.payload.as_slice());
    let mut tx = pool.begin().await.unwrap();
    let advanced = state::compare_and_swap_in(
        &mut tx,
        &prepared,
        Some(&waiting.head),
        state::Limits::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(advanced.sequence, waiting.head.sequence + 1);
    tx.rollback().await.unwrap();
    assert_eq!(authority_snapshot(pool, slot, generation).await, original);
    assert_eq!(references(pool, slot).await, roles);
    // Actual fresh legacy INSERT/handoff is also unchanged by the native hook.
    let legacy_owner = "legacy-closed-hook";
    continuous::configure(
        pool,
        legacy_owner,
        "price_volume_spike",
        &json!({"adaptiveEnabled":true}),
        &[1.0],
    )
    .await
    .unwrap();
    profiles::set_permission(pool, legacy_owner, "price_volume_spike", true)
        .await
        .unwrap();
    let legacy_slot: i64 = sqlx::query_scalar("select id from continuous_slots where owner_id=$1")
        .bind(legacy_owner)
        .fetch_one(pool)
        .await
        .unwrap();
    let legacy_generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,result,accepted,execution_started_at,observation_cutoff) values($1,'price_volume_spike',$2,1,1,'completed',$3,$4,true,clock_timestamp(),0) returning id")
        .bind(legacy_owner).bind(legacy_slot).bind(json!({"instruments":[{"exchange":"bybit","category":"linear","symbol":"TEST"}]})).bind(json!({"best":{"params":setups_domain::SpikeParams::default(),"analytics":{}},"meanExpectancy":0.2,"selectedCell":{"tpPct":14,"slPct":4}})).fetch_one(pool).await.unwrap();
    sqlx::query(
        "insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,$2,$3)",
    )
    .bind(legacy_generation)
    .bind(legacy_owner)
    .bind(legacy_slot)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(
        profiles::accept_handoffs(pool, legacy_owner).await.unwrap(),
        1
    );
    let legacy_before = authority_snapshot(pool, legacy_slot, legacy_generation).await;
    assert_eq!(
        profiles::accept_handoffs(pool, legacy_owner).await.unwrap(),
        0
    );
    assert_eq!(
        authority_snapshot(pool, legacy_slot, legacy_generation).await,
        legacy_before
    );
    let stop = ProfileCommand {
        expected_revision: 1,
        expected_generation_id: generation,
        request_id: "stopped-hook-native-stop-0001".into(),
    };
    assert!(matches!(
        profiles::command(pool, "admin", slot, false, &stop)
            .await
            .unwrap(),
        CommandOutcome::Applied(_)
    ));
    profiles::acknowledge_stops(pool, "admin").await.unwrap();
    let next = accepted(pool, slot, "OTHER", false, base).await;
    assert_ne!(next.generation_id, generation);
    let stopped = authority_snapshot(pool, slot, generation).await;
    assert_eq!(stopped["profile"]["desired_running"], json!(false));
    assert_eq!(stopped["profile"]["control_revision"], json!(2));
    assert!(stopped["profile"]["native_activation"].is_null());
    assert_eq!(profiles::accept_handoffs(pool, "admin").await.unwrap(), 0);
    assert_eq!(authority_snapshot(pool, slot, generation).await, stopped);
    no_epochs(pool).await;
    assert_eq!(references(pool, slot).await, roles);
    assert_eq!(
        state::load_head(pool, &ready.head).await.unwrap().payload,
        saved_ready.payload
    );
    assert_eq!(
        state::load_head(pool, &waiting.head).await.unwrap().payload,
        saved_waiting.payload
    );
    println!(
        "STOPPED_PREDECESSOR_DORMANT_ACTUAL {}",
        json!({"migration_additive_no_backfill":true,"invalid_manifest_cases":invalid_count,"invalid_pin_cases":7,"immutable_manifest":true,"target_dormant_fk":true,"pin_retire_delete_protection":true,"pin_dedup":true,"real_body_cas_rollback":true,"native_fresh_replacement_stopped_replay_closed":true,"legacy_fresh_replay_unchanged":true,"runtime_epochs_and_tags_absent":true,"role_transfer_committed":false,"proof_sealed":false,"schema_probe_only_0040_sealer_not_invoked":true,"authority_cut_ready":profiles::native_activation::AUTHORITY_CUT_READY})
    );
}
