use super::*;
use serde_json::json;
use sqlx::{
    Connection,
    postgres::{PgConnectOptions, PgPoolOptions},
};

pub(super) fn detector(consumer: &str, snapshot: &str) -> ResistanceShortDetector {
    let identity = serde_json::from_value(json!({"consumer":consumer,"source":{
        "venue":"bybit","instrument":"TEST","source":"canonical-1m",
        "snapshot":snapshot,"timeframe":{"kind":"fixed","seconds":60,"alignment_offset_seconds":0},"canonical_start":0
    }}))
    .unwrap();
    let mut params = ResistanceShortParams::default();
    params.require_divergence = false;
    ResistanceShortDetector::new(
        identity,
        params,
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 3600,
        },
        Default::default(),
    )
    .unwrap()
}
fn advance(detector: &mut ResistanceShortDetector, minutes: i64) {
    let input = serde_json::from_value(json!({"high":"100","low":"90","close":"99"})).unwrap();
    for _ in 0..minutes {
        let open = detector.next_open_at();
        detector.push(open, Some(input), open + 60).unwrap();
    }
}
fn capture(detector: &ResistanceShortDetector, generation: i64) -> PreparedState {
    PreparedState::capture(
        "owner".into(),
        "bybit/linear/TEST".into(),
        Scope::Adaptive {
            profile_id: 7,
            generation_id: generation,
        },
        detector,
    )
    .unwrap()
}

pub(super) async fn isolated<F, Fut>(test: F)
where
    F: FnOnce(PgPool) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    isolated_schema(true, test).await;
}
async fn isolated_schema<F, Fut>(apply_new: bool, test: F)
where
    F: FnOnce(PgPool) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; isolated resistance DB test skipped");
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "resistance_live_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    // The test owns this entire disposable database. Baseline's PG17 setting is
    // omitted only in this fixture so the local PG16 runner can prove the upgrade.
    let baseline = include_str!("../../migrations/0010_baseline.sql")
        .lines()
        .filter(|line| !line.starts_with("SET transaction_timeout") && !line.starts_with('\\'))
        .collect::<Vec<_>>()
        .join("\n");
    sqlx::raw_sql(&format!("{baseline}\nSET search_path=public;"))
        .execute(&pool)
        .await
        .unwrap();
    for migration in [
        include_str!("../../migrations/0011_run_names.sql"),
        include_str!("../../migrations/0012_optimization_studies.sql"),
        include_str!("../../migrations/0013_continuous_studies.sql"),
    ] {
        sqlx::raw_sql(migration).execute(&pool).await.unwrap();
    }
    let fixture = pool.clone();
    // Even an assertion panic releases the pool and drops only our own database.
    let result = tokio::spawn(async move {
        if apply_new {
            sqlx::raw_sql(include_str!(
                "../../migrations/0034_resistance_live_state.sql"
            ))
            .execute(&fixture)
            .await
            .unwrap();
        }
        test(fixture).await;
    })
    .await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

#[test]
fn resistance_identity_and_codec_are_explicit_and_bounded() {
    let run = detector("native", "source-1");
    let prepared = capture(&run, 1);
    assert_eq!(
        prepared.identity.algorithm_version,
        RESISTANCE_SHORT_ALGORITHM_VERSION
    );
    assert!(prepared.identity.codec_limits.is_object());
    let (_, hash) = identity_document(prepared.identity()).unwrap();
    let mut changed = prepared.identity.clone();
    changed.detector.source.snapshot = "repaired".into();
    assert_ne!(hash, identity_document(&changed).unwrap().1);
    changed = prepared.identity.clone();
    changed.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 3660,
    };
    assert_ne!(hash, identity_document(&changed).unwrap().1);
    changed = prepared.identity.clone();
    changed.params.min_score += 1;
    assert_ne!(hash, identity_document(&changed).unwrap().1);
    changed = prepared.identity.clone();
    changed.codec_limits["max_retained_bytes"] = json!(1);
    assert_ne!(hash, identity_document(&changed).unwrap().1);
    assert!(
        PreparedState::capture(
            "owner".into(),
            "bybit/linear/TEST".into(),
            Scope::Fixed { generation: 0 },
            &run
        )
        .is_err()
    );
}

#[tokio::test]
#[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
async fn compact_capture_upgrades_same_fixed_and_adaptive_rows_with_fenced_signal_parity() {
    std::env::var("TEST_DATABASE_URL").expect("explicit isolated database required");
    isolated(|pool| async move {
        let scopes = [Scope::Fixed { generation: 1 }, Scope::Adaptive { profile_id: 7, generation_id: 1 }];
        let mut heads = Vec::new();
        for scope in scopes {
            let seed = detector("compact-bridge", "source-1");
            let params:ResistanceShortParams=serde_json::from_value(json!({"approachDistancePct":3,"minScore":2,"cooldownMinutes":5,
                "requireDivergence":false,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
                "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap();
            let bootstrap=ResistanceBootstrap::CausalWarmup {emission_floor:2700};
            let mut codec_limits=seed.limits();
            codec_limits.max_retained_bytes-=1024;
            let mut run=ResistanceShortDetector::new(seed.identity().clone(),params,bootstrap,codec_limits).unwrap();
            let input=|minute:i64| {
                let (h,l,c)=match minute {0=>(80,70,75),1=>(100,1,80),_=>(99,50,if minute%2==0{99}else{98})};
                serde_json::from_value(json!({"high":h.to_string(),"low":l.to_string(),"close":c.to_string()})).unwrap()
            };
            for i in 0..44 {run.push(i*60,Some(input(i)),(i+1)*60).unwrap();}
            let first=PreparedState::capture("owner".into(),"bybit/linear/TEST".into(),scope.clone(),&run).unwrap();
            assert_eq!(first.bytes(),run.encode_checkpoint().unwrap());
            // Same legacy metadata representation, without parsing compact bytes as JSON.
            let envelope:Value=serde_json::from_slice(first.bytes()).unwrap();
            let legacy:Value=serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
            assert_eq!(first.identity().codec_limits,legacy["limits"]);
            let head1=compare_and_swap(&pool,&first,None,Limits::default()).await.unwrap().unwrap();
            let stored=load(&pool,first.identity()).await.unwrap().unwrap();
            let restore=|stored:&StoredState| ResistanceShortDetector::from_checkpoint(&stored.payload,&stored.identity.detector,
                stored.identity.params.clone(),stored.identity.bootstrap,serde_json::from_value(stored.identity.codec_limits.clone()).unwrap()).unwrap();
            let mut resumed=restore(&stored);
            let expected=run.push(44*60,Some(input(44)),45*60).unwrap();
            assert!(expected.setup.is_some(),"fixture must emit before compact storage");
            assert_eq!(resumed.push(44*60,Some(input(44)),45*60).unwrap(),expected);
            let second=PreparedState::capture_compact("owner".into(),"bybit/linear/TEST".into(),scope.clone(),&resumed).unwrap();
            assert_eq!(second.identity(),first.identity());
            assert_eq!(second.bytes(),resumed.encode_compact_checkpoint().unwrap());
            let head2=compare_and_swap(&pool,&second,Some(&head1),Limits::default()).await.unwrap().unwrap();
            assert_eq!(head2.id,head1.id);assert_eq!(head2.identity_hash,head1.identity_hash);
            assert_eq!(head2.sequence,head1.sequence+1);assert!(head2.next_open_unix>head1.next_open_unix);
            assert!(compare_and_swap(&pool,&second,Some(&head1),Limits::default()).await.unwrap().is_none());
            assert!(compare_and_swap(&pool,&first,Some(&head1),Limits::default()).await.unwrap().is_none());
            let stored=load(&pool,first.identity()).await.unwrap().unwrap();
            assert_eq!(stored.head,head2);assert_eq!(stored.payload,second.bytes());
            resumed=restore(&stored);
            let mut emitted=Vec::new();
            for i in 45..60 {
                let expected=run.push(i*60,Some(input(i)),(i+1)*60).unwrap();
                let actual=resumed.push(i*60,Some(input(i)),(i+1)*60).unwrap();
                assert_eq!(actual,expected);if actual.setup.is_some(){emitted.push((i+1)*60);}
            }
            assert_eq!(emitted,vec![3000,3300,3600]);
            assert_eq!(resumed.encode_compact_checkpoint().unwrap(),run.encode_compact_checkpoint().unwrap());
            let third=PreparedState::capture_compact("owner".into(),"bybit/linear/TEST".into(),scope.clone(),&resumed).unwrap();
            let head3=compare_and_swap(&pool,&third,Some(&head2),Limits::default()).await.unwrap().unwrap();
            assert_eq!(head3.id,head1.id);assert_eq!(head3.sequence,3);assert_eq!(head3.next_open_unix,3600);
            let other_scope=match scope {Scope::Fixed{..}=>Scope::Adaptive{profile_id:7,generation_id:1},Scope::Adaptive{..}=>Scope::Fixed{generation:1}};
            let crossed=PreparedState::capture_compact("owner".into(),"bybit/linear/TEST".into(),other_scope,&resumed).unwrap();
            assert!(matches!(compare_and_swap(&pool,&crossed,Some(&head3),Limits::default()).await,Err(Error::IdentityMismatch)));
            let format:i16=sqlx::query_scalar("select format_version from resistance_live_states where id=$1").bind(head3.id).fetch_one(&pool).await.unwrap();
            assert_eq!(format,1,"storage format/identity must not migrate with codec bytes");
            eprintln!("COMPACT_DB_BRIDGE scope={scope:?} same_id=true sequence=1,2,3 cursor=2640,2700,3600 emitted_after_restore={emitted:?} v1_bytes={} v2_bytes={} stale_fenced=true cross_scope_rejected=true",first.bytes().len(),second.bytes().len());
            heads.push(head3);
        }
        assert_ne!(heads[0].id,heads[1].id);assert_ne!(heads[0].identity_hash,heads[1].identity_hash);
        let count:i64=sqlx::query_scalar("select count(*) from resistance_live_states").fetch_one(&pool).await.unwrap();assert_eq!(count,2);
    }).await;
}

#[tokio::test]
async fn resistance_native_large_checkpoint_and_exact_successor_reconciliation() {
    isolated(|pool| async move {
        let mut run = detector("large", "source-1");
        advance(&mut run, 180);
        let first = capture(&run, 1);
        assert!(
            first.bytes().len() > 16384,
            "must exercise the external blob path"
        );
        eprintln!(
            "native resistance checkpoint: {} bytes",
            first.bytes().len()
        );
        assert_eq!(
            reconcile(&pool, &first, None).await.unwrap(),
            Reconciliation::Predecessor
        );
        let head1 = compare_and_swap(&pool, &first, None, Limits::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head1.sequence, 1);
        assert_eq!(
            reconcile(&pool, &first, None).await.unwrap(),
            Reconciliation::Successor(head1.clone())
        );
        let stored = load(&pool, first.identity()).await.unwrap().unwrap();
        assert_eq!(stored.payload, first.bytes());
        let mut restored = ResistanceShortDetector::from_checkpoint(
            &stored.payload,
            &stored.identity.detector,
            stored.identity.params.clone(),
            stored.identity.bootstrap,
            Default::default(),
        )
        .unwrap();
        let open = run.next_open_at();
        assert_eq!(
            run.push(open, None, open + 60).unwrap(),
            restored.push(open, None, open + 60).unwrap()
        );
        let second = capture(&run, 1);
        let head2 = compare_and_swap(&pool, &second, Some(&head1), Limits::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head2.sequence, 2);
        // Simulate a lost ACK: discard the successful response, reconcile exactly.
        assert_eq!(
            reconcile(&pool, &second, Some(&head1)).await.unwrap(),
            Reconciliation::Successor(head2.clone())
        );
        assert!(
            compare_and_swap(&pool, &second, Some(&head1), Limits::default())
                .await
                .unwrap()
                .is_none()
        );
        advance(&mut run, 1);
        let third = capture(&run, 1);
        compare_and_swap(&pool, &third, Some(&head2), Limits::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reconcile(&pool, &second, Some(&head1)).await.unwrap(),
            Reconciliation::Changed
        );
        let loaded = load(&pool, third.identity()).await.unwrap().unwrap();
        let mut restored = ResistanceShortDetector::from_checkpoint(
            &loaded.payload,
            &loaded.identity.detector,
            loaded.identity.params.clone(),
            loaded.identity.bootstrap,
            Default::default(),
        )
        .unwrap();
        let open = run.next_open_at();
        assert_eq!(
            run.push(open, None, open + 60).unwrap(),
            restored.push(open, None, open + 60).unwrap()
        );
    })
    .await;
}

#[tokio::test]
async fn resistance_absent_and_existing_predecessor_races_have_one_winner() {
    isolated(|pool| async move {
        async fn race(pool: &PgPool, previous: Option<Head>, advanced: bool) -> Head {
            let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
            let mut tasks = Vec::new();
            for _ in 0..2 {
                let pool = pool.clone();
                let previous = previous.clone();
                let barrier = barrier.clone();
                tasks.push(tokio::spawn(async move {
                    let mut run = detector("raced", "source-1");
                    if advanced {
                        advance(&mut run, 1);
                    }
                    let prepared = capture(&run, 1);
                    barrier.wait().await;
                    compare_and_swap(&pool, &prepared, previous.as_ref(), Limits::default())
                        .await
                        .unwrap()
                }));
            }
            let mut winners = Vec::new();
            for task in tasks {
                if let Some(head) = task.await.unwrap() {
                    winners.push(head);
                }
            }
            assert_eq!(winners.len(), 1);
            winners.remove(0)
        }
        let first = race(&pool, None, false).await;
        let next = race(&pool, Some(first.clone()), true).await;
        assert_eq!(next.id, first.id);
        assert_eq!(next.sequence, 2);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from resistance_live_states")
                .fetch_one(&pool)
                .await
                .unwrap(),
            1
        );
    })
    .await;
}

#[tokio::test]
async fn resistance_wrong_identity_checksum_cursor_and_corrupt_bytes_fail_closed() {
    isolated(|pool| async move {
        let mut run = detector("mismatch", "source-1");
        advance(&mut run, 1);
        let first = capture(&run, 1);
        let original = compare_and_swap(&pool, &first, None, Limits::default()).await.unwrap().unwrap();
        let changed_source = capture(&detector("mismatch", "source-2"), 1);
        assert!(matches!(compare_and_swap(&pool, &changed_source, None, Limits::default()).await, Err(Error::IdentityMismatch)));
        let changed_generation = capture(&run, 2);
        assert!(matches!(compare_and_swap(&pool, &changed_generation, Some(&original), Limits::default()).await, Err(Error::IdentityMismatch)));
        for change in ["bootstrap", "params", "limits"] {
            let mut identity = first.identity().clone();
            match change {
                "bootstrap" => identity.bootstrap = ResistanceBootstrap::CausalWarmup { emission_floor: 3660 },
                "params" => identity.params.min_score += 1,
                _ => identity.codec_limits["max_retained_bytes"] = json!(1),
            }
            assert!(matches!(load(&pool, &identity).await, Err(Error::IdentityMismatch)));
        }
        let mut wrong = original.clone();
        wrong.checksum = "0".repeat(64);
        assert!(compare_and_swap(&pool, &first, Some(&wrong), Limits::default()).await.unwrap().is_none());
        assert_eq!(reconcile(&pool, &first, Some(&wrong)).await.unwrap(), Reconciliation::Changed);
        let earlier = capture(&detector("mismatch", "source-1"), 1);
        assert!(matches!(compare_and_swap(&pool, &earlier, Some(&original), Limits::default()).await,
            Err(Error::Invalid("cursor_regression"))));
        assert_eq!(load(&pool, first.identity()).await.unwrap().unwrap().head, original);
        sqlx::query("update resistance_live_states set payload=payload||'x'::bytea,sequence=sequence+1 where id=$1")
            .bind(original.id).execute(&pool).await.unwrap();
        assert!(matches!(load(&pool, first.identity()).await, Err(Error::CorruptState)));
        assert!(matches!(reconcile(&pool, &first, None).await, Err(Error::CorruptState)));
    }).await;
}

#[tokio::test]
async fn resistance_oversize_and_quota_errors_roll_back_state_and_references() {
    isolated(|pool| async move {
        let first = capture(&detector("bounded", "source-1"), 1);
        let mut tx = pool.begin().await.unwrap();
        let head = compare_and_swap_in(&mut tx, &first, None, Limits::default()).await.unwrap().unwrap();
        assert!(set_reference_in(&mut tx, first.identity(), Role::Pending, None, Some(&head)).await.unwrap());
        let mut oversized = capture(&detector("oversized", "source-1"), 1);
        oversized.payload.resize(MAX_CHECKPOINT_BYTES + 1, 0);
        assert!(matches!(compare_and_swap_in(&mut tx, &oversized, None, Limits::default()).await, Err(Error::ResourceLimit)));
        tx.rollback().await.unwrap();
        assert!(load(&pool, first.identity()).await.unwrap().is_none());
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from resistance_live_references").fetch_one(&pool).await.unwrap(), 0);
        let limits = Limits { max_states: 1, max_payload_bytes: first.bytes().len() as i64 * 2 };
        let head = compare_and_swap(&pool, &first, None, limits).await.unwrap().unwrap();
        let other = capture(&detector("other", "source-1"), 1);
        assert!(matches!(compare_and_swap(&pool, &other, None, limits).await, Err(Error::ResourceLimit)));
        assert!(matches!(compare_and_swap(&pool, &first, Some(&head),
            Limits { max_states: 1, max_payload_bytes: first.bytes().len() as i64 }).await, Err(Error::ResourceLimit)));
        let error = sqlx::query("update resistance_live_states set payload=repeat('x',33554433)::bytea,sequence=sequence+1 where id=$1")
            .bind(head.id).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23514"));
        let error = sqlx::query("update resistance_live_states set payload=null,sequence=sequence+1 where id=$1")
            .bind(head.id).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23514"));
        assert_eq!(load(&pool, first.identity()).await.unwrap().unwrap().head, head);
    }).await;
}

#[tokio::test]
async fn resistance_active_pending_handoff_and_retirement_protect_references() {
    isolated(|pool| async move {
        let active = capture(&detector("active", "source-1"), 1);
        let pending = capture(&detector("pending", "source-1"), 2);
        let old = compare_and_swap(&pool, &active, None, Limits::default()).await.unwrap().unwrap();
        let next = compare_and_swap(&pool, &pending, None, Limits::default()).await.unwrap().unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(set_reference_in(&mut tx, active.identity(), Role::Active, None, Some(&old)).await.unwrap());
        assert!(set_reference_in(&mut tx, pending.identity(), Role::Pending, None, Some(&next)).await.unwrap());
        assert!(!retire_in(&mut tx, active.identity(), &old).await.unwrap());
        assert!(!retire_in(&mut tx, pending.identity(), &next).await.unwrap());
        let mut wrong = old.clone(); wrong.checksum = "0".repeat(64);
        assert!(!promote_references_in(&mut tx, pending.identity(), Some(&wrong), &next).await.unwrap());
        tx.commit().await.unwrap();
        let error = sqlx::query("delete from resistance_live_states where id=$1").bind(old.id).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23503"));
        let error = sqlx::query("update resistance_live_states set retired=true,payload=null where id=$1")
            .bind(old.id).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23503"));
        let mut tx = pool.begin().await.unwrap();
        assert!(promote_references_in(&mut tx, pending.identity(), Some(&old), &next).await.unwrap());
        assert!(retire_in(&mut tx, active.identity(), &old).await.unwrap());
        tx.rollback().await.unwrap();
        assert_eq!(load(&pool, active.identity()).await.unwrap().unwrap().head, old);
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(referenced_head(&mut tx, active.identity(), Role::Active).await.unwrap(), Some(old.clone()));
        assert_eq!(referenced_head(&mut tx, pending.identity(), Role::Pending).await.unwrap(), Some(next.clone()));
        assert!(promote_references_in(&mut tx, pending.identity(), Some(&old), &next).await.unwrap());
        assert!(retire_in(&mut tx, active.identity(), &old).await.unwrap());
        assert!(!retire_in(&mut tx, pending.identity(), &next).await.unwrap());
        tx.commit().await.unwrap();
        assert_eq!(reconcile(&pool, &active, None).await.unwrap(), Reconciliation::Retired);
        assert!(matches!(compare_and_swap(&pool, &active, None, Limits::default()).await, Err(Error::Retired)));
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(referenced_head(&mut tx, pending.identity(), Role::Active).await.unwrap(), Some(next.clone()));
        assert!(referenced_head(&mut tx, pending.identity(), Role::Pending).await.unwrap().is_none());
        assert!(set_reference_in(&mut tx, pending.identity(), Role::Active, Some(&next), None).await.unwrap());
        assert!(retire_in(&mut tx, pending.identity(), &next).await.unwrap());
        tx.commit().await.unwrap();
        let (rows, bytes): (i64, i64) = sqlx::query_as("select count(*)::bigint,coalesce(sum(octet_length(payload)),0)::bigint from resistance_live_states")
            .fetch_one(&pool).await.unwrap();
        assert_eq!((rows, bytes), (2, 0));
        assert!(matches!(compare_and_swap(&pool, &capture(&detector("new", "source-1"), 3), None,
            Limits { max_states: 2, max_payload_bytes: 1024 * 1024 }).await, Err(Error::ResourceLimit)));
    }).await;
}

#[tokio::test]
async fn resistance_fixed_and_adaptive_namespaces_do_not_alias() {
    isolated(|pool| async move {
        let run = detector("same-consumer", "source-1");
        let adaptive = capture(&run, 1);
        let fixed = PreparedState::capture(
            "owner".into(),
            "bybit/linear/TEST".into(),
            Scope::Fixed { generation: 1 },
            &run,
        )
        .unwrap();
        let first = compare_and_swap(&pool, &adaptive, None, Limits::default())
            .await
            .unwrap()
            .unwrap();
        let second = compare_and_swap(&pool, &fixed, None, Limits::default())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(first.id, second.id);
        assert_ne!(first.identity_hash, second.identity_hash);
        assert!(matches!(
            compare_and_swap(&pool, &fixed, Some(&first), Limits::default()).await,
            Err(Error::IdentityMismatch)
        ));
        let mut tx = pool.begin().await.unwrap();
        assert!(
            set_reference_in(
                &mut tx,
                adaptive.identity(),
                Role::Active,
                None,
                Some(&first)
            )
            .await
            .unwrap()
        );
        assert!(
            set_reference_in(&mut tx, fixed.identity(), Role::Active, None, Some(&second))
                .await
                .unwrap()
        );
        tx.commit().await.unwrap();
        assert_eq!(
            load(&pool, fixed.identity())
                .await
                .unwrap()
                .unwrap()
                .payload,
            fixed.bytes()
        );
    })
    .await;
}

#[tokio::test]
async fn resistance_additive_migration_preserves_legacy_rows_and_16k_limit() {
    isolated_schema(false, |pool| async move {
        sqlx::query("insert into continuous_owner_lanes(owner_id) values('legacy')").execute(&pool).await.unwrap();
        sqlx::query("insert into continuous_processes(owner_id,algorithm_id,config) values('legacy','price_volume_spike','{}')")
            .execute(&pool).await.unwrap();
        let slot: i64 = sqlx::query_scalar("insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day) values('legacy','price_volume_spike',1) returning id")
            .fetch_one(&pool).await.unwrap();
        let generation: i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,execution_started_at,observation_cutoff) values('legacy','price_volume_spike',$1,1,1,'completed','{}',clock_timestamp(),0) returning id")
            .bind(slot).fetch_one(&pool).await.unwrap();
        let legacy = json!({"generationId":generation,"nextOpenUnix":60,"lastRawOpenUnix":0,"legacy":"unchanged"});
        sqlx::query("insert into adaptive_live_checkpoints(slot_id,instrument_key,generation_id,state) values($1,'bybit/linear/LEGACY',$2,$3)")
            .bind(slot).bind(generation).bind(&legacy).execute(&pool).await.unwrap();
        let before: Value = sqlx::query_scalar("select to_jsonb(c) from adaptive_live_checkpoints c where slot_id=$1")
            .bind(slot).fetch_one(&pool).await.unwrap();
        sqlx::raw_sql(include_str!("../../migrations/0034_resistance_live_state.sql"))
            .execute(&pool).await.unwrap();
        let state = capture(&detector("separate", "source-1"), 1);
        compare_and_swap(&pool, &state, None, Limits::default()).await.unwrap().unwrap();
        let after: Value = sqlx::query_scalar("select to_jsonb(c) from adaptive_live_checkpoints c where slot_id=$1")
            .bind(slot).fetch_one(&pool).await.unwrap();
        assert_eq!(after, before);
        let error = sqlx::query("update adaptive_live_checkpoints set state=jsonb_build_object('oversize',repeat('x',16384)) where slot_id=$1")
            .bind(slot).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23514"));
        assert_eq!(sqlx::query_scalar::<_, Value>("select state from adaptive_live_checkpoints where slot_id=$1")
            .bind(slot).fetch_one(&pool).await.unwrap(), legacy);
    }).await;
}
