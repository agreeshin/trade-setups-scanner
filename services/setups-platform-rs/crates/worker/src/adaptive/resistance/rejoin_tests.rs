//! DB seam fixtures, not a production rejoin controller. Scientific input is
//! real native science/replay; the bounded verified source is deterministic.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

const WAIT: &str = "bybit/linear/WAIT";
const TEST: &str = "bybit/linear/TEST";

async fn isolated<F, Fut>(test: F)
where
    F: FnOnce(PgPool) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
        .expect("explicit isolated TEST_DATABASE_URL required; never silently skip")
        .parse()
        .unwrap();
    assert!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "native_rejoin_{}_{:x}_test",
        std::process::id(),
        rand::random::<u64>()
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(6)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let result = std::panic::AssertUnwindSafe(async {
        let baseline = include_str!("../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|s| !s.starts_with('\\') && !s.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        test(pool.clone()).await;
    }).catch_unwind().await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    admin.close().await.unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

fn waiting_instrument() -> carrier::Instrument {
    carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "WAIT".into(),
    }
}
struct Case {
    slot: ActiveAdaptiveSlot,
    source: Source,
    prepared: Prepared,
    previous: Option<store::Progress>,
    waiting: live::LiveInstrumentReadiness,
    token: store::ReadToken,
    base: i64,
}
impl Case {
    fn stage(&self) -> store::RejoinStage<'_> {
        // This assertion is fixture staging, not a shipped trusted constructor.
        assert!(
            self.prepared.ready(),
            "equal cursor alone is not scientific Ready"
        );
        assert!(
            self.prepared.events.is_empty(),
            "waiting replay stays muted"
        );
        store::RejoinStage {
            state: &self.prepared.state,
            expected_waiting: &self.waiting,
            previous: self.previous.as_ref(),
            instrument_id: 2,
            read_token: &self.token,
            publication_floor_close_unix: self.prepared.cursor(),
        }
    }
}
async fn setup(pool: &PgPool, existing: bool) -> Case {
    continuous::configure(
        pool,
        "admin",
        ALGORITHM,
        &json!({"adaptiveEnabled":true}),
        &[0.0],
    )
    .await
    .unwrap();
    let permission = continuous::profiles::set_permission(pool, "admin", ALGORITHM, true)
        .await
        .unwrap();
    assert!(matches!(
        permission,
        continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")
    ));
    // Model a previously admitted profile in the disposable database only.
    let changed = sqlx::query(
        "update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id=$1 and not enabled",
    )
    .bind(ALGORITHM)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    setups_db::settings_set(pool, "live", &json!({"enabled":true}))
        .await
        .unwrap();
    let id: i64 =
        sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'")
            .fetch_one(pool)
            .await
            .unwrap();
    let base = (chrono::Utc::now().timestamp() - 12000).div_euclid(900) * 900;
    let slot = accepted(pool, id, "WAIT", false, base).await;
    let pending = live::PendingAdaptiveSlot {
        profile: slot.clone(),
        expected_active_generation_id: None,
        warmup_status: "warming".into(),
        readiness_frontier: None,
    };
    let lease = live::claim_pending_warmup_at(pool, &pending, "native-rejoin-fixture", base + 3600)
        .await
        .unwrap()
        .unwrap();
    let ready_source = Source::new(base);
    let ready = Run::new(
        current(pool, slot.clone()).await,
        instrument(),
        1,
        &ready_source,
        base + 3600,
        None,
    )
    .await
    .unwrap()
    .prepare(&ready_source, base + 3600, None)
    .await
    .unwrap();
    assert!(ready.ready());
    let proof = ready.revalidate(&ready_source, None).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let progress = ready
        .persist_pending_in(&mut tx, &lease, &proof, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    let source = Source::new(base + if existing { 3540 } else { 4500 });
    let previous = if existing {
        let waiting = Run::new(
            current(pool, slot.clone()).await,
            waiting_instrument(),
            2,
            &source,
            base + 3600,
            None,
        )
        .await
        .unwrap()
        .prepare(&source, base + 3600, None)
        .await
        .unwrap();
        assert!(
            matches!(waiting.disposition, Disposition::Waiting { .. }),
            "one-minute score is genuinely waiting, not a fabricated flag: {:?}",
            waiting.disposition
        );
        assert_eq!(waiting.cursor(), base + 3600);
        let proof = waiting.revalidate(&source, None).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let saved = waiting
            .persist_pending_in(&mut tx, &lease, &proof, None)
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
        Some(saved)
    } else {
        None
    };
    assert!(
        live::report_warmup(pool, &lease, "ready", Some(base + 3600), None)
            .await
            .unwrap()
    );
    let expected = [TEST, WAIT]
        .into_iter()
        .map(|key| live::CheckpointExpectation {
            instrument_key: key.into(),
            checkpoint: None,
        })
        .collect::<Vec<_>>();
    let initial = [live::InitialAdaptiveCheckpoint {
        instrument_key: TEST.into(),
        state: progress.checkpoint(slot.generation_id),
    }];
    let waiting = [live::WaitingInstrument {
        instrument_key: WAIT.into(),
        reason: if existing {
            "native_quality_not_ready"
        } else {
            "not_listed"
        }
        .into(),
    }];
    assert!(
        live::promote_pending_with_waiting(
            pool,
            &lease,
            None,
            &expected,
            base + 3600,
            &initial,
            &waiting
        )
        .await
        .unwrap()
    );
    assert_eq!(
        store::load_progress(pool, slot.generation_id, WAIT)
            .await
            .unwrap(),
        previous
    );
    assert!(
        continuous::get_adaptive_checkpoint(pool, id, WAIT)
            .await
            .unwrap()
            .is_none()
    );
    let profile = current(pool, slot).await;
    let slot = profile.slot.clone();
    let waiting = slot
        .live_readiness
        .iter()
        .find(|r| r.instrument_key == WAIT)
        .unwrap()
        .clone();
    let target = base + if existing { 7140 } else { 8100 };
    let run = if let Some(previous) = &previous {
        let saved = state::load_head(pool, &previous.head).await.unwrap();
        Run::restore(profile, waiting_instrument(), previous.clone(), saved).unwrap()
    } else {
        Run::new(profile, waiting_instrument(), 2, &source, target, None)
            .await
            .unwrap()
    };
    let prepared = run.prepare(&source, target, None).await.unwrap();
    assert!(prepared.ready());
    assert_eq!(prepared.cursor(), target);
    let proof = prepared.revalidate(&source, None).await.unwrap();
    let token = prepared.proof_token(&proof, None).unwrap();
    Case {
        slot,
        source,
        prepared,
        previous,
        waiting,
        token,
        base,
    }
}

async fn snapshot(pool: &PgPool) -> Value {
    // Bounded summaries retain body hashes, not full checkpoint buffers.
    sqlx::query_scalar("select jsonb_build_object('bodies',(select coalesce(jsonb_agg(jsonb_build_array(id,sequence,identity_hash,checksum,next_open_unix,retired,md5(payload)) order by id),'[]') from resistance_live_states),'references',(select coalesce(jsonb_agg(to_jsonb(r) order by owner_id,lane_key,instrument_key,role),'[]') from resistance_live_references r),'checkpoints',(select coalesce(jsonb_agg(jsonb_build_array(slot_id,instrument_key,generation_id,state) order by slot_id,instrument_key),'[]') from adaptive_live_checkpoints),'slots',(select jsonb_agg(jsonb_build_array(id,active_generation_id,pending_generation_id,live_watermark) order by id) from continuous_slots),'generations',(select jsonb_agg(jsonb_build_array(id,live_initialization,live_readiness,live_init_attempts,live_init_deadline) order by id) from continuous_generations))")
        .fetch_one(pool).await.unwrap()
}
async fn unchanged_context(pool: &PgPool, slot: &ActiveAdaptiveSlot) -> Value {
    sqlx::query_scalar("select jsonb_build_object('active',s.active_generation_id,'pending',s.pending_generation_id,'watermark',s.live_watermark,'initialization',g.live_initialization,'attempts',g.live_init_attempts,'deadline',g.live_init_deadline,'sibling',(select e from jsonb_array_elements(g.live_readiness) e where e->>'instrumentKey'='bybit/linear/TEST'),'siblingCheckpoint',(select state from adaptive_live_checkpoints where slot_id=s.id and instrument_key='bybit/linear/TEST')) from continuous_slots s join continuous_generations g on g.id=$2 where s.id=$1")
        .bind(slot.slot_id).bind(slot.generation_id).fetch_one(pool).await.unwrap()
}
async fn assert_joined(pool: &PgPool, case: &Case, next: &store::Progress, context: Value) {
    assert_eq!(
        store::load_progress(pool, case.slot.generation_id, WAIT)
            .await
            .unwrap()
            .as_ref(),
        Some(next)
    );
    let checkpoint = continuous::get_adaptive_checkpoint(pool, case.slot.slot_id, WAIT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.generation_id, case.slot.generation_id);
    assert_eq!(checkpoint.state, next.checkpoint(case.slot.generation_id));
    let saved = state::load_head(pool, &next.head).await.unwrap();
    assert_eq!(saved.identity, *case.prepared.identity());
    assert_eq!(saved.payload, case.prepared.state.bytes());
    assert_eq!(
        reference_id(pool, &case.slot, "active").await,
        Some(next.head.id)
    );
    assert!(
        reference_id(pool, &case.slot, "pending")
            .await
            .is_none_or(|id| id != next.head.id)
    );
    let entry: Value = sqlx::query_scalar("select e from continuous_generations g cross join lateral jsonb_array_elements(g.live_readiness) e where g.id=$1 and e->>'instrumentKey'=$2")
        .bind(case.slot.generation_id).bind(WAIT).fetch_one(pool).await.unwrap();
    assert_eq!(entry["status"], "ready");
    assert!(entry["reason"].is_null());
    assert_eq!(entry["publicationFloorCloseUnix"], case.prepared.cursor());
    assert_eq!(
        unchanged_context(pool, &case.slot).await,
        context,
        "target-only join must not change incumbent, sibling, initializer, attempts or watermark"
    );
    let counts = counters(pool).await;
    assert_eq!(
        (counts.2, counts.3, counts.4),
        (0, 0, 0),
        "muted join writes no setup/notification/telegram events"
    );
}
async fn reference_id(pool: &PgPool, slot: &ActiveAdaptiveSlot, role: &str) -> Option<i64> {
    sqlx::query_scalar("select state_id from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key=$3 and role=$4")
        .bind(&slot.owner_id).bind(format!("adaptive:{}", slot.slot_id)).bind(WAIT).bind(role)
        .fetch_optional(pool).await.unwrap()
}
async fn newer_pending(pool: &PgPool, case: &Case) -> store::Progress {
    let next = accepted(pool, case.slot.slot_id, "WAIT", false, case.base).await;
    let pending = live::PendingAdaptiveSlot {
        profile: next.clone(),
        expected_active_generation_id: Some(case.slot.generation_id),
        warmup_status: "warming".into(),
        readiness_frontier: None,
    };
    let lease = live::claim_pending_warmup_at(
        pool,
        &pending,
        "newer-native-candidate",
        case.prepared.cursor(),
    )
    .await
    .unwrap()
    .unwrap();
    let target = case.prepared.cursor();
    let source = Source::new(target - 3600);
    let prepared = Run::new(
        current(pool, next).await,
        waiting_instrument(),
        2,
        &source,
        target,
        None,
    )
    .await
    .unwrap()
    .prepare(&source, target, None)
    .await
    .unwrap();
    assert!(prepared.ready());
    let proof = prepared.revalidate(&source, None).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let saved = prepared
        .persist_pending_in(&mut tx, &lease, &proof, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    saved
}

#[tokio::test]
async fn native_waiting_rejoin_listed_actual_engine_pg_reference_and_floor() {
    isolated(|pool| async move {
        let case = setup(&pool, true).await;
        let stage = case.stage();
        let context = unchanged_context(&pool, &case.slot).await;
        assert_eq!(
            store::reconcile_waiting_join(&pool, &case.slot, &stage)
                .await
                .unwrap(),
            state::Reconciliation::Predecessor
        );
        let next =
            store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || true)
                .await
                .unwrap()
                .unwrap();
        let previous = case.previous.as_ref().unwrap();
        assert_eq!(next.head.id, previous.head.id);
        assert_eq!(next.head.identity_hash, previous.head.identity_hash);
        assert_eq!(next.head.sequence, previous.head.sequence + 1);
        assert_eq!(next.head.next_open_unix, case.prepared.cursor());
        assert_joined(&pool, &case, &next, context).await;
    })
    .await;
}

#[tokio::test]
async fn native_waiting_rejoin_later_listing_absent_body_preserves_candidate_reference() {
    isolated(|pool| async move {
        let case = setup(&pool, false).await;
        assert!(case.previous.is_none());
        let foreign = newer_pending(&pool, &case).await;
        let foreign_before = state::load_head(&pool, &foreign.head).await.unwrap();
        let context = unchanged_context(&pool, &case.slot).await;
        let stage = case.stage();
        assert_eq!(
            store::reconcile_waiting_join(&pool, &case.slot, &stage)
                .await
                .unwrap(),
            state::Reconciliation::Predecessor
        );
        let next =
            store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || true)
                .await
                .unwrap()
                .unwrap();
        assert_ne!(next.head.id, foreign.head.id);
        assert_eq!(next.head.sequence, 1);
        assert_eq!(
            case.prepared.identity().detector.source.canonical_start,
            case.base + 4500
        );
        assert_joined(&pool, &case, &next, context).await;
        assert_eq!(
            reference_id(&pool, &case.slot, "pending").await,
            Some(foreign.head.id)
        );
        let foreign_after = state::load_head(&pool, &foreign.head).await.unwrap();
        assert_eq!(foreign_before.identity, foreign_after.identity);
        assert_eq!(foreign_before.payload, foreign_after.payload);
        assert_eq!(foreign_before.head, foreign_after.head);
        assert_eq!(
            store::reconcile_waiting_join(&pool, &case.slot, &stage)
                .await
                .unwrap(),
            state::Reconciliation::Successor(next.head)
        );
    })
    .await;
}

#[tokio::test]
async fn native_waiting_rejoin_lost_ack_and_duplicate_strong_reconciliation() {
    isolated(|pool|async move {
        let case=setup(&pool,true).await;let stage=case.stage();
        let context=unchanged_context(&pool,&case.slot).await;
        // The seam discards only the returned value AFTER real writer commit.
        async fn lose_reply(pool:&PgPool,slot:&ActiveAdaptiveSlot,stage:&store::RejoinStage<'_>)->Result<(),sqlx::Error> {
            assert!(store::join_waiting_guarded(pool,slot,stage,Default::default(),||true).await.unwrap().is_some());
            Err(sqlx::Error::Protocol("fixture lost reply AFTER real waiting join COMMIT".into()))
        }
        assert!(lose_reply(&pool,&case.slot,&stage).await.is_err());
        let next=store::load_progress(&pool,case.slot.generation_id,WAIT).await.unwrap().unwrap();
        assert_eq!(store::reconcile_waiting_join(&pool,&case.slot,&stage).await.unwrap(),state::Reconciliation::Successor(next.head.clone()));
        assert_joined(&pool,&case,&next,context).await;
        let settled=snapshot(&pool).await;
        assert!(store::join_waiting_guarded(&pool,&case.slot,&stage,Default::default(),||true).await.unwrap().is_none());
        assert_eq!(snapshot(&pool).await,settled,"duplicate cannot mint another body, sequence or checkpoint");
        // Isolated fault injection bypasses only this disposable DB's guard.
        // Keep metadata/checksum/head unchanged so the actual body rehash fails.
        let mut tx=pool.begin().await.unwrap();
        sqlx::raw_sql("alter table resistance_live_states disable trigger user").execute(&mut *tx).await.unwrap();
        sqlx::query("update resistance_live_states set payload=decode('00','hex') where id=$1").bind(next.head.id).execute(&mut *tx).await.unwrap();
        sqlx::raw_sql("alter table resistance_live_states enable trigger user").execute(&mut *tx).await.unwrap();tx.commit().await.unwrap();
        assert!(matches!(store::reconcile_waiting_join(&pool,&case.slot,&stage).await,Err(setups_db::DbError::Json(message)) if message.contains("rejoin_body_checksum")));
    }).await;
}

#[tokio::test]
async fn native_waiting_rejoin_fences_cancellation_and_foreign_pending() {
    isolated(|pool| async move {
        let case = setup(&pool, true).await;
        let stage = case.stage();
        let before = snapshot(&pool).await;
        let mut wrong_revision = case.slot.clone();
        wrong_revision.config_revision += 1;
        let mut wrong_generation = case.slot.clone();
        wrong_generation.generation_id += 10000;
        let mut wrong_initialization = case.slot.clone();
        let init = wrong_initialization.live_initialization.as_mut().unwrap();
        init.anchor_close_unix += 60;
        init.emit_from_close_unix += 60;
        for stale in [wrong_revision, wrong_generation, wrong_initialization] {
            assert!(
                store::join_waiting_guarded(&pool, &stale, &stage, Default::default(), || true)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                store::reconcile_waiting_join(&pool, &stale, &stage)
                    .await
                    .unwrap(),
                state::Reconciliation::Changed
            );
        }
        assert!(
            store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || false)
                .await
                .unwrap()
                .is_none()
        );
        let checks = AtomicUsize::new(0);
        assert!(
            store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || checks
                .fetch_add(1, Ordering::SeqCst)
                < 2)
            .await
            .unwrap()
            .is_none()
        );
        assert_eq!(
            checks.load(Ordering::SeqCst),
            3,
            "third/final callback rejected AFTER real CAS/reference/metadata staging"
        );
        assert_eq!(
            snapshot(&pool).await,
            before,
            "owned transaction must roll back staged body sequence, role, projection and metadata"
        );
        for (off, on) in [
            (
                "update settings set value='{\"enabled\":false}'::jsonb where key='live'",
                "update settings set value='{\"enabled\":true}'::jsonb where key='live'",
            ),
            (
                "update adaptive_profiles set desired_running=false",
                "update adaptive_profiles set desired_running=true",
            ),
            (
                "update adaptive_profiles set control_revision=control_revision+1",
                "update adaptive_profiles set control_revision=control_revision-1",
            ),
        ] {
            sqlx::query(off).execute(&pool).await.unwrap();
            assert!(
                store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || true)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                store::reconcile_waiting_join(&pool, &case.slot, &stage)
                    .await
                    .unwrap(),
                state::Reconciliation::Changed
            );
            sqlx::query(on).execute(&pool).await.unwrap();
            assert_eq!(snapshot(&pool).await, before);
        }
        let foreign = newer_pending(&pool, &case).await;
        let collision = snapshot(&pool).await;
        assert!(
            store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || true)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store::reconcile_waiting_join(&pool, &case.slot, &stage)
                .await
                .unwrap(),
            state::Reconciliation::Changed
        );
        assert_eq!(
            snapshot(&pool).await,
            collision,
            "an old waiting join cannot steal the newer Pending reference"
        );
        assert_eq!(
            state::load_head(&pool, &foreign.head).await.unwrap().head,
            foreign.head
        );
    })
    .await;
}

#[tokio::test]
async fn native_waiting_rejoin_readiness_source_and_resource_limits() {
    isolated(|pool| async move {
        let case = setup(&pool, false).await;
        let stage = case.stage();
        let before = snapshot(&pool).await;
        let mut wrong_floor = case.stage();
        wrong_floor.publication_floor_close_unix -= 60;
        assert!(
            store::join_waiting_guarded(
                &pool,
                &case.slot,
                &wrong_floor,
                Default::default(),
                || true
            )
            .await
            .is_err()
        );
        let mut regressed = case.token.clone();
        regressed.epoch = "foreign-epoch".into();
        let mut wrong_token = case.stage();
        wrong_token.read_token = &regressed;
        assert!(
            store::join_waiting_guarded(
                &pool,
                &case.slot,
                &wrong_token,
                Default::default(),
                || true
            )
            .await
            .is_err()
        );
        assert!(
            store::join_waiting_guarded(
                &pool,
                &case.slot,
                &stage,
                state::Limits {
                    max_states: 8192,
                    max_payload_bytes: 1
                },
                || true
            )
            .await
            .is_err()
        );
        assert_eq!(
            snapshot(&pool).await,
            before,
            "quota rejection must not create even an orphan body"
        );
        sqlx::query("update continuous_slots set live_watermark=$2 where id=$1")
            .bind(case.slot.slot_id)
            .bind(case.prepared.cursor() + 60)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || true)
                .await
                .unwrap()
                .is_none()
        );
        sqlx::query("update continuous_slots set live_watermark=$2 where id=$1")
            .bind(case.slot.slot_id)
            .bind(case.base + 3600)
            .execute(&pool)
            .await
            .unwrap();
        let metadata: Value =
            sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
                .bind(case.slot.generation_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        for broken in [
            json!([metadata[0]]),
            json!([metadata[0], metadata[1], metadata[1]]),
        ] {
            sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
                .bind(case.slot.generation_id)
                .bind(broken)
                .execute(&pool)
                .await
                .unwrap();
            assert!(
                store::join_waiting_guarded(&pool, &case.slot, &stage, Default::default(), || true)
                    .await
                    .is_err()
            );
            sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
                .bind(case.slot.generation_id)
                .bind(&metadata)
                .execute(&pool)
                .await
                .unwrap();
        }
        assert_eq!(snapshot(&pool).await, before);
        // Actual source invalidation fails the native proof before staging.
        case.source.0.lock().unwrap().invalid = true;
        assert!(matches!(
            case.prepared.revalidate(&case.source, None).await,
            Err(Error::SourceChanged)
        ));
        assert_eq!(snapshot(&pool).await, before);
    })
    .await;
}
