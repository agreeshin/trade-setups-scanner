//! Actual source/codec/custody fixtures only. Epoch/control setup is private
//! test setup, never a Play grant, Ready capability or stopped member restore.
use super::*;
use engine::stopped_source::{self, SourceProtection};
use native_store::stopped_sealer as seal;
use setups_db::continuous::outbox::resistance::Instrument;

pub(super) fn limits() -> seal::SealStorageLimits {
    seal::SealStorageLimits {
        max_manifests: 8,
        max_proof_bytes: 8 * 1024 * 1024,
        max_generation_dependencies: 32,
        max_transaction_ms: 5000,
        state: state::Limits::default(),
    }
}
pub(super) async fn protected(pool: &PgPool, slot: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('profile',(select to_jsonb(p) from adaptive_profiles p where id=$1),'slot',(select to_jsonb(s) from continuous_slots s where id=$1),'generations',(select jsonb_agg(to_jsonb(g) order by id) from continuous_generations g where slot_id=$1),'bodies',(select jsonb_agg(to_jsonb(b) order by id) from resistance_live_states b where lane_key='adaptive:'||$1::text),'checkpoints',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_live_checkpoints c where slot_id=$1),'archive',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_profile_stopped_checkpoints c where profile_id=$1),'setups',(select count(*) from live_setups),'notifications',(select count(*) from adaptive_notification_outbox),'telegram',(select count(*) from telegram_delivery_outbox))").bind(slot).fetch_one(pool).await.unwrap()
}
pub(super) async fn custody(pool: &PgPool) -> Value {
    sqlx::query_scalar("select jsonb_build_object('manifests',(select coalesce(jsonb_agg(to_jsonb(m) order by epoch_revision),'[]') from native_stopped_predecessors m),'dependencies',(select coalesce(jsonb_agg(to_jsonb(d) order by epoch_revision,generation_id),'[]') from native_stopped_generation_dependencies d),'pins',(select coalesce(jsonb_agg(to_jsonb(p) order by state_id),'[]') from native_stopped_body_pins p),'roles',(select coalesce(jsonb_agg(to_jsonb(r) order by instrument_key,role),'[]') from resistance_live_references r))").fetch_one(pool).await.unwrap()
}
async fn readiness(pool: &PgPool, g: i64) -> Value {
    sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
        .bind(g)
        .fetch_one(pool)
        .await
        .unwrap()
}
async fn prepared(pool: &PgPool, lease: &live::WarmupLease) -> seal::PreparedStoppedInventory {
    match seal::prepare_stopped_inventory(pool, lease, 2).await {
        Ok(Some(p)) => p,
        Ok(None) => panic!("actual paid custody authority unavailable"),
        Err(e) => panic!(
            "ACTUAL_CLAIM_PROVENANCE_FAILURE: {e}; never manufacture lost historical nativeProgress/read token"
        ),
    }
}
async fn guarded(
    pool: &PgPool,
    md: &MdFixture,
    lease: &live::WarmupLease,
    cutoff: i64,
) -> seal::SourceGuardedStoppedInventory<stopped_source::StoppedSourceProofs> {
    stopped_source::verify_inventory(
        prepared(pool, lease).await,
        pool,
        &md.client,
        cutoff,
        SourceProtection::ExistingPrivateSourceProof,
        Duration::from_secs(10),
        None,
    )
    .await
    .unwrap()
}
pub(super) async fn make_pending(
    pool: &PgPool,
    md: &MdFixture,
    candidate: &continuous::ActiveAdaptiveSlot,
    lease: &live::WarmupLease,
    frontier: i64,
) -> native_store::Progress {
    let source = engine::MarketSource {
        client: &md.client,
        instrument_id: 1,
    };
    let instrument = || Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "TEST".into(),
    };
    let page = engine::Run::new(
        engine::Profile::parse(candidate.clone()).unwrap(),
        instrument(),
        1,
        &source,
        frontier,
        None,
    )
    .await
    .unwrap()
    .prepare(&source, frontier, None)
    .await
    .unwrap();
    let proof = page.revalidate(&source, None).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let born = page
        .persist_pending_in(&mut tx, lease, &proof, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    md.source.append(61);
    let page = engine::Run::restore(
        engine::Profile::parse(candidate.clone()).unwrap(),
        instrument(),
        born.clone(),
        state::load_head(pool, &born.head).await.unwrap(),
    )
    .unwrap()
    .prepare(&source, frontier + 60, None)
    .await
    .unwrap();
    let proof = page.revalidate(&source, None).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let next = page
        .persist_pending_in(&mut tx, lease, &proof, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(next.head.sequence, born.head.sequence + 1);
    assert_ne!(next.read_token, born.read_token);
    next
}
pub(super) async fn exercise(
    same: bool,
    owner: &mut AdaptiveLiveRuntime,
    pool: &PgPool,
    md: &MdFixture,
    catalog: &[CatalogInstrument],
    base: i64,
    active: &continuous::ActiveAdaptiveSlot,
    ready: &native_store::Progress,
    waiting: &native_store::Progress,
) {
    let slot = active.slot_id;
    let frontier = ready.head.next_open_unix;
    let cutoff = frontier + 60;
    let mut old_pending = accepted(pool, slot, "OTHER", false, base).await;
    owner
        .refresh_warmup(
            pool,
            pool,
            vec![],
            None,
            catalog,
            &[],
            &[],
            frontier,
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
    let old_lease = owner.warmup.as_ref().unwrap().lease.clone();
    old_pending.live_initialization = Some(old_lease.initialization.clone());
    let displaced = make_pending(pool, md, &old_pending, &old_lease, frontier).await;
    let displaced_saved = state::load_head(pool, &displaced.head).await.unwrap();
    assert!(
        displaced_saved
            .identity
            .detector
            .source
            .snapshot
            .ends_with("/0")
    );
    assert_eq!(displaced.read_token.revision, "1");
    assert!(owner.shutdown_warmup(pool).await.unwrap());
    // Real Stop/archive, followed only by fixture-only admission fields while
    // the public native Play/first-E cut stays false. Never mint a user grant.
    let command = continuous::profiles::ProfileCommand {
        expected_revision: 1,
        expected_generation_id: old_pending.generation_id,
        request_id: format!("custody-stop-fixture-{}", if same { "same" } else { "new" }),
    };
    assert!(matches!(
        continuous::profiles::command(pool, "admin", slot, false, &command)
            .await
            .unwrap(),
        continuous::profiles::CommandOutcome::Applied(_)
    ));
    continuous::profiles::acknowledge_stops(pool, "admin")
        .await
        .unwrap();
    let target = if same {
        active.generation_id
    } else {
        accepted(pool, slot, "OTHER", false, base)
            .await
            .generation_id
    };
    sqlx::query("update adaptive_profiles set desired_running=true,stop_pending=false,accepted_generation_id=$2,native_activation=$3 where id=$1").bind(slot).bind(target).bind(json!({"version":1,"epochRevision":2,"admissionCloseUnix":frontier,"publicationFloorCloseUnix":frontier})).execute(pool).await.unwrap();
    sqlx::query(
        "update continuous_slots set pending_generation_id=$2,pending_status='warming' where id=$1",
    )
    .bind(slot)
    .bind(target)
    .execute(pool)
    .await
    .unwrap();
    let prior_ready = readiness(pool, active.generation_id).await;
    let prior_pending = readiness(pool, old_pending.generation_id).await;
    owner
        .refresh_warmup(
            pool,
            pool,
            vec![],
            None,
            catalog,
            &[],
            &[],
            frontier,
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
    let lease = owner.warmup.as_ref().unwrap().lease.clone();
    assert_eq!(lease.generation_id, target);
    assert_eq!(lease.config_revision, 2);
    assert!(
        native_store::pending_lease_current(pool, &lease)
            .await
            .unwrap()
    );
    assert!(
        live::report_warmup(pool, &lease, "warming", None, None)
            .await
            .unwrap()
    );
    assert_eq!(
        readiness(pool, active.generation_id).await,
        prior_ready,
        "ACTUAL_CLAIM_PROVENANCE_FAILURE: native previous progress/token erased"
    );
    assert_eq!(
        readiness(pool, old_pending.generation_id).await,
        prior_pending
    );
    let paid = claim_snapshot(pool, target).await;
    let before = protected(pool, slot).await;
    let custody_before = custody(pool).await;
    let stamp = owner
        .warmup
        .as_ref()
        .unwrap()
        .supervisor
        .permit()
        .fixture_progress_stamp();
    let rss_before = super::recovery_tests::rss();
    // Schema-only negative upgrade fixture, never valid source/seal evidence.
    let mut migration = pool.begin().await.unwrap();
    sqlx::raw_sql("alter table native_stopped_body_pins drop constraint native_stopped_pin_source_dependency;alter table native_stopped_body_pins drop column source_generation_id;drop table native_stopped_generation_dependencies;").execute(&mut *migration).await.unwrap();
    sqlx::query("insert into native_stopped_predecessors(owner_id,profile_id,epoch_revision,authority_revision,target_generation_id,manifest_hash,scope_count,body_count,proof) values('admin',$1,99,99,$2,$3,1,1,$4)").bind(slot).bind(target).bind("a".repeat(64)).bind(json!({"version":1,"keys":["bybit/linear/OTHER"],"bodies":[waiting.head],"fixture":"unsealed-upgrade-refusal-only"})).execute(&mut *migration).await.unwrap();
    sqlx::query("insert into native_stopped_body_pins(state_id,owner_id,profile_id,lane_key,instrument_key,first_epoch_revision) values($1,'admin',$2,$3,'bybit/linear/OTHER',99)").bind(waiting.head.id).bind(slot).bind(format!("adaptive:{slot}")).execute(&mut *migration).await.unwrap();
    let upgrade = sqlx::raw_sql(include_str!(
        "../../../../../../db/migrations/0040_native_stopped_sealer.sql"
    ))
    .execute(&mut *migration)
    .await
    .unwrap_err();
    assert_eq!(
        upgrade
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );
    assert!(
        upgrade
            .to_string()
            .contains("explicit source evidence migration")
    );
    migration.rollback().await.unwrap();
    assert_eq!(custody(pool).await, custody_before);
    // Deliberately erase, then restore exact fixture-owned original metadata.
    // This is a fault, not actual claim repair and never a birth-token fallback.
    let original_pending = readiness(pool, old_pending.generation_id).await;
    sqlx::query("update continuous_generations set live_readiness='[]' where id=$1")
        .bind(old_pending.generation_id)
        .execute(pool)
        .await
        .unwrap();
    let erased = seal::prepare_stopped_inventory(pool, &lease, 2).await;
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(old_pending.generation_id)
        .bind(original_pending)
        .execute(pool)
        .await
        .unwrap();
    assert!(
        matches!(erased,Err(e) if e.to_string().contains("stopped_unaccounted_or_ambiguous_read_token"))
    );
    assert!(protected(pool, slot).await == before);
    let p = prepared(pool, &lease).await;
    let requirements = p.source_requirements().to_vec();
    assert_eq!(requirements.len(), 3);
    assert!(requirements.iter().any(|r| r.progress == displaced));
    assert!(requirements.iter().any(|r| r.progress == *ready));
    assert!(requirements.iter().any(|r| r.progress == *waiting));
    let calls = md.guards.load(Ordering::SeqCst);
    assert!(
        stopped_source::verify_inventory(
            p,
            pool,
            &md.client,
            cutoff,
            SourceProtection::ImmutablePrefixRetention,
            Duration::from_secs(10),
            None
        )
        .await
        .is_err()
    );
    assert_eq!(md.guards.load(Ordering::SeqCst), calls);
    let cancel = setups_replay::CancelToken::new();
    cancel.cancel();
    assert!(
        stopped_source::verify_inventory(
            prepared(pool, &lease).await,
            pool,
            &md.client,
            cutoff,
            SourceProtection::ExistingPrivateSourceProof,
            Duration::from_secs(10),
            Some(&cancel)
        )
        .await
        .is_err()
    );
    for mode in 1..=3 {
        md.catalog_fault.store(mode, Ordering::SeqCst);
        assert!(
            stopped_source::verify_inventory(
                prepared(pool, &lease).await,
                pool,
                &md.client,
                cutoff,
                SourceProtection::ExistingPrivateSourceProof,
                Duration::from_secs(10),
                None
            )
            .await
            .is_err()
        );
        md.catalog_fault.store(0, Ordering::SeqCst);
    }
    md.invalid_guard.store(true, Ordering::SeqCst);
    assert!(
        stopped_source::verify_inventory(
            prepared(pool, &lease).await,
            pool,
            &md.client,
            cutoff,
            SourceProtection::ExistingPrivateSourceProof,
            Duration::from_secs(10),
            None
        )
        .await
        .is_err()
    );
    md.invalid_guard.store(false, Ordering::SeqCst);
    md.guard_delay_ms.store(2100, Ordering::SeqCst);
    let timed = stopped_source::verify_inventory(
        prepared(pool, &lease).await,
        pool,
        &md.client,
        cutoff,
        SourceProtection::ExistingPrivateSourceProof,
        Duration::from_secs(10),
        None,
    )
    .await;
    md.guard_delay_ms.store(0, Ordering::SeqCst);
    assert!(
        matches!(timed, Err(engine::Error::SourceTimeout)),
        "original typed private source timeout must survive callback"
    );
    md.guard_delay_ms.store(40, Ordering::SeqCst);
    let token = setups_replay::CancelToken::new();
    let started = md.guards.load(Ordering::SeqCst);
    let verify = stopped_source::verify_inventory(
        prepared(pool, &lease).await,
        pool,
        &md.client,
        cutoff,
        SourceProtection::ExistingPrivateSourceProof,
        Duration::from_secs(10),
        Some(&token),
    );
    let cancelling = async {
        while md.guards.load(Ordering::SeqCst) == started {
            tokio::task::yield_now().await;
        }
        token.cancel();
    };
    let (cancelled, _) = tokio::join!(verify, cancelling);
    md.guard_delay_ms.store(0, Ordering::SeqCst);
    assert!(matches!(cancelled, Err(engine::Error::Cancelled)));
    assert!(protected(pool, slot).await == before);
    assert_eq!(custody(pool).await, custody_before);
    // Cancel a real SQL sealer blocked on owned controller lock. Its future
    // owns the guard and transaction; abort must release both without writes.
    let owned_guard = guarded(pool, md, &lease, cutoff).await;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("select id from adaptive_profiles where id=$1 for update")
        .bind(slot)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let owned_pool = pool.clone();
    let owned_lease = lease.clone();
    let cancelled = tokio::spawn(async move {
        seal::seal_stopped_inventory(&owned_pool, &owned_lease, &owned_guard, limits()).await
    });
    tokio::time::timeout(Duration::from_millis(800),async {loop {let waiting:bool=sqlx::query_scalar("select exists(select 1 from pg_stat_activity where datname=current_database() and state='active' and wait_event_type='Lock' and pid<>pg_backend_pid())").fetch_one(pool).await.unwrap();if waiting {break;}tokio::task::yield_now().await;}}).await.unwrap();
    cancelled.abort();
    assert!(matches!(cancelled.await,Err(e) if e.is_cancelled()));
    blocker.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2),async {loop {let idle:i64=sqlx::query_scalar("select count(*) from pg_stat_activity where datname=current_database() and state='idle in transaction'").fetch_one(pool).await.unwrap();if idle==0 {break;}tokio::task::yield_now().await;}}).await.unwrap();
    assert!(protected(pool, slot).await == before);
    assert_eq!(custody(pool).await, custody_before);
    let begun = Instant::now();
    let queries_before = md.guard_queries.lock().unwrap().len();
    let verified = guarded(pool, md, &lease, cutoff).await;
    let expected = verified.expected_receipt();
    for requirement in &requirements {
        let q = json!({"instrumentId":requirement.progress.instrument_id,"fromUnix":requirement.identity.detector.source.canonical_start,"toUnix":requirement.progress.head.next_open_unix,"previous":{"epoch":requirement.progress.read_token.epoch,"revision":requirement.progress.read_token.revision}});
        assert!(
            md.guard_queries
                .lock()
                .unwrap()
                .iter()
                .skip(queries_before)
                .any(|row| row["query"] == q && row["cutoff"] == json!(cutoff)),
            "exact original prefix and actual last token must reach real MD, never null/birth fallback"
        );
    }
    for kind in 0..5 {
        let mut low = limits();
        match kind {
            0 => low.max_manifests = 0,
            1 => low.max_proof_bytes = 1,
            2 => low.max_generation_dependencies = 1,
            3 => low.state.max_states = 1,
            _ => low.state.max_payload_bytes = 1,
        };
        assert!(
            seal::seal_stopped_inventory(pool, &lease, &verified, low)
                .await
                .is_err()
        );
        assert_eq!(custody(pool).await, custody_before);
        assert!(protected(pool, slot).await == before);
    }
    for kind in 0..4 {
        let mut stale = lease.clone();
        match kind {
            0 => stale.token += 1,
            1 => stale.attempt += 1,
            2 => stale.attempt_deadline_unix += 1,
            _ => stale.worker = "foreign".into(),
        };
        assert!(matches!(
            seal::seal_stopped_inventory(pool, &stale, &verified, limits())
                .await
                .unwrap(),
            seal::SealOutcome::Stale
        ));
        assert_eq!(custody(pool).await, custody_before);
    }
    for kind in 0..3 {
        match kind {
            0 => {
                sqlx::query(
                    "update adaptive_profiles set control_revision=control_revision+1 where id=$1",
                )
                .bind(slot)
                .execute(pool)
                .await
                .unwrap();
            }
            1 => {
                sqlx::query("update continuous_generations set spec=jsonb_set(spec,'{instruments}',(spec->'instruments')||'[ {\"exchange\":\"bybit\",\"category\":\"linear\",\"symbol\":\"ADDED\"} ]'::jsonb) where id=$1").bind(target).execute(pool).await.unwrap();
            }
            _ => {
                // Native Stop currently retains the actual current checkpoint;
                // it does not populate the future Play-owned archive here.
                let changed=sqlx::query("update adaptive_live_checkpoints set state=state||'{\"fixtureExtra\":true}' where slot_id=$1").bind(slot).execute(pool).await.unwrap().rows_affected();
                assert_eq!(
                    changed, 1,
                    "fault injection must actually change the captured checkpoint inventory"
                );
            }
        }
        assert!(matches!(
            seal::seal_stopped_inventory(pool, &lease, &verified, limits())
                .await
                .unwrap(),
            seal::SealOutcome::Stale
        ));
        match kind {
            0 => {
                sqlx::query(
                    "update adaptive_profiles set control_revision=control_revision-1 where id=$1",
                )
                .bind(slot)
                .execute(pool)
                .await
                .unwrap();
            }
            1 => {
                let original = &before["generations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|g| g["id"] == target)
                    .unwrap()["spec"];
                sqlx::query("update continuous_generations set spec=$2 where id=$1")
                    .bind(target)
                    .bind(original)
                    .execute(pool)
                    .await
                    .unwrap();
            }
            _ => {
                sqlx::query("update adaptive_live_checkpoints set state=state-'fixtureExtra' where slot_id=$1").bind(slot).execute(pool).await.unwrap();
            }
        }
        assert!(protected(pool, slot).await == before);
        assert_eq!(custody(pool).await, custody_before);
    }
    for kind in 0..3 {
        let body = match kind {
            0 => "update adaptive_profiles set desired_running=false where id=NEW.profile_id;",
            1 => "perform pg_sleep(0.02);",
            _ => "raise exception 'custody fixture after manifest' using errcode='23514';",
        };
        let mut connection = pool.acquire().await.unwrap();
        sqlx::raw_sql(&format!("create function pg_temp.custody_fault() returns trigger language plpgsql as $$begin {body} return NEW;end$$;create trigger custody_fault after insert on native_stopped_predecessors for each row execute function pg_temp.custody_fault();")).execute(&mut *connection).await.unwrap();
        let mut bound = limits();
        if kind == 1 {
            bound.max_transaction_ms = 1;
        }
        let outcome = seal::seal_stopped_inventory(pool, &lease, &verified, bound).await;
        sqlx::raw_sql("drop trigger custody_fault on native_stopped_predecessors;drop function pg_temp.custody_fault();").execute(&mut *connection).await.unwrap();
        drop(connection);
        assert!(
            outcome.is_err(),
            "post-manifest/final-authority/budget failure must not partially transfer custody"
        );
        assert_eq!(custody(pool).await, custody_before);
        assert!(protected(pool, slot).await == before);
    }
    // Existing DTO proofs are not retained MD leases. Make a real consumed
    // candle correction while G is alive; fresh verification MUST refuse it.
    assert!(matches!(
        seal::seal_stopped_inventory(pool, &lease, &verified, limits())
            .await
            .unwrap(),
        seal::SealOutcome::Committed(_)
    )); // Deliberately discard owner reply, not a network packet fault.
    assert_eq!(
        seal::reconcile_stopped_seal(pool, &expected).await.unwrap(),
        Some(expected.clone())
    );
    assert_eq!(
        seal::stopped_seal_receipt(pool, "admin", slot, 2)
            .await
            .unwrap(),
        Some(expected.clone())
    );
    let committed = custody(pool).await;
    assert_eq!(committed["manifests"].as_array().unwrap().len(), 1);
    assert_eq!(
        committed["dependencies"].as_array().unwrap().len(),
        if same { 2 } else { 3 }
    );
    assert_eq!(
        committed["pins"].as_array().unwrap().len(),
        if same { 1 } else { 2 }
    );
    let roles = committed["roles"].as_array().unwrap();
    assert!(
        roles.iter().any(|r| r["state_id"] == ready.head.id
            && r["role"] == if same { "pending" } else { "active" })
    );
    assert!(!roles.iter().any(|r| r["state_id"] == displaced.head.id));
    assert_eq!(roles.iter().any(|r| r["state_id"] == waiting.head.id), same);
    for _ in 0..4 {
        assert!(matches!(
            seal::seal_stopped_inventory(pool, &lease, &verified, limits())
                .await
                .unwrap(),
            seal::SealOutcome::Replayed(_)
        ));
        assert_eq!(custody(pool).await, committed);
    }
    let mut conflict = expected.clone();
    conflict.manifest_hash = "0".repeat(64);
    assert!(seal::reconcile_stopped_seal(pool, &conflict).await.is_err());
    assert!(protected(pool, slot).await == before);
    assert_eq!(claim_snapshot(pool, target).await, paid);
    super::recovery_tests::no_credit(owner, stamp);
    // Every source generation is an immutable historical dependency. A retained
    // pin blocks retirement independently of a native role.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        state::retire_in(&mut tx, &displaced_saved.identity, &displaced.head)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    for dependency in committed["dependencies"].as_array().unwrap() {
        assert!(
            sqlx::query("delete from continuous_generations where id=$1")
                .bind(dependency["generation_id"].as_i64().unwrap())
                .execute(pool)
                .await
                .is_err()
        );
    }
    assert!(
        !seal::transfer_stopped_pin_to_pending(pool, &lease, 2, &displaced.head)
            .await
            .unwrap()
    );
    // Receipt lookup stays factual after actual owner/lease release.
    assert!(owner.shutdown_warmup(pool).await.unwrap());
    assert_eq!(
        seal::reconcile_stopped_seal(pool, &expected).await.unwrap(),
        Some(expected.clone())
    );
    assert!(matches!(
        seal::seal_stopped_inventory(pool, &lease, &verified, limits())
            .await
            .unwrap(),
        seal::SealOutcome::Replayed(_)
    ));
    assert_eq!(custody(pool).await, committed);
    if !same {
        // A later actual paid epoch selects a real retained SAME-G Waiting
        // body. The second sealer attaches it; only then can its pin transfer.
        sqlx::query("update adaptive_profiles set control_revision=3,accepted_generation_id=$2,native_activation=$3 where id=$1").bind(slot).bind(active.generation_id).bind(json!({"version":1,"epochRevision":3,"admissionCloseUnix":frontier,"publicationFloorCloseUnix":frontier})).execute(pool).await.unwrap();
        sqlx::query("update continuous_slots set pending_generation_id=$2,pending_status='warming' where id=$1").bind(slot).bind(active.generation_id).execute(pool).await.unwrap();
        owner
            .refresh_warmup(
                pool,
                pool,
                vec![],
                None,
                catalog,
                &[],
                &[],
                frontier,
                &AtomicBool::new(false),
            )
            .await
            .unwrap();
        let next_lease = owner.warmup.as_ref().unwrap().lease.clone();
        assert_eq!(next_lease.generation_id, active.generation_id);
        let paid = claim_snapshot(pool, next_lease.generation_id).await;
        let next = seal::prepare_stopped_inventory(pool, &next_lease, 3)
            .await
            .unwrap()
            .unwrap();
        let next = stopped_source::verify_inventory(
            next,
            pool,
            &md.client,
            cutoff,
            SourceProtection::ExistingPrivateSourceProof,
            Duration::from_secs(10),
            None,
        )
        .await
        .unwrap();
        let current = protected(pool, slot).await;
        let old_custody = custody(pool).await;
        let mut exhausted = limits();
        exhausted.max_manifests = 1;
        assert!(
            seal::seal_stopped_inventory(pool, &next_lease, &next, exhausted)
                .await
                .is_err()
        );
        assert_eq!(custody(pool).await, old_custody);
        assert!(matches!(
            seal::seal_stopped_inventory(pool, &next_lease, &next, limits())
                .await
                .unwrap(),
            seal::SealOutcome::Committed(_)
        ));
        assert!(protected(pool, slot).await == current);
        let links: i64 =
            sqlx::query_scalar("select count(*) from native_stopped_generation_dependencies")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(links, 5);
        assert!(
            seal::transfer_stopped_pin_to_pending(pool, &next_lease, 3, &waiting.head)
                .await
                .unwrap()
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "select count(*) from native_stopped_generation_dependencies"
            )
            .fetch_one(pool)
            .await
            .unwrap(),
            links
        );
        assert!(
            !seal::transfer_stopped_pin_to_pending(pool, &next_lease, 3, &waiting.head)
                .await
                .unwrap()
        );
        assert_eq!(claim_snapshot(pool, next_lease.generation_id).await, paid);
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !state::retire_in(
                &mut tx,
                &state::load_head(pool, &waiting.head)
                    .await
                    .unwrap()
                    .identity,
                &waiting.head
            )
            .await
            .unwrap(),
            "the exact Pending role must retain the body after its pin transfers"
        );
        tx.rollback().await.unwrap();
        assert!(owner.shutdown_warmup(pool).await.unwrap());
    }
    md.source.repair_prefix();
    assert!(
        stopped_source::verify_for_stopped_seal(
            pool,
            &md.client,
            requirements.clone(),
            cutoff,
            SourceProtection::ExistingPrivateSourceProof,
            Duration::from_secs(10),
            None
        )
        .await
        .is_err()
    );
    assert_eq!(
        seal::reconcile_stopped_seal(pool, &expected).await.unwrap(),
        Some(expected.clone())
    );
    drop(verified);
    let rss_after = super::recovery_tests::rss();
    println!(
        "STOPPED_CUSTODY_ACTUAL {}",
        json!({"same_g":same,"actual_claim_report_preserved_tokens":true,"missing_last_token_explicitly_fails":true,"source_requirements":requirements.len(),"captured_last_token_newer_than_birth":true,"source_observation_not_immutable_lease":true,"later_real_prefix_correction_detected":true,"committed_receipt":expected.manifest_hash,"body_unchanged":true,"first_manifest_count":1,"first_source_links":committed["dependencies"].as_array().unwrap().len(),"first_pins":committed["pins"].as_array().unwrap().len(),"actual_retained_target_and_pin_transfer":!same,"guard_verify_and_negative_cases_elapsed_ms":begun.elapsed().as_millis(),"rss_before":rss_before,"rss_after":rss_after,"rss_not_retained_heap_or_capacity_proof":true,"bounded_scope_keys":2,"runtime_wired":false,"first_E_or_Ready_or_stopped_restore":false,"outbox_or_credit":false,"epoch_setup_fixture_only":true,"authority_cut_ready":false})
    );
}
