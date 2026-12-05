//! Disposable current-E admission fields only, never public native Play/cut.
use super::*;
use engine::stopped_source::{self, SourceProtection};
use native_store::stopped_sealer as seal;

async fn admit(
    owner: &mut AdaptiveLiveRuntime,
    pool: &PgPool,
    catalog: &[CatalogInstrument],
    slot: i64,
    generation: i64,
    epoch: i64,
    anchor: i64,
) -> live::WarmupLease {
    sqlx::query("update adaptive_profiles set desired_running=true,stop_pending=false,control_revision=$3,accepted_generation_id=$2,native_activation=$4 where id=$1").bind(slot).bind(generation).bind(epoch).bind(json!({"version":1,"epochRevision":epoch,"admissionCloseUnix":anchor,"publicationFloorCloseUnix":anchor})).execute(pool).await.unwrap();
    sqlx::query(
        "update continuous_slots set pending_generation_id=$2,pending_status='warming' where id=$1",
    )
    .bind(slot)
    .bind(generation)
    .execute(pool)
    .await
    .unwrap();
    // Future Play owns this transition; the closed native cut is not invoked.
    // Real paid claim chooses the NEW anchor. Old body/source/progress stay exact.
    sqlx::query("update continuous_generations set live_initialization=null where id=$1")
        .bind(generation)
        .execute(pool)
        .await
        .unwrap();
    owner
        .refresh_warmup(
            pool,
            pool,
            vec![],
            None,
            catalog,
            &[],
            &[],
            anchor,
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
    let lease = owner.warmup.as_ref().unwrap().lease.clone();
    assert_eq!(
        (
            lease.generation_id,
            lease.config_revision,
            lease.initialization.anchor_close_unix
        ),
        (generation, epoch, anchor)
    );
    assert!(
        native_store::pending_lease_current(pool, &lease)
            .await
            .unwrap()
    );
    lease
}
async fn seal(
    pool: &PgPool,
    md: &MdFixture,
    lease: &live::WarmupLease,
    epoch: i64,
    cutoff: i64,
) -> seal::StoppedSealReceipt {
    let p = seal::prepare_stopped_inventory(pool, lease, epoch)
        .await
        .unwrap()
        .unwrap();
    let proof = stopped_source::verify_inventory(
        p,
        pool,
        &md.client,
        cutoff,
        SourceProtection::ExistingPrivateSourceProof,
        Duration::from_secs(10),
        None,
    )
    .await
    .unwrap();
    let expected = proof.expected_receipt();
    assert!(matches!(
        seal::seal_stopped_inventory(pool, lease, &proof, custody_tests::limits())
            .await
            .unwrap(),
        seal::SealOutcome::Committed(_)
    ));
    assert_eq!(
        seal::reconcile_stopped_seal(pool, &expected).await.unwrap(),
        Some(expected.clone())
    );
    expected
}
pub(super) async fn exercise(
    retained: bool,
    owner: &mut AdaptiveLiveRuntime,
    pool: &PgPool,
    md: &MdFixture,
    catalog: &[CatalogInstrument],
    base: i64,
    birth: &continuous::ActiveAdaptiveSlot,
    ready: &native_store::Progress,
    waiting: &native_store::Progress,
) {
    let f = ready.head.next_open_unix;
    let slot = birth.slot_id;
    let mut h = accepted(pool, slot, "OTHER", false, base).await;
    owner
        .refresh_warmup(
            pool,
            pool,
            vec![],
            None,
            catalog,
            &[],
            &[],
            f,
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
    let paid_h = owner.warmup.as_ref().unwrap().lease.clone();
    h.live_initialization = Some(paid_h.initialization.clone());
    let displaced = custody_tests::make_pending(pool, md, &h, &paid_h, f).await;
    assert!(owner.shutdown_warmup(pool).await.unwrap());
    let stop = continuous::profiles::ProfileCommand {
        expected_revision: 1,
        expected_generation_id: h.generation_id,
        request_id: format!(
            "stopped-binding-{}-fixture",
            if retained { "retained" } else { "same" }
        ),
    };
    assert!(matches!(
        continuous::profiles::command(pool, "admin", slot, false, &stop)
            .await
            .unwrap(),
        continuous::profiles::CommandOutcome::Applied(_)
    ));
    continuous::profiles::acknowledge_stops(pool, "admin")
        .await
        .unwrap();
    let (lease, receipt, previous, symbol) = if retained {
        let c = accepted(pool, slot, "OTHER", false, base).await;
        let lease = admit(owner, pool, catalog, slot, c.generation_id, 2, f + 60).await;
        let _first = seal(pool, md, &lease, 2, f + 60).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "select count(*) from native_stopped_body_pins where state_id=$1"
            )
            .bind(waiting.head.id)
            .fetch_one(pool)
            .await
            .unwrap(),
            1
        );
        assert!(owner.shutdown_warmup(pool).await.unwrap());
        md.waiting_source.append(62);
        let anchor = f + 3600;
        let lease = admit(owner, pool, catalog, slot, birth.generation_id, 3, anchor).await;
        let receipt = seal(pool, md, &lease, 3, anchor).await;
        assert!(
            seal::transfer_stopped_pin_to_pending(pool, &lease, 3, &waiting.head)
                .await
                .unwrap()
        );
        (lease, receipt, waiting, "OTHER")
    } else {
        md.source.append(90);
        let anchor = f + 600;
        let lease = admit(owner, pool, catalog, slot, birth.generation_id, 2, anchor).await;
        let receipt = seal(pool, md, &lease, 2, anchor).await;
        (lease, receipt, ready, "TEST")
    };
    let paid = claim_snapshot(pool, lease.generation_id).await;
    let before = custody_tests::protected(pool, slot).await;
    let custody = custody_tests::custody(pool).await;
    let current = native_store::slot_projections(pool, "admin")
        .await
        .unwrap()
        .pending
        .into_iter()
        .find(|p| p.profile.slot.generation_id == lease.generation_id)
        .unwrap()
        .profile
        .slot;
    let stamp = owner
        .warmup
        .as_ref()
        .unwrap()
        .supervisor
        .permit()
        .fixture_progress_stamp();
    let begun = Instant::now();
    let rss = super::recovery_tests::rss();
    let exercise = engine::stopped_resume::tests::exercise(
        pool,
        &current,
        birth,
        &lease,
        &receipt,
        previous,
        symbol,
        &md.client,
        &md.invalid_guard,
        &md.catalog_fault,
        &md.guard_delay_ms,
        &md.guard_queries,
        retained,
    );
    let next = Box::pin(exercise).await;
    let after = custody_tests::protected(pool, slot).await;
    let mut normalized = after.clone();
    for b in normalized["bodies"].as_array_mut().unwrap() {
        if b["id"] == previous.head.id {
            *b = before["bodies"]
                .as_array()
                .unwrap()
                .iter()
                .find(|b| b["id"] == previous.head.id)
                .unwrap()
                .clone();
        }
    }
    for generation in normalized["generations"].as_array_mut().unwrap() {
        if generation["id"] == lease.generation_id {
            generation["live_readiness"] = before["generations"]
                .as_array()
                .unwrap()
                .iter()
                .find(|g| g["id"] == lease.generation_id)
                .unwrap()["live_readiness"]
                .clone();
        }
    }
    assert_eq!(
        normalized, before,
        "only selected native body and its actual successor metadata may change"
    );
    assert_eq!(
        custody_tests::custody(pool).await,
        custody,
        "binding/page cannot mutate custody, pins or roles"
    );
    assert_eq!(claim_snapshot(pool, lease.generation_id).await, paid);
    super::recovery_tests::no_credit(owner, stamp);
    assert_eq!(
        state::load_head(pool, &displaced.head).await.unwrap().head,
        displaced.head
    );
    println!(
        "STOPPED_BINDING_ACTUAL_ROLE {}",
        json!({"retained_target":retained,"receipt":receipt.manifest_hash,"epoch":receipt.epoch,"new_anchor":lease.initialization.anchor_close_unix,"previous":previous.head,"same_E_successor":next.head,"body_scientific_identity_preserved":true,"actual_paid_claim":true,"no_custody_or_history_publication_or_credit_change":true,"elapsed_ms":begun.elapsed().as_millis(),"rss_before":rss,"rss_after":super::recovery_tests::rss(),"large_scope_or_heap_certificate":false,"fixture_only_epoch_initializer":true,"public_cut":false})
    );
}
