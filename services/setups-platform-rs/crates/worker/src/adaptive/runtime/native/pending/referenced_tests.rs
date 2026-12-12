//! Epoch/control/marker mutations below are disposable fixture setup only.
//! The production admission cut stays false and no marker writer is added.
use super::*;
use native_store::{ReferenceAuthority as Authority, ReferencedResumeObservation as Observation};
use setups_db::continuous::outbox::resistance::Instrument;
const READY: &str = "bybit/linear/TEST";
const WAITING: &str = "bybit/linear/OTHER";

async fn metadata(pool: &PgPool, generation: i64) -> Value {
    sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
        .bind(generation)
        .fetch_one(pool)
        .await
        .unwrap()
}
async fn set_metadata(pool: &PgPool, generation: i64, entries: &Value) {
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(generation)
        .bind(entries)
        .execute(pool)
        .await
        .unwrap();
}
pub(in crate::adaptive) async fn fixture_markers(pool: &PgPool, generation: i64) {
    let mut entries = metadata(pool, generation).await;
    for entry in entries.as_array_mut().unwrap() {
        entry["nativeProgressEpochRevision"] = json!(1);
        if entry["status"] == "ready" {
            entry["nativeActivationEpochRevision"] = json!(1);
        }
    }
    set_metadata(pool, generation, &entries).await;
}
async fn read(
    pool: &PgPool,
    slot: &continuous::ActiveAdaptiveSlot,
    p: &native_store::Progress,
    waiting: bool,
) -> Result<Option<Observation>, setups_db::DbError> {
    let before = authority_snapshot(pool, slot.slot_id, slot.generation_id).await;
    let refs = references(pool, slot.slot_id).await;
    let result = native_store::observe_referenced_resume(
        pool,
        if waiting {
            Authority::Waiting(slot)
        } else {
            Authority::Active(slot)
        },
        1,
        if waiting { WAITING } else { READY },
        p,
    )
    .await;
    assert_eq!(
        authority_snapshot(pool, slot.slot_id, slot.generation_id).await,
        before,
        "observation/error must not change controller/checkpoint/paid history"
    );
    assert_eq!(references(pool, slot.slot_id).await, refs);
    result
}
async fn source_valid(md: &MdFixture, observation: &Observation) -> bool {
    let p = observation.progress();
    let source = engine::MarketSource {
        client: &md.client,
        instrument_id: p.instrument_id,
    };
    let query = TailReadGuardQuery {
        instrument_id: p.instrument_id,
        from_unix: observation.identity().detector.source.canonical_start,
        to_unix: p.head.next_open_unix,
        previous: Some(setups_mdclient::TailReadToken {
            epoch: p.read_token.epoch.clone(),
            revision: p.read_token.revision.clone(),
        }),
    };
    let seen = source.observe(&query, p.head.next_open_unix).await.unwrap();
    seen.earliest_open == Some(query.from_unix)
        && query.validated_token(Some(&seen.guard)).is_some()
}
async fn body(pool: &PgPool, md: &MdFixture, observation: &Observation, ready: bool) {
    let mut saved = state::load_head(pool, &observation.progress().head)
        .await
        .unwrap();
    observation.verify_body(&saved).unwrap();
    assert_eq!(observation.identity(), &saved.identity);
    let detector = setups_detector::ResistanceShortDetector::from_checkpoint(
        &saved.payload,
        &saved.identity.detector,
        saved.identity.params.clone(),
        saved.identity.bootstrap,
        serde_json::from_value(saved.identity.codec_limits.clone()).unwrap(),
    )
    .unwrap();
    assert_eq!(detector.next_open_at(), saved.head.next_open_unix);
    assert_eq!(
        detector
            .readiness_summary()
            .unwrap()
            .is_some_and(
                |(score, gate)| score == setups_indicators::ResistanceReadiness::Ready
                    && gate != setups_indicators::ResistanceGate::Unavailable
            ),
        ready
    );
    let captured = state::PreparedState::capture(
        saved.identity.owner_id.clone(),
        saved.identity.instrument_key.clone(),
        saved.identity.scope.clone(),
        &detector,
    )
    .unwrap();
    assert_eq!(
        captured.bytes(),
        saved.payload.as_slice(),
        "full codec preserves body, cooldown and immutable captured identity"
    );
    assert!(
        source_valid(md, observation).await,
        "fresh original-range/token proof, not source recapture"
    );
    saved.payload[0] ^= 1;
    assert!(observation.verify_body(&saved).is_err());
    saved.payload[0] ^= 1;
    saved.head.sequence += 1;
    assert!(observation.verify_body(&saved).is_err());
    saved.head.sequence -= 1;
    let payload = std::mem::replace(&mut saved.payload, vec![0; state::MAX_CHECKPOINT_BYTES + 1]);
    assert!(observation.verify_body(&saved).is_err());
    saved.payload = payload;
    let payload = std::mem::take(&mut saved.payload);
    assert!(observation.verify_body(&saved).is_err());
    saved.payload = payload;
    observation.verify_body(&saved).unwrap();
}
pub(super) async fn exercise(
    owner: &mut AdaptiveLiveRuntime,
    pool: &PgPool,
    md: &MdFixture,
    catalog: &[CatalogInstrument],
    base: i64,
    active: &continuous::ActiveAdaptiveSlot,
    ready: &native_store::Progress,
    waiting: &native_store::Progress,
) {
    assert!(!continuous::profiles::native_activation::AUTHORITY_CUT_READY);
    let slot = active.slot_id;
    let generation = active.generation_id;
    let frontier = ready.head.next_open_unix;
    assert!(read(pool, active, ready, false).await.unwrap().is_none());
    let epoch = json!({"version":1,"epochRevision":1,"admissionCloseUnix":frontier,"publicationFloorCloseUnix":frontier});
    sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1")
        .bind(slot)
        .bind(&epoch)
        .execute(pool)
        .await
        .unwrap();
    assert!(
        read(pool, active, ready, false).await.unwrap().is_none(),
        "no marker defaults even with actual body and current E"
    );
    fixture_markers(pool, generation).await;
    let tagged = metadata(pool, generation).await;
    let observed = read(pool, active, ready, false).await.unwrap().unwrap();
    assert!(matches!(observed.role(), state::Role::Active));
    assert!(observed.paid_claim().is_none());
    assert_eq!(observed.epoch().epoch_revision, 1);
    assert_eq!(observed.control_revision(), 1);
    assert_eq!(
        observed.initialization(),
        active.live_initialization.as_ref().unwrap()
    );
    assert_eq!(observed.publication_floor(), frontier);
    body(pool, md, &observed, true).await;
    let member = read(pool, active, waiting, true).await.unwrap().unwrap();
    assert!(matches!(member.role(), state::Role::Pending));
    assert!(member.paid_claim().is_none());
    body(pool, md, &member, false).await;
    for _ in 0..12 {
        assert!(read(pool, active, ready, false).await.unwrap().is_some());
    }
    for field in [
        "nativeProgressEpochRevision",
        "nativeActivationEpochRevision",
    ] {
        for value in [Value::Null, json!(2)] {
            let mut entries = tagged.clone();
            entries
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|e| e["instrumentKey"] == READY)
                .unwrap()[field] = value;
            set_metadata(pool, generation, &entries).await;
            assert!(read(pool, active, ready, false).await.unwrap().is_none());
        }
    }
    let mut duplicate = tagged.clone();
    duplicate.as_array_mut().unwrap().push(tagged[0].clone());
    set_metadata(pool, generation, &duplicate).await;
    let key = tagged[0]["instrumentKey"].as_str().unwrap();
    assert!(
        read(
            pool,
            active,
            if key == READY { ready } else { waiting },
            key == WAITING
        )
        .await
        .is_err()
    );
    let mut bad_floor = tagged.clone();
    bad_floor
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|e| e["instrumentKey"] == READY)
        .unwrap()["publicationFloorCloseUnix"] = json!(frontier + 60);
    set_metadata(pool, generation, &bad_floor).await;
    assert!(read(pool, active, ready, false).await.is_err());
    set_metadata(pool, generation, &tagged).await;
    let saved = state::load_head(pool, &ready.head).await.unwrap();
    for owner_or_control in 0..5 {
        let mut stale = active.clone();
        match owner_or_control {
            0 => stale.owner_id = "foreign-owner".into(),
            1 => stale.slot_id += 100000,
            2 => stale.generation_id += 100000,
            3 => stale.config_revision += 1,
            _ => {
                let init = stale.live_initialization.as_mut().unwrap();
                init.anchor_close_unix += 60;
                init.emit_from_close_unix += 60;
            }
        }
        assert!(read(pool, &stale, ready, false).await.unwrap().is_none());
    }
    for variant in 0..5 {
        let mut mismatch = waiting.clone();
        match variant {
            0 => mismatch.head.id += 100000,
            1 => mismatch.head.sequence += 1,
            2 => mismatch.head.checksum = "0".repeat(64),
            3 => mismatch.head.identity_hash = "0".repeat(64),
            _ => mismatch.head.next_open_unix += 60,
        }
        let mut entries = tagged.clone();
        entries
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|e| e["instrumentKey"] == WAITING)
            .unwrap()["nativeProgress"] = json!(mismatch);
        set_metadata(pool, generation, &entries).await;
        assert!(read(pool, active, &mismatch, true).await.unwrap().is_none());
    }
    set_metadata(pool, generation, &tagged).await;
    let original_checkpoint: Value = sqlx::query_scalar(
        "select state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2",
    )
    .bind(slot)
    .bind(READY)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "update adaptive_live_checkpoints set state='{}' where slot_id=$1 and instrument_key=$2",
    )
    .bind(slot)
    .bind(READY)
    .execute(pool)
    .await
    .unwrap();
    assert!(read(pool, active, ready, false).await.unwrap().is_none());
    sqlx::query(
        "update adaptive_live_checkpoints set state=$3 where slot_id=$1 and instrument_key=$2",
    )
    .bind(slot)
    .bind(READY)
    .bind(&original_checkpoint)
    .execute(pool)
    .await
    .unwrap();
    assert!(ready.read_token.revision.parse::<i64>().unwrap() > 0);
    for token in [
        native_store::ReadToken {
            epoch: "wrong-captured-epoch".into(),
            revision: ready.read_token.revision.clone(),
        },
        native_store::ReadToken {
            epoch: ready.read_token.epoch.clone(),
            revision: "0".into(),
        },
    ] {
        let mut mismatch = ready.clone();
        mismatch.read_token = token;
        let mut entries = tagged.clone();
        entries
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|e| e["instrumentKey"] == READY)
            .unwrap()["nativeProgress"] = json!(mismatch);
        set_metadata(pool, generation, &entries).await;
        sqlx::query(
            "update adaptive_live_checkpoints set state=$3 where slot_id=$1 and instrument_key=$2",
        )
        .bind(slot)
        .bind(READY)
        .bind(mismatch.checkpoint(generation))
        .execute(pool)
        .await
        .unwrap();
        assert!(read(pool, active, &mismatch, false).await.is_err());
    }
    set_metadata(pool, generation, &tagged).await;
    sqlx::query(
        "update adaptive_live_checkpoints set state=$3 where slot_id=$1 and instrument_key=$2",
    )
    .bind(slot)
    .bind(READY)
    .bind(&original_checkpoint)
    .execute(pool)
    .await
    .unwrap();
    // The existing schema is tighter (1 MiB and 1000 entries) than this
    // reader's 4 MiB defense-in-depth cap. Do not weaken it for a fixture.
    for entries in [
        json!(vec![json!({"instrumentKey":"unrelated"}); 1001]),
        json!([{"oversized":"x".repeat(4*1024*1024+1)}]),
    ] {
        let error = sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
            .bind(generation)
            .bind(entries)
            .execute(pool)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("23514")
        );
    }
    set_metadata(pool, generation, &tagged).await;
    let spec: Value = sqlx::query_scalar("select spec from continuous_generations where id=$1")
        .bind(generation)
        .fetch_one(pool)
        .await
        .unwrap();
    let original_result: Value =
        sqlx::query_scalar("select result from continuous_generations where id=$1")
            .bind(generation)
            .fetch_one(pool)
            .await
            .unwrap();
    let mut huge = original_result.clone();
    huge["analytics"]["origin"]["params"]["oversizedFixture"] =
        json!("x".repeat(2 * 1024 * 1024 + 1));
    sqlx::query("update continuous_generations set result=$2 where id=$1")
        .bind(generation)
        .bind(huge)
        .execute(pool)
        .await
        .unwrap();
    let oversized =
        native_store::observe_referenced_resume(pool, Authority::Active(active), 1, READY, ready)
            .await;
    assert!(
        matches!(oversized,Err(error) if error.to_string().contains("referenced_resume_snapshot_resource_limit"))
    );
    sqlx::query("update continuous_generations set result=$2 where id=$1")
        .bind(generation)
        .bind(&original_result)
        .execute(pool)
        .await
        .unwrap();
    // A genuine newer accepted candidate, actual paid claim and strict native
    // TEST birth. OTHER's incumbent Waiting reference is never fabricated or
    // overwritten; full-scope candidate promotion is outside this read slice.
    let mut candidate = accepted(pool, slot, "OTHER", false, base).await;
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
    let stamp = owner
        .warmup
        .as_ref()
        .unwrap()
        .supervisor
        .permit()
        .fixture_progress_stamp();
    assert_eq!(lease.generation_id, candidate.generation_id);
    assert_ne!(lease.generation_id, generation);
    candidate.live_initialization = Some(lease.initialization.clone());
    let source = engine::MarketSource {
        client: &md.client,
        instrument_id: 1,
    };
    let prepared = engine::Run::new(
        engine::Profile::parse(candidate.clone()).unwrap(),
        Instrument {
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: "TEST".into(),
        },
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
    let proof = prepared.revalidate(&source, None).await.unwrap();
    let stage = prepared.stage_pending(&lease, &proof, None).unwrap();
    let mut tx = pool.begin().await.unwrap();
    let pending = native_store::save_pending_in(
        &mut tx,
        &lease,
        stage.state,
        None,
        None,
        stage.instrument_id,
        stage.read_token,
        state::Limits::default(),
    )
    .await
    .unwrap()
    .unwrap();
    tx.commit().await.unwrap();
    let paid = claim_snapshot(pool, lease.generation_id).await;
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Pending(&lease),
            1,
            READY,
            &pending
        )
        .await
        .unwrap()
        .is_none()
    );
    fixture_markers(pool, lease.generation_id).await;
    let pending_observation = native_store::observe_referenced_resume(
        pool,
        Authority::Pending(&lease),
        1,
        READY,
        &pending,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(pending_observation.role(), state::Role::Pending));
    assert_eq!(pending_observation.paid_claim().unwrap().token, lease.token);
    body(pool, md, &pending_observation, true).await;
    for variant in 0..4 {
        let mut stale = lease.clone();
        match variant {
            0 => stale.token += 1,
            1 => stale.attempt += 1,
            2 => stale.attempt_deadline_unix += 60,
            _ => stale.generation_id = generation,
        }
        assert!(
            native_store::observe_referenced_resume(
                pool,
                Authority::Pending(&stale),
                1,
                READY,
                &pending
            )
            .await
            .unwrap()
            .is_none()
        );
    }
    assert!(read(pool, active, ready, false).await.unwrap().is_some());
    assert!(
        read(pool, active, waiting, true).await.unwrap().is_some(),
        "new candidate must not revoke incumbent Waiting"
    );
    assert_eq!(claim_snapshot(pool, lease.generation_id).await, paid);
    no_credit(owner, stamp);
    let expired:i64=sqlx::query_scalar("update continuous_generations set live_init_deadline=date_trunc('second',clock_timestamp())-interval '1 second' where id=$1 returning extract(epoch from live_init_deadline)::bigint").bind(lease.generation_id).fetch_one(pool).await.unwrap();
    let mut stale = lease.clone();
    stale.attempt_deadline_unix = expired;
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Pending(&stale),
            1,
            READY,
            &pending
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("select extract(epoch from live_init_deadline)::bigint from continuous_generations where id=$1").bind(lease.generation_id).fetch_one(pool).await.unwrap(),expired,"observation never extends a deadline");
    let original_deadline =
        chrono::DateTime::parse_from_rfc3339(paid["deadline"].as_str().unwrap())
            .unwrap()
            .with_timezone(&chrono::Utc);
    sqlx::query("update continuous_generations set live_init_deadline=$2 where id=$1")
        .bind(lease.generation_id)
        .bind(original_deadline)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("update adaptive_profiles set accepted_generation_id=$2 where id=$1")
        .bind(slot)
        .bind(generation)
        .execute(pool)
        .await
        .unwrap();
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Pending(&lease),
            1,
            READY,
            &pending
        )
        .await
        .unwrap()
        .is_none()
    );
    sqlx::query("update adaptive_profiles set accepted_generation_id=$2 where id=$1")
        .bind(slot)
        .bind(lease.generation_id)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(claim_snapshot(pool, lease.generation_id).await, paid);
    no_credit(owner, stamp);
    // Fixture-only orphan/retired lookup through actual storage APIs on the
    // candidate. Never resurrect a tombstone or bypass the identity/FK guards;
    // the incumbent's two immutable bodies remain untouched.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        state::set_reference_in(
            &mut tx,
            pending_observation.identity(),
            state::Role::Pending,
            Some(&pending.head),
            None
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Pending(&lease),
            1,
            READY,
            &pending
        )
        .await
        .unwrap()
        .is_none()
    );
    let mut tx = pool.begin().await.unwrap();
    assert!(
        state::retire_in(&mut tx, pending_observation.identity(), &pending.head)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Pending(&lease),
            1,
            READY,
            &pending
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(state::load_head(pool, &pending.head).await.is_err());
    owner.shutdown_warmup(pool).await.unwrap();
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Pending(&lease),
            1,
            READY,
            &pending
        )
        .await
        .unwrap()
        .is_none()
    );
    // Fixture-only authority transition: closed Play cannot legitimately grant
    // a newer control revision. E and the body birth identity remain fixed.
    sqlx::query("update adaptive_profiles set control_revision=2 where id=$1")
        .bind(slot)
        .execute(pool)
        .await
        .unwrap();
    assert!(read(pool, active, ready, false).await.unwrap().is_none());
    let mut current = active.clone();
    current.config_revision = 2;
    let fresh = read(pool, &current, ready, false).await.unwrap().unwrap();
    assert_eq!(fresh.identity(), &saved.identity);
    assert_eq!(fresh.control_revision(), 2);
    assert_eq!(fresh.epoch().epoch_revision, 1);
    body(pool, md, &fresh, true).await;
    assert!(
        engine::Run::restore(
            engine::Profile::parse(current.clone()).unwrap(),
            Instrument {
                exchange: "bybit".into(),
                category: "linear".into(),
                symbol: "TEST".into()
            },
            ready.clone(),
            state::load_head(pool, &ready.head).await.unwrap()
        )
        .is_err(),
        "strict restore/birth is not weakened by factual observation"
    );
    let detector = setups_detector::ResistanceShortDetector::from_checkpoint(
        &saved.payload,
        &saved.identity.detector,
        saved.identity.params.clone(),
        saved.identity.bootstrap,
        serde_json::from_value(saved.identity.codec_limits.clone()).unwrap(),
    )
    .unwrap();
    let body = state::PreparedState::capture(
        saved.identity.owner_id.clone(),
        saved.identity.instrument_key.clone(),
        saved.identity.scope.clone(),
        &detector,
    )
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        native_store::save_active_in(
            &mut tx,
            &current,
            &body,
            ready,
            ready.read_token.clone(),
            frontier,
            &[],
            state::Limits::default()
        )
        .await
        .is_err(),
        "old consumer cannot write under newer control"
    );
    tx.rollback().await.unwrap();
    continuous::profiles::set_permission(pool, "admin", "resistance_short", false)
        .await
        .unwrap();
    assert!(read(pool, &current, ready, false).await.unwrap().is_none());
    fresh
        .verify_body(&state::load_head(pool, &ready.head).await.unwrap())
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        native_store::save_active_in(
            &mut tx,
            &current,
            &body,
            ready,
            ready.read_token.clone(),
            frontier,
            &[],
            state::Limits::default()
        )
        .await
        .unwrap()
        .is_none()
    );
    tx.rollback().await.unwrap();
    let reopen = continuous::profiles::set_permission(pool, "admin", "resistance_short", true)
        .await
        .unwrap();
    assert!(matches!(
        reopen,
        continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")
    ));
    assert!(read(pool, &current, ready, false).await.unwrap().is_none());
    // Restore the previously admitted state in this disposable database only.
    let changed = sqlx::query(
        "update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled",
    )
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let mut next = epoch.clone();
    next["epochRevision"] = json!(2);
    sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1")
        .bind(slot)
        .bind(next)
        .execute(pool)
        .await
        .unwrap();
    assert!(
        native_store::observe_referenced_resume(pool, Authority::Active(&current), 2, READY, ready)
            .await
            .unwrap()
            .is_none(),
        "new E cannot reuse stale progress membership"
    );
    assert!(
        native_store::observe_referenced_resume(
            pool,
            Authority::Waiting(&current),
            2,
            WAITING,
            waiting
        )
        .await
        .unwrap()
        .is_none()
    );
    sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1")
        .bind(slot)
        .bind(epoch)
        .execute(pool)
        .await
        .unwrap();
    let result: Value = sqlx::query_scalar("select result from continuous_generations where id=$1")
        .bind(generation)
        .fetch_one(pool)
        .await
        .unwrap();
    let mut different = result.clone();
    different["analytics"]["origin"]["params"]["requireDivergence"] = json!(true);
    sqlx::query("update continuous_generations set result=$2 where id=$1")
        .bind(generation)
        .bind(different)
        .execute(pool)
        .await
        .unwrap();
    assert!(read(pool, &current, ready, false).await.is_err());
    sqlx::query("update continuous_generations set result=$2 where id=$1")
        .bind(generation)
        .bind(result)
        .execute(pool)
        .await
        .unwrap();
    let mut excluded = spec.clone();
    excluded["instruments"] =
        json!([{"exchange":"bybit","category":"linear","symbol":"UNRELATED"}]);
    sqlx::query("update continuous_generations set spec=$2 where id=$1")
        .bind(generation)
        .bind(excluded)
        .execute(pool)
        .await
        .unwrap();
    assert!(read(pool, &current, ready, false).await.is_err());
    sqlx::query("update continuous_generations set spec=$2 where id=$1")
        .bind(generation)
        .bind(spec)
        .execute(pool)
        .await
        .unwrap();
    // Foreign authority cannot wait for this native row. A valid observation
    // does wait; cancellation must release all controller/native SQL ownership.
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("select id from resistance_live_states where id=$1 for update")
        .bind(ready.head.id)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut foreign = current.clone();
    foreign.owner_id = "foreign-owner".into();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(500),
            native_store::observe_referenced_resume(
                pool,
                Authority::Active(&foreign),
                1,
                READY,
                ready
            )
        )
        .await
        .unwrap()
        .unwrap()
        .is_none()
    );
    let owned_pool = pool.clone();
    let owned_slot = current.clone();
    let owned_progress = ready.clone();
    let cancelled = tokio::spawn(async move {
        native_store::observe_referenced_resume(
            &owned_pool,
            Authority::Active(&owned_slot),
            1,
            READY,
            &owned_progress,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2),async {
        loop {let waiting:bool=sqlx::query_scalar("select exists(select 1 from pg_stat_activity where datname=current_database() and wait_event_type='Lock' and query like $1)").bind("select id from resistance_live_states where%").fetch_one(pool).await.unwrap();if waiting {break;}tokio::task::yield_now().await;}
    }).await.unwrap();
    cancelled.abort();
    assert!(matches!(cancelled.await,Err(error) if error.is_cancelled()));
    blocker.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2),async {
        loop {let idle:i64=sqlx::query_scalar("select count(*) from pg_stat_activity where datname=current_database() and state='idle in transaction'").fetch_one(pool).await.unwrap();if idle==0 {break;}tokio::task::yield_now().await;}
    }).await.unwrap();
    assert!(read(pool, &current, ready, false).await.unwrap().is_some());
    md.invalid_guard.store(true, Ordering::SeqCst);
    assert!(!source_valid(md, &fresh).await);
    md.invalid_guard.store(false, Ordering::SeqCst);
    assert_eq!(
        state::load_head(pool, &ready.head).await.unwrap().payload,
        saved.payload
    );
    println!(
        "REFERENCED_OBSERVATION_ACTUAL {}",
        json!({"roles":["Active","Waiting","paid Pending newer candidate"],"body_codec_and_fresh_source":true,"old_birth_identity_preserved":true,"strict_writer_restore_unchanged":true,"same_E_control_change_fixture_only":true,"markers_fixture_only":true,"cross_E_unavailable":true,"no_observation_write_credit_ready_authority":true,"metadata_effective_schema_bytes":1048576,"metadata_reader_cap":4194304,"metadata_entries":1000,"accepted_binding_reader_cap":2097152,"body_cap":33554432,"repeated_calls":12,"cancelled_calls":1,"foreign_authority_excluded_before_state_lock":true,"cut_ready":continuous::profiles::native_activation::AUTHORITY_CUT_READY})
    );
}
