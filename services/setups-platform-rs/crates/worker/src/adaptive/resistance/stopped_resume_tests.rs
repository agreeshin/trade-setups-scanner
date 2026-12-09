//! Actual committed custody + native source/codec fixtures. No hand-built
//! binding, same-E observation, scientific Ready or paid-progress ACK.
use super::*;
use setups_db::continuous::live::resistance::{
    stopped_binding as db, stopped_sealer::StoppedSealReceipt,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

async fn binding(
    pool: &PgPool,
    lease: &live::WarmupLease,
    manifest: &db::StoppedManifest,
    key: &str,
) -> StoppedMemberBinding {
    db::observe_stopped_member(pool, lease, manifest, key)
        .await
        .unwrap()
        .unwrap()
}
fn instrument(symbol: &str) -> carrier::Instrument {
    carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: symbol.into(),
    }
}
async fn snapshot(pool: &PgPool, lease: &live::WarmupLease, head: &state::Head) -> Value {
    sqlx::query_scalar("select jsonb_build_object('profile',(select to_jsonb(p) from adaptive_profiles p where id=$1),'generation',(select to_jsonb(g) from continuous_generations g where id=$2),'state',(select to_jsonb(b) from resistance_live_states b where id=$3),'references',(select jsonb_agg(to_jsonb(r) order by instrument_key,role) from resistance_live_references r where lane_key='adaptive:'||$1::text),'checkpoints',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_live_checkpoints c where slot_id=$1),'archive',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_profile_stopped_checkpoints c where profile_id=$1),'setups',(select count(*) from live_setups),'notifications',(select count(*) from adaptive_notification_outbox),'telegram',(select count(*) from telegram_delivery_outbox))").bind(lease.slot_id).bind(lease.generation_id).bind(head.id).fetch_one(pool).await.unwrap()
}
pub(in crate::adaptive) async fn exercise(
    pool: &PgPool,
    current: &ActiveAdaptiveSlot,
    birth: &ActiveAdaptiveSlot,
    lease: &live::WarmupLease,
    receipt: &StoppedSealReceipt,
    previous: &store::Progress,
    symbol: &str,
    client: &MarketDataClient,
    invalid: &AtomicBool,
    catalog: &AtomicUsize,
    delay: &AtomicUsize,
    queries: &Arc<Mutex<Vec<Value>>>,
    clear_progress: bool,
) -> store::Progress {
    let epoch = receipt.epoch;
    let key = format!("bybit/linear/{symbol}");
    let cutoff = lease.initialization.anchor_close_unix;
    let floor = cutoff.max(lease.initialization.emit_from_close_unix);
    assert!(cutoff > previous.head.next_open_unix);
    let saved = state::load_head(pool, &previous.head).await.unwrap();
    assert!(
        db::load_stopped_manifest(pool, lease, epoch, &"0".repeat(64))
            .await
            .is_err()
    );
    assert!(
        db::load_stopped_manifest(pool, lease, epoch + 1, &receipt.manifest_hash)
            .await
            .unwrap()
            .is_none()
    );
    let manifest = db::load_stopped_manifest(pool, lease, epoch, &receipt.manifest_hash)
        .await
        .unwrap()
        .unwrap();
    assert!(
        db::observe_stopped_member(pool, lease, &manifest, "bybit/linear/ABSENT")
            .await
            .unwrap()
            .is_none()
    );
    if clear_progress {
        let mut rows: Value =
            sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
                .bind(lease.generation_id)
                .fetch_one(pool)
                .await
                .unwrap();
        rows.as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|e| e["instrumentKey"] == key)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("nativeProgress");
        sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
            .bind(lease.generation_id)
            .bind(rows)
            .execute(pool)
            .await
            .unwrap();
    }
    let before = snapshot(pool, lease, &previous.head).await;
    let b = binding(pool, lease, &manifest, &key).await;
    assert_eq!(b.progress(), previous);
    assert_eq!(b.identity(), &saved.identity);
    assert_eq!(b.manifest_hash(), receipt.manifest_hash);
    assert_eq!(b.publication_floor(), floor);
    assert!(
        store::observe_referenced_resume(
            pool,
            store::ReferenceAuthority::Pending(lease),
            epoch,
            &key,
            previous
        )
        .await
        .unwrap()
        .is_none(),
        "custody and old scalar Ready are not same-E progress"
    );
    assert!(
        Run::restore(
            Profile::parse(current.clone()).unwrap(),
            instrument(symbol),
            previous.clone(),
            state::load_head(pool, &previous.head).await.unwrap()
        )
        .is_err(),
        "strict generic restore cannot silently rebind old science to current revision/anchor"
    );
    for kind in 0..10 {
        let mut wrong = lease.clone();
        match kind {
            0 => wrong.owner_id = "foreign".into(),
            1 => wrong.slot_id += 100000,
            2 => wrong.generation_id += 100000,
            3 => wrong.config_revision += 1,
            4 => wrong.worker = "foreign".into(),
            5 => wrong.token += 1,
            6 => wrong.attempt += 1,
            7 => wrong.attempt_deadline_unix += 1,
            8 => wrong.initialization.anchor_close_unix += 60,
            _ => wrong.lease_valid_until = std::time::Instant::now() - Duration::from_secs(1),
        };
        assert!(
            StoppedRun::restore(
                pool,
                client,
                Profile::parse(current.clone()).unwrap(),
                instrument(symbol),
                &wrong,
                binding(pool, lease, &manifest, &key).await,
                cutoff,
                Duration::from_secs(10),
                None
            )
            .await
            .is_err()
        );
    }
    let cancel = CancelToken::new();
    cancel.cancel();
    assert!(
        StoppedRun::restore(
            pool,
            client,
            Profile::parse(current.clone()).unwrap(),
            instrument(symbol),
            lease,
            binding(pool, lease, &manifest, &key).await,
            cutoff,
            Duration::from_secs(10),
            Some(&cancel)
        )
        .await
        .is_err()
    );
    catalog.store(if symbol == "TEST" { 1 } else { 4 }, Ordering::SeqCst);
    assert!(
        StoppedRun::restore(
            pool,
            client,
            Profile::parse(current.clone()).unwrap(),
            instrument(symbol),
            lease,
            binding(pool, lease, &manifest, &key).await,
            cutoff,
            Duration::from_secs(10),
            None
        )
        .await
        .is_err()
    );
    catalog.store(0, Ordering::SeqCst);
    invalid.store(true, Ordering::SeqCst);
    assert!(
        StoppedRun::restore(
            pool,
            client,
            Profile::parse(current.clone()).unwrap(),
            instrument(symbol),
            lease,
            binding(pool, lease, &manifest, &key).await,
            cutoff,
            Duration::from_secs(10),
            None
        )
        .await
        .is_err()
    );
    invalid.store(false, Ordering::SeqCst);
    delay.store(2100, Ordering::SeqCst);
    let timed = StoppedRun::restore(
        pool,
        client,
        Profile::parse(current.clone()).unwrap(),
        instrument(symbol),
        lease,
        binding(pool, lease, &manifest, &key).await,
        cutoff,
        Duration::from_secs(10),
        None,
    )
    .await;
    delay.store(0, Ordering::SeqCst);
    assert!(matches!(timed, Err(Error::SourceTimeout)));
    assert_eq!(snapshot(pool, lease, &previous.head).await, before);
    let q0 = queries.lock().unwrap().len();
    let restored = StoppedRun::restore(
        pool,
        client,
        Profile::parse(current.clone()).unwrap(),
        instrument(symbol),
        lease,
        binding(pool, lease, &manifest, &key).await,
        cutoff,
        Duration::from_secs(10),
        None,
    )
    .await
    .unwrap();
    assert_eq!(restored.run.previous.as_ref(), Some(previous));
    assert_eq!(restored.run.identity, saved.identity.detector);
    assert_eq!(restored.run.checkpoint, saved.payload);
    assert_ne!(
        restored.run.read_token,
        md_token(&previous.read_token),
        "actual append must yield a fresh runtime-only baseline"
    );
    let fresh = restored.run.read_token.clone();
    let restoration = queries.lock().unwrap()[q0..]
        .iter()
        .find(|row| row["query"]["toUnix"] == previous.head.next_open_unix)
        .unwrap()
        .clone();
    assert_eq!(
        restoration["query"]["previous"],
        json!({"epoch":previous.read_token.epoch,"revision":previous.read_token.revision})
    );
    assert_eq!(restoration["returnedToken"], json!(fresh));
    let page = restored
        .prepare_muted(lease, client, cutoff, None)
        .await
        .unwrap();
    assert_eq!(page.cursor(), cutoff);
    assert!(page.prepared.events.is_empty());
    assert!(page.prepared.publication_floor.is_none());
    assert_eq!(page.prepared.state.identity(), &saved.identity);
    assert_eq!(snapshot(pool, lease, &previous.head).await, before);
    assert!(queries.lock().unwrap()[q0..].iter().any(|row|row["query"]["toUnix"]==cutoff&&row["query"]["previous"]==json!(fresh)),"cold replay toward new anchor must actually use fresh returned baseline, not captured old consumption token");
    // Uninterrupted old-authority science consumes the identical new minutes.
    // Only its local publication projection is masked, never scientific state.
    let source = source::MarketSource {
        client,
        instrument_id: previous.instrument_id,
    };
    let mut baseline = Run::restore(
        Profile::parse(birth.clone()).unwrap(),
        instrument(symbol),
        previous.clone(),
        state::load_head(pool, &previous.head).await.unwrap(),
    )
    .unwrap();
    baseline
        .profile
        .slot
        .live_readiness
        .retain(|r| r.instrument_key != key);
    let baseline = baseline.prepare(&source, cutoff, None).await.unwrap();
    assert_eq!(page.prepared.state.bytes(), baseline.state.bytes());
    assert_eq!(page.disposition(), &baseline.disposition);
    let cancelled = CancelToken::new();
    cancelled.cancel();
    assert!(
        page.revalidate(lease, client, Some(&cancelled))
            .await
            .is_err()
    );
    invalid.store(true, Ordering::SeqCst);
    assert!(page.revalidate(lease, client, None).await.is_err());
    invalid.store(false, Ordering::SeqCst);
    let proof = page.revalidate(lease, client, None).await.unwrap();
    assert!(
        page.reconcile(pool, lease, &proof).await.unwrap().is_none(),
        "restored predecessor cannot be a successor ACK"
    );
    for fault in 0..9 {
        let mut tx = pool.begin().await.unwrap();
        match fault {
            0 => {
                sqlx::query("update adaptive_profiles set desired_running=false where id=$1")
                    .bind(lease.slot_id)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            1 => {
                sqlx::query(
                    "update adaptive_profiles set control_revision=control_revision+1 where id=$1",
                )
                .bind(lease.slot_id)
                .execute(&mut *tx)
                .await
                .unwrap();
            }
            2 => {
                sqlx::query("update adaptive_profiles set native_activation=jsonb_set(native_activation,'{epochRevision}','1') where id=$1").bind(lease.slot_id).execute(&mut *tx).await.unwrap();
            }
            3 => {
                sqlx::query("update continuous_generations set result=jsonb_set(result,'{analytics,origin,params,requireDivergence}','true') where id=$1").bind(lease.generation_id).execute(&mut *tx).await.unwrap();
            }
            4 => {
                sqlx::query("update continuous_generations set spec=jsonb_set(spec,'{instruments}','[{\"exchange\":\"bybit\",\"category\":\"linear\",\"symbol\":\"UNRELATED\"}]') where id=$1").bind(lease.generation_id).execute(&mut *tx).await.unwrap();
            }
            5 => {
                assert!(
                    state::set_reference_in(
                        &mut tx,
                        page.binding.identity(),
                        state::Role::Pending,
                        Some(&previous.head),
                        None
                    )
                    .await
                    .unwrap()
                );
            }
            6 | 7 => {
                let mut rows: Value = sqlx::query_scalar(
                    "select live_readiness from continuous_generations where id=$1",
                )
                .bind(lease.generation_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                let e = rows
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|e| e["instrumentKey"] == key)
                    .unwrap();
                if fault == 6 {
                    e["nativeProgressEpochRevision"] = json!(epoch);
                } else {
                    e["reason"] = json!("fixture_first_changed");
                }
                sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
                    .bind(lease.generation_id)
                    .bind(rows)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            _ => {
                assert!(
                    state::compare_and_swap_in(
                        &mut tx,
                        &baseline.state,
                        Some(&previous.head),
                        Default::default()
                    )
                    .await
                    .unwrap()
                    .is_some()
                );
            }
        };
        let outcome = page.persist_in(&mut tx, lease, &proof, None).await;
        tx.rollback().await.unwrap();
        assert!(
            !matches!(outcome, Ok(Some(_))),
            "stale first page input fault {fault}"
        );
        assert_eq!(snapshot(pool, lease, &previous.head).await, before);
    }
    for late_scope in [false, true] {
        let mut tx = pool.begin().await.unwrap();
        let body = if late_scope {
            "update continuous_generations set spec=jsonb_set(spec,'{instruments}','[{\"exchange\":\"bybit\",\"category\":\"linear\",\"symbol\":\"UNRELATED\"}]') where id=NEW.id;"
        } else {
            "update adaptive_profiles set desired_running=false where id=NEW.slot_id;"
        };
        sqlx::raw_sql(&format!("create function pg_temp.first_stopped_fault() returns trigger language plpgsql as $$begin {body} return NEW;end$$;create trigger first_stopped_fault after update of live_readiness on continuous_generations for each row execute function pg_temp.first_stopped_fault();")).execute(&mut *tx).await.unwrap();
        let outcome = page.persist_in(&mut tx, lease, &proof, None).await;
        tx.rollback().await.unwrap();
        assert!(
            outcome.is_err(),
            "final current source/scope/authority check must fail after atomic body+metadata stage; late_scope={late_scope}"
        );
        assert_eq!(snapshot(pool, lease, &previous.head).await, before);
    }
    let mut tx = pool.begin().await.unwrap();
    assert!(
        page.persist_in(&mut tx, lease, &proof, Some(&cancel))
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        page.persist_in(&mut tx, lease, &proof, None)
            .await
            .unwrap()
            .is_some()
    );
    tx.rollback().await.unwrap();
    assert_eq!(snapshot(pool, lease, &previous.head).await, before);
    let mut tx = pool.begin().await.unwrap();
    let first = page
        .persist_in(&mut tx, lease, &proof, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap(); // Discard owner reply, mint no page ACK here.
    assert_eq!(
        page.reconcile(pool, lease, &proof)
            .await
            .unwrap()
            .unwrap()
            .progress(),
        &first
    );
    assert!(
        page.commit(pool, lease, &proof, None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(first.head.id, previous.head.id);
    assert_eq!(first.head.sequence, previous.head.sequence + 1);
    assert_eq!(
        state::load_head(pool, &first.head).await.unwrap().payload,
        baseline.state.bytes()
    );
    assert!(
        db::observe_stopped_member(pool, lease, &manifest, &key)
            .await
            .unwrap()
            .is_none(),
        "old stopped member cannot replay advanced head"
    );
    let entries: Value =
        sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
            .bind(lease.generation_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let entry = entries
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["instrumentKey"] == key)
        .unwrap();
    assert_eq!(entry["nativeProgressEpochRevision"], epoch);
    assert_eq!(entry["status"], "warming");
    assert_eq!(entry["publicationFloorCloseUnix"], floor);
    assert!(entry.get("nativeActivationEpochRevision").is_none());
    assert!(entry.get("reason").is_none());
    let token = page.prepared.proof_token(&proof, None).unwrap();
    for fault in 0..9 {
        let mut tx = pool.begin().await.unwrap();
        match fault {
            0 => {
                sqlx::query("update continuous_generations set result=jsonb_set(result,'{analytics,origin,params,requireDivergence}','true') where id=$1").bind(lease.generation_id).execute(&mut *tx).await.unwrap();
            }
            1 => {
                sqlx::query("update continuous_generations set spec=jsonb_set(spec,'{instruments}','[{\"exchange\":\"bybit\",\"category\":\"linear\",\"symbol\":\"UNRELATED\"}]') where id=$1").bind(lease.generation_id).execute(&mut *tx).await.unwrap();
            }
            2 => {
                sqlx::query("update adaptive_live_warmup_lane set lease_until=clock_timestamp()-interval '1 second' where id=1").execute(&mut *tx).await.unwrap();
            }
            3 => {
                // Deliberate storage corruption, not an accepted native writer.
                // The normal guard already refuses an unsequenced payload edit.
                // Both the temporary guard override and corrupt byte roll back.
                sqlx::query("alter table resistance_live_states disable trigger user").execute(&mut *tx).await.unwrap();
                sqlx::query("update resistance_live_states set payload=set_byte(payload,0,get_byte(payload,0)#1) where id=$1").bind(first.head.id).execute(&mut *tx).await.unwrap();
            }
            4 => {
                assert!(
                    state::set_reference_in(
                        &mut tx,
                        page.binding.identity(),
                        state::Role::Pending,
                        Some(&first.head),
                        None
                    )
                    .await
                    .unwrap()
                );
            }
            _ => {
                let mut rows = entries.clone();
                let e = rows
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|e| e["instrumentKey"] == key)
                    .unwrap();
                match fault {
                    5 => {
                        e.as_object_mut()
                            .unwrap()
                            .remove("nativeProgressEpochRevision");
                    }
                    6 => e["nativeProgress"]["readToken"]["revision"] = json!("999"),
                    7 => e["nativeProgress"]["head"]["sequence"] = json!(first.head.sequence + 1),
                    _ => e["status"] = json!("ready"),
                };
                sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
                    .bind(lease.generation_id)
                    .bind(rows)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
        };
        let ack = db::reconcile_first_stopped_in(
            &mut tx,
            lease,
            &page.binding,
            &page.prepared.state,
            &token,
        )
        .await;
        tx.rollback().await.unwrap();
        assert!(
            !matches!(ack, Ok(Some(_))),
            "strong stopped ACK must reject current accepted source/scope/body/role/owner fault {fault}"
        );
    }
    for _ in 0..3 {
        assert_eq!(
            page.reconcile(pool, lease, &proof)
                .await
                .unwrap()
                .unwrap()
                .progress(),
            &first
        );
    }
    let observation = store::observe_referenced_resume(
        pool,
        store::ReferenceAuthority::Pending(lease),
        epoch,
        &key,
        &first,
    )
    .await
    .unwrap()
    .unwrap();
    let authority = referenced::MutedAuthority::PaidPending(lease);
    let same = referenced::ReferencedRun::restore_muted(
        Profile::parse(current.clone()).unwrap(),
        instrument(symbol),
        &authority,
        observation,
        state::load_head(pool, &first.head).await.unwrap(),
    )
    .unwrap();
    let continued = same
        .prepare_muted(&authority, &source, cutoff + 60, None)
        .await
        .unwrap();
    assert_eq!(continued.cursor(), cutoff + 60);
    let proof2 = continued
        .revalidate(&authority, &source, None)
        .await
        .unwrap();
    let next = continued
        .commit(pool, &authority, &proof2, None)
        .await
        .unwrap()
        .unwrap();
    let next = next.progress().clone();
    assert_eq!(next.head.sequence, first.head.sequence + 1);
    assert_eq!(next.head.id, previous.head.id);
    assert!(
        page.reconcile(pool, lease, &proof).await.unwrap().is_none(),
        "later seq+2 is not exact first-page ACK"
    );
    println!(
        "STOPPED_FIRST_ACTUAL_PAGE {}",
        json!({"symbol":symbol,"epoch":epoch,"captured_missing_progress":clear_progress,"original_consumer":saved.identity.detector.consumer,"original_source_snapshot":saved.identity.detector.source.snapshot,"original_prefix_start":saved.identity.detector.source.canonical_start,"cold_anchor":cutoff,"previous":previous.head,"first":first.head,"same_E":next.head,"actual_restoration_and_write_source_proofs":true,"runtime_only_fresh_baseline":true,"original_identity_unchanged":true,"full_codec_cooldown_cluster_exact":true,"stage_faults":9,"post_stage_authority_and_scope_rollback":true,"ack_faults":9,"owner_reply_discarded_after_actual_commit":true,"old_ready_removed":true,"publication_or_credit":false,"stopped_binding_replay":false})
    );
    next
}
