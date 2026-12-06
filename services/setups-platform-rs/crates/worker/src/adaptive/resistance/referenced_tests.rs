//! Disposable current-E fixtures only; never epoch mint or stopped admission.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

async fn observation(
    pool: &PgPool,
    authority: &MutedAuthority<'_>,
    previous: &store::Progress,
    symbol: &str,
) -> store::ReferencedResumeObservation {
    store::observe_referenced_resume(
        pool,
        authority.db(),
        1,
        &format!("bybit/linear/{symbol}"),
        previous,
    )
    .await
    .unwrap()
    .unwrap()
}
async fn restore(
    pool: &PgPool,
    slot: &ActiveAdaptiveSlot,
    authority: &MutedAuthority<'_>,
    previous: &store::Progress,
    symbol: &str,
) -> ReferencedRun {
    ReferencedRun::restore_muted(
        Profile::parse(slot.clone()).unwrap(),
        carrier::Instrument {
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: symbol.into(),
        },
        authority,
        observation(pool, authority, previous, symbol).await,
        state::load_head(pool, &previous.head).await.unwrap(),
    )
    .unwrap()
}
async fn snapshot(pool: &PgPool, profile: i64, generation: i64, id: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('profile',(select to_jsonb(p) from adaptive_profiles p where id=$1),'generation',(select to_jsonb(g) from continuous_generations g where id=$2),'state',(select to_jsonb(s) from resistance_live_states s where id=$3),'references',(select jsonb_agg(to_jsonb(r) order by instrument_key,role) from resistance_live_references r where lane_key='adaptive:'||$1::text),'setups',(select count(*) from live_setups),'notifications',(select count(*) from adaptive_notification_outbox),'telegram',(select count(*) from telegram_delivery_outbox))")
        .bind(profile).bind(generation).bind(id).fetch_one(pool).await.unwrap()
}
pub(in crate::adaptive) async fn exercise(
    pool: &PgPool,
    current: &ActiveAdaptiveSlot,
    birth: &ActiveAdaptiveSlot,
    authority: &MutedAuthority<'_>,
    previous: &store::Progress,
    symbol: &str,
    source: &MarketSource<'_>,
    invalid: &AtomicBool,
) -> store::Progress {
    let before = snapshot(
        pool,
        current.slot_id,
        current.generation_id,
        previous.head.id,
    )
    .await;
    let key = format!("bybit/linear/{symbol}");
    let cutoff = previous.head.next_open_unix + 32 * 60;
    if current.config_revision != birth.config_revision {
        assert!(
            Run::restore(
                Profile::parse(current.clone()).unwrap(),
                carrier::Instrument {
                    exchange: "bybit".into(),
                    category: "linear".into(),
                    symbol: symbol.into()
                },
                previous.clone(),
                state::load_head(pool, &previous.head).await.unwrap()
            )
            .is_err()
        );
    }
    for kind in 0..4 {
        let mut bad = state::load_head(pool, &previous.head).await.unwrap();
        match kind {
            0 => bad.payload[0] ^= 1,
            1 => bad.head.sequence += 1,
            2 => bad.identity.params.require_divergence = !bad.identity.params.require_divergence,
            _ => bad.identity.codec_limits = json!({"wrong":true}),
        };
        assert!(
            ReferencedRun::restore_muted(
                Profile::parse(current.clone()).unwrap(),
                carrier::Instrument {
                    exchange: "bybit".into(),
                    category: "linear".into(),
                    symbol: symbol.into()
                },
                authority,
                observation(pool, authority, previous, symbol).await,
                bad
            )
            .is_err()
        );
    }
    let authority_cases = match authority {
        MutedAuthority::PaidPending(lease) => {
            for kind in 0..10 {
                let mut stale = (*lease).clone();
                match kind {
                    0 => stale.owner_id = "foreign".into(),
                    1 => stale.slot_id += 100000,
                    2 => stale.generation_id += 100000,
                    3 => stale.config_revision += 1,
                    4 => stale.worker = "foreign".into(),
                    5 => stale.token += 1,
                    6 => stale.attempt += 1,
                    7 => stale.attempt_deadline_unix += 1,
                    8 => stale.initialization.emit_from_close_unix += 60,
                    _ => {
                        stale.lease_valid_until = std::time::Instant::now() - Duration::from_secs(1)
                    }
                };
                assert!(
                    ReferencedRun::restore_muted(
                        Profile::parse(current.clone()).unwrap(),
                        carrier::Instrument {
                            exchange: "bybit".into(),
                            category: "linear".into(),
                            symbol: symbol.into()
                        },
                        &MutedAuthority::PaidPending(&stale),
                        observation(pool, authority, previous, symbol).await,
                        state::load_head(pool, &previous.head).await.unwrap()
                    )
                    .is_err()
                );
            }
            10
        }
        MutedAuthority::IncumbentWaiting(slot) => {
            for kind in 0..5 {
                let mut stale = (*slot).clone();
                match kind {
                    0 => stale.owner_id = "foreign".into(),
                    1 => stale.slot_id += 100000,
                    2 => stale.generation_id += 100000,
                    3 => stale.config_revision += 1,
                    _ => {
                        stale
                            .live_initialization
                            .as_mut()
                            .unwrap()
                            .emit_from_close_unix += 60
                    }
                };
                assert!(
                    ReferencedRun::restore_muted(
                        Profile::parse(current.clone()).unwrap(),
                        carrier::Instrument {
                            exchange: "bybit".into(),
                            category: "linear".into(),
                            symbol: symbol.into()
                        },
                        &MutedAuthority::IncumbentWaiting(&stale),
                        observation(pool, authority, previous, symbol).await,
                        state::load_head(pool, &previous.head).await.unwrap()
                    )
                    .is_err()
                );
            }
            5
        }
    };
    // Actual DB-minted Pending/Waiting observation cannot enter Active assessor.
    assert!(
        assess_referenced_active(
            Profile::parse(current.clone()).unwrap(),
            carrier::Instrument {
                exchange: "bybit".into(),
                category: "linear".into(),
                symbol: symbol.into()
            },
            observation(pool, authority, previous, symbol).await,
            state::load_head(pool, &previous.head).await.unwrap(),
            source,
            previous.head.next_open_unix,
            None,
        )
        .await
        .is_err()
    );
    let restored = restore(pool, current, authority, previous, symbol)
        .await
        .assess_restored(authority, source, previous.head.next_open_unix, None)
        .await
        .unwrap();
    assert_eq!(restored.observation().progress(), previous);
    drop(restored);
    assert!(
        restore(pool, current, authority, previous, symbol)
            .await
            .prepare_muted(authority, source, previous.head.next_open_unix, None)
            .await
            .is_err(),
        "no cursor movement cannot mint a page"
    );
    let cancel = CancelToken::new();
    cancel.cancel();
    assert!(
        restore(pool, current, authority, previous, symbol)
            .await
            .prepare_muted(authority, source, cutoff, Some(&cancel))
            .await
            .is_err()
    );
    invalid.store(true, Ordering::SeqCst);
    assert!(
        restore(pool, current, authority, previous, symbol)
            .await
            .prepare_muted(authority, source, cutoff, None)
            .await
            .is_err()
    );
    invalid.store(false, Ordering::SeqCst);
    let prepared = restore(pool, current, authority, previous, symbol)
        .await
        .prepare_muted(authority, source, cutoff, None)
        .await
        .unwrap();
    assert!(prepared.cursor() > previous.head.next_open_unix);
    assert!(prepared.prepared.events.is_empty());
    assert!(prepared.prepared.publication_floor.is_none());
    let mut baseline = Run::restore(
        Profile::parse(birth.clone()).unwrap(),
        carrier::Instrument {
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: symbol.into(),
        },
        previous.clone(),
        state::load_head(pool, &previous.head).await.unwrap(),
    )
    .unwrap();
    baseline
        .profile
        .slot
        .live_readiness
        .retain(|r| r.instrument_key != key);
    let baseline = baseline.prepare(source, cutoff, None).await.unwrap();
    assert_eq!(
        prepared.prepared.state.bytes(),
        baseline.state.bytes(),
        "full authoritative codec parity includes cooldown/raw cluster state"
    );
    assert_eq!(prepared.disposition(), &baseline.disposition);
    invalid.store(true, Ordering::SeqCst);
    assert!(prepared.revalidate(authority, source, None).await.is_err());
    invalid.store(false, Ordering::SeqCst);
    let proof = prepared.revalidate(authority, source, None).await.unwrap();
    assert!(
        prepared
            .reconcile(pool, authority, &proof)
            .await
            .unwrap()
            .is_none(),
        "predecessor cannot be an ACK"
    );
    for fault in 0..9 {
        let mut tx = pool.begin().await.unwrap();
        match fault {
            0 => {
                sqlx::query("update adaptive_profiles set desired_running=false where id=$1")
                    .bind(current.slot_id)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            1 => {
                sqlx::query("update adaptive_profiles set native_activation=jsonb_set(native_activation,'{epochRevision}','2') where id=$1").bind(current.slot_id).execute(&mut *tx).await.unwrap();
            }
            2 => {
                sqlx::query(
                    "update adaptive_profiles set control_revision=control_revision+1 where id=$1",
                )
                .bind(current.slot_id)
                .execute(&mut *tx)
                .await
                .unwrap();
            }
            3 | 4 | 8 => {
                let mut entries: Value = sqlx::query_scalar(
                    "select live_readiness from continuous_generations where id=$1",
                )
                .bind(current.generation_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                let e = entries
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|e| e["instrumentKey"] == key)
                    .unwrap();
                match fault {
                    3 => e["nativeProgressEpochRevision"] = json!(2),
                    4 => e["publicationFloorCloseUnix"] = json!(previous.head.next_open_unix + 60),
                    _ => e["nativeProgress"]["readToken"]["epoch"] = json!("wrong-source"),
                };
                sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
                    .bind(current.generation_id)
                    .bind(entries)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            5 => {
                assert!(
                    state::compare_and_swap_in(
                        &mut tx,
                        &baseline.state,
                        Some(&previous.head),
                        state::Limits::default()
                    )
                    .await
                    .unwrap()
                    .is_some()
                );
            }
            6 => {
                assert!(
                    state::set_reference_in(
                        &mut tx,
                        prepared.prepared.state.identity(),
                        state::Role::Pending,
                        Some(&previous.head),
                        None
                    )
                    .await
                    .unwrap()
                );
            }
            _ => {
                sqlx::query("update continuous_generations set result=jsonb_set(result,'{analytics,origin,params,requireDivergence}','true') where id=$1").bind(current.generation_id).execute(&mut *tx).await.unwrap();
            }
        }
        assert!(
            !matches!(
                prepared.persist_in(&mut tx, authority, &proof, None).await,
                Ok(Some(_))
            ),
            "stale authority/head/reference/accepted params/source metadata must not write"
        );
        tx.rollback().await.unwrap();
        assert!(
            snapshot(
                pool,
                current.slot_id,
                current.generation_id,
                previous.head.id
            )
            .await
                == before,
            "failed stage leaked transactional changes"
        );
    }
    let mut tx = pool.begin().await.unwrap();
    // Disposable AFTER trigger loses authority only AFTER both native CAS and
    // metadata update. Rollback must undo body, metadata AND injected Stop.
    sqlx::raw_sql("create function pg_temp.epoch_muted_fixture_stop() returns trigger language plpgsql as $$begin update adaptive_profiles set desired_running=false where id=NEW.slot_id;return NEW;end$$;create trigger epoch_muted_fixture_stop after update of live_readiness on continuous_generations for each row execute function pg_temp.epoch_muted_fixture_stop();").execute(&mut *tx).await.unwrap();
    let error = prepared
        .persist_in(&mut tx, authority, &proof, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("epoch_muted_final_authority"));
    tx.rollback().await.unwrap();
    assert!(
        snapshot(
            pool,
            current.slot_id,
            current.generation_id,
            previous.head.id
        )
        .await
            == before,
        "late final-authority failure leaked staged native CAS/metadata/Stop"
    );
    let mut tx = pool.begin().await.unwrap();
    assert!(
        prepared
            .persist_in(&mut tx, authority, &proof, None)
            .await
            .unwrap()
            .is_some()
    );
    tx.rollback().await.unwrap();
    assert!(
        snapshot(
            pool,
            current.slot_id,
            current.generation_id,
            previous.head.id
        )
        .await
            == before,
        "successful staged CAS must roll back with outer transaction"
    );
    let mut tx = pool.begin().await.unwrap();
    let next = prepared
        .persist_in(&mut tx, authority, &proof, None)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap(); // Deliberately discard the owner reply; no private ACK minted.
    let committed = prepared
        .reconcile(pool, authority, &proof)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.progress(), &next);
    assert_eq!(committed.disposition(), prepared.disposition());
    drop(committed);
    assert!(
        prepared
            .commit(pool, authority, &proof, None)
            .await
            .unwrap()
            .is_none(),
        "old predecessor cannot commit twice"
    );
    let entries: Value =
        sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
            .bind(current.generation_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let e = entries
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["instrumentKey"] == key)
        .unwrap();
    assert_eq!(e["nativeProgressEpochRevision"], json!(1));
    assert!(e.get("nativeActivationEpochRevision").is_none());
    assert_eq!(e["status"], "warming");
    let after = snapshot(pool, current.slot_id, current.generation_id, next.head.id).await;
    for field in ["setups", "notifications", "telegram"] {
        assert_eq!(after[field], before[field]);
    }
    assert_eq!(
        state::load_head(pool, &next.head).await.unwrap().payload,
        baseline.state.bytes()
    );
    assert_eq!(next.head.id, previous.head.id);
    assert_eq!(next.head.sequence, previous.head.sequence + 1);
    assert_eq!(next.head.identity_hash, previous.head.identity_hash);
    // Strong ACK must also reject a now-invalid accepted snapshot/scope.
    let result: Value = sqlx::query_scalar("select result from continuous_generations where id=$1")
        .bind(current.generation_id)
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::query("update continuous_generations set result=jsonb_set(result,'{analytics,origin,params,requireDivergence}','true') where id=$1").bind(current.generation_id).execute(pool).await.unwrap();
    let stale = prepared.reconcile(pool, authority, &proof).await;
    assert!(
        !matches!(stale, Ok(Some(_))),
        "exact body alone cannot ACK after accepted params changed"
    );
    sqlx::query("update continuous_generations set result=$2 where id=$1")
        .bind(current.generation_id)
        .bind(result)
        .execute(pool)
        .await
        .unwrap();
    let spec: Value = sqlx::query_scalar("select spec from continuous_generations where id=$1")
        .bind(current.generation_id)
        .fetch_one(pool)
        .await
        .unwrap();
    let mut wrong = spec.clone();
    wrong["instruments"] = json!([{"exchange":"bybit","category":"linear","symbol":"UNRELATED"}]);
    sqlx::query("update continuous_generations set spec=$2 where id=$1")
        .bind(current.generation_id)
        .bind(wrong)
        .execute(pool)
        .await
        .unwrap();
    assert!(
        !matches!(
            prepared.reconcile(pool, authority, &proof).await,
            Ok(Some(_))
        ),
        "exact body cannot ACK outside accepted scope"
    );
    sqlx::query("update continuous_generations set spec=$2 where id=$1")
        .bind(current.generation_id)
        .bind(spec)
        .execute(pool)
        .await
        .unwrap();
    for kind in 0..5 {
        let mut bad = entries.clone();
        let e = bad
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|e| e["instrumentKey"] == key)
            .unwrap();
        match kind {
            0 => {
                e.as_object_mut()
                    .unwrap()
                    .remove("nativeProgressEpochRevision");
            }
            1 => e["nativeProgressEpochRevision"] = json!(2),
            2 => e["publicationFloorCloseUnix"] = json!(previous.head.next_open_unix + 60),
            3 => e["nativeProgress"]["head"]["sequence"] = json!(next.head.sequence + 1),
            _ => e["nativeProgress"]["readToken"]["revision"] = json!("999"),
        };
        sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
            .bind(current.generation_id)
            .bind(bad)
            .execute(pool)
            .await
            .unwrap();
        assert!(
            !matches!(
                prepared.reconcile(pool, authority, &proof).await,
                Ok(Some(_))
            ),
            "changed marker/floor/head/token cannot ACK"
        );
        sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
            .bind(current.generation_id)
            .bind(&entries)
            .execute(pool)
            .await
            .unwrap();
    }
    for _ in 0..6 {
        assert_eq!(
            prepared
                .reconcile(pool, authority, &proof)
                .await
                .unwrap()
                .unwrap()
                .progress(),
            &next
        );
    }
    let restored = restore(pool, current, authority, &next, symbol)
        .await
        .assess_restored(authority, source, next.head.next_open_unix, None)
        .await
        .unwrap();
    assert_eq!(restored.disposition(), prepared.disposition());
    drop(restored);
    assert!(snapshot(pool, current.slot_id, current.generation_id, next.head.id).await == after);
    println!(
        "EPOCH_MUTED_ACTUAL_PAGE {}",
        json!({"symbol":symbol,"paid":matches!(authority,MutedAuthority::PaidPending(_)),"control_revision":current.config_revision,"birth_revision":birth.config_revision,"previous":previous.head,"successor":next.head,"selected_raw_clusters":baseline.selected,"codec_cooldown_cluster_exact":true,"authority_binding_cases":authority_cases,"transactional_stale_cases":9,"late_post_CAS_authority_rollback":true,"explicit_stage_rollback":true,"lost_owner_reply_exact_reconciliation":true,"reconcile_repetitions":6,"stale_accepted_binding_rejected":true,"stale_scope_and_metadata_reconcile_cases":6,"publication_rows_added":0,"epoch_markers_fixture_only":true,"current_E_preserved":true,"old_ready_witness_removed":true,"no_fake_ack_credit":true})
    );
    next
}

/// Acceptance-owner hook: pass a REAL current-E Active fixture and original
/// birth controller, not an invented observation/consumer/Ready marker.
pub(in crate::adaptive) async fn exercise_active_original_identity(
    pool: &PgPool,
    current: &ActiveAdaptiveSlot,
    birth: &ActiveAdaptiveSlot,
    epoch: i64,
    previous: &store::Progress,
    symbol: &str,
    source: &MarketSource<'_>,
    invalid: &AtomicBool,
) {
    assert_ne!(
        current.config_revision, birth.config_revision,
        "fixture must exercise original consumer across real authority revision"
    );
    let instrument = || carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: symbol.into(),
    };
    let key = format!("bybit/linear/{symbol}");
    let cutoff = previous.head.next_open_unix;
    let get = || {
        store::observe_referenced_resume(
            pool,
            store::ReferenceAuthority::Active(current),
            epoch,
            &key,
            previous,
        )
    };
    let before = snapshot(
        pool,
        current.slot_id,
        current.generation_id,
        previous.head.id,
    )
    .await;
    let baseline = Run::restore(
        Profile::parse(birth.clone()).unwrap(),
        instrument(),
        previous.clone(),
        state::load_head(pool, &previous.head).await.unwrap(),
    )
    .unwrap()
    .recover_disposition(source, cutoff, None)
    .await
    .unwrap();
    if current.config_revision != birth.config_revision {
        assert!(
            Run::restore(
                Profile::parse(current.clone()).unwrap(),
                instrument(),
                previous.clone(),
                state::load_head(pool, &previous.head).await.unwrap()
            )
            .is_err()
        );
    }
    let assessed = assess_referenced_active(
        Profile::parse(current.clone()).unwrap(),
        instrument(),
        get().await.unwrap().unwrap(),
        state::load_head(pool, &previous.head).await.unwrap(),
        source,
        cutoff,
        None,
    )
    .await
    .unwrap();
    assert_eq!(assessed.disposition(), &baseline);
    assert_eq!(assessed.observation().role(), state::Role::Active);
    assert_eq!(assessed.observation().progress(), previous);
    drop(assessed);
    for kind in 0..4 {
        let mut bad = state::load_head(pool, &previous.head).await.unwrap();
        match kind {
            0 => bad.payload[0] ^= 1,
            1 => bad.head.sequence += 1,
            2 => bad.identity.params.require_divergence = !bad.identity.params.require_divergence,
            _ => bad.identity.codec_limits = json!({"wrong":true}),
        };
        assert!(
            assess_referenced_active(
                Profile::parse(current.clone()).unwrap(),
                instrument(),
                get().await.unwrap().unwrap(),
                bad,
                source,
                cutoff,
                None
            )
            .await
            .is_err()
        );
    }
    let mut stale = current.clone();
    stale.config_revision += 1;
    assert!(
        assess_referenced_active(
            Profile::parse(stale).unwrap(),
            instrument(),
            get().await.unwrap().unwrap(),
            state::load_head(pool, &previous.head).await.unwrap(),
            source,
            cutoff,
            None
        )
        .await
        .is_err()
    );
    for wrong_cutoff in [cutoff - 60, cutoff + 60] {
        assert!(
            assess_referenced_active(
                Profile::parse(current.clone()).unwrap(),
                instrument(),
                get().await.unwrap().unwrap(),
                state::load_head(pool, &previous.head).await.unwrap(),
                source,
                wrong_cutoff,
                None
            )
            .await
            .is_err()
        );
    }
    let cancel = CancelToken::new();
    cancel.cancel();
    assert!(matches!(
        assess_referenced_active(
            Profile::parse(current.clone()).unwrap(),
            instrument(),
            get().await.unwrap().unwrap(),
            state::load_head(pool, &previous.head).await.unwrap(),
            source,
            cutoff,
            Some(&cancel)
        )
        .await,
        Err(Error::Cancelled)
    ));
    invalid.store(true, Ordering::SeqCst);
    let changed = assess_referenced_active(
        Profile::parse(current.clone()).unwrap(),
        instrument(),
        get().await.unwrap().unwrap(),
        state::load_head(pool, &previous.head).await.unwrap(),
        source,
        cutoff,
        None,
    )
    .await;
    invalid.store(false, Ordering::SeqCst);
    assert!(matches!(changed, Err(Error::SourceChanged)));
    assert_eq!(
        snapshot(
            pool,
            current.slot_id,
            current.generation_id,
            previous.head.id
        )
        .await,
        before
    );
}

/// Acceptance-owner hook, actual disposable same-E Pending/Waiting fixture.
/// No constructed observation, guessed cursor, source token, or Ready label.
pub(in crate::adaptive) async fn exercise_actual_cut_step(
    pool: &PgPool,
    current: &ActiveAdaptiveSlot,
    authority: &MutedAuthority<'_>,
    epoch: i64,
    previous: &store::Progress,
    symbol: &str,
    source: &MarketSource<'_>,
    cut: i64,
) -> store::Progress {
    use super::cut_assessment::{self, CutStep, CutUnavailable};
    let instrument = || carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: symbol.into(),
    };
    assert!(
        cut > previous.head.next_open_unix
            && cut
                >= current
                    .live_initialization
                    .as_ref()
                    .unwrap()
                    .anchor_close_unix
    );
    let before = snapshot(
        pool,
        current.slot_id,
        current.generation_id,
        previous.head.id,
    )
    .await;
    let mut wrong = previous.clone();
    wrong.head.sequence += 1;
    assert!(matches!(
        cut_assessment::prepare_cut_step(
            pool,
            Profile::parse(current.clone()).unwrap(),
            instrument(),
            authority,
            epoch,
            &wrong,
            source.client,
            cut,
            None
        )
        .await
        .unwrap(),
        CutStep::Unavailable(CutUnavailable::CurrentBindingUnproven)
    ));
    if previous.head.next_open_unix
        < current
            .live_initialization
            .as_ref()
            .unwrap()
            .anchor_close_unix
        && previous.head.next_open_unix >= 60
    {
        assert!(matches!(
            cut_assessment::prepare_cut_step(
                pool,
                Profile::parse(current.clone()).unwrap(),
                instrument(),
                authority,
                epoch,
                previous,
                source.client,
                previous.head.next_open_unix,
                None
            )
            .await
            .unwrap(),
            CutStep::Unavailable(CutUnavailable::CutBeforeInitializer)
        ));
    }
    let step = cut_assessment::prepare_cut_step(
        pool,
        Profile::parse(current.clone()).unwrap(),
        instrument(),
        authority,
        epoch,
        previous,
        source.client,
        cut,
        None,
    )
    .await
    .unwrap();
    let CutStep::Prepared(mut page) = step else {
        panic!(
            "fixture needs actual source-backed native progress, not an unavailable/AtCut substitution"
        );
    };
    assert!(page.prepared_cursor() > previous.head.next_open_unix && page.prepared_cursor() <= cut);
    assert_eq!(page.requested_cut(), cut);
    assert!(page.reconcile(pool, authority).await.is_err());
    assert_eq!(
        snapshot(
            pool,
            current.slot_id,
            current.generation_id,
            previous.head.id
        )
        .await,
        before
    );
    let committed = page
        .commit(pool, authority, source.client, None)
        .await
        .unwrap()
        .unwrap();
    let next = committed.progress().clone();
    assert_eq!(next.head.id, previous.head.id);
    assert_eq!(next.head.sequence, previous.head.sequence + 1);
    assert!(
        next.head.next_open_unix > previous.head.next_open_unix && next.head.next_open_unix <= cut
    );
    assert!(
        page.commit(pool, authority, source.client, None)
            .await
            .is_err()
    );
    assert_eq!(
        page.reconcile(pool, authority)
            .await
            .unwrap()
            .unwrap()
            .progress(),
        &next
    );
    // ACK and native disposition are facts about that real page, not W proof.
    // Actual caller must re-observe/assess once durable cursor really is W.
    next
}
