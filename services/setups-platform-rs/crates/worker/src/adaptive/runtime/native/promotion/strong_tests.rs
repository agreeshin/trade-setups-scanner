//! Actual source/body/codec reconciliation, with isolated SQL faults labelled.
use super::*;
use proof::{Capture, Mapper};
use setups_db::continuous::live::native_hot::{
    self as writer, ActualEvidence, commit_identity::Reconciled,
};
use std::sync::atomic::AtomicUsize;

async fn facts(pool: &PgPool, slot: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('slot',(select to_jsonb(s) from continuous_slots s where id=$1),'generations',(select jsonb_agg(to_jsonb(g) order by id) from continuous_generations g where slot_id=$1),'refs',(select jsonb_agg(to_jsonb(r) order by instrument_key,role) from resistance_live_references r where lane_key='adaptive:'||$1::text),'checkpoints',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_live_checkpoints c where slot_id=$1),'identity',(select jsonb_agg(to_jsonb(r) order by generation_id) from adaptive_native_hot_commit_identity r where slot_id=$1),'setups',(select count(*) from live_setups),'notifications',(select count(*) from adaptive_notification_outbox))")
        .bind(slot).fetch_one(pool).await.unwrap()
}
pub(in crate::adaptive) async fn exercise<F: Fn() -> bool + Send + Sync, A: AsyncFnMut()>(
    pool: &PgPool,
    client: &MarketDataClient,
    lease: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    w: i64,
    current: F,
    case: &str,
    source: &engine::tests::Source,
    delay: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    mut advance: A,
) {
    let capture = Capture::load(pool, lease.clone(), old.generation_id, 1, w)
        .await
        .unwrap();
    let mut a = capture.accumulator(1024 * 1024).unwrap();
    let mut mapper = Mapper::new(capture, pool, client, None, current);
    while let Some(unit) = a.next() {
        proof::verify_one(unit, &mut mapper).await.unwrap();
    }
    a.begin_revalidation().unwrap();
    while let Some(unit) = a.next() {
        proof::verify_one(unit, &mut mapper).await.unwrap();
    }
    let handoff = mapper.handoff(&a).await.unwrap();
    let before = facts(pool, lease.slot_id).await;
    if case.ends_with("waiting_gap") {
        sqlx::query("delete from resistance_live_references where owner_id=$1 and lane_key=$2 and instrument_key='bybit/linear/NEW'")
            .bind(&lease.owner_id).bind(format!("adaptive:{}",lease.slot_id)).execute(pool).await.unwrap();
        assert!(handoff.reconcile_no_retry().await.is_err());
        assert_eq!(facts(pool, lease.slot_id).await["identity"], Value::Null);
        return;
    }
    if case.ends_with("paid_expiry_predecessor") {
        sqlx::query("update continuous_generations set live_init_deadline=clock_timestamp()-interval '1 second' where id=$1").bind(lease.generation_id).execute(pool).await.unwrap();
        assert!(matches!(
            handoff.reconcile_no_retry().await,
            Ok(Reconciled::Lost)
        ));
        return;
    }
    if case.ends_with("predecessor_current") {
        assert_eq!(
            handoff.reconcile_no_retry().await.unwrap(),
            Reconciled::PredecessorCurrent
        );
        assert_eq!(facts(pool, lease.slot_id).await, before);
        return;
    }
    if case.ends_with("transaction_rollback_identity") || case.ends_with("identity_conflict") {
        let mut connection = pool.acquire().await.unwrap();
        let conflict = case.ends_with("identity_conflict");
        let body = if conflict {
            "if pg_trigger_depth()=1 then insert into adaptive_native_hot_commit_identity select NEW.*; end if; return NEW;"
        } else {
            "raise exception 'strong intentional after identity INSERT' using errcode='23514';"
        };
        let timing = if conflict { "before" } else { "after" };
        sqlx::raw_sql(&format!("create function pg_temp.strong_fault() returns trigger language plpgsql as $$begin {body} end$$;create trigger strong_fault {timing} insert on adaptive_native_hot_commit_identity for each row execute function pg_temp.strong_fault();"))
            .execute(&mut *connection).await.unwrap();
        match handoff.commit().await {
            writer::CommitOutcome::NeedsStrongReread(e) => assert!(
                e.to_string().contains(if conflict {
                    "duplicate key"
                } else {
                    "strong intentional"
                }),
                "{e}"
            ),
            _ => panic!("actual transaction/identity fault must not acknowledge or retry"),
        }
        sqlx::raw_sql("drop trigger strong_fault on adaptive_native_hot_commit_identity;drop function pg_temp.strong_fault();").execute(&mut *connection).await.unwrap();
        drop(connection);
        assert_eq!(
            facts(pool, lease.slot_id).await,
            before,
            "identity and promotion must roll back together"
        );
        assert_eq!(
            handoff.reconcile_no_retry().await.unwrap(),
            Reconciled::PredecessorCurrent
        );
        assert_eq!(
            facts(pool, lease.slot_id).await,
            before,
            "predecessor reread never retries"
        );
        return;
    }
    // Discard the actual successful response; only the retained original intent
    // plus fresh source/body observations may subsequently establish a successor.
    match handoff.commit().await {
        writer::CommitOutcome::Committed => {}
        writer::CommitOutcome::NeedsStrongReread(e) => panic!("actual COMMIT failed: {e}"),
        _ => panic!("actual current handoff did not commit"),
    }
    match case {
        "strong_v2_legitimate_advanced" => {
            advance().await;
        }
        "strong_v2_other_generation" => {
            sqlx::query("update continuous_slots set active_generation_id=$2 where id=$1")
                .bind(lease.slot_id)
                .bind(old.generation_id)
                .execute(pool)
                .await
                .unwrap();
        }
        "strong_v2_other_paid_token" | "strong_v2_other_attempt" => {
            // Deliberate persisted-attribution corruption, not an issuer or
            // a claim that a different paid run actually completed.
            let column = if case.ends_with("token") {
                "paid_token"
            } else {
                "paid_attempt"
            };
            sqlx::query(&format!("update adaptive_native_hot_commit_identity set {column}={column}+1 where generation_id=$1"))
                .bind(lease.generation_id).execute(pool).await.unwrap();
        }
        "strong_v2_initializer_mutation" => {
            sqlx::query("update continuous_generations set live_initialization=jsonb_set(live_initialization,'{detectorFromOpenUnix}',to_jsonb($2::bigint)) where id=$1")
                .bind(lease.generation_id).bind(w-60).execute(pool).await.unwrap();
        }
        "strong_v2_source_correction" => {
            source.repair_prefix();
        }
        "strong_v2_epoch_control_mutation" => {
            let command = continuous::profiles::ProfileCommand {
                expected_revision: lease.config_revision,
                expected_generation_id: lease.generation_id,
                request_id: "strong-real-stop-epoch-0001".into(),
            };
            assert!(matches!(
                continuous::profiles::command(
                    pool,
                    &lease.owner_id,
                    lease.slot_id,
                    false,
                    &command
                )
                .await
                .unwrap(),
                continuous::profiles::CommandOutcome::Applied(_)
            ));
        }
        "strong_v2_consumed_paid_successor" => {
            // Actual COMMIT consumed its grant. A different live lane record
            // must not be mistaken for a renewal of this original paid run.
            sqlx::query("update adaptive_live_warmup_lane set slot_id=$1,generation_id=$2,lease_owner='isolated-other-owner',lease_token=lease_token+1,lease_until=clock_timestamp()+interval '30 seconds' where id=1")
                .bind(lease.slot_id).bind(old.generation_id).execute(pool).await.unwrap();
        }
        "strong_v2_v1_no_identity" => {
            sqlx::query("delete from adaptive_native_hot_commit_identity where generation_id=$1")
                .bind(lease.generation_id)
                .execute(pool)
                .await
                .unwrap();
        }
        _ => {}
    }
    let after = facts(pool, lease.slot_id).await;
    let mut race = None;
    if case.ends_with("torn_read") {
        delay.store(50, Ordering::SeqCst);
        let initial = calls.load(Ordering::SeqCst);
        let pool = pool.clone();
        let slot = lease.slot_id;
        race = Some(tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(3), async {
                while calls.load(Ordering::SeqCst) == initial {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            sqlx::query("update adaptive_profiles set desired_running=false where id=$1")
                .bind(slot)
                .execute(&pool)
                .await
                .unwrap();
        }));
    }
    let result = handoff.reconcile_no_retry().await;
    let raced = race.is_some();
    if let Some(race) = race {
        race.await.unwrap();
        delay.store(0, Ordering::SeqCst);
    }
    match case {
        "strong_v2_lost_reply_exact"
        | "strong_v2_duplicate_intent"
        | "strong_v2_consumed_paid_successor" => {
            assert_eq!(result.unwrap(), Reconciled::ExactSuccessor);
            if case.ends_with("duplicate_intent") {
                assert_eq!(
                    handoff.reconcile_no_retry().await.unwrap(),
                    Reconciled::ExactSuccessor
                );
            }
        }
        "strong_v2_legitimate_advanced" => {
            assert_eq!(result.unwrap(), Reconciled::AdvancedSuccessor)
        }
        "strong_v2_source_correction" => assert!(
            matches!(&result,Err(WorkerError::NativeAdaptive(e)) if matches!(**e,engine::Error::SourceChanged)),
            "must execute real prefix rejection: {result:?}"
        ),
        "strong_v2_other_paid_token" | "strong_v2_other_attempt" | "strong_v2_v1_no_identity" => {
            assert!(
                matches!(&result,Err(WorkerError::Json(e)) if e.contains("exact_committed_identity_missing_or_other_attempt")),
                "must execute attribution check: {result:?}"
            )
        }
        "strong_v2_torn_read" => assert!(
            result.is_err(),
            "source-window mutation must reach verification and fail: {result:?}"
        ),
        _ => assert!(
            !matches!(
                result,
                Ok(Reconciled::ExactSuccessor | Reconciled::AdvancedSuccessor)
            ),
            "negative case {case} adopted: {result:?}"
        ),
    }
    // The racing task deliberately changed authority, not any field in this
    // snapshot. Reconciliation itself must still leave all promotion facts.
    assert_eq!(
        facts(pool, lease.slot_id).await,
        after,
        "reread is observation-only, never second COMMIT/adoption write; raced={raced}"
    );
}
