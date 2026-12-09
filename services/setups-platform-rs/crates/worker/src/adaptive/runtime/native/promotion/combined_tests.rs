//! Real opaque coverage only; this fixture never constructs a Verified receipt.
use super::*;
use proof::{Capture, Mapper};
use setups_db::continuous::live::native_hot::{self as writer, ActualEvidence, LockedEvidence};

async fn snapshot(pool: &PgPool, slot: i64) -> Value {
    sqlx::query_scalar("select jsonb_build_object('profile',(select to_jsonb(p) from adaptive_profiles p where id=$1),'slot',(select to_jsonb(s) from continuous_slots s where id=$1),'generations',(select jsonb_agg(to_jsonb(g) order by id) from continuous_generations g where slot_id=$1),'references',(select jsonb_agg(to_jsonb(r) order by instrument_key,role) from resistance_live_references r where lane_key='adaptive:'||$1::text),'checkpoints',(select jsonb_agg(to_jsonb(c) order by instrument_key) from adaptive_live_checkpoints c where slot_id=$1),'setups',(select count(*) from live_setups),'notifications',(select count(*) from adaptive_notification_outbox),'telegram',(select count(*) from telegram_delivery_outbox))").bind(slot).fetch_one(pool).await.unwrap()
}
pub(in crate::adaptive) async fn exercise<F: Fn() -> bool + Send + Sync>(
    pool: &PgPool,
    client: &MarketDataClient,
    lease: &live::WarmupLease,
    old: &ActiveAdaptiveSlot,
    epoch: i64,
    w: i64,
    current: F,
    invalid_source: &AtomicBool,
    db_fault: bool,
) {
    let before = snapshot(pool, lease.slot_id).await;
    let capture = Capture::load(pool, lease.clone(), old.generation_id, epoch, w)
        .await
        .unwrap();
    let mut a = capture.accumulator(1024 * 1024).unwrap();
    let mut mapper = Mapper::new(capture, pool, client, None, current);
    assert!(mapper.checked_coverage(&a).await.is_err());
    for _ in 0..3000 {
        let Some(unit) = a.next() else { break };
        proof::verify_one(unit, &mut mapper).await.unwrap();
    }
    assert!(
        mapper.checked_coverage(&a).await.is_err(),
        "verification is not explicit revalidation"
    );
    a.begin_revalidation().unwrap();
    for _ in 0..3000 {
        let Some(unit) = a.next() else { break };
        proof::verify_one(unit, &mut mapper).await.unwrap();
    }
    let coverage = mapper.checked_coverage(&a).await.unwrap();
    assert_eq!(coverage.receipts().count(), 5);
    drop(coverage);
    let handoff = mapper.handoff(&a).await.unwrap();
    let intent = handoff.intent();
    assert_eq!(intent.expected.len(), 3);
    assert_eq!(intent.initial.len(), 2);
    assert!(intent.waiting.is_empty());
    assert_eq!(intent.retired.len(), 1);
    for fault in 0..4 {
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
                sqlx::query("update continuous_generations set live_readiness=live_readiness||'[{\"instrumentKey\":\"bybit/linear/EXTRA\",\"status\":\"warming\"}]'::jsonb where id=$1").bind(lease.generation_id).execute(&mut *tx).await.unwrap();
            }
            2 => {
                sqlx::query("delete from resistance_live_references where owner_id=$1 and lane_key=$2 and role='active' and instrument_key='bybit/linear/TEST'").bind(&lease.owner_id).bind(format!("adaptive:{}",lease.slot_id)).execute(&mut *tx).await.unwrap();
            }
            _ => {
                sqlx::query("update adaptive_profiles set native_activation=jsonb_set(native_activation,'{publicationFloorCloseUnix}',to_jsonb($2::bigint)) where id=$1").bind(lease.slot_id).bind(w+60).execute(&mut *tx).await.unwrap();
            }
        }
        assert!(!handoff.check(&mut tx, &intent).await.unwrap());
        tx.rollback().await.unwrap();
    }
    invalid_source.store(true, Ordering::SeqCst);
    assert!(matches!(
        handoff.commit().await,
        writer::CommitOutcome::Unverified(_)
    ));
    invalid_source.store(false, Ordering::SeqCst);
    assert_eq!(snapshot(pool, lease.slot_id).await, before);
    let mut trigger = None;
    if db_fault {
        let mut connection = pool.acquire().await.unwrap();
        sqlx::raw_sql("create function pg_temp.combined_fail() returns trigger language plpgsql as $$begin raise exception 'combined intentional post-write refusal' using errcode='23514';end$$;create trigger combined_fail after update of active_generation_id on continuous_slots for each row when (NEW.active_generation_id is distinct from OLD.active_generation_id) execute function pg_temp.combined_fail();").execute(&mut *connection).await.unwrap();
        trigger = Some(connection);
    }
    let outcome = handoff.commit().await;
    if db_fault {
        match outcome {
            writer::CommitOutcome::NeedsStrongReread(error) => assert!(
                error
                    .to_string()
                    .contains("combined intentional post-write refusal")
            ),
            _ => panic!("DB ambiguity must stay held, without automatic retry/adoption"),
        };
        let mut c = trigger.take().unwrap();
        sqlx::raw_sql(
            "drop trigger combined_fail on continuous_slots;drop function pg_temp.combined_fail();",
        )
        .execute(&mut *c)
        .await
        .unwrap();
        drop(c);
        assert_eq!(snapshot(pool, lease.slot_id).await, before);
        return;
    }
    match outcome {
        writer::CommitOutcome::Committed => {}
        writer::CommitOutcome::NeedsStrongReread(e) => panic!("supported direct ACK failed: {e}"),
        writer::CommitOutcome::Unverified(e) => panic!("supported proof failed: {e:?}"),
        writer::CommitOutcome::Rejected => panic!("supported current handoff rejected"),
    };
    let after = snapshot(pool, lease.slot_id).await;
    assert_eq!(after["slot"]["active_generation_id"], lease.generation_id);
    assert!(after["slot"]["pending_generation_id"].is_null());
    assert_eq!(after["slot"]["live_watermark"], w);
    for field in ["setups", "notifications", "telegram"] {
        assert_eq!(after[field], before[field]);
    }
    assert!(
        matches!(handoff.commit().await, writer::CommitOutcome::Unverified(_)),
        "stale intent is not an ACK/adoption or implicit retry"
    );
    assert_eq!(snapshot(pool, lease.slot_id).await, after);
    let projection = native_store::slot_projections(pool, &lease.owner_id)
        .await
        .unwrap()
        .active
        .remove(0)
        .slot;
    for symbol in ["TEST", "NEW"] {
        let key = format!("bybit/linear/{symbol}");
        let p = native_store::load_progress(pool, lease.generation_id, &key)
            .await
            .unwrap()
            .unwrap();
        assert!(
            native_store::observe_referenced_resume(
                pool,
                native_store::ReferenceAuthority::Active(&projection),
                epoch,
                &key,
                &p
            )
            .await
            .unwrap()
            .is_some()
        );
    }
}
