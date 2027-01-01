use super::*;
use futures::FutureExt;
use setups_mdclient::TailReadGuard;
use setups_optimizer as core;
use setups_replay::{OhlcBarDto, OhlcPage, OhlcSourceQuery};
use sqlx::{Connection, Row};
use std::sync::Mutex;

#[path = "rejoin_tests.rs"]
mod rejoin_tests;

struct Feed {
    end: i64,
    revision: i64,
    changes: Vec<(i64, i64, i64)>,
    unknown: bool,
    invalid: bool,
    reads: usize,
    observations: Vec<i64>,
    quiet: bool,
    repaired: bool,
}
pub(in crate::adaptive) struct Source(Mutex<Feed>, i64);
impl Source {
    pub(in crate::adaptive) fn new(base: i64) -> Self {
        Self(
            Mutex::new(Feed {
                end: 60,
                revision: 0,
                changes: Vec::new(),
                unknown: false,
                invalid: false,
                reads: 0,
                observations: Vec::new(),
                quiet: false,
                repaired: false,
            }),
            base,
        )
    }
    pub(in crate::adaptive) fn append(&self, end: i64) {
        let mut f = self.0.lock().unwrap();
        let from = f.end;
        assert!(end > from && end <= 92);
        f.end = end;
        f.revision += 1;
        let revision = f.revision;
        assert!(f.changes.len() < 8);
        f.changes
            .push((revision, self.1 + from * 60, self.1 + end * 60));
    }
    pub(in crate::adaptive) fn repair_prefix(&self) {
        let mut f=self.0.lock().unwrap();assert!(!f.repaired);f.repaired=true;f.revision+=1;let revision=f.revision;assert!(f.changes.len()<8);f.changes.push((revision,self.1+600,self.1+660));
    }
}
impl OhlcSource for Source {
    async fn read(&self, q: &OhlcSourceQuery) -> Result<OhlcPage, String> {
        let mut f = self.0.lock().unwrap();
        f.reads += 1;
        assert!(f.reads <= 128);
        assert!(q.limit.is_some_and(|v| v <= 1000));
        let bars = (0..f.end)
            .filter(|m| self.1 + m * 60 >= q.from_unix && self.1 + m * 60 < q.to_unix)
            .map(|m| {
                let close = if f.repaired && m==10 {"101"} else if f.quiet && (80..91).contains(&m) {
                    "1"
                } else {
                    "100"
                };
                serde_json::from_value::<OhlcBarDto>(
                    json!({"openTimeUnix":self.1+m*60,"closeTimeUnix":self.1+(m+1)*60,
                "high":if m==1 {"200"}else{close},"low":close,"close":close}),
                )
                .unwrap()
            })
            .collect();
        Ok(OhlcPage {
            bars,
            next_cursor_unix: None,
        })
    }
}
impl VerifiedSource for Source {
    async fn observe(&self, q: &TailReadGuardQuery, cutoff: i64) -> Result<Observation, Error> {
        let mut f = self.0.lock().unwrap();
        assert!(f.observations.len() < 128);
        f.observations.push(cutoff);
        let status = if f.unknown {
            TailReadGuardStatus::Unknown
        } else if f.invalid {
            TailReadGuardStatus::Invalid
        } else if let Some(previous) = &q.previous {
            if previous.epoch != "adaptive-fixture"
                || f.changes.iter().any(|(r, from, to)| {
                    *r > previous.revision.parse::<i64>().unwrap()
                        && *from < q.to_unix
                        && *to > q.from_unix
                })
            {
                TailReadGuardStatus::Invalid
            } else {
                TailReadGuardStatus::Valid
            }
        } else {
            TailReadGuardStatus::Unknown
        };
        Ok(Observation {
            instrument_id: q.instrument_id,
            earliest_open: Some(self.1),
            guard: TailReadGuard {
                status,
                token: Some(TailReadToken {
                    epoch: "adaptive-fixture".into(),
                    revision: f.revision.to_string(),
                }),
            },
        })
    }
}
fn scope(other: &str) -> Vec<core::StudyInstrument> {
    vec![
        core::StudyInstrument {
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: "TEST".into(),
        },
        core::StudyInstrument {
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: other.into(),
        },
    ]
}
fn params() -> setups_domain::ResistanceShortParams {
    serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,"requireDivergence":false,
    "pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},"imbalance":{"timeframes":["15m"],"minWidthPercent":10000}})).unwrap()
}
// Genuine native search -> frozen raw replay -> analytics. Test acceptance is
// not a handwritten winner, legacy recommendation, or live revalidation.
fn science(slot: i64, other: &str, cluster: bool, base: i64) -> (Value, Value) {
    let instruments = scope(other);
    let now = chrono::Utc::now().timestamp_millis();
    let input = core::ResistanceStudyInput {
        snapshot_hash: "fixture-native-science".into(),
        captured_at: chrono::Utc::now().to_rfc3339(),
        instruments: instruments
            .iter()
            .enumerate()
            .map(|(i, instrument)| {
                let bars: Vec<_> = (0..60)
                    .map(|m| {
                        let quiet = cluster && (30..50).contains(&m);
                        let close = if quiet { "1" } else { "100" };
                        core::ResistanceInputBar {
                            open_time_unix: base + m * 60,
                            high: if m == 1 { "200" } else { close }.into(),
                            low: if quiet { "1" } else { "98" }.into(),
                            close: close.into(),
                        }
                    })
                    .collect();
                let candles = (50..60)
                    .map(|m| setups_analytics::OhlcCandle {
                        open_time_unix: base + m * 60,
                        open: 100.0,
                        high: 100.0,
                        low: 98.0,
                        close: 100.0,
                    })
                    .collect();
                core::ResistanceInstrumentInput {
                    source: core::ResistanceSourceDescriptor {
                        instrument: instrument.clone(),
                        instrument_id: i as i64 + 1,
                        source: "saved-canonical-1m-v1".into(),
                        canonical_start_unix: base,
                        through_unix: base + 3600,
                        observation_cutoff: base + 3600,
                        read_epoch: "scientific-fixture".into(),
                        read_revision: "0".into(),
                    },
                    bars,
                    candles,
                }
            })
            .collect(),
    };
    let spec = core::ResistanceNativeStudySpec {
        plan: core::ResistanceBatchPlan {
            base: params(),
            search: serde_json::from_value(json!({})).unwrap(),
        },
        options: core::ResistanceBatchOptions {
            run_id: format!("fixture-study/{slot}/{other}"),
            from_unix: base + 3000,
            to_unix: base + 3600,
            bootstrap: ResistanceBootstrap::CausalWarmup {
                emission_floor: base + 3000,
            },
        },
        research: core::ResistanceResearchSpec {
            analytics: core::AnalyticsParams {
                cluster_enabled: cluster,
                cluster_gap_minutes: 10,
                ..Default::default()
            },
            setup_maturity: 0.0,
            tp_levels: vec![1.0],
            sl_levels: vec![1.0],
            horizon_minutes: 1,
            min_closed_per_cell: 1,
            required_setup_count: 0,
        },
        objective: core::ResistanceResearchObjective {
            observation_cutoff: Some(base + 3600),
            min_mean_expectancy: -2.0,
            ..Default::default()
        },
        analytics_search: Default::default(),
        profile: core::ResistanceAdmittedFrequencyProfile {
            profile_id: slot.to_string(),
            min_setups_per_day: 0.0,
            duration_seconds: 600,
            required_setup_count: Some(0),
        },
        seed: 42,
        max_trials: 1,
        packet_size: 1,
        started_at_unix_ms: now,
        deadline_unix_ms: now + 60_000,
    };
    let limits = core::ResistancePostChainLimits::default();
    let cancel = CancelToken::new();
    let core::ResistanceNativeStudyExit::Finished(outcome) =
        core::run_resistance_study(&spec, &input, &limits.study, &cancel, |_| {}).unwrap()
    else {
        panic!("fixture did not finish");
    };
    let replay = core::materialize_resistance_winner(
        &spec,
        &outcome,
        &input,
        &limits,
        &cancel,
        None,
        |_| {},
    )
    .unwrap();
    let analysis =
        core::analyze_resistance_winner(&spec, &outcome, &input, replay, &limits, &cancel, |_| {})
            .unwrap();
    assert!(analysis.gate_passed);
    let request = json!({"algorithmId":ALGORITHM,"algorithmVersion":VERSION,"fromUnix":base+3000,"toUnix":base+3600,"seed":42,"instruments":instruments,"direction":"short"});
    let result = json!({"format":"resistance-continuous-v1","studyHash":outcome.study_hash,"inputHash":outcome.input_hash,"analytics":analysis,
        "liveOrigin":{"version":1,"capturedAt":input.captured_at,"seed":42}});
    (request, result)
}
pub(in crate::adaptive) async fn accepted(
    pool: &PgPool,
    slot: i64,
    other: &str,
    cluster: bool,
    base: i64,
) -> ActiveAdaptiveSlot {
    let (spec, result) = science(slot, other, cluster, base);
    let study:i64=sqlx::query_scalar("insert into optimization_studies(owner_id,algorithm_id,status,spec,progress,origin) values('admin','resistance_short','completed',$1,'{}','continuous') returning id")
        .bind(&spec).fetch_one(pool).await.unwrap();
    let generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,study_id,config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff) values('admin','resistance_short',$1,$2,1,1,'completed','completed',$3,$4,true,now(),$5) returning id")
        .bind(slot).bind(study).bind(&spec).bind(&result).bind(base+3600).fetch_one(pool).await.unwrap();
    sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id,status) values($1,'admin',$2,'pending')").bind(generation).bind(slot).execute(pool).await.unwrap();
    assert_eq!(
        continuous::profiles::accept_handoffs(pool, "admin")
            .await
            .unwrap(),
        1
    );
    slot_record(slot, generation, study, spec, result)
}
fn slot_record(
    slot: i64,
    generation: i64,
    study: i64,
    spec: Value,
    result: Value,
) -> ActiveAdaptiveSlot {
    ActiveAdaptiveSlot {
        manual: false,
        owner_id: "admin".into(),
        algorithm_id: ALGORITHM.into(),
        slot_id: slot,
        generation_id: generation,
        study_id: study,
        config_revision: 1,
        min_setups_per_day: 0.0,
        params: result["analytics"]["origin"]["params"].clone(),
        analytics: result["analytics"]["winner"]["trial"]["analytics"].clone(),
        selected_cell: result["analytics"]["winner"]["recommendation"].clone(),
        mean_expectancy: result["analytics"]["winner"]["mean_score"]
            .as_f64()
            .unwrap(),
        spec,
        result,
        direction: "short".into(),
        external_name: "Native SHORT".into(),
        live_initialization: None,
        live_readiness: Vec::new(),
    }
}
fn assert_native_projection(projected: &store::SlotProjection, expected: &ActiveAdaptiveSlot) {
    let slot = &projected.slot;
    assert_eq!(
        (
            slot.slot_id,
            slot.generation_id,
            slot.study_id,
            slot.config_revision
        ),
        (
            expected.slot_id,
            expected.generation_id,
            expected.study_id,
            expected.config_revision
        )
    );
    assert_eq!(
        (&slot.owner_id, &slot.algorithm_id, &slot.direction),
        (
            &expected.owner_id,
            &expected.algorithm_id,
            &expected.direction
        )
    );
    assert_eq!(slot.spec, expected.spec);
    assert_eq!(slot.result, expected.result);
    assert_eq!(slot.params, expected.params);
    assert_eq!(slot.analytics, expected.analytics);
    assert_eq!(slot.selected_cell, expected.selected_cell);
    assert_eq!(slot.mean_expectancy, expected.mean_expectancy);
    assert_eq!(
        projected.params,
        serde_json::from_value::<setups_domain::ResistanceShortParams>(expected.params.clone())
            .unwrap()
    );
    assert_eq!(
        projected.study_hash,
        expected.result["studyHash"].as_str().unwrap()
    );
    assert_eq!(
        projected.input_hash,
        expected.result["inputHash"].as_str().unwrap()
    );
    assert_eq!(
        serde_json::to_value(&projected.live_origin).unwrap(),
        expected.result["liveOrigin"]
    );
    Profile::parse(slot.clone()).unwrap();
}
async fn projection_legacy_parity(pool: &PgPool, native: &ActiveAdaptiveSlot) {
    let algorithm = "price_volume_spike";
    continuous::configure(
        pool,
        "admin",
        algorithm,
        &json!({"adaptiveEnabled":true}),
        &[0.0],
    )
    .await
    .unwrap();
    continuous::profiles::set_permission(pool, "admin", algorithm, true)
        .await
        .unwrap();
    setups_db::settings_set(
        pool,
        &format!("algorithm:{algorithm}"),
        &json!({"externalName":"Legacy projection"}),
    )
    .await
    .unwrap();
    let slot: i64 = sqlx::query_scalar(
        "select id from continuous_slots where owner_id='admin' and algorithm_id=$1",
    )
    .bind(algorithm)
    .fetch_one(pool)
    .await
    .unwrap();
    let mut generations = Vec::new();
    for window in [7, 11] {
        let spec =
            json!({"algorithmId":algorithm,"algorithmVersion":"1","direction":"short","seed":42});
        let params = json!({"windowMinutes":window,"baselineLongDays":3,"minSpikeFactor":4});
        let analytics = json!({"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null});
        let result = json!({"best":{"params":params,"analytics":analytics},"selectedCell":{"tpPct":2,"slPct":1,"rawR":0.5},"meanExpectancy":window as f64/10.0});
        let study:i64=sqlx::query_scalar("insert into optimization_studies(owner_id,algorithm_id,status,spec,progress,origin) values('admin',$1,'completed',$2,'{}','continuous') returning id")
            .bind(algorithm).bind(&spec).fetch_one(pool).await.unwrap();
        let generation:i64=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,study_id,config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff) values('admin',$1,$2,$3,1,1,'completed','completed',$4,$5,true,now(),floor(extract(epoch from now()))::bigint) returning id")
            .bind(algorithm).bind(slot).bind(study).bind(&spec).bind(&result).fetch_one(pool).await.unwrap();
        sqlx::query("insert into adaptive_profile_handoffs(generation_id,owner_id,slot_id) values($1,'admin',$2)")
            .bind(generation).bind(slot).execute(pool).await.unwrap();
        assert_eq!(
            continuous::profiles::accept_handoffs(pool, "admin")
                .await
                .unwrap(),
            1
        );
        generations.push((generation, study, spec, result));
    }
    let first = &generations[0];
    let pending = &generations[1];
    sqlx::query("update continuous_slots set active_generation_id=$2,mean_expectancy=$3,selected_cell=$4,status='active' where id=$1")
        .bind(slot).bind(first.0).bind(first.3["meanExpectancy"].as_f64().unwrap()).bind(&first.3["selectedCell"])
        .execute(pool).await.unwrap();
    let active = continuous::active_adaptive_slots(pool, "admin")
        .await
        .unwrap();
    let waiting = live::pending_adaptive_slots(pool, "admin").await.unwrap();
    assert_eq!(
        active.len(),
        1,
        "native incumbent must not enter the legacy scanner"
    );
    assert_eq!(
        waiting.len(),
        1,
        "native pending must not enter legacy claim/plan construction"
    );
    for (actual, expected) in [(&active[0], first), (&waiting[0].profile, pending)] {
        assert_eq!(
            (
                actual.slot_id,
                actual.generation_id,
                actual.study_id,
                actual.config_revision
            ),
            (slot, expected.0, expected.1, 1)
        );
        assert_eq!(actual.spec, expected.2);
        assert_eq!(actual.result, expected.3);
        assert_eq!(actual.params, expected.3["best"]["params"]);
        assert_eq!(actual.analytics, expected.3["best"]["analytics"]);
        assert_eq!(actual.selected_cell, expected.3["selectedCell"]);
        assert_eq!(
            actual.mean_expectancy,
            expected.3["meanExpectancy"].as_f64().unwrap()
        );
        assert_eq!(actual.external_name, "Legacy projection");
        assert_eq!(actual.direction, "short");
    }
    assert_eq!(waiting[0].expected_active_generation_id, Some(first.0));
    // Research intent/revision do not revoke or reinterpret accepted live science.
    sqlx::query("update continuous_processes set desired_running=false,config_revision=config_revision+10 where owner_id='admin' and algorithm_id='resistance_short'")
        .execute(pool).await.unwrap();
    let projected = store::slot_projections(pool, "admin").await.unwrap();
    assert_eq!(projected.active.len(), 1);
    assert!(projected.pending.is_empty());
    assert_native_projection(&projected.active[0], native);
    let other = store::slot_projections(pool, "other-owner").await.unwrap();
    assert!(other.active.is_empty() && other.pending.is_empty());
}
async fn current(pool: &PgPool, mut slot: ActiveAdaptiveSlot) -> Profile {
    let row = sqlx::query(
        "select live_initialization,live_readiness from continuous_generations where id=$1",
    )
    .bind(slot.generation_id)
    .fetch_one(pool)
    .await
    .unwrap();
    slot.live_initialization = serde_json::from_value(row.get("live_initialization")).unwrap();
    slot.live_readiness = serde_json::from_value(row.get("live_readiness")).unwrap();
    Profile::parse(slot).unwrap()
}
fn instrument() -> carrier::Instrument {
    carrier::Instrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "TEST".into(),
    }
}
async fn prepare_saved(
    pool: &PgPool,
    slot: ActiveAdaptiveSlot,
    source: &Source,
    cutoff: i64,
) -> Prepared {
    let progress = store::load_progress(pool, slot.generation_id, "bybit/linear/TEST")
        .await
        .unwrap()
        .unwrap();
    let saved = state::load_head(pool, &progress.head).await.unwrap();
    Run::restore(current(pool, slot).await, instrument(), progress, saved)
        .unwrap()
        .prepare(source, cutoff, None)
        .await
        .unwrap()
}
async fn counters(pool: &PgPool) -> (i64, i64, i64, i64, i64) {
    sqlx::query_as("select (select count(*) from resistance_live_states),(select count(*) from resistance_live_references),(select count(*) from live_setups),(select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
    .fetch_one(pool).await.unwrap()
}
async fn assert_active_rejected_in(
    tx: &mut Transaction<'_, Postgres>,
    slot: &ActiveAdaptiveSlot,
    prepared: &Prepared,
    proof: &SourceProof,
) {
    let stage = prepared.stage_active(proof, None).unwrap();
    assert!(
        store::save_active_in(
            tx,
            slot,
            stage.state,
            stage.previous,
            stage.read_token.clone(),
            stage.publication_floor,
            stage.events,
            Default::default()
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(
        store::reconcile_active_in(
            tx,
            slot,
            stage.state,
            stage.previous,
            &stage.read_token,
            stage.publication_floor,
            prepared.cursor()
        )
        .await
        .unwrap(),
        state::Reconciliation::Changed
    );
}
// Faults remain transaction-local. Test both a real predecessor and an exact
// committed successor: neither may be adopted after control/role loss.
async fn active_authority_faults(pool: &PgPool, prepared: &Prepared, proof: &SourceProof) {
    let stage = prepared.stage_active(proof, None).unwrap();
    let before = counters(pool).await;
    let current = store::load_progress(
        pool,
        stage.slot.generation_id,
        &stage.state.identity().instrument_key,
    )
    .await
    .unwrap()
    .unwrap();
    let mut stale = stage.slot.clone();
    stale.config_revision += 1;
    let mut wrong_generation = stage.slot.clone();
    wrong_generation.generation_id += 10_000;
    let mut wrong_study = stage.slot.clone();
    wrong_study.study_id += 10_000;
    let mut wrong_init = stage.slot.clone();
    let init = wrong_init.live_initialization.as_mut().unwrap();
    init.anchor_close_unix += 60;
    init.emit_from_close_unix += 60;
    for slot in [stale, wrong_generation, wrong_study, wrong_init] {
        let mut tx = pool.begin().await.unwrap();
        assert_active_rejected_in(&mut tx, &slot, prepared, proof).await;
        tx.rollback().await.unwrap();
    }
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("update adaptive_profiles set control_revision=control_revision+1 where id=$1")
        .bind(stage.slot.slot_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_active_rejected_in(&mut tx, stage.slot, prepared, proof).await;
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("update adaptive_profiles set desired_running=false where id=$1")
        .bind(stage.slot.slot_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_active_rejected_in(&mut tx, stage.slot, prepared, proof).await;
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("update settings set value='{\"enabled\":false}'::jsonb where key='live'")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_active_rejected_in(&mut tx, stage.slot, prepared, proof).await;
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("update adaptive_live_permissions set enabled=false where owner_id=$1 and algorithm_id='resistance_short'")
        .bind(&stage.slot.owner_id).execute(&mut *tx).await.unwrap();
    assert_active_rejected_in(&mut tx, stage.slot, prepared, proof).await;
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        state::set_reference_in(
            &mut tx,
            stage.state.identity(),
            state::Role::Active,
            Some(&current.head),
            None
        )
        .await
        .unwrap()
    );
    assert!(
        state::set_reference_in(
            &mut tx,
            stage.state.identity(),
            state::Role::Pending,
            None,
            Some(&current.head)
        )
        .await
        .unwrap()
    );
    assert_active_rejected_in(&mut tx, stage.slot, prepared, proof).await;
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("update adaptive_live_checkpoints set state='{}'::jsonb where slot_id=$1 and instrument_key=$2")
        .bind(stage.slot.slot_id).bind(&stage.state.identity().instrument_key).execute(&mut *tx).await.unwrap();
    assert_active_rejected_in(&mut tx, stage.slot, prepared, proof).await;
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        store::save_active_in(
            &mut tx,
            stage.slot,
            stage.state,
            stage.previous,
            stage.read_token.clone(),
            stage.publication_floor + 60,
            stage.events,
            Default::default()
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(
        store::reconcile_active_in(
            &mut tx,
            stage.slot,
            stage.state,
            stage.previous,
            &stage.read_token,
            stage.publication_floor + 60,
            prepared.cursor()
        )
        .await
        .unwrap(),
        state::Reconciliation::Changed
    );
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    // Honor the head guard and keep projections coherent so byte corruption,
    // not an earlier stale-head check, is the observed reconciliation failure.
    let mut corrupt = current.clone();
    corrupt.head.sequence += 1;
    sqlx::query(
        "update resistance_live_states set payload=decode('00','hex'),sequence=$2 where id=$1",
    )
    .bind(current.head.id)
    .bind(corrupt.head.sequence)
    .execute(&mut *tx)
    .await
    .unwrap();
    let mut readiness: Value =
        sqlx::query_scalar("select live_readiness from continuous_generations where id=$1")
            .bind(stage.slot.generation_id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    readiness
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["instrumentKey"] == stage.state.identity().instrument_key)
        .unwrap()["nativeProgress"] = json!(corrupt);
    sqlx::query("update continuous_generations set live_readiness=$2 where id=$1")
        .bind(stage.slot.generation_id)
        .bind(readiness)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "update adaptive_live_checkpoints set state=$3 where slot_id=$1 and instrument_key=$2",
    )
    .bind(stage.slot.slot_id)
    .bind(&stage.state.identity().instrument_key)
    .bind(corrupt.checkpoint(stage.slot.generation_id))
    .execute(&mut *tx)
    .await
    .unwrap();
    assert!(
        matches!(store::reconcile_active_in(&mut tx,stage.slot,stage.state,stage.previous,
        &stage.read_token,stage.publication_floor,prepared.cursor()).await,
        Err(setups_db::DbError::Json(message)) if message.contains("reconciliation_body_checksum"))
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        counters(pool).await,
        before,
        "authority/reference faults cannot change bodies, checkpoints or queues"
    );
}
fn initialized_profile(anchor: i64) -> Profile {
    let (spec, result) = science(1, "OTHER", false, 0);
    let mut slot = slot_record(1, 1, 1, spec, result);
    slot.live_initialization = Some(live::LiveInitialization {
        version: 1,
        anchor_close_unix: anchor,
        detector_from_open_unix: 0,
        emit_from_close_unix: anchor + 60,
    });
    slot.live_readiness = vec![live::LiveInstrumentReadiness {
        instrument_key: "bybit/linear/TEST".into(),
        status: "waiting".into(),
        reason: Some("not_listed".into()),
        publication_floor_close_unix: anchor,
    }];
    Profile::parse(slot).unwrap()
}
#[test]
fn native_disposition_requires_complete_score_and_available_divergence() {
    use setups_indicators::{ResistanceGate as Gate, ResistanceReadiness as Score};
    let mut last = setups_replay::ResistanceReplayReadiness {
        from_open_unix: 3540,
        to_open_unix: 3600,
        score: Score::Ready,
        divergence_gate: Gate::Unavailable,
    };
    assert_eq!(
        Disposition::from_page(3600, 3600, Some(&last)),
        Disposition::Waiting {
            score: Score::Ready,
            divergence_gate: Gate::Unavailable
        }
    );
    for gate in [Gate::Bypassed, Gate::Passed, Gate::NotMatched] {
        last.divergence_gate = gate;
        assert_eq!(
            Disposition::from_page(3600, 3600, Some(&last)),
            Disposition::Ready
        );
    }
    last.score = Score::HistoricalGap { from_at: 120 };
    assert_eq!(
        Disposition::from_page(3600, 3600, Some(&last)),
        Disposition::Waiting {
            score: last.score.clone(),
            divergence_gate: last.divergence_gate
        }
    );
    assert_eq!(
        Disposition::from_page(3540, 3600, Some(&last)),
        Disposition::CatchingUp { through_unix: 3600 }
    );
    last.to_open_unix = 3540;
    assert_eq!(
        Disposition::from_page(3600, 3600, Some(&last)),
        Disposition::Unobserved
    );
    assert_eq!(
        Disposition::from_page(3600, 3600, None),
        Disposition::Unobserved
    );
}
#[tokio::test]
async fn native_compact_preparation_matches_default_without_activation() {
    let source=Source::new(0);
    let default=Run::new(initialized_profile(3600),instrument(),1,&source,3600,None).await.unwrap().prepare(&source,3600,None).await.unwrap();
    assert_eq!(serde_json::from_slice::<Value>(default.state.bytes()).unwrap()["format_version"],1);
    let compact=Run::new(initialized_profile(3600),instrument(),1,&source,3600,None).await.unwrap().prepare_compact(&source,3600,None).await.unwrap();
    let detector=ResistanceShortDetector::from_checkpoint(default.state.bytes(),&default.identity().detector,default.identity().params.clone(),default.identity().bootstrap,Default::default()).unwrap();
    assert_eq!(compact.state.bytes(),detector.encode_compact_checkpoint().unwrap());
    assert_eq!(compact.cursor(),default.cursor());assert_eq!(compact.events.len(),default.events.len());assert_eq!(compact.ready(),default.ready());
    compact.revalidate(&source,None).await.unwrap();
}

#[tokio::test]
#[ignore = "requires saved real BTC fixture via RESISTANCE_REAL_BARS"]
async fn native_compact_preparation_restores_long_2938_without_activation() {
    struct SavedBars(Vec<OhlcBarDto>);
    impl OhlcSource for SavedBars {
        async fn read(&self, query: &OhlcSourceQuery) -> Result<OhlcPage, String> {
            let limit = query.limit.unwrap() as usize;
            assert!((1..=1000).contains(&limit));
            let start = self.0.partition_point(|bar| {
                bar.open_time_unix < query.from_unix
                    || query.after_unix.is_some_and(|after| bar.open_time_unix <= after)
            });
            let end = self.0.partition_point(|bar| bar.open_time_unix < query.to_unix);
            let page_end = end.min(start + limit);
            let bars = self.0[start..page_end].to_vec();
            let next_cursor_unix = (page_end < end).then(|| bars.last().unwrap().open_time_unix);
            Ok(OhlcPage { bars, next_cursor_unix })
        }
    }
    impl VerifiedSource for SavedBars {
        async fn observe(&self, query: &TailReadGuardQuery, _: i64) -> Result<Observation, Error> {
            let token = TailReadToken { epoch: "adaptive-btc-fixture".into(), revision: "0".into() };
            let status = match &query.previous {
                None => TailReadGuardStatus::Unknown,
                Some(previous) if previous == &token => TailReadGuardStatus::Valid,
                Some(_) => TailReadGuardStatus::Invalid,
            };
            Ok(Observation {
                instrument_id: query.instrument_id,
                earliest_open: Some(self.0[0].open_time_unix),
                guard: TailReadGuard { status, token: Some(token) },
            })
        }
    }
    let input = std::fs::read(std::env::var_os("RESISTANCE_REAL_BARS").unwrap()).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&input)), "64b5ebf8b341007eac0b60a51c3b31371a983ca50871e80dab789e1291aa6761");
    let rows: Vec<(i64, String, String, String, String)> = serde_json::from_slice(&input).unwrap();
    let source = SavedBars(rows[..20_001].iter().map(|(open, high, low, close, _)| OhlcBarDto {
        open_time_unix: *open, close_time_unix: open + 60,
        high: high.parse().unwrap(), low: low.parse().unwrap(), close: close.parse().unwrap(),
    }).collect());
    let anchor = source.0[20_000].open_time_unix;
    let mut profile = initialized_profile(anchor);
    profile.params = serde_json::from_value(json!({
        "pivot":{"leftMinutes":7200,"rightMinutes":7200,"confirmationMinutes":60},
        "minScore":3,"approachDistancePct":5,"cooldownMinutes":60,"requireDivergence":true,
        "imbalance":{"timeframes":["1h","4h","1d"],"minWidthPercent":2},
        "divergenceTimeframes":["15m","1h"],
        "divergence":{"length":14,"maxLag":3,"leftBars":1,"rightBars":1,"maxDistance":300,"minMultiplicity":1}
    })).unwrap();
    let mut instrument = instrument();
    instrument.symbol = "BTCUSDT".into();
    profile.instruments[0].symbol = instrument.symbol.clone();
    profile.slot.live_readiness[0].instrument_key = "bybit/linear/BTCUSDT".into();
    let cutoff = anchor + 60;
    let mut run = Run::new(profile, instrument.clone(), 1, &source, cutoff, None).await.unwrap();
    let mut reference = ResistanceShortDetector::new(run.identity.clone(), run.profile.params.clone(), run.bootstrap, Default::default()).unwrap();
    let mut covered = 0;
    let mut final_bytes = 0;
    for (index, bars) in source.0.chunks(1000).enumerate() {
        let expected_cursor = bars.last().unwrap().close_time_unix;
        let target = if expected_cursor <= anchor { anchor } else { cutoff };
        let mut setups = 0;
        for bar in bars {
            let output = reference.push(bar.open_time_unix, Some(setups_indicators::ResistanceHlc {
                high: bar.high, low: bar.low, close: bar.close,
            }), target).unwrap();
            setups += usize::from(output.setup.is_some());
        }
        let prepared = run.prepare_compact(&source, cutoff, None).await.unwrap();
        assert_eq!(prepared.cursor(), expected_cursor);
        assert_eq!(prepared.cursor(), reference.next_open_at());
        assert_eq!(prepared.selected, setups);
        assert!(prepared.events.is_empty());
        let last = reference.readiness_summary().unwrap().map(|(score, divergence_gate)| {
            setups_replay::ResistanceReplayReadiness {
                from_open_unix: expected_cursor - 60, to_open_unix: expected_cursor,
                score, divergence_gate,
            }
        });
        assert_eq!(prepared.disposition, Disposition::from_page(expected_cursor, target, last.as_ref()));
        let bytes = reference.encode_compact_checkpoint().unwrap();
        assert_eq!(prepared.state.bytes(), bytes);
        assert!(bytes.len() <= setups_indicators::MAX_CHECKPOINT_BYTES);
        let proof = prepared.revalidate(&source, None).await.unwrap();
        let head = state::Head {
            id: 1, identity_hash: digest(prepared.identity()).unwrap(), sequence: index as i64 + 1,
            next_open_unix: expected_cursor, checksum: proof.checksum,
        };
        let progress = store::Progress { version: 1, instrument_id: 1, head: head.clone(), read_token: stored_token(proof.read_token) };
        let saved = state::StoredState { identity: prepared.identity().clone(), head, payload: bytes };
        final_bytes = saved.payload.len();
        run = Run::restore(prepared.run.profile, instrument.clone(), progress, saved).unwrap();
        covered += bars.len();
    }
    assert_eq!(covered, 20_001);
    assert_eq!(run.cursor, cutoff);
    assert!(matches!(reference.encode_checkpoint(), Err(setups_detector::ResistanceDetectorError::CheckpointTooLarge)));
    eprintln!("ADAPTIVE_REAL_2938 bars={covered} pages=21 bytes={final_bytes} legacy_writer=CheckpointTooLarge");
}

#[tokio::test]
async fn native_later_listing_uses_fresh_cutoff_without_reanchoring_activation() {
    let profile = initialized_profile(3600);
    let candidate = profile.candidate.clone();
    let source = Source::new(4500);
    let run = Run::new(profile, instrument(), 1, &source, 8100, None)
        .await
        .unwrap();
    assert_eq!(run.initialization.anchor_close_unix, 3600);
    assert_eq!(run.identity.source.canonical_start, 4500);
    assert_eq!(run.profile.candidate, candidate);
    assert_eq!(source.0.lock().unwrap().observations.as_slice(), &[8100]);
    let prepared = run.prepare(&source, 8100, None).await.unwrap();
    assert!(prepared.ready());
    assert_eq!(prepared.cursor(), 8100);
    assert_eq!(prepared.run.initialization.anchor_close_unix, 3600);
    assert!(
        prepared.events.is_empty(),
        "waiting warmup cannot export historical setups"
    );
    prepared.revalidate(&source, None).await.unwrap();
    assert!(
        source
            .0
            .lock()
            .unwrap()
            .observations
            .iter()
            .all(|cutoff| *cutoff == 8100)
    );
    let profile = initialized_profile(3600);
    assert!(matches!(
        Run::new(profile, instrument(), 1, &source, 3600, None).await,
        Err(Error::Invalid("canonical_origin_unavailable"))
    ));
    let profile = initialized_profile(3600);
    assert!(matches!(
        Run::new(profile, instrument(), 1, &source, 3540, None).await,
        Err(Error::Invalid("admission"))
    ));
}

#[tokio::test]
async fn native_adaptive_preparation_promotion_full_scope_watermark_and_atomic_delivery() {
    let url = std::env::var("TEST_DATABASE_URL").expect("isolated TEST_DATABASE_URL required");
    let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
    assert!(matches!(
        options.get_host(),
        "127.0.0.1" | "localhost" | "::1"
    ));
    assert!(options.get_database().unwrap_or("").ends_with("_test"));
    let name = format!(
        "native_adaptive_{}_{:x}_test",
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
    let test_pool = pool.clone();
    let result=std::panic::AssertUnwindSafe(async move {
        let pool=test_pool;let baseline=include_str!("../../../../db/migrations/0010_baseline.sql").lines()
            .filter(|v|!v.starts_with('\\') && !v.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
            .execute(&pool).await.unwrap();setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        continuous::configure(&pool,"admin",ALGORITHM,&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
        let permission = continuous::profiles::set_permission(&pool,"admin",ALGORITHM,true).await.unwrap();
        assert!(matches!(permission, continuous::profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        // Model a previously admitted profile in the disposable database only.
        let changed = sqlx::query("update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id=$1 and not enabled")
            .bind(ALGORITHM).execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
        setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":86400})).await.unwrap();
        let relay=setups_db::telegram::get_config(&pool).await.unwrap();setups_db::telegram::set_config(&pool,relay.revision,true,"https://relay.example").await.unwrap();
        setups_db::telegram::routes::sync_channels(&pool, "admin", &json!([{
            "id":"fixture", "name":"Test", "telegramTitle":"Test", "maskedChatId":"***",
            "status":"ready", "isDefault":false
        }])).await.unwrap();
        setups_db::telegram::routes::set_route(&pool, "admin", ALGORITHM, &["fixture".into()], "immediate", &Default::default()).await.unwrap();
        let id:i64=sqlx::query_scalar("select id from continuous_slots where algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap();
        // Preserve the real delivery age gates: all raw events are recent,
        // with a UTC 15m-aligned canonical origin and a nonzero warmup prefix.
        let base=(chrono::Utc::now().timestamp()-6000).div_euclid(900)*900;
        let at=|seconds:i64|base+seconds;
        let first=accepted(&pool,id,"OLD_ONLY",false,base).await;
        let projected=store::slot_projections(&pool,"admin").await.unwrap();
        assert!(projected.active.is_empty());assert_eq!(projected.pending.len(),1);
        assert_native_projection(&projected.pending[0].profile,&first);
        assert_eq!(projected.pending[0].expected_active_generation_id,None);
        assert!(continuous::active_adaptive_slots(&pool,"admin").await.unwrap().is_empty());
        assert!(live::pending_adaptive_slots(&pool,"admin").await.unwrap().is_empty());
        let mut missing=first.clone();missing.result.as_object_mut().unwrap().remove("liveOrigin");assert!(matches!(Profile::parse(missing),Err(Error::Invalid("live_origin_unavailable"))));
        let pending=live::PendingAdaptiveSlot {profile:first.clone(),expected_active_generation_id:None,warmup_status:"warming".into(),readiness_frontier:None};
        let mut lease=live::claim_pending_warmup_at(&pool,&pending,"native-fixture",at(3600)).await.unwrap().unwrap();
        assert_eq!(lease.initialization, live::LiveInitialization {
            version: 1,
            anchor_close_unix: at(3600),
            detector_from_open_unix: 0,
            emit_from_close_unix: at(3660),
        });
        // Claim transports PostgreSQL's rounded epoch second, not floor.
        // Force its upper fractional half so this binding test cannot pass
        // accidentally depending on the wall-clock phase of the claim.
        let deadline:(i64,i64)=sqlx::query_as("update continuous_generations set live_init_deadline=date_trunc('second',live_init_deadline)+interval '750 milliseconds' where id=$1 returning extract(epoch from live_init_deadline)::bigint,floor(extract(epoch from live_init_deadline))::bigint")
            .bind(lease.generation_id).fetch_one(&pool).await.unwrap();
        lease.attempt_deadline_unix=deadline.0;assert_eq!(deadline.0,deadline.1+1);
        let source=Source::new(base);let prepared=Run::new(current(&pool,first.clone()).await,instrument(),1,&source,at(3600),None).await.unwrap().prepare(&source,at(3600),None).await.unwrap();
        assert!(prepared.ready());let proof=prepared.revalidate(&source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();
        assert_eq!(prepared.reconcile_pending(&pool,&lease,&proof).await.unwrap(),state::Reconciliation::Predecessor);
        let mut wrong_lease=lease.clone();wrong_lease.config_revision+=1;
        assert!(matches!(prepared.stage_pending(&wrong_lease,&proof,None),Err(Error::Invalid("pending_lease_binding"))));
        let progress=prepared.persist_pending_in(&mut tx,&lease,&proof,None).await.unwrap().unwrap();tx.commit().await.unwrap();
        assert_eq!(prepared.reconcile_pending(&pool,&lease,&proof).await.unwrap(),state::Reconciliation::Successor(progress.head.clone()));
        let mut wrong_claim=lease.clone();wrong_claim.token+=1;
        assert_eq!(prepared.reconcile_pending(&pool,&wrong_claim,&proof).await.unwrap(),state::Reconciliation::Changed);
        let mut wrong_claim=lease.clone();wrong_claim.attempt+=1;
        assert_eq!(prepared.reconcile_pending(&pool,&wrong_claim,&proof).await.unwrap(),state::Reconciliation::Changed);
        let mut wrong_claim=lease.clone();wrong_claim.attempt_deadline_unix+=1;
        assert_eq!(prepared.reconcile_pending(&pool,&wrong_claim,&proof).await.unwrap(),state::Reconciliation::Changed);
        let mut wrong_claim=lease.clone();wrong_claim.initialization.anchor_close_unix+=60;
        assert!(matches!(prepared.reconcile_pending(&pool,&wrong_claim,&proof).await,Err(Error::Invalid("pending_lease_binding"))));
        assert_eq!(prepared.reconcile(&pool,&proof).await.unwrap(),state::Reconciliation::Successor(progress.head.clone()),"lost successful ACK resolves exact native successor");
        assert_eq!(counters(&pool).await,(1,1,0,0,0));assert!(state::load_head(&pool,&progress.head).await.unwrap().payload.len()>16384);
        source.append(65);let caught=prepare_saved(&pool,first.clone(),&source,at(3900)).await;let proof=caught.revalidate(&source,None).await.unwrap();
        let mut tx=pool.begin().await.unwrap();let progress=caught.persist_pending_in(&mut tx,&lease,&proof,None).await.unwrap().unwrap();tx.commit().await.unwrap();
        assert_eq!(progress.head.next_open_unix,at(3900));assert_eq!(counters(&pool).await,(1,1,0,0,0));
        live::report_warmup(&pool,&lease,"ready",Some(at(3900)),None).await.unwrap();
        let expected=vec![live::CheckpointExpectation {instrument_key:"bybit/linear/TEST".into(),checkpoint:None},live::CheckpointExpectation {instrument_key:"bybit/linear/OLD_ONLY".into(),checkpoint:None}];
        let initial=vec![live::InitialAdaptiveCheckpoint {instrument_key:"bybit/linear/TEST".into(),state:progress.checkpoint(first.generation_id)}];
        let old_wait=vec![live::WaitingInstrument {instrument_key:"bybit/linear/OLD_ONLY".into(),reason:"not_listed".into()}];
        assert!(live::promote_pending_with_waiting(&pool,&lease,None,&expected,at(3900),&initial,&old_wait).await.unwrap());
        assert_eq!(counters(&pool).await,(1,1,0,0,0));
        let projection=continuous::get_adaptive_checkpoint(&pool,id,"bybit/linear/TEST").await.unwrap().unwrap();
        assert!(serde_json::to_vec(&projection.state).unwrap().len()<4096);assert_eq!(projection.state,progress.checkpoint(first.generation_id));
        drop(prepared);drop(caught);drop(lease);
        assert!(sqlx::query_scalar::<_,bool>("select slot_id is null and lease_owner is null from adaptive_live_warmup_lane where id=1").fetch_one(&pool).await.unwrap());
        source.append(70);let hot=prepare_saved(&pool,first.clone(),&source,at(4200)).await;assert_eq!(hot.events.len(),1);
        let proof=hot.revalidate(&source,None).await.unwrap();
        assert_eq!(hot.reconcile_active(&pool,&proof).await.unwrap(),state::Reconciliation::Predecessor);
        active_authority_faults(&pool,&hot,&proof).await;
        let stopped=std::sync::atomic::AtomicBool::new(true);
        assert_eq!(crate::adaptive::runtime::native::commit(&pool,&hot,&proof,&stopped).await.unwrap(),crate::adaptive::runtime::native::Outcome::Stopped);
        assert_eq!(counters(&pool).await,(1,1,0,0,0),"cancelled native hook must not commit a prepared frame");
        stopped.store(false,std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(crate::adaptive::runtime::native::commit(&pool,&hot,&proof,&stopped).await.unwrap(),crate::adaptive::runtime::native::Outcome::Committed {..}));
        let committed=store::load_progress(&pool,first.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();
        assert_eq!(hot.reconcile(&pool,&proof).await.unwrap(),state::Reconciliation::Successor(committed.head.clone()));
        active_authority_faults(&pool,&hot,&proof).await;
        assert_eq!(counters(&pool).await,(1,1,1,1,1));
        let second=accepted(&pool,id,"NEW_WAITING",true,base).await;
        let projected=store::slot_projections(&pool,"admin").await.unwrap();
        assert_eq!((projected.active.len(),projected.pending.len()),(1,1));
        assert_native_projection(&projected.active[0],&first);
        assert_native_projection(&projected.pending[0].profile,&second);
        assert_eq!(projected.pending[0].expected_active_generation_id,Some(first.generation_id));
        assert!(continuous::active_adaptive_slots(&pool,"admin").await.unwrap().is_empty());
        assert!(live::pending_adaptive_slots(&pool,"admin").await.unwrap().is_empty());
        source.append(75);let old_hot=prepare_saved(&pool,first.clone(),&source,at(4500)).await;
        let proof=old_hot.revalidate(&source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();old_hot.persist_active_in(&mut tx,&proof,None).await.unwrap().unwrap();tx.commit().await.unwrap();
        let second_pending=live::PendingAdaptiveSlot {profile:second.clone(),expected_active_generation_id:Some(first.generation_id),warmup_status:"warming".into(),readiness_frontier:None};
        let new_lease=live::claim_pending_warmup_at(&pool,&second_pending,"native-fixture",at(4500)).await.unwrap().unwrap();
        let candidate=Run::new(current(&pool,second.clone()).await,instrument(),1,&source,at(4500),None).await.unwrap().prepare(&source,at(4500),None).await.unwrap();assert!(candidate.ready());
        let proof=candidate.revalidate(&source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();
        let new_progress=candidate.persist_pending_in(&mut tx,&new_lease,&proof,None).await.unwrap().unwrap();tx.commit().await.unwrap();
        assert_ne!(candidate.identity().detector.consumer,old_hot.identity().detector.consumer);assert_eq!(counters(&pool).await,(2,2,2,2,2));
        source.0.lock().unwrap().unknown=true;
        assert!(matches!(candidate.revalidate(&source,None).await,Err(Error::SourceUnknown)));source.0.lock().unwrap().unknown=false;
        source.0.lock().unwrap().invalid=true;
        assert!(matches!(candidate.revalidate(&source,None).await,Err(Error::SourceChanged)));source.0.lock().unwrap().invalid=false;
        let cancelled=CancelToken::new();cancelled.cancel();
        assert!(matches!(candidate.revalidate(&source,Some(&cancelled)).await,Err(Error::Cancelled)));
        assert_eq!(counters(&pool).await,(2,2,2,2,2),"source changes, unknown guards and cancellation leave both generations untouched");
        let active:Option<i64>=sqlx::query_scalar("select active_generation_id from continuous_slots where id=$1").bind(id).fetch_one(&pool).await.unwrap();assert_eq!(active,Some(first.generation_id));
        live::report_warmup(&pool,&new_lease,"ready",Some(at(4500)),None).await.unwrap();
        let old=continuous::get_adaptive_checkpoint(&pool,id,"bybit/linear/TEST").await.unwrap().unwrap();
        let expected=vec![live::CheckpointExpectation {instrument_key:"bybit/linear/TEST".into(),checkpoint:Some(old)},
            live::CheckpointExpectation {instrument_key:"bybit/linear/OLD_ONLY".into(),checkpoint:None},live::CheckpointExpectation {instrument_key:"bybit/linear/NEW_WAITING".into(),checkpoint:None}];
        let initial=vec![live::InitialAdaptiveCheckpoint {instrument_key:"bybit/linear/TEST".into(),state:new_progress.checkpoint(second.generation_id)}];
        let waiting=vec![live::WaitingInstrument {instrument_key:"bybit/linear/NEW_WAITING".into(),reason:"no_data".into()}];
        let retired=vec![live::WaitingInstrument {instrument_key:"bybit/linear/OLD_ONLY".into(),reason:"not_listed".into()}];
        assert!(live::promote_pending_with_dispositions(&pool,&new_lease,Some(first.generation_id),&expected[..2],at(4500),&initial,&waiting,&retired).await.is_err());
        assert_eq!(counters(&pool).await,(2,2,2,2,2),"full scope mismatch cannot retire incumbent or mutate queues");
        assert!(!live::promote_pending_with_dispositions_guarded(&pool,&new_lease,Some(first.generation_id),&expected,at(4500),&initial,&waiting,&retired,||false).await.unwrap());
        source.append(80);let late=prepare_saved(&pool,first.clone(),&source,at(4800)).await;let late_proof=late.revalidate(&source,None).await.unwrap();
        candidate.revalidate(&source,None).await.unwrap();
        assert!(live::promote_pending_with_dispositions(&pool,&new_lease,Some(first.generation_id),&expected,at(4500),&initial,&waiting,&retired).await.unwrap());
        assert_eq!(counters(&pool).await,(1,1,2,2,2),"obsolete private body reclaimed; published history retained");
        let mut tx=pool.begin().await.unwrap();assert!(late.persist_active_in(&mut tx,&late_proof,None).await.unwrap().is_none());tx.rollback().await.unwrap();
        assert_eq!(late.reconcile_active(&pool,&late_proof).await.unwrap(),state::Reconciliation::Changed);
        drop(candidate);drop(new_lease);
        let active=current(&pool,second.clone()).await;assert_eq!(active.slot.live_readiness.len(),2);
        assert!(active.slot.live_readiness.iter().all(|r|r.publication_floor_close_unix==at(4500)));
        let active_progress=store::load_progress(&pool,second.generation_id,"bybit/linear/TEST").await.unwrap().unwrap();
        assert_eq!(active_progress.head,new_progress.head);assert!(store::load_progress(&pool,second.generation_id,"bybit/linear/NEW_WAITING").await.unwrap().is_none());
        let hot=prepare_saved(&pool,second.clone(),&source,at(4800)).await;
        assert_eq!(hot.events.len(),0,"new generation's causal cluster was warmed, not reset at promotion");
        let proof=hot.revalidate(&source,None).await.unwrap();let mut tx=pool.begin().await.unwrap();hot.persist_active_in(&mut tx,&proof,None).await.unwrap().unwrap();tx.commit().await.unwrap();
        assert_eq!(counters(&pool).await,(1,1,2,2,2));
        source.0.lock().unwrap().quiet=true;source.append(92);
        let eligible=prepare_saved(&pool,second.clone(),&source,at(5520)).await;assert_eq!(eligible.events.len(),1,"first eligible causal cluster after gap publishes");
        let proof=eligible.revalidate(&source,None).await.unwrap();let before=counters(&pool).await;let mut tx=pool.begin().await.unwrap();
        eligible.persist_active_in(&mut tx,&proof,None).await.unwrap().unwrap();tx.rollback().await.unwrap();assert_eq!(counters(&pool).await,before,"checkpoint and both queues roll back together");
        assert_eq!(eligible.reconcile_active(&pool,&proof).await.unwrap(),state::Reconciliation::Predecessor);
        let mut tx=pool.begin().await.unwrap();let committed=eligible.persist_active_in(&mut tx,&proof,None).await.unwrap().unwrap();tx.commit().await.unwrap();
        assert_eq!(eligible.reconcile_active(&pool,&proof).await.unwrap(),state::Reconciliation::Successor(committed.head));
        assert_eq!(counters(&pool).await,(1,1,3,3,3));
        let rows:Vec<(i64,i64)>=sqlx::query_as("select adaptive_generation_id,extract(epoch from close_time)::bigint from live_setups order by close_time").fetch_all(&pool).await.unwrap();
        assert_eq!(rows,vec![(first.generation_id,at(4200)),(first.generation_id,at(4500)),(second.generation_id,at(5520))]);
        assert_eq!(source.0.lock().unwrap().reads,8);
        projection_legacy_parity(&pool,&second).await;
    }).catch_unwind().await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
