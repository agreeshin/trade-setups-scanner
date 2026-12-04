use super::*;
use setups_analytics::OhlcCandle;
use setups_optimizer::{ResistanceInputBar, ResistanceInstrumentInput, ResistanceSourceDescriptor};
use std::sync::atomic::{AtomicUsize, Ordering};

const MAX: usize = 32 * 1024 * 1024;
fn fixture(rows: usize) -> ResistanceStudyInput {
    let instrument = StudyInstrument {
        exchange: "bybit".into(),
        category: "linear".into(),
        symbol: "BTCUSDT".into(),
    };
    ResistanceStudyInput {
        snapshot_hash: "acquisition-provenance-is-not-stream-sha256".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
        instruments: vec![ResistanceInstrumentInput {
            source: ResistanceSourceDescriptor {
                instrument,
                instrument_id: 7,
                source: "saved-canonical-1m-v1".into(),
                canonical_start_unix: 0,
                through_unix: (rows as i64 + 1) * 60,
                observation_cutoff: (rows as i64 + 1) * 60,
                read_epoch: "fixture-epoch".into(),
                read_revision: "7".into(),
            },
            bars: (0..rows)
                .map(|i| ResistanceInputBar {
                    open_time_unix: (i as i64 + i64::from(i > 0)) * 60,
                    high: "00100.000000000000000001".into(),
                    low: "99.000000000000000000".into(),
                    close: "99.500000000000000000".into(),
                })
                .collect(),
            candles: vec![OhlcCandle {
                open_time_unix: 0,
                open: 10.0,
                high: 11.0,
                low: 9.0,
                close: 10.5,
            }],
        }],
    }
}
fn bounds(input: &ResistanceStudyInput) -> ResistanceSnapshotBounds {
    let source = &input.instruments[0].source;
    ResistanceSnapshotBounds {
        through_unix: source.through_unix,
        candles_from_unix: 0,
        candles_to_unix: 60,
        observation_cutoff: source.observation_cutoff,
    }
}
fn manifest(
    input: &ResistanceStudyInput,
    scope: &Scope<'_>,
    bytes: &[u8],
) -> ResistanceSnapshotManifest {
    ResistanceSnapshotManifest {
        version: 2,
        codec: format::CODEC.into(),
        kind: format::KIND.into(),
        chunks: bytes.len().div_ceil(storage::CHUNK_BYTES) as u32,
        encoded_bytes: bytes.len() as u64,
        sha256: format!("{:x}", Sha256::digest(bytes)),
        scope_sha256: scope.hash(),
        sources_sha256: sources_hash(input),
        snapshot_hash: input.snapshot_hash.clone(),
        captured_at: input.captured_at.clone(),
    }
}
fn wire(input: &ResistanceStudyInput) -> Vec<u8> {
    let mut bytes = Vec::new();
    core::write_resistance_frozen_input(input, &mut bytes, &limits(MAX, MAX * 3)).unwrap();
    bytes
}
async fn read_bytes(
    bytes: Vec<u8>,
    snapshot: &ResistanceSnapshotManifest,
    cancel: &CancellationToken,
) -> Result<(ResistanceStudyInput, FrozenInputDigest), JobError> {
    let chunks: Vec<_> = bytes
        .chunks(storage::CHUNK_BYTES)
        .map(<[u8]>::to_vec)
        .collect();
    decode(snapshot, limits(MAX, MAX * 3), cancel, |index| {
        std::future::ready(chunks.get(index as usize).cloned().ok_or_else(corrupt))
    })
    .await
}

#[test]
fn identity_is_explicit_scope_bound_and_keeps_legacy_checkpoint_coordinates() {
    let input = fixture(4);
    let instruments = [input.instruments[0].source.instrument.clone()];
    let scope = Scope {
        instruments: &instruments,
        bounds: bounds(&input),
    };
    let legacy = json!({"version":1,"codec":"framed-cbor-1","codecVersion":1,"checkpointVersion":7,"checkpointRngVersion":1});
    let identity = bind_identity(&legacy, &scope).unwrap();
    validate_identity(&identity, &scope).unwrap();
    assert_eq!(legacy["version"], 1);
    assert_eq!(legacy["codec"], "framed-cbor-1");
    assert!(legacy.get("frozenInput").is_none());
    assert_eq!(identity["checkpointVersion"], legacy["checkpointVersion"]);
    assert_eq!(
        identity["checkpointRngVersion"],
        legacy["checkpointRngVersion"]
    );
    assert_eq!(identity["frozenInput"]["kind"], "resistance_hlc_1m");
    assert!(validate_identity(&legacy, &scope).is_err());
    let mut wrong = identity.clone();
    wrong["frozenInput"]["kind"] = json!("close_turnover");
    assert!(validate_identity(&wrong, &scope).is_err());
    let other = Scope {
        instruments: &instruments,
        bounds: ResistanceSnapshotBounds {
            candles_to_unix: 120,
            ..scope.bounds
        },
    };
    assert!(validate_identity(&identity, &other).is_err());
    let mut wrong = legacy;
    wrong["observationCutoff"] = json!(scope.bounds.observation_cutoff + 60);
    assert!(bind_identity(&wrong, &scope).is_err());
}

#[tokio::test]
async fn native_pipe_roundtrip_preserves_exact_hlc_gaps_and_independent_analytics() {
    let input = Arc::new(fixture(12_000));
    let instruments = [input.instruments[0].source.instrument.clone()];
    let scope = Scope {
        instruments: &instruments,
        bounds: bounds(&input),
    };
    let chunks = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let destination = chunks.clone();
    let cancel = CancellationToken::new();
    let (digest, count) = encode(
        input.clone(),
        limits(MAX, MAX * 3),
        &cancel,
        move |index, bytes| {
            let destination = destination.clone();
            async move {
                let mut stored = destination.lock().await;
                assert_eq!(index as usize, stored.len());
                assert!(bytes.len() <= storage::CHUNK_BYTES);
                stored.push(bytes);
                Ok(())
            }
        },
    )
    .await
    .unwrap();
    let bytes = chunks.lock().await.concat();
    let snapshot = manifest(&input, &scope, &bytes);
    assert!(count > 1);
    assert_eq!(count, snapshot.chunks);
    assert_eq!(hex_digest(&digest), snapshot.sha256);
    assert_ne!(snapshot.sha256, snapshot.snapshot_hash);
    let (decoded, digest) = read_bytes(bytes, &snapshot, &cancel).await.unwrap();
    verify(&decoded, &digest, &snapshot, &scope, &cancel).unwrap();
    assert_eq!(decoded, *input);
    assert_eq!(decoded.instruments[0].bars[1].open_time_unix, 120);
    assert_eq!(
        decoded.instruments[0].bars[0].high,
        "00100.000000000000000001"
    );
    assert_eq!(Arc::strong_count(&input), 1);
}

#[tokio::test]
async fn full_stream_source_scope_and_cutoff_fail_closed() {
    let input = fixture(6);
    let instruments = [input.instruments[0].source.instrument.clone()];
    let scope = Scope {
        instruments: &instruments,
        bounds: bounds(&input),
    };
    let bytes = wire(&input);
    let snapshot = manifest(&input, &scope, &bytes);
    let cancel = CancellationToken::new();
    let (decoded, digest) = read_bytes(bytes.clone(), &snapshot, &cancel).await.unwrap();
    verify(&decoded, &digest, &snapshot, &scope, &cancel).unwrap();
    for field in ["sha256", "sourcesSha256", "scopeSha256"] {
        let mut value = serde_json::to_value(&snapshot).unwrap();
        value[field] = json!("0".repeat(64));
        let wrong: ResistanceSnapshotManifest = serde_json::from_value(value).unwrap();
        assert!(verify(&decoded, &digest, &wrong, &scope, &cancel).is_err());
    }
    let mut wrong = decoded.clone();
    wrong.instruments[0].source.observation_cutoff += 60;
    assert!(verify(&wrong, &digest, &snapshot, &scope, &cancel).is_err());
    let mut wrong = decoded.clone();
    wrong.instruments[0].source.read_revision = "8".into();
    assert!(verify(&wrong, &digest, &snapshot, &scope, &cancel).is_err());
    let mut wrong = decoded.clone();
    wrong.instruments[0].source.instrument_id += 1;
    assert!(verify(&wrong, &digest, &snapshot, &scope, &cancel).is_err());
    let mut truncated = bytes;
    truncated.pop();
    assert!(read_bytes(truncated, &snapshot, &cancel).await.is_err());
}

#[tokio::test]
async fn legacy_wire_is_not_admitted_as_resistance() {
    let input = fixture(2);
    let instruments = [input.instruments[0].source.instrument.clone()];
    let scope = Scope {
        instruments: &instruments,
        bounds: bounds(&input),
    };
    let legacy = core::StudyInput {
        instruments: vec![],
        snapshot_hash: "legacy".into(),
        captured_at: "legacy".into(),
    };
    let mut bytes = Vec::new();
    core::write_frozen_input(&legacy, &mut bytes, &limits(MAX, MAX * 3)).unwrap();
    let snapshot = manifest(&input, &scope, &bytes);
    assert!(
        read_bytes(bytes, &snapshot, &CancellationToken::new())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cancellation_joins_ack_blocked_encoder_and_releases_owned_input_repeatedly() {
    for _ in 0..3 {
        let input = Arc::new(fixture(12_000));
        let weak = Arc::downgrade(&input);
        let cancel = CancellationToken::new();
        let calls = AtomicUsize::new(0);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            encode(input, limits(MAX, MAX * 3), &cancel, |_, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                cancel.cancel();
                std::future::pending::<Result<(), JobError>>()
            }),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().code, "frozen_input_cancelled");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(weak.upgrade().is_none());
    }
}

#[tokio::test]
async fn cancellation_and_decode_failure_close_pipe_and_budget_failure_writes_nothing() {
    let input = fixture(2);
    let instruments = [input.instruments[0].source.instrument.clone()];
    let scope = Scope {
        instruments: &instruments,
        bounds: bounds(&input),
    };
    let bytes = wire(&input);
    let snapshot = manifest(&input, &scope, &bytes);
    let cancel = CancellationToken::new();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        decode(&snapshot, limits(MAX, MAX * 3), &cancel, |_| {
            cancel.cancel();
            std::future::pending::<Result<Vec<u8>, JobError>>()
        }),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().code, "frozen_input_cancelled");
    let input = Arc::new(input);
    let weak = Arc::downgrade(&input);
    let calls = AtomicUsize::new(0);
    let result = encode(input, limits(1, 1024), &CancellationToken::new(), |_, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(()))
    })
    .await;
    assert!(result.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(weak.upgrade().is_none());
}

#[path = "../../../db/tests/resistance_manifest_support/mod.rs"]
mod storage_fixture;

fn manual_identity(job: &manual::Job, scope: &Scope<'_>) -> Value {
    bind_identity(&json!({"version":1,"ownerId":job.study.owner_id,"studyId":job.study.id,
        "specHash":storage::checksum(&serde_json::to_vec(&job.study.spec).unwrap()),"codec":"framed-cbor-1","checkpointVersion":1}),scope).unwrap()
}
#[tokio::test(flavor = "current_thread")]
#[ignore = "Requires private Unix-socket manifest PostgreSQL via TEST_DATABASE_URL"]
async fn private_database_native_roundtrip_and_committed_restore_never_reacquires() {
    storage_fixture::isolated(|pool|async move{
        let input=Arc::new(fixture(12));let instruments=[input.instruments[0].source.instrument.clone()];let scope=Scope{instruments:&instruments,bounds:bounds(&input)};
        let job=storage_fixture::manual_job(&pool,"api-resistance-manual").await;let manual_limits=manual::Limits::default();
        let owner=Owner::Manual{pool:&pool,job:&job,limits:&manual_limits};let identity=manual_identity(&job,&scope);let cancel=CancellationToken::new();
        let snapshot=persist(owner,&identity,&scope,input.clone(),MAX,&cancel).await.unwrap();
        assert_eq!(load(owner,&identity,&scope,MAX,&cancel).await.unwrap(),*input);
        assert_eq!(persist(owner,&identity,&scope,input.clone(),MAX,&cancel).await.unwrap(),snapshot);
        assert_eq!(*acquire_or_load(owner,&identity,&scope,"http://127.0.0.1:1","unused",MAX,&cancel).await.unwrap(),*input);
        for field in ["sha256","sourcesSha256","scopeSha256"] {
            sqlx::query("update manual_runtime_artifacts set snapshot_manifest=jsonb_set(snapshot_manifest,array[$2],to_jsonb($3::text)) where study_id=$1")
                .bind(job.study.id).bind(field).bind("0".repeat(64)).execute(&pool).await.unwrap();
            assert!(load(owner,&identity,&scope,MAX,&cancel).await.is_err());
            sqlx::query("update manual_runtime_artifacts set snapshot_manifest=$2 where study_id=$1").bind(job.study.id).bind(serde_json::to_value(&snapshot).unwrap()).execute(&pool).await.unwrap();
        }
        let failed=storage_fixture::manual_job(&pool,"api-resistance-failed").await;
        let owner=Owner::Manual{pool:&pool,job:&failed,limits:&manual_limits};let identity=manual_identity(&failed,&scope);
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let url=format!("http://{}",listener.local_addr().unwrap());drop(listener);
        assert!(acquire_or_load(owner,&identity,&scope,&url,"unused",MAX,&cancel).await.is_err());
        assert!(manual::resistance::load_manifest(&pool,&failed,&identity,scope.bounds.observation_cutoff,MAX*3).await.unwrap().is_none());

        let chain=storage_fixture::chain_job(&pool,"api-resistance-continuous").await;
        let mut continuous=(*input).clone();continuous.instruments[0].source.observation_cutoff=chain.observation_cutoff;
        let continuous=Arc::new(continuous);let mut bounds=scope.bounds;bounds.observation_cutoff=chain.observation_cutoff;
        let scope=Scope{instruments:&instruments,bounds};let admission=Default::default();
        let owner=Owner::Continuous{pool:&pool,job:&chain,max_runtime_bytes:128*1024*1024,max_database_bytes:512*1024*1024,admission:&admission};
        let identity=bind_identity(&super::super::identity(&chain),&scope).unwrap();
        persist(owner,&identity,&scope,continuous.clone(),MAX,&cancel).await.unwrap();
        assert_eq!(load(owner,&identity,&scope,MAX,&cancel).await.unwrap(),*continuous);
        assert_eq!(*acquire_or_load(owner,&identity,&scope,"http://127.0.0.1:1","unused",MAX,&cancel).await.unwrap(),*continuous);
    }).await;
}
