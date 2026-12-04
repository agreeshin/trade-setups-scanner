use super::*;
use serde_json::json;

fn identity() -> Value {
    json!({"frozenInput":{"version":VERSION,"codec":CODEC,"kind":KIND}})
}
fn sample() -> ResistanceSnapshotManifest {
    ResistanceSnapshotManifest {
        version: VERSION,
        codec: CODEC.into(),
        kind: KIND.into(),
        chunks: 1,
        encoded_bytes: 8,
        sha256: checksum(b"snapshot"),
        scope_sha256: checksum(b"scope"),
        sources_sha256: checksum(b"sources"),
        snapshot_hash: "exact-acquisition".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
    }
}
#[test]
fn resistance_manifest_explicit_v2_roundtrip_and_v1_golden_remain_separate() {
    let m = sample();
    m.validate(8).unwrap();
    let value = serde_json::to_value(&m).unwrap();
    assert_eq!(
        serde_json::from_value::<ResistanceSnapshotManifest>(value.clone()).unwrap(),
        m
    );
    assert!(serde_json::from_value::<SnapshotManifest>(value).is_err());
    let legacy = SnapshotManifest {
        version: 1,
        codec: "framed-cbor-1".into(),
        chunks: 1,
        encoded_bytes: 8,
        sha256: checksum(b"snapshot"),
        snapshot_hash: "old".into(),
        captured_at: "now".into(),
    };
    legacy.validate(8).unwrap();
    assert_eq!(FORMAT_VERSION, 1);
    assert_eq!(
        serde_json::to_string(&legacy).unwrap(),
        format!(
            "{{\"version\":1,\"codec\":\"framed-cbor-1\",\"chunks\":1,\"encodedBytes\":8,\"sha256\":\"{}\",\"snapshotHash\":\"old\",\"capturedAt\":\"now\"}}",
            checksum(b"snapshot")
        )
    );
    let mut wrong = legacy.clone();
    wrong.version = 2;
    assert!(wrong.validate(8).is_err());
    let old = serde_json::to_value(&legacy).unwrap();
    assert!(serde_json::from_value::<ResistanceSnapshotManifest>(old.clone()).is_err());
    assert_eq!(
        recovery_manifest(&json!({"old":true}), old, 8).unwrap(),
        (1, 8)
    );
}
#[test]
fn resistance_manifest_kind_identity_counts_and_limits_fail_closed() {
    let original = serde_json::to_value(sample()).unwrap();
    for (field, bad) in [
        ("version", json!(1)),
        ("codec", json!("framed-cbor-1")),
        ("kind", json!("other")),
        ("chunks", json!(0)),
        ("encodedBytes", json!(0)),
        ("sha256", json!("A".repeat(64))),
        ("snapshotHash", json!("")),
        ("capturedAt", json!("")),
    ] {
        let mut value = original.clone();
        value[field] = bad;
        assert!(
            serde_json::from_value::<ResistanceSnapshotManifest>(value.clone())
                .unwrap()
                .validate(8)
                .is_err(),
            "{field}"
        );
        assert!(recovery_manifest(&identity(), value, 8).is_err(), "{field}");
    }
    assert!(sample().validate(7).is_err());
    for marker in [
        json!({}),
        json!({"frozenInput":{"version":2,"codec":CODEC,"kind":"other"}}),
        json!({"frozenInput":{"version":1,"codec":CODEC,"kind":KIND}}),
    ] {
        assert!(validate_identity(&marker).is_err());
        assert!(recovery_manifest(&marker, original.clone(), 8).is_err());
    }
    assert_eq!(recovery_manifest(&identity(), original, 8).unwrap(), (1, 8));
}
