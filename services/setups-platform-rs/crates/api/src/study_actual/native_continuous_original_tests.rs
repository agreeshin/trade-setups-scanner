//! Unexecuted presentation/refresh-boundary regressions. Real SQL, timezone,
//! persisted assets and HTTP/PNG acceptance remain in the sole execution lane.
use super::*;

#[test]
fn original_only_envelope_never_enables_actual_or_rewrites_an_existing_actual_report() {
    let row = json!({"study_id":7,"job_id":"saved-job","revision":3,"status":"completed","source_identity":"saved",
        "execution_started_at":"1970-01-01T00:00:00Z","sourceFacts":{"researchPeriodEndUnix":172800},
        "observed_through_unix":259200,"totals":{"total":1,"meanR":0.5},"report":{"saved":"unchanged"}});
    let before = serde_json::to_vec(&row).unwrap();
    let value = envelope(7, Some(&row));
    assert_eq!(
        value["eligibility"],
        json!({"eligible":false,"reason":"study_actual_native_refresh_unsupported"})
    );
    assert_eq!(value["report"], row["report"]);
    assert_eq!(value["revision"], 3);
    assert_eq!(serde_json::to_vec(&row).unwrap(), before);
    let absent = envelope(7, None);
    assert_eq!(absent["status"], "not_calculated");
    assert!(absent["report"].is_null());
}

#[test]
fn original_empty_display_is_distinct_from_unavailable_and_carries_only_observed_support() {
    use super::super::super::display::*;
    let valid = DisplaySource {
        availability: DisplayAvailability::Available,
        fidelity: "native_original".into(),
        source_identity: Some("key:hash".into()),
        complete: true,
        reason: None,
        raw_replay_available: false,
    };
    let display = StudyDisplay {
        time_zone: "UTC".into(),
        start_day_unix: 172800,
        daily: vec![],
        historical: valid,
        actual: DisplaySource {
            availability: DisplayAvailability::Unavailable {
                reason: "post_study_not_included".into(),
            },
            fidelity: "unavailable".into(),
            source_identity: None,
            complete: false,
            reason: Some("post_study_not_included".into()),
            raw_replay_available: false,
        },
    };
    let wire = serde_json::to_value(display).unwrap();
    assert_eq!(wire["historical"]["availability"]["status"], "available");
    assert_eq!(wire["daily"], json!([]));
    assert_eq!(wire["actual"]["availability"]["status"], "unavailable");
}

#[tokio::test]
#[ignore = "requires isolated migrated TEST_DATABASE_URL; not executed in source-only lane"]
async fn original_local_calendar_uses_existing_iana_day_function_across_dst() {
    let url = std::env::var("TEST_DATABASE_URL").expect("isolated migrated test database required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    for (zone, first, last, hours) in [
        ("UTC", "2026-03-29", "2026-03-30", 24i64),
        ("Europe/Berlin", "2026-03-29", "2026-03-30", 23),
        ("Europe/Berlin", "2026-10-25", "2026-10-26", 25),
        ("America/New_York", "2026-03-08", "2026-03-09", 23),
        ("America/New_York", "2026-11-01", "2026-11-02", 25),
    ] {
        let delta:i64=sqlx::query_scalar("select study_local_day_start($1,$3::text::date)-study_local_day_start($1,$2::text::date)")
            .bind(zone).bind(first).bind(last).fetch_one(&pool).await.unwrap();
        assert_eq!(delta, hours * 3600, "{zone} {first}");
    }
    assert!(matches!(
        reader::load(&pool, "nonexistent-test-owner", i64::MAX, "UTC")
            .await
            .unwrap(),
        Read::Unavailable {
            reason: reader::Reason::StudyNotFound,
            actual_row: None
        }
    ));
    pool.close().await;
}
