//! Read-only native saved-result projections. No optimizer, current profile,
//! replay, archive, or market-data ownership is acquired by a history request.
use super::{DbError, PgPool, RecommendedPair, Row, StudyRecord, Value, recommended_pair};

pub(super) const ID: &str = setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID;
pub(super) const VERSION: &str = setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_VERSION;
pub(super) const FORMAT: &str = crate::continuous::recovery::resistance::FORMAT;

// Only this already-paged scalar reaches the API. Native progress has a
// versioned envelope; completed native search has objective_score, not score.
// A public native manual projection still uses the existing camelCase shape.
pub(super) const SUMMARY_SCORE_SQL: &str = r#"
    case when page.algorithm_id=$8 and page.origin='continuous' then
      case when page.spec->>'algorithmVersion'=$9 then
        case when page.status in ('queued','running','pausing','paused','cancel_requested') then
          case when page.progress->>'format'=$10
            and jsonb_typeof(page.progress#>'{native,best_score}')='number'
            then case when abs((page.progress#>>'{native,best_score}')::numeric)<=1.7976931348623157e308
              then page.progress#>>'{native,best_score}' end end
        else case when page.result->>'format'=$10
            and jsonb_typeof(page.result#>'{best,objective_score}')='number'
            then case when abs((page.result#>>'{best,objective_score}')::numeric)<=1.7976931348623157e308
              then page.result#>>'{best,objective_score}' end end
        end
      end
    else case when page.status in ('queued','running','pausing','paused','cancel_requested')
      then page.progress->>'bestScore' else page.result#>>'{best,score}' end
    end
"#;

// Equality of the complete winner stays inside PostgreSQL. Only the original
// generation's compact choice crosses the wire, capped at 4 KiB per request.
const DETAIL_SQL: &str = r#"
    select g.accepted,
      g.spec=$4 and s.spec=$4 and g.algorithm_id=$5 and s.algorithm_id=$5
      and g.slot_id=$6 and s.continuous_slot_id=g.slot_id
      and g.result->>'format'=$7 and s.result->>'format'=$7
      and g.result->>'studyHash'=$8 and s.result->>'studyHash'=$8
      and g.result->>'inputHash'=$9 and s.result->>'inputHash'=$9
      and s.result#>>'{best,trial,candidate_id}'=$10
      and s.result#>>'{best,research_hash}'=$11
      and g.result#>'{analytics,winner}'=s.result->'best'
      and g.result#>>'{analytics,origin,studyHash}'=$8
      and g.result#>>'{analytics,origin,inputHash}'=$9
      and g.result#>>'{analytics,origin,candidateId}'=$10
      and g.result#>>'{analytics,origin,researchHash}'=$11
      and g.result#>>'{analytics,origin,algorithmId}'=$5
      and g.result#>>'{analytics,origin,algorithmVersion}'=$12
      and g.result#>'{analytics,origin,version}'='1'::jsonb
      and g.result#>'{analytics,origin,params}'=s.result#>'{best,trial,params}'
      and g.result#>'{analytics,gatePassed}'=to_jsonb(g.accepted) as same_source,
      case when octet_length((g.result#>'{analytics,winner,recommendation}')::text)<=4096
        then jsonb_build_object('selectedCell',g.result#>'{analytics,winner,recommendation}')
        end as selection
    from continuous_generations g
    join optimization_studies s on s.id=g.study_id and s.owner_id=g.owner_id
      and s.continuous_generation_id=g.id
    where g.id=$1 and g.study_id=$2 and g.owner_id=$3 and g.status='completed'
"#;

fn invalid() -> DbError {
    DbError::Json("recommended_pair_frozen_source_mismatch".into())
}

fn hash(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
}

struct Binding<'a> {
    generation: i64,
    slot: i64,
    study_hash: &'a str,
    input_hash: &'a str,
    candidate: &'a str,
    research_hash: &'a str,
}

fn binding(study: &StudyRecord) -> Result<Option<Binding<'_>>, DbError> {
    // Unknown historical versions remain readable, but are never interpreted
    // as the current native format or silently routed through legacy best.
    if study.spec["algorithmVersion"] != VERSION {
        return Ok(None);
    }
    let Some(result) = study.result.as_ref() else {
        return Ok(None);
    };
    if study.origin != "continuous"
        || study.spec["algorithmId"] != ID
        || study.spec["direction"] != "short"
        || result["format"] != FORMAT
    {
        return Err(invalid());
    }
    let Some(best) = result.get("best") else {
        return Err(invalid());
    };
    if best.is_null() {
        return Ok(None);
    }
    Ok(Some(Binding {
        generation: study
            .continuous_generation_id
            .filter(|v| *v > 0)
            .ok_or_else(invalid)?,
        slot: study
            .continuous_slot_id
            .filter(|v| *v > 0)
            .ok_or_else(invalid)?,
        study_hash: hash(&result["studyHash"]).ok_or_else(invalid)?,
        input_hash: hash(&result["inputHash"]).ok_or_else(invalid)?,
        candidate: hash(&best["trial"]["candidate_id"]).ok_or_else(invalid)?,
        research_hash: hash(&best["research_hash"]).ok_or_else(invalid)?,
    }))
}

fn project(
    selection: &Value,
    spec: &Value,
    same_source: Option<bool>,
    accepted: Option<bool>,
) -> Result<Option<RecommendedPair>, DbError> {
    if same_source != Some(true) {
        return Err(invalid());
    }
    let mut pair = recommended_pair(selection, spec)?;
    if let Some(pair) = &mut pair {
        pair.adaptive_accepted = accepted;
    }
    Ok(pair)
}

pub(super) async fn get_pair(
    pool: &PgPool,
    study: &StudyRecord,
) -> Result<Option<RecommendedPair>, DbError> {
    let Some(expected) = binding(study)? else {
        return Ok(None);
    };
    let row = sqlx::query(DETAIL_SQL)
        .bind(expected.generation)
        .bind(study.id)
        .bind(&study.owner_id)
        .bind(&study.spec)
        .bind(ID)
        .bind(expected.slot)
        .bind(FORMAT)
        .bind(expected.study_hash)
        .bind(expected.input_hash)
        .bind(expected.candidate)
        .bind(expected.research_hash)
        .bind(VERSION)
        .fetch_optional(pool)
        .await?;
    let Some(row) = row else { return Ok(None) }; // Post-chain has not finalized.
    let same_source = row.try_get("same_source")?;
    if same_source != Some(true) {
        return Err(invalid());
    }
    let selection: Option<Value> = row.try_get("selection")?;
    let selection =
        selection.ok_or_else(|| DbError::Json("native_recommended_pair_resource_limit".into()))?;
    project(
        &selection,
        &study.spec,
        same_source,
        row.try_get("accepted")?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> StudyRecord {
        let at = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let params = serde_json::to_value(setups_domain::ResistanceShortParams::default()).unwrap();
        StudyRecord {
            id: 21,
            status: "completed".into(),
            spec: json!({"algorithmId":ID,"algorithmVersion":VERSION,"direction":"short","trendMode":"blend"}),
            progress: json!({}),
            result: Some(
                json!({"format":FORMAT,"studyHash":"a".repeat(64),"inputHash":"b".repeat(64),
                "best":{"trial":{"candidate_id":"c".repeat(64),"params":params},"research_hash":"d".repeat(64),
                    "objective_score":0.71,"recommendation":{"tpPct":20,"slPct":6,"rawR":-0.2,"meanR":99,"robustScore":88,"forecastR":0.8,"blendR":0.5}}}),
            ),
            error: None,
            created_at: at,
            updated_at: at,
            events: json!([]),
            origin: "continuous".into(),
            owner_id: "fixture-owner".into(),
            continuous_generation_id: Some(31),
            continuous_slot_id: Some(7),
            manual_control: None,
        }
    }

    #[test]
    fn native_readside_binds_original_generation_hashes_and_candidate() {
        let study = fixture();
        let expected = binding(&study).unwrap().unwrap();
        assert_eq!((expected.generation, expected.slot), (31, 7));
        assert_eq!(expected.study_hash, "a".repeat(64));
        assert_eq!(expected.candidate, "c".repeat(64));
        for field in ["studyHash", "inputHash"] {
            let mut changed = study.clone();
            changed.result.as_mut().unwrap()[field] = json!("missing");
            assert!(binding(&changed).is_err());
        }
        let mut changed = study.clone();
        changed.continuous_slot_id = None;
        assert!(binding(&changed).is_err());
    }

    #[test]
    fn native_readside_has_no_winner_or_unknown_version_fallback() {
        let mut study = fixture();
        study.result.as_mut().unwrap()["best"] = Value::Null;
        assert!(binding(&study).unwrap().is_none());
        study = fixture();
        study.spec["algorithmVersion"] = json!("future-unavailable");
        assert!(binding(&study).unwrap().is_none());
        study = fixture();
        study.result.as_mut().unwrap()["format"] = json!("legacy");
        assert!(binding(&study).is_err());
    }

    #[test]
    fn native_readside_selected_pair_never_uses_matrix_mean_robust_or_forecast_max() {
        let study = fixture();
        let selection =
            json!({"selectedCell":study.result.as_ref().unwrap()["best"]["recommendation"]});
        let before = selection.clone();
        let pair = project(&selection, &study.spec, Some(true), Some(true))
            .unwrap()
            .unwrap();
        assert_eq!((pair.tp_pct, pair.sl_pct, pair.mean_r), (20.0, 6.0, -0.2));
        assert_eq!(
            (pair.forecast_r, pair.decision_r, pair.adaptive_accepted),
            (Some(0.8), Some(0.5), Some(true))
        );
        assert_eq!(selection, before);
        assert!(project(&selection, &study.spec, Some(false), Some(true)).is_err());
        assert!(project(&selection, &study.spec, None, Some(true)).is_err());
        assert!(
            project(
                &json!({"selectedCell":null}),
                &study.spec,
                Some(true),
                Some(false)
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn native_readside_preserves_mode_and_unavailable_metrics() {
        for (mode, expected) in [("mean", Some(-0.2)), ("forecast", None), ("blend", None)] {
            let pair = project(
                &json!({"selectedCell":{"tpPct":20,"slPct":6,"rawR":-0.2}}),
                &json!({"trendMode":mode}),
                Some(true),
                Some(false),
            )
            .unwrap()
            .unwrap();
            assert_eq!(pair.decision_r, expected);
            assert_eq!(pair.forecast_r, None);
            assert_eq!(pair.adaptive_accepted, Some(false));
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL ending in _test; SELECT-only fixtures"]
    async fn native_readside_sql_exact_generation_and_complete_winner_binding() {
        let url = std::env::var("TEST_DATABASE_URL").expect("isolated TEST_DATABASE_URL");
        assert!(url.split('?').next().unwrap().ends_with("_test"));
        let pool = PgPool::connect(&url).await.unwrap();
        let study = fixture();
        let result = study.result.as_ref().unwrap();
        let generation = json!({"id":31,"study_id":21,"slot_id":7,"owner_id":study.owner_id,"algorithm_id":ID,
            "status":"completed","accepted":true,"spec":study.spec,"result":{"format":FORMAT,
                "studyHash":result["studyHash"],"inputHash":result["inputHash"],
                "analytics":{"winner":result["best"],"gatePassed":true,"origin":{"version":1,
                    "studyHash":result["studyHash"],"inputHash":result["inputHash"],
                    "candidateId":result["best"]["trial"]["candidate_id"],"researchHash":result["best"]["research_hash"],
                    "params":result["best"]["trial"]["params"],"algorithmId":ID,"algorithmVersion":VERSION}}}});
        let search = json!({"id":21,"owner_id":study.owner_id,"algorithm_id":ID,"continuous_generation_id":31,
            "continuous_slot_id":7,"spec":study.spec,"result":result});
        // CTEs shadow application tables. This validates the production SELECT
        // without migrations, table writes, profiles, or current slot pointers.
        let sql = format!(
            "with continuous_generations as (select * from jsonb_to_record($13::jsonb) as g(id bigint,study_id bigint,slot_id bigint,owner_id text,algorithm_id text,status text,accepted boolean,spec jsonb,result jsonb)), optimization_studies as (select * from jsonb_to_record($14::jsonb) as s(id bigint,owner_id text,algorithm_id text,continuous_generation_id bigint,continuous_slot_id bigint,spec jsonb,result jsonb)) {DETAIL_SQL}"
        );
        let expected = binding(&study).unwrap().unwrap();
        for case in 0..10 {
            let mut g = generation.clone();
            let mut s = search.clone();
            match case {
                1 => g["result"]["analytics"]["winner"]["objective_score"] = json!(999),
                2 => g["result"]["analytics"]["origin"]["inputHash"] = json!("f".repeat(64)),
                3 => g["spec"]["seed"] = json!(7),
                4 => g["owner_id"] = json!("different-owner"),
                5 => g["id"] = json!(32),
                6 => g["status"] = json!("running"),
                7 => s["continuous_slot_id"] = json!(8),
                8 => g["result"]["analytics"]["origin"]["params"] = json!({}),
                9 => {
                    g["result"]["analytics"]["winner"]["recommendation"]["padding"] =
                        json!("x".repeat(4097))
                }
                _ => {}
            }
            // Case 9 keeps source equality but proves the wire budget guard.
            if case == 9 {
                s["result"]["best"] = g["result"]["analytics"]["winner"].clone();
            }
            let row = sqlx::query(&sql)
                .bind(expected.generation)
                .bind(study.id)
                .bind(&study.owner_id)
                .bind(&study.spec)
                .bind(ID)
                .bind(expected.slot)
                .bind(FORMAT)
                .bind(expected.study_hash)
                .bind(expected.input_hash)
                .bind(expected.candidate)
                .bind(expected.research_hash)
                .bind(VERSION)
                .bind(g)
                .bind(s)
                .fetch_optional(&pool)
                .await
                .unwrap();
            if [4, 5, 6].contains(&case) {
                assert!(row.is_none(), "case {case}");
                continue;
            }
            let row = row.unwrap();
            let same_source: Option<bool> = row.try_get("same_source").unwrap();
            let selection: Option<Value> = row.try_get("selection").unwrap();
            if case == 9 {
                assert_eq!(same_source, Some(true));
                assert!(selection.is_none());
            } else if case == 0 {
                let pair = project(
                    &selection.unwrap(),
                    &study.spec,
                    same_source,
                    row.try_get("accepted").unwrap(),
                )
                .unwrap()
                .unwrap();
                assert_eq!((pair.tp_pct, pair.sl_pct, pair.mean_r), (20.0, 6.0, -0.2));
                assert_eq!(pair.decision_r, Some(0.5));
            } else {
                assert_ne!(same_source, Some(true), "case {case}");
            }
        }
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated TEST_DATABASE_URL ending in _test; SELECT-only fixtures"]
    async fn native_readside_sql_compact_score_uses_only_saved_objective() {
        let url = std::env::var("TEST_DATABASE_URL").expect("isolated TEST_DATABASE_URL");
        assert!(url.split('?').next().unwrap().ends_with("_test"));
        let pool = PgPool::connect(&url).await.unwrap();
        let sql = format!(
            "select ({SUMMARY_SCORE_SQL})::double precision as score from (select $1::text algorithm_id,$2::jsonb spec,$3::text status,$4::jsonb progress,$5::jsonb result,$6::text origin,$7::text unused) page"
        );
        for (algorithm, origin, status, version, progress, result, expected) in [
            (
                ID,
                "continuous",
                "completed",
                VERSION,
                json!({}),
                json!({"format":FORMAT,"best":{"score":77}}),
                None,
            ),
            (
                ID,
                "continuous",
                "completed",
                VERSION,
                json!({}),
                json!({"format":FORMAT,"best":{"objective_score":"invalid"}}),
                None,
            ),
            (
                ID,
                "continuous",
                "running",
                VERSION,
                json!({"bestScore":99}),
                Value::Null,
                None,
            ),
            (
                ID,
                "continuous",
                "completed",
                VERSION,
                json!({"bestScore":99}),
                json!({"format":FORMAT,"best":{"objective_score":-0.125,"score":77}}),
                Some(-0.125),
            ),
            (
                ID,
                "continuous",
                "running",
                VERSION,
                json!({"format":FORMAT,"native":{"best_score":0},"bestScore":99}),
                Value::Null,
                Some(0.0),
            ),
            (
                ID,
                "continuous",
                "failed",
                VERSION,
                json!({"bestScore":99}),
                Value::Null,
                None,
            ),
            (
                ID,
                "continuous",
                "completed",
                VERSION,
                json!({}),
                json!({"format":FORMAT,"best":null}),
                None,
            ),
            (
                ID,
                "continuous",
                "completed",
                "future",
                json!({}),
                json!({"format":FORMAT,"best":{"objective_score":1}}),
                None,
            ),
            (
                ID,
                "manual",
                "completed",
                VERSION,
                json!({}),
                json!({"best":{"score":0.25,"objective_score":99}}),
                Some(0.25),
            ),
            (
                "price_volume_spike",
                "manual",
                "completed",
                "legacy",
                json!({}),
                json!({"best":{"score":0.5,"objective_score":99}}),
                Some(0.5),
            ),
        ] {
            let actual: Option<f64> = sqlx::query_scalar(&sql)
                .bind(algorithm)
                .bind(json!({"algorithmVersion":version}))
                .bind(status)
                .bind(progress)
                .bind(result)
                .bind(origin)
                .bind("unused")
                .bind(ID)
                .bind(VERSION)
                .bind(FORMAT)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(actual, expected, "{algorithm}/{origin}/{status}/{version}");
        }
        pool.close().await;
    }
}
