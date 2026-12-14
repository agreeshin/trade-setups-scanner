use serde_json::json;
use sqlx::PgPool;

pub async fn seed_numeric(pool: &PgPool, start: i64, params: setups_domain::AlgorithmParams) -> i64 {
    let id = params.algorithm_id();
    let version = params.algorithm_version();
    let mut params = json!(params);
    params["baselineLongDays"] = json!(1);
    params["baselineShortDays"] = json!(1);
    let analytics = json!({"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":1,"priceChangePct":null});
    let spec = json!({"algorithmId":id,"algorithmVersion":version,"algorithmParams":params,"analyticsParams":analytics,
        "instruments":[{"exchange":"fixture","category":"linear","symbol":"FIX"}],"fromUnix":start-86400*7,"toUnix":start-60,"direction":"short","seed":7,"tpLevels":[10.0],"slLevels":[10.0],"minClosedPerCell":1});
    let result = json!({"best":{"score":1.0,"partial":false,"params":params,"analytics":{"clusterEnabled":false,"clusterGapMinutes":null,"timeShiftMinutes":1,"priceChangePct":null,"setupMaturity":null,"horizonMinutes":10080},
        "matrix":[{"tpPct":10.0,"slPct":10.0,"riskExpectancy":1.0,"avgMovePct":10.0,"closedCount":1,"tpCount":1,"slCount":0,"unclosedCount":0,"noDataCount":0,"priceChangeFilteredCount":0}],
        "provenance":{"optimizerVersion":"plan-a-3","seed":7,"snapshotHash":"immutable-fixture","capturedAt":"2026-11-20T00:00:00Z"},"conclusions":[],
        "support":{"score":1.0,"setupCount":1,"selectedSetupCount":1,"evaluatedMinutes":1000,"warmupMinutes":1440},"trialIndex":0}});
    sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,result,execution_started_at) values($1,'completed',$2,'{}',$3,to_timestamp($4)) returning id")
        .bind(id).bind(spec).bind(result).bind(start as f64).fetch_one(pool).await.unwrap()
}
