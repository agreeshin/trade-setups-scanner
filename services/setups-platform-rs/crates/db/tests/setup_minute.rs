use setups_db::runs::{push_live_selection, LiveSetupFilter};
use sqlx::{Connection, PgConnection, QueryBuilder};

#[tokio::test]
#[ignore = "pg_virtualenv cargo test -p setups-db --test setup_minute -- --ignored"]
async fn minute_winners_use_forecast_then_history_order() {
    let mut db = PgConnection::connect_with(&sqlx::postgres::PgConnectOptions::new())
        .await
        .unwrap();
    sqlx::query(
        "create temp table live_setups as select id, 'exchange'::text exchange_code,
        'linear'::text category, symbol, to_timestamp(t) close_time, algorithm_id,
        case when r is not null then jsonb_build_object('expectancy', jsonb_build_object(
        'forecastR', jsonb_build_object('status','available','value',r))) end recommendation
        from (values (1,'A',60,'x',0.8),(2,'A',119,'y',0.2),(3,'A',120,'x',null),
        (4,'A',120,'x',null),(5,'B',60,'x',-1),(6,'B',60,'x',null),(7,'A',60,'x',0.8))
        v(id,symbol,t,algorithm_id,r)",
    )
    .execute(&mut db)
    .await
    .unwrap();
    for (enabled, snapshot, algorithm, expected) in [
        (false, 6, None, vec![1, 2, 3, 4, 5, 6]),
        (true, 6, None, vec![1, 4, 5]),
        (true, 7, None, vec![4, 5, 7]),
        (true, 7, Some("y"), vec![2]),
    ] {
        let mut query = QueryBuilder::new("select id from live_setups where true");
        let filter = LiveSetupFilter {
            one_per_instrument_minute: enabled,
            algorithm_id: algorithm.map(str::to_owned),
            ..Default::default()
        };
        push_live_selection(&mut query, &filter, Some(snapshot));
        let ids = query
            .push(" order by id")
            .build_query_scalar::<i32>()
            .fetch_all(&mut db)
            .await
            .unwrap();
        assert_eq!(ids, expected);
    }
}
