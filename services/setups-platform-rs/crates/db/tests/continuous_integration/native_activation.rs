use super::*;

async fn snapshot(pool: &PgPool) -> Value {
    sqlx::query_scalar("select jsonb_build_object('profiles',(select jsonb_agg(to_jsonb(p)-'native_activation' order by id) from adaptive_profiles p),'generations',(select jsonb_agg(to_jsonb(g) order by id) from continuous_generations g),'slots',(select jsonb_agg(to_jsonb(s) order by id) from continuous_slots s),'lane',(select to_jsonb(w) from adaptive_live_warmup_lane w where id=1),'refs',(select jsonb_agg(to_jsonb(r)) from resistance_live_references r),'bodies',(select count(*) from resistance_live_states),'checkpoints',(select jsonb_agg(to_jsonb(c)) from adaptive_live_checkpoints c))")
        .fetch_one(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires explicit private socket/loopback TEST_DATABASE_URL ending _test with CREATEDB"]
async fn native_activation_migration_upgrade_validation_and_projection_compatibility() {
    isolated(|pool|async move {
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        // Build an actual pre-0038 schema in this disposable database only.
        // No epoch has been admitted or written before removing the extension.
        sqlx::raw_sql("alter table adaptive_profiles drop constraint adaptive_profiles_native_activation_v1;alter table adaptive_profiles drop column native_activation;drop function adaptive_native_activation_valid_v1(jsonb,text,bigint);delete from kysely_migration where name='0038_native_activation_authority.sql';")
            .execute(&pool).await.unwrap();
        let legacy=accepted(&pool).await;
        let slot=configured(&pool,OWNER,"resistance_short").await;
        let generation=generation(&pool,OWNER,"resistance_short",slot,"completed").await;
        // Schema-only native-family row, never claimed or treated as science.
        sqlx::query("update continuous_generations set accepted=true,result=$2 where id=$1")
            .bind(generation).bind(json!({"format":"resistance-continuous-v1"})).execute(&pool).await.unwrap();
        sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,accepted_generation_id,control_revision) select id,owner_id,algorithm_id,min_setups_per_day,$2,3 from continuous_slots where id=$1")
            .bind(slot).bind(generation).execute(&pool).await.unwrap();
        let before=snapshot(&pool).await;
        let listed=db::profiles::list(&pool,OWNER,None,0,50).await.unwrap();
        let detail=db::profiles::detail(&pool,OWNER,legacy.slot_id).await.unwrap();
        let applied=setups_db::migrate::ensure_migrations(&pool).await.unwrap();assert!(applied.starts_with("1 applied,"));
        assert_eq!(snapshot(&pool).await,before,"migration must not backfill or mutate existing controller/native facts");
        assert_eq!(db::profiles::list(&pool,OWNER,None,0,50).await.unwrap(),listed);
        assert_eq!(db::profiles::detail(&pool,OWNER,legacy.slot_id).await.unwrap(),detail);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles where native_activation is not null").fetch_one(&pool).await.unwrap(),0);
        assert!(setups_db::migrate::ensure_migrations(&pool).await.unwrap().starts_with("0 applied,"));
        assert_eq!(snapshot(&pool).await,before,"startup/migration replay must remain read-only for existing state");
        let valid=json!({"version":1,"epochRevision":3,"admissionCloseUnix":600,"publicationFloorCloseUnix":660});
        let mut invalid=vec![Value::Null,json!(true),json!(17),json!("epoch"),json!([]),json!({}),json!({"unknown":"x".repeat(2100)})];
        for field in ["version","epochRevision","admissionCloseUnix","publicationFloorCloseUnix"] {
            let mut missing=valid.clone();missing.as_object_mut().unwrap().remove(field);invalid.push(missing);
            for value in [Value::Null,json!("1"),json!(-1),json!(1.5),serde_json::from_str("9223372036854775808").unwrap()] {
                let mut epoch=valid.clone();epoch[field]=value;invalid.push(epoch);
            }
        }
        for (field,value) in [("version",0),("version",2),("epochRevision",0),("epochRevision",4),("admissionCloseUnix",601),("publicationFloorCloseUnix",540),("publicationFloorCloseUnix",661)] {
            let mut epoch=valid.clone();epoch[field]=json!(value);invalid.push(epoch);
        }
        let mut extra=valid.clone();extra["extra"]=json!(true);invalid.push(extra);
        let count=invalid.len();
        for epoch in invalid {
            let valid:bool=sqlx::query_scalar("select adaptive_native_activation_valid_v1($1,'resistance_short',3)").bind(&epoch).fetch_one(&pool).await.unwrap();assert!(!valid,"must be false, not SQL UNKNOWN: {epoch}");
            let error=sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1").bind(slot).bind(&epoch).execute(&pool).await.unwrap_err();
            assert_eq!(error.as_database_error().and_then(|e|e.code()).as_deref(),Some("23514"),"invalid record must fail CHECK, not cast overflow");
        }
        // Direct record fixtures validate the schema only. The command cut
        // stays false; no future admission/mutator is enabled for these tests.
        for epoch in [json!({"version":1,"epochRevision":1,"admissionCloseUnix":0,"publicationFloorCloseUnix":0}),valid.clone(),json!({"version":1,"epochRevision":3,"admissionCloseUnix":i64::MAX/60*60,"publicationFloorCloseUnix":i64::MAX/60*60})] {
            sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1").bind(slot).bind(epoch).execute(&pool).await.unwrap();
        }
        let error=sqlx::query("update adaptive_profiles set native_activation=$2 where id=$1").bind(legacy.slot_id).bind(&valid).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().and_then(|e|e.code()).as_deref(),Some("23514"));
        sqlx::query("update adaptive_profiles set native_activation=$2,control_revision=4 where id=$1").bind(slot).bind(&valid).execute(&pool).await.unwrap();
        let error=sqlx::query("update adaptive_profiles set control_revision=2 where id=$1").bind(slot).execute(&pool).await.unwrap_err();assert_eq!(error.as_database_error().and_then(|e|e.code()).as_deref(),Some("23514"));
        assert_eq!(db::profiles::detail(&pool,OWNER,slot).await.unwrap().unwrap()["controlRevision"],json!(4));
        assert_eq!(sqlx::query_scalar::<_,Value>("select native_activation from adaptive_profiles where id=$1").bind(slot).fetch_one(&pool).await.unwrap(),valid);
        println!("NATIVE_ACTIVATION_MIGRATION {}",json!({"invalid_cases":count,"constraint_sqlstate":"23514","nullable_no_backfill":true,"projection_unchanged":true,"replay_noop":true,"cut_ready":db::profiles::native_activation::AUTHORITY_CUT_READY}));
    }).await;
}
