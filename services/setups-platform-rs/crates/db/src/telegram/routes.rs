use super::*;

const ALGORITHMS: [&str; 5] = ["price_volume_spike", "price_drop_volume_spike", "resistance_short", "triangles_bullish", "triangles_bearish"];

pub async fn settings(pool:&PgPool,owner:&str)->Result<Value,DbError>{
    Ok(sqlx::query_scalar(r#"select jsonb_build_object('channels',coalesce((select jsonb_agg((c-'isDefault')||jsonb_build_object('algorithmIds',array(select algorithm_id from telegram_routes where owner_id=$1 and c->>'id'=any(channel_ids) order by algorithm_id))) from telegram_registry, lateral jsonb_array_elements(channels) c where owner_id=$1),'[]'),
      'routes', (select jsonb_agg(jsonb_build_object('algorithmId',a,'channelIds',coalesce(r.channel_ids,'{}'),'mode',coalesce(r.mode,'immediate'))) from unnest($2::text[]) a left join telegram_routes r on r.owner_id=$1 and r.algorithm_id=a))"#)
        .bind(owner).bind(&ALGORITHMS[..]).fetch_one(pool).await?)
}

pub async fn set_route(pool:&PgPool,owner:&str,algorithm_id:&str,channel_ids:&[String],mode:&str)->Result<Value,DbError>{
    let mut tx=pool.begin().await?;
    lock_budget(&mut tx).await?;
    if !ALGORITHMS.contains(&algorithm_id)||!matches!(mode,"immediate"|"confirmed")||channel_ids.len()>128 ||
        sqlx::query_scalar::<_,i64>("select count(distinct c->>'id') from telegram_registry,lateral jsonb_array_elements(channels) c where owner_id=$1 and c->>'id'=any($2)").bind(owner).bind(channel_ids).fetch_one(&mut *tx).await?!=channel_ids.len() as i64 {
        return Err(DbError::Json("invalid_telegram_route".into()));
    }
    sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) values($1,$2,$3,$4) on conflict(owner_id,algorithm_id) do update set channel_ids=excluded.channel_ids,mode=excluded.mode")
        .bind(owner).bind(algorithm_id).bind(channel_ids).bind(mode).execute(&mut *tx).await?;
    cancel_removed(&mut tx,owner).await?;
    tx.commit().await?;
    settings(pool,owner).await
}

async fn cancel_removed(tx:&mut Transaction<'_,Postgres>,owner:&str)->Result<(),DbError>{
    sqlx::query("update telegram_delivery_outbox o set cancelled=true where owner_id=$1 and channel_id is not null and not exists(select from telegram_routes r where r.owner_id=o.owner_id and r.algorithm_id=o.algorithm_id and o.channel_id=any(r.channel_ids))").bind(owner).execute(&mut **tx).await?;
    cleanup(tx).await
}

pub async fn sync_channels(pool:&PgPool,owner:&str,channels:&Value)->Result<Value,DbError>{
    #[derive(Serialize,Deserialize)]
    #[serde(rename_all="camelCase",deny_unknown_fields)]
    struct Channel { id:String,name:String,telegram_title:String,masked_chat_id:String,topic_id:Option<i32>,status:String,is_default:bool }
    let items:Vec<Channel>=serde_json::from_value(channels.clone()).map_err(crate::json_error)?;
    if items.iter().any(|c| c.topic_id.is_some_and(|id| id <= 1 || c.is_default)) {
        return Err(DbError::Json("invalid_telegram_channels".into()));
    }
    let mut seen=std::collections::HashSet::new();
    if items.len()>128 || items.iter().filter(|c|c.is_default).count()>1 || items.iter().any(|c| !seen.insert(&c.id)||c.id.is_empty()||c.id.len()>128||c.name.is_empty()||c.name.chars().count()>128||c.telegram_title.chars().count()>256||c.masked_chat_id.len()>128||c.masked_chat_id.parse::<i64>().is_ok()||!matches!(c.status.as_str(),"ready"|"unknown"|"error")){
        return Err(DbError::Json("invalid_telegram_channels".into()));
    }
    let mut tx=pool.begin().await?;
    lock_budget(&mut tx).await?;
    let migrate:Option<bool>=sqlx::query_scalar("select migrate_default from telegram_registry where owner_id=$1 for update").bind(owner).fetch_optional(&mut *tx).await?;
    sqlx::query("insert into telegram_registry(owner_id,channels) values($1,$2) on conflict(owner_id) do update set channels=excluded.channels,migrate_default=false").bind(owner).bind(channels).execute(&mut *tx).await?;
    sqlx::query("update telegram_routes set channel_ids=array(select id from unnest(channel_ids) id where id in (select c->>'id' from jsonb_array_elements($2) c)) where owner_id=$1").bind(owner).bind(channels).execute(&mut *tx).await?;
    if migrate==Some(true) && let Some(default)=items.iter().find(|c|c.is_default){
        sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) select $1,a,array[$2::text],'immediate' from unnest($3::text[]) a on conflict do nothing").bind(owner).bind(&default.id).bind(&ALGORITHMS[..3]).execute(&mut *tx).await?;
    }
    cancel_removed(&mut tx,owner).await?;
    tx.commit().await?;
    settings(pool,owner).await
}

pub async fn deliveries(pool:&PgPool,owner:&str,setup_id:i64)->Result<Value,DbError>{
    Ok(sqlx::query_scalar("select jsonb_build_object('deliveries',coalesce(jsonb_agg(jsonb_build_object('channelId',channel_id,'name',name,'status',status) order by channel_id),'[]')) from telegram_outcomes where owner_id=$1 and setup_id=$2").bind(owner).bind(setup_id).fetch_one(pool).await?)
}
