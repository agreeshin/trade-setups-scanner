use super::*;
use setups_domain::telegram_chart::{
    self as chart, TelegramImageSettings,
};
use sqlx::Row;

pub async fn settings(pool:&PgPool,owner:&str)->Result<Value,DbError>{
    let rows=sqlx::query("select a as algorithm_id,coalesce(r.channel_ids,'{}') as channel_ids,coalesce(r.mode,'immediate') as mode,coalesce(r.image_expectancy,true) image_expectancy,coalesce(r.image_candles,false) image_candles,coalesce(r.timeframe_mode,'fixed') timeframe_mode,coalesce(r.timeframe,'1m') timeframe,r.timeframe_source,r.visible_indicators,coalesce(r.candle_count,260) candle_count,coalesce(r.delivery_mode,'wait') delivery_mode from unnest($2::text[]) a left join telegram_routes r on r.owner_id=$1 and r.algorithm_id=a order by a")
        .bind(owner).bind(&chart::TELEGRAM_ALGORITHMS[..]).fetch_all(pool).await?;
    let mut routes=Vec::with_capacity(rows.len());
    for row in rows {
        let algorithm_id:String=row.try_get("algorithm_id")?;
        let channel_ids:Vec<String>=row.try_get("channel_ids")?;
        let mode:String=row.try_get("mode")?;
        let image_expectancy:bool=row.try_get("image_expectancy")?;
        let image_candles:bool=row.try_get("image_candles")?;
        let timeframe_mode:String=row.try_get("timeframe_mode")?;
        let timeframe:String=row.try_get("timeframe")?;
        let timeframe_source:Option<String>=row.try_get("timeframe_source")?;
        let visible_indicators:Option<Vec<String>>=row.try_get("visible_indicators")?;
        let candle_count:i32=row.try_get("candle_count")?;
        let delivery_mode:String=row.try_get("delivery_mode")?;
        let descriptor=chart::algorithm_chart(&algorithm_id).ok_or_else(||DbError::Json("unknown_telegram_algorithm".into()))?;
        routes.push(json!({
            "algorithmId":algorithm_id,
            "channelIds":channel_ids,
            "mode":mode,
            "image":{
                "expectancy":image_expectancy,
                "candles":image_candles,
                "timeframeMode":timeframe_mode,
                "timeframe":timeframe,
                "timeframeSource":timeframe_source,
                "visibleIndicators":visible_indicators,
                "candleCount":candle_count,
                "deliveryMode":delivery_mode,
            },
            "availableIndicators":descriptor.indicators.iter().map(|indicator|json!({
                "id":indicator.id,"label":indicator.label,"canSourceTimeframe":indicator.can_source_timeframe
            })).collect::<Vec<_>>(),
        }));
    }
    let channels:Value=sqlx::query_scalar(r#"select coalesce(jsonb_agg((c-'isDefault')||jsonb_build_object('algorithmIds',array(select algorithm_id from telegram_routes where owner_id=$1 and c->>'id'=any(channel_ids) order by algorithm_id))),jsonb_build_array()) from telegram_registry, lateral jsonb_array_elements(channels) c where owner_id=$1"#)
        .bind(owner).fetch_one(pool).await?;
    Ok(json!({"channels":channels,"routes":routes}))
}

pub async fn image_settings(pool:&PgPool,owner:&str,algorithm_id:&str)->Result<TelegramImageSettings,DbError>{
    let row=sqlx::query("select image_expectancy,image_candles,timeframe_mode,timeframe,timeframe_source,visible_indicators,candle_count,delivery_mode from telegram_routes where owner_id=$1 and algorithm_id=$2")
        .bind(owner).bind(algorithm_id).fetch_optional(pool).await?;
    let Some(row)=row else{return Ok(TelegramImageSettings::default())};
    let timeframe_mode:String=row.try_get("timeframe_mode")?;
    let delivery_mode:String=row.try_get("delivery_mode")?;
    let settings=TelegramImageSettings{
        expectancy:row.try_get("image_expectancy")?,
        candles:row.try_get("image_candles")?,
        timeframe_mode:match timeframe_mode.as_str(){"fixed"=>chart::TimeframeMode::Fixed,"indicator"=>chart::TimeframeMode::Indicator,other=>return Err(DbError::Json(format!("invalid timeframe mode {other}")))},
        timeframe:row.try_get("timeframe")?,
        timeframe_source:row.try_get("timeframe_source")?,
        visible_indicators:row.try_get("visible_indicators")?,
        candle_count:u32::try_from(row.try_get::<i32,_>("candle_count")?).map_err(|_|DbError::Json("invalid candle count".into()))?,
        delivery_mode:match delivery_mode.as_str(){"wait"=>chart::DeliveryMode::Wait,"edit"=>chart::DeliveryMode::Edit,other=>return Err(DbError::Json(format!("invalid delivery mode {other}")))},
    };
    chart::validate_image_settings(algorithm_id,&settings).map_err(|error|DbError::Json(error.to_string()))?;
    Ok(settings)
}

pub async fn set_route(pool:&PgPool,owner:&str,algorithm_id:&str,channel_ids:&[String],mode:&str,image:&TelegramImageSettings)->Result<Value,DbError>{
    let mut tx=pool.begin().await?;
    lock_budget(&mut tx).await?;
    if !chart::TELEGRAM_ALGORITHMS.contains(&algorithm_id)||!matches!(mode,"immediate"|"confirmed")||channel_ids.len()>128 ||
        chart::validate_image_settings(algorithm_id,image).is_err() ||
        sqlx::query_scalar::<_,i64>("select count(distinct c->>'id') from telegram_registry,lateral jsonb_array_elements(channels) c where owner_id=$1 and c->>'id'=any($2)").bind(owner).bind(channel_ids).fetch_one(&mut *tx).await?!=channel_ids.len() as i64 {
        return Err(DbError::Json("invalid_telegram_route".into()));
    }
    let timeframe_source=if image.timeframe_mode==chart::TimeframeMode::Indicator{image.timeframe_source.as_deref()}else{None};
    sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode,image_expectancy,image_candles,timeframe_mode,timeframe,timeframe_source,visible_indicators,candle_count,delivery_mode) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) on conflict(owner_id,algorithm_id) do update set channel_ids=excluded.channel_ids,mode=excluded.mode,image_expectancy=excluded.image_expectancy,image_candles=excluded.image_candles,timeframe_mode=excluded.timeframe_mode,timeframe=excluded.timeframe,timeframe_source=excluded.timeframe_source,visible_indicators=excluded.visible_indicators,candle_count=excluded.candle_count,delivery_mode=excluded.delivery_mode")
        .bind(owner).bind(algorithm_id).bind(channel_ids).bind(mode)
        .bind(image.expectancy).bind(image.candles)
        .bind(match image.timeframe_mode{chart::TimeframeMode::Fixed=>"fixed",chart::TimeframeMode::Indicator=>"indicator"})
        .bind(&image.timeframe).bind(timeframe_source).bind(&image.visible_indicators)
        .bind(image.candle_count as i32)
        .bind(match image.delivery_mode{chart::DeliveryMode::Wait=>"wait",chart::DeliveryMode::Edit=>"edit"})
        .execute(&mut *tx).await?;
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
        sqlx::query("insert into telegram_routes(owner_id,algorithm_id,channel_ids,mode) select $1,a,array[$2::text],'immediate' from unnest($3::text[]) a on conflict do nothing").bind(owner).bind(&default.id).bind(&chart::TELEGRAM_ALGORITHMS[..]).execute(&mut *tx).await?;
    }
    cancel_removed(&mut tx,owner).await?;
    tx.commit().await?;
    settings(pool,owner).await
}

pub async fn deliveries(pool:&PgPool,owner:&str,setup_id:i64)->Result<Value,DbError>{
    Ok(sqlx::query_scalar("select jsonb_build_object('deliveries',coalesce(jsonb_agg(jsonb_build_object('channelId',channel_id,'name',name,'status',status) order by channel_id),'[]')) from telegram_outcomes where owner_id=$1 and setup_id=$2").bind(owner).bind(setup_id).fetch_one(pool).await?)
}
