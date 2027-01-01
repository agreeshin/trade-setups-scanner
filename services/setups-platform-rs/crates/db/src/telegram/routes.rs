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
        routes.push(route_value(&algorithm_id,None,None,&row,None)?);
    }
    // "Affected algorithms" of a channel include profile overrides, so the
    // registry shows and confirms deletions against every consumer.
    let channels:Value=sqlx::query_scalar(r#"select coalesce(jsonb_agg((c-'isDefault')||jsonb_build_object('algorithmIds',array(select distinct algorithm_id from (
                select r.algorithm_id from telegram_routes r where r.owner_id=$1 and c->>'id'=any(r.channel_ids)
                union select p.algorithm_id from profile_telegram_routes x join adaptive_profiles p on p.id=x.live_profile_id where x.owner_id=$1 and x.enabled and c->>'id'=any(x.channel_ids)
                union select f.algorithm_id from profile_telegram_routes x join fixed_live_profiles f on f.id=x.fixed_profile_id where x.owner_id=$1 and x.enabled and c->>'id'=any(x.channel_ids)
              ) s order by algorithm_id))),jsonb_build_array()) from telegram_registry, lateral jsonb_array_elements(channels) c where owner_id=$1"#)
        .bind(owner).fetch_one(pool).await?;
    let profile_routes=profile_routes(pool,owner).await?;
    Ok(json!({"channels":channels,"routes":routes,"profileRoutes":profile_routes}))
}

/// Every stored profile override with its profile identity. `kind` is the
/// profile kind (adaptive/manual/fixed), never the route storage branch.
pub async fn profile_routes(pool:&PgPool,owner:&str)->Result<Vec<Value>,DbError>{
    let rows=sqlx::query(r#"select 'live' scope,p.id profile_id,p.kind,p.algorithm_id,null::text label,r.channel_ids,r.mode,r.image_expectancy,r.image_candles,r.timeframe_mode,r.timeframe,r.timeframe_source,r.visible_indicators,r.candle_count,r.delivery_mode,r.enabled
        from profile_telegram_routes r join adaptive_profiles p on p.id=r.live_profile_id where r.owner_id=$1
        union all
        select 'fixed',f.id,'fixed',f.algorithm_id,f.label,r.channel_ids,r.mode,r.image_expectancy,r.image_candles,r.timeframe_mode,r.timeframe,r.timeframe_source,r.visible_indicators,r.candle_count,r.delivery_mode,r.enabled
        from profile_telegram_routes r join fixed_live_profiles f on f.id=r.fixed_profile_id where r.owner_id=$1
        order by 1,2"#)
        .bind(owner).fetch_all(pool).await?;
    rows.iter().map(|row|{
        let kind:String=row.try_get("kind")?;
        let profile_id:i64=row.try_get("profile_id")?;
        let algorithm_id:String=row.try_get("algorithm_id")?;
        let label:Option<String>=row.try_get("label")?;
        let enabled:bool=row.try_get("enabled")?;
        let mut value=route_value(&algorithm_id,Some(&kind),Some(profile_id),row,Some(enabled))?;
        if let Some(label)=label {value["label"]=json!(label);}
        Ok(value)
    }).collect()
}

/// One route projection shared by algorithm routes and profile overrides.
/// Profile fields are emitted only for overrides.
fn route_value(algorithm_id:&str,kind:Option<&str>,profile_id:Option<i64>,row:&sqlx::postgres::PgRow,enabled:Option<bool>)->Result<Value,DbError>{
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
    let descriptor=chart::algorithm_chart(algorithm_id).ok_or_else(||DbError::Json("unknown_telegram_algorithm".into()))?;
    let mut value=json!({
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
    });
    if let Some(kind)=kind {value["kind"]=json!(kind);}
    if let Some(profile_id)=profile_id {value["profileId"]=json!(profile_id);}
    if let Some(enabled)=enabled {value["enabled"]=json!(enabled);}
    Ok(value)
}

/// Effective image settings for a queued message: the profile override when
/// the profile has one, otherwise the algorithm route (legacy default when
/// even that row is absent).
pub async fn image_settings_for(pool:&PgPool,owner:&str,algorithm_id:&str,live_profile:Option<i64>,fixed_profile:Option<i64>)->Result<TelegramImageSettings,DbError>{
    let row=sqlx::query("select image_expectancy,image_candles,timeframe_mode,timeframe,timeframe_source,visible_indicators,candle_count,delivery_mode from telegram_effective_route($1,$2,$3,$4)")
        .bind(owner).bind(algorithm_id).bind(live_profile).bind(fixed_profile).fetch_optional(pool).await?;
    let Some(row)=row else{return Ok(TelegramImageSettings::default())};
    image_settings_from_row(&row,algorithm_id)
}

pub async fn image_settings(pool:&PgPool,owner:&str,algorithm_id:&str)->Result<TelegramImageSettings,DbError>{
    let row=sqlx::query("select image_expectancy,image_candles,timeframe_mode,timeframe,timeframe_source,visible_indicators,candle_count,delivery_mode from telegram_routes where owner_id=$1 and algorithm_id=$2")
        .bind(owner).bind(algorithm_id).fetch_optional(pool).await?;
    let Some(row)=row else{return Ok(TelegramImageSettings::default())};
    image_settings_from_row(&row,algorithm_id)
}

fn image_settings_from_row(row:&sqlx::postgres::PgRow,algorithm_id:&str)->Result<TelegramImageSettings,DbError>{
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

#[derive(Debug)]
pub enum ProfileRouteOutcome{
    Saved(Value),
    NotFound,
    Invalid(&'static str),
}

/// Resolve the profile behind a route command and return its algorithm. The
/// requested kind must match the stored, still-live profile so a route can
/// never be attached to another owner's, another kind's or a deleted row.
async fn profile_algorithm_in(tx:&mut Transaction<'_,Postgres>,owner:&str,kind:&str,id:i64)->Result<Option<String>,DbError>{
    if id<=0 {return Ok(None);}
    Ok(match kind {
        "adaptive"|"manual"=>sqlx::query_scalar("select algorithm_id from adaptive_profiles where id=$1 and owner_id=$2 and kind=$3 and deleted_at is null")
            .bind(id).bind(owner).bind(kind).fetch_optional(&mut **tx).await?,
        "fixed"=>sqlx::query_scalar("select algorithm_id from fixed_live_profiles where id=$1 and owner_id=$2 and not delete_requested for share")
            .bind(id).bind(owner).fetch_optional(&mut **tx).await?,
        _=>return Ok(None),
    })
}

/// Store the complete per-profile route (decision 77). `enabled=false` is the
/// explicit "feed only" switch: nothing is queued for this profile while the
/// channel selection and image settings are kept for a later re-enable.
pub async fn set_profile_route(pool:&PgPool,owner:&str,kind:&str,profile_id:i64,channel_ids:&[String],mode:&str,image:&TelegramImageSettings,enabled:bool)->Result<ProfileRouteOutcome,DbError>{
    let mut tx=pool.begin().await?;
    let Some(algorithm)=profile_algorithm_in(&mut tx,owner,kind,profile_id).await? else{
        return Ok(ProfileRouteOutcome::NotFound);
    };
    lock_budget(&mut tx).await?;
    if !matches!(mode,"immediate"|"confirmed") || channel_ids.len()>128 ||
        chart::validate_image_settings(&algorithm,image).is_err() ||
        sqlx::query_scalar::<_,i64>("select count(distinct c->>'id') from telegram_registry,lateral jsonb_array_elements(channels) c where owner_id=$1 and c->>'id'=any($2)").bind(owner).bind(channel_ids).fetch_one(&mut *tx).await?!=channel_ids.len() as i64 {
        return Ok(ProfileRouteOutcome::Invalid("invalid_telegram_route"));
    }
    let timeframe_source=if image.timeframe_mode==chart::TimeframeMode::Indicator{image.timeframe_source.as_deref()}else{None};
    let fixed=kind=="fixed";
    let timeframe_mode=match image.timeframe_mode{chart::TimeframeMode::Fixed=>"fixed",chart::TimeframeMode::Indicator=>"indicator"};
    let delivery_mode=match image.delivery_mode{chart::DeliveryMode::Wait=>"wait",chart::DeliveryMode::Edit=>"edit"};
    // Exactly one arbiter is active per branch; the other conflict target
    // never matches a NULL key, so the row is inserted or replaced in place.
    let upsert_live=sqlx::query("insert into profile_telegram_routes(owner_id,live_profile_id,fixed_profile_id,channel_ids,mode,image_expectancy,image_candles,timeframe_mode,timeframe,timeframe_source,visible_indicators,candle_count,delivery_mode,enabled,updated_at) values($1,$2,null,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,now()) on conflict (live_profile_id) where live_profile_id is not null do update set channel_ids=excluded.channel_ids,mode=excluded.mode,image_expectancy=excluded.image_expectancy,image_candles=excluded.image_candles,timeframe_mode=excluded.timeframe_mode,timeframe=excluded.timeframe,timeframe_source=excluded.timeframe_source,visible_indicators=excluded.visible_indicators,candle_count=excluded.candle_count,delivery_mode=excluded.delivery_mode,enabled=excluded.enabled,updated_at=now()")
        .bind(owner).bind(profile_id).bind(channel_ids).bind(mode)
        .bind(image.expectancy).bind(image.candles).bind(timeframe_mode)
        .bind(&image.timeframe).bind(timeframe_source).bind(&image.visible_indicators)
        .bind(image.candle_count as i32).bind(delivery_mode).bind(enabled);
    let upsert_fixed=sqlx::query("insert into profile_telegram_routes(owner_id,live_profile_id,fixed_profile_id,channel_ids,mode,image_expectancy,image_candles,timeframe_mode,timeframe,timeframe_source,visible_indicators,candle_count,delivery_mode,enabled,updated_at) values($1,null,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,now()) on conflict (fixed_profile_id) where fixed_profile_id is not null do update set channel_ids=excluded.channel_ids,mode=excluded.mode,image_expectancy=excluded.image_expectancy,image_candles=excluded.image_candles,timeframe_mode=excluded.timeframe_mode,timeframe=excluded.timeframe,timeframe_source=excluded.timeframe_source,visible_indicators=excluded.visible_indicators,candle_count=excluded.candle_count,delivery_mode=excluded.delivery_mode,enabled=excluded.enabled,updated_at=now()")
        .bind(owner).bind(profile_id).bind(channel_ids).bind(mode)
        .bind(image.expectancy).bind(image.candles).bind(timeframe_mode)
        .bind(&image.timeframe).bind(timeframe_source).bind(&image.visible_indicators)
        .bind(image.candle_count as i32).bind(delivery_mode).bind(enabled);
    if fixed {upsert_fixed.execute(&mut *tx).await?;} else {upsert_live.execute(&mut *tx).await?;}
    cancel_removed(&mut tx,owner).await?;
    tx.commit().await?;
    Ok(ProfileRouteOutcome::Saved(settings(pool,owner).await?))
}

/// Revert to inheriting the algorithm route. Pending rows are re-checked
/// against the inherited route by the same cancel pass as any route change.
pub async fn delete_profile_route(pool:&PgPool,owner:&str,kind:&str,profile_id:i64)->Result<ProfileRouteOutcome,DbError>{
    let mut tx=pool.begin().await?;
    let Some(_)=profile_algorithm_in(&mut tx,owner,kind,profile_id).await? else{
        return Ok(ProfileRouteOutcome::NotFound);
    };
    lock_budget(&mut tx).await?;
    let removed=if kind=="fixed" {
        sqlx::query("delete from profile_telegram_routes where owner_id=$1 and fixed_profile_id=$2").bind(owner).bind(profile_id).execute(&mut *tx).await?.rows_affected()
    } else {
        sqlx::query("delete from profile_telegram_routes where owner_id=$1 and live_profile_id=$2").bind(owner).bind(profile_id).execute(&mut *tx).await?.rows_affected()
    };
    if removed>0 {cancel_removed(&mut tx,owner).await?;}
    tx.commit().await?;
    Ok(ProfileRouteOutcome::Saved(settings(pool,owner).await?))
}

/// Drop overrides of manual profiles that have finished their stop/drain.
/// Fixed profiles are removed by the foreign key when their row is purged.
pub async fn purge_profile_routes(tx:&mut Transaction<'_,Postgres>,owner:&str,live_profile_ids:&[i64])->Result<(),DbError>{
    if live_profile_ids.is_empty() {return Ok(());}
    sqlx::query("delete from profile_telegram_routes where owner_id=$1 and live_profile_id=any($2) and exists(select 1 from adaptive_profiles p where p.id=live_profile_id and p.deleted_at is not null)")
        .bind(owner).bind(live_profile_ids).execute(&mut **tx).await?;
    Ok(())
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
    sqlx::query("update telegram_delivery_outbox o set cancelled=true where owner_id=$1 and channel_id is not null and not telegram_route_allows(o.owner_id,o.algorithm_id,o.slot_id,o.fixed_profile_id,o.channel_id)").bind(owner).execute(&mut **tx).await?;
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
    sqlx::query("update profile_telegram_routes set channel_ids=array(select id from unnest(channel_ids) id where id in (select c->>'id' from jsonb_array_elements($2) c)),updated_at=now() where owner_id=$1").bind(owner).bind(channels).execute(&mut *tx).await?;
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
