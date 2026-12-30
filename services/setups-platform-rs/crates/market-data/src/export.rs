use chrono::{SecondsFormat, Utc};
use futures_util::TryStreamExt;
use serde_json::json;
use sqlx::{Connection, PgConnection};
use std::{io::Write, path::Path};
use tempfile::NamedTempFile;

const HEADER: &str =
    "exchange,category,symbol,openTimeUnix,open,high,low,close,volume,quoteTurnover";

pub async fn run(url: &str, dir: &str) -> Result<(), Box<dyn std::error::Error>> {
    let path = Path::new(dir);
    std::fs::create_dir_all(path)?;
    let marker = path.join("manifest.json");
    let data = path.join("candles.csv");
    if marker.try_exists()? || data.try_exists()? {
        return Err("export exists; choose a fresh output directory".into());
    }
    let mut csv = NamedTempFile::new_in(path)?;
    let mut manifest = NamedTempFile::new_in(path)?;
    let mut db = PgConnection::connect(url).await?;
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let catalog = sqlx::query_as::<_, (i32, String, String, String, String)>(
        "SELECT i.id,e.code,i.category,i.symbol,i.status FROM instruments i
         JOIN exchanges e ON e.id=i.exchange_id ORDER BY e.code,i.symbol,i.id",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut out = std::io::BufWriter::with_capacity(128 * 1024, &mut csv);
    writeln!(out, "{HEADER}")?;
    let mut instruments = Vec::with_capacity(catalog.len());
    let mut total = 0_u64;
    for (id, exchange, category, symbol, status) in catalog {
        if [&exchange, &category, &symbol]
            .iter()
            .any(|s| s.contains([',', '"', '\n', '\r']))
        {
            return Err("invalid CSV instrument identity".into());
        }
        let mut rows = sqlx::query_as::<_, (i64, String)>(
            "SELECT floor(extract(epoch FROM open_time))::bigint,
             concat_ws(',',open,high,low,close,volume,quote_turnover)
             FROM candles WHERE instrument_id=$1 ORDER BY open_time",
        )
        .bind(id)
        .fetch(&mut *tx);
        let (mut first, mut last, mut count) = (None, None, 0_u64);
        while let Some((time, values)) = rows.try_next().await? {
            writeln!(out, "{exchange},{category},{symbol},{time},{values}")?;
            first.get_or_insert(time);
            last = Some(time);
            count += 1;
        }
        total += count;
        instruments.push(
            json!({"exchange":exchange,"category":category,"symbol":symbol,"status":status,
            "firstMinuteUnix":first,"lastMinuteUnix":last,"totalCandles":count}),
        );
    }
    tx.commit().await?;
    out.flush()?;
    drop(out);
    serde_json::to_writer_pretty(
        &mut manifest,
        &json!({
            "formatVersion":1,"generatedAt":Utc::now().to_rfc3339_opts(SecondsFormat::Millis,true),
            "time":{"semantics":"unix-seconds-utc","column":"openTimeUnix","meaning":"minute open time"},
            "units":{"open":"decimal-string","high":"decimal-string","low":"decimal-string","close":"decimal-string",
                "volume":"decimal-string-base-asset","quoteTurnover":"decimal-string-quote-asset"},
            "csvColumns":HEADER.split(',').collect::<Vec<_>>(),"instruments":instruments
        }),
    )?;
    csv.persist_noclobber(data)?;
    manifest.persist_noclobber(marker)?;
    println!(
        "exported {} instruments ({total} candles) to {dir}",
        instruments.len()
    );
    Ok(())
}
