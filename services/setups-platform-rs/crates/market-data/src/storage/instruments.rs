use sqlx::{Connection, Error, PgConnection};

#[derive(Debug, PartialEq, Eq)]
pub struct Instrument {
    pub id: i32,
    pub symbol: String,
    pub status: String,
}

pub async fn ensure_instruments(
    db: &mut PgConnection,
    exchange: &str,
    category: &str,
    symbols: &[String],
) -> Result<Vec<Instrument>, Error> {
    if symbols.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = db.begin().await?;
    let exchange_id: i32 = sqlx::query_scalar(
        "INSERT INTO exchanges(code,name) VALUES ($1,$1)
         ON CONFLICT(code) DO UPDATE SET name=excluded.name RETURNING id",
    )
    .bind(exchange)
    .fetch_one(&mut *tx)
    .await?;
    // Keep first-seen insertion order without consuming instrument IDs on refresh.
    sqlx::query(
        "INSERT INTO instruments(exchange_id,category,symbol,status,listed_at,delisted_at)
         SELECT $1,$2,s.symbol,'active',NULL,NULL FROM unnest($3::text[]) WITH ORDINALITY s(symbol,pos)
         WHERE NOT EXISTS (SELECT FROM instruments i WHERE i.exchange_id=$1 AND i.category=$2 AND i.symbol=s.symbol)
         GROUP BY s.symbol ORDER BY min(s.pos)
         ON CONFLICT ON CONSTRAINT instruments_identity_unique DO NOTHING",
    )
    .bind(exchange_id)
    .bind(category)
    .bind(symbols)
    .execute(&mut *tx)
    .await?;
    let rows = sqlx::query_as::<_, (i32, String, String)>(
        "SELECT id,symbol,status FROM instruments WHERE exchange_id=$1 AND category=$2
         AND symbol=ANY($3) ORDER BY symbol COLLATE \"C\"",
    )
    .bind(exchange_id)
    .bind(category)
    .bind(symbols)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(rows
        .into_iter()
        .map(|(id, symbol, status)| Instrument { id, symbol, status })
        .collect())
}
