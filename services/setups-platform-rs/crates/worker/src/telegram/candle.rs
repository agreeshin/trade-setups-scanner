//! Server-side candle chart for Telegram. Reads only saved market data and the
//! saved raw setup; computes indicator overlays with the same versioned Rust
//! indicator cores as the interactive chart. No future data: the signal close
//! is the knowledge horizon. All network reads are bounded and request-owned.
use super::{ChartRenderLane, TelegramJob};
use setups_analytics::candle_chart::{
    Candle, CandleChart, CandleChartError, DivergenceOverlay, ImbalanceOverlay, RayOverlay,
    TriangleOverlay,
};
use setups_domain::{
    resistance::{ResistanceShortParams, RESISTANCE_SHORT_ALGORITHM_ID},
    telegram_chart::{TelegramImageSettings, TimeframeMode},
    triangles::DirectionalTrianglesParams,
};
use setups_indicators::{Direction, Fixed, Identity, ResistanceCore, ResistanceHlc, ResistanceLimits, Timeframe};
use setups_mdclient::{AggregateChartQuery, CandleDto, CatalogInstrument, MarketDataClient};
use sqlx::PgPool;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

const MAX_MINUTE_ROWS: usize = 50_000;
const MAX_CATALOG_ROWS: usize = 10_000;
const CATALOG_TTL: Duration = Duration::from_secs(300);

#[derive(Default)]
pub struct CatalogCache {
    state: RwLock<Option<(Instant, Arc<Vec<CatalogInstrument>>)>>,
}

impl CatalogCache {
    pub async fn instrument_id(
        &self,
        market: &MarketDataClient,
        exchange: &str,
        category: &str,
        symbol: &str,
    ) -> Result<i64, &'static str> {
        if let Some((checked, items)) = self.state.read().await.as_ref()
            && checked.elapsed() < CATALOG_TTL
            && let Some(item) = items
                .iter()
                .find(|item| item.exchange == exchange && item.category == category && item.symbol == symbol)
        {
            return Ok(item.id);
        }
        let items = market
            .chart_instruments()
            .await
            .map_err(|_| "candle_catalog_unavailable")?;
        if items.len() > MAX_CATALOG_ROWS {
            return Err("candle_catalog_unavailable");
        }
        let items = Arc::new(items);
        let found = items
            .iter()
            .find(|item| item.exchange == exchange && item.category == category && item.symbol == symbol)
            .map(|item| item.id);
        *self.state.write().await = Some((Instant::now(), items));
        found.ok_or("candle_instrument_unavailable")
    }
}

fn tf_seconds(timeframe: &str) -> Option<i64> {
    Some(match timeframe {
        "1m" => 60,
        "2m" => 120,
        "5m" => 300,
        "10m" => 600,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "2h" => 7200,
        "4h" => 14_400,
        "1d" => 86_400,
        "1w" => 604_800,
        "1M" => 30 * 86_400,
        _ => return None,
    })
}

fn price(value: &str) -> Result<f64, &'static str> {
    value
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite() && *value > 0.0)
        .ok_or("candle_invalid_price")
}

fn fixed(value: &str) -> Result<Fixed, &'static str> {
    value.parse::<Fixed>().map_err(|_| "candle_invalid_price")
}

fn fixed_f64(value: Fixed) -> f64 {
    value.units() as f64 / Fixed::SCALE as f64
}

fn timeframe_label(timeframe: Timeframe) -> String {
    match timeframe {
        Timeframe::UtcCalendarMonth => "1M".into(),
        Timeframe::Fixed { seconds, .. } => match seconds {
            60 => "1m".into(),
            120 => "2m".into(),
            300 => "5m".into(),
            600 => "10m".into(),
            900 => "15m".into(),
            1800 => "30m".into(),
            3600 => "1h".into(),
            7200 => "2h".into(),
            14400 => "4h".into(),
            86400 => "1d".into(),
            604800 => "1w".into(),
            other => other.to_string(),
        },
    }
}

fn instrument_parts(job: &TelegramJob) -> Result<(String, String, String), &'static str> {
    let instrument = &job.payload["instrument"];
    let text = |key: &str| -> Result<String, &'static str> {
        instrument[key]
            .as_str()
            .filter(|value| !value.is_empty() && value.len() <= 60)
            .map(str::to_owned)
            .ok_or("candle_instrument_unavailable")
    };
    Ok((text("exchange")?, text("category")?, text("symbol")?))
}

async fn fetch_minutes(
    market: &MarketDataClient,
    instrument_id: i64,
    from: i64,
    to: i64,
) -> Result<Vec<CandleDto>, &'static str> {
    if from >= to || from % 60 != 0 || to % 60 != 0 {
        return Err("candle_window_invalid");
    }
    let mut rows = Vec::new();
    let mut after = None;
    loop {
        let page = market
            .candles(
                &setups_mdclient::CandlesQuery {
                    instrument_id,
                    from_unix: from,
                    to_unix: to,
                    limit: Some(1000),
                    after_unix: after,
                },
                Duration::from_secs(10),
            )
            .await
            .map_err(|_| "candle_data_unavailable")?;
        let count = page.candles.len();
        for row in page.candles {
            if row.open_time_unix >= from
                && row.open_time_unix % 60 == 0
                && row.open_time_unix + 60 <= to
            {
                rows.push(row);
            }
        }
        if rows.len() > MAX_MINUTE_ROWS {
            return Err("candle_window_too_large");
        }
        match page.next_cursor_unix {
            Some(next) if next < from || after.is_some_and(|prev| next <= prev) => return Err("candle_cursor_stalled"),
            Some(next) if count > 0 && next < to => after = Some(next),
            _ => break,
        }
    }
    rows.sort_by_key(|row| row.open_time_unix);
    rows.dedup_by_key(|row| row.open_time_unix);
    Ok(rows)
}

async fn fetch_timeframe_candles(
    market: &MarketDataClient,
    instrument_id: i64,
    timeframe: &str,
    close: i64,
    count: u32,
) -> Result<Vec<Candle>, &'static str> {
    let seconds = tf_seconds(timeframe).ok_or("candle_timeframe_invalid")?;
    let max_count = ((5 * 366 * 86_400) / seconds).max(60) as u32;
    let count = count.min(max_count);
    let from = close
        .checked_sub(i64::from(count + 4) * seconds)
        .ok_or("candle_window_invalid")?
        .max(0);
    // The market-data aggregate API starts at 2m; the 1m chart is built from
    // the same canonical raw minute candles the chart page reads. This keeps
    // the default timeframe valid and avoids a second calculation source.
    if timeframe == "1m" {
        let rows = fetch_minutes(market, instrument_id, from, close).await?;
        let mut candles = Vec::with_capacity(rows.len());
        for row in rows {
            if row.open_time_unix + 60 > close {
                continue;
            }
            let open = price(&row.open)?;
            let high = price(&row.high)?;
            let low = price(&row.low)?;
            let close_price = price(&row.close)?;
            let volume = row.volume.parse::<f64>().unwrap_or(0.0).max(0.0);
            if low <= 0.0 || low > open.min(close_price) || high < open.max(close_price) {
                return Err("candle_invalid_price");
            }
            candles.push(Candle {
                open_at: row.open_time_unix,
                close_at: row.open_time_unix + 60,
                open,
                high,
                low,
                close: close_price,
                volume,
            });
        }
        candles.sort_by_key(|candle| candle.open_at);
        candles.dedup_by_key(|candle| candle.open_at);
        if candles.len() > count as usize {
            candles.drain(0..candles.len() - count as usize);
        }
        if candles.len() < 10 {
            return Err("candle_data_unavailable");
        }
        return Ok(candles);
    }
    let page = market
        .chart_aggregate_page(&AggregateChartQuery {
            instrument_id,
            timeframe,
            from_unix: from,
            to_unix: close,
            limit: count + 4,
            after_unix: None,
            snapshot: None,
            cutoff_unix: Some(close),
            include_partial: false,
        })
        .await
        .map_err(|_| "candle_data_unavailable")?;
    let mut candles = Vec::new();
    let mut rows = page.candles;
    let mut after = page.next_cursor_unix;
    let mut pages = 1usize;
    while let Some(next) = after
        && next < close
        && pages < 16
    {
        let page = market
            .chart_aggregate_page(&AggregateChartQuery {
                instrument_id,
                timeframe,
                from_unix: from,
                to_unix: close,
                limit: count + 4,
                after_unix: Some(next),
                snapshot: None,
                cutoff_unix: Some(close),
                include_partial: false,
            })
            .await
            .map_err(|_| "candle_data_unavailable")?;
        pages += 1;
        after = page.next_cursor_unix;
        let added = page.candles.len();
        rows.extend(page.candles);
        if added == 0 {
            break;
        }
    }
    for row in rows {
        let Some(ohlcv) = row.candle else {
            continue;
        };
        if !row.time_closed || !row.real_complete || row.end_time_unix > close {
            continue;
        }
        let open = price(&ohlcv.open)?;
        let high = price(&ohlcv.high)?;
        let low = price(&ohlcv.low)?;
        let close_price = price(&ohlcv.close)?;
        let volume = ohlcv
            .volume
            .parse::<f64>()
            .unwrap_or(0.0)
            .max(0.0);
        if low <= 0.0 || low > open.min(close_price) || high < open.max(close_price) {
            return Err("candle_invalid_price");
        }
        candles.push(Candle {
            open_at: row.open_time_unix,
            close_at: row.end_time_unix,
            open,
            high,
            low,
            close: close_price,
            volume,
        });
    }
    candles.sort_by_key(|candle| candle.open_at);
    candles.dedup_by_key(|candle| candle.open_at);
    if candles.len() > count as usize {
        candles.drain(0..candles.len() - count as usize);
    }
    if candles.len() < 10 {
        return Err("candle_data_unavailable");
    }
    Ok(candles)
}

fn triangle_timeframe(job: &TelegramJob) -> Result<String, &'static str> {
    job.payload["raw"]["figure"]["timeframe"]
        .as_str()
        .filter(|value| tf_seconds(value).is_some())
        .map(str::to_owned)
        .ok_or("candle_timeframe_unavailable")
}

fn resistance_params(job: &TelegramJob) -> Result<ResistanceShortParams, &'static str> {
    serde_json::from_value(job.payload["raw"]["params"].clone())
        .map_err(|_| "candle_invalid_resistance_params")
}

fn resistance_frame(
    job: &TelegramJob,
    minutes: &[CandleDto],
    exchange: &str,
    category: &str,
    symbol: &str,
) -> Result<Option<setups_indicators::ResistanceFrame>, &'static str> {
    let params = resistance_params(job)?;
    let close = job.raw_close_unix;
    let mut by_open: HashMap<i64, (Fixed, Fixed, Fixed)> = HashMap::with_capacity(minutes.len());
    for row in minutes {
        let high = fixed(&row.high)?;
        let low = fixed(&row.low)?;
        let close = fixed(&row.close)?;
        by_open.insert(row.open_time_unix, (high, low, close));
    }
    let earliest = minutes.first().map(|row| row.open_time_unix).unwrap_or(close);
    let mut start = earliest;
    let mut at = earliest;
    while at < close {
        if !by_open.contains_key(&at) {
            start = at + 60;
        }
        at += 60;
    }
    if start >= close || close - start < 120 {
        return Err("candle_resistance_warmup_unavailable");
    }
    let identity = Identity {
        venue: exchange.into(),
        instrument: format!("{category}:{symbol}"),
        source: "telegram-candle".into(),
        snapshot: "telegram-candle-v1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: start,
    };
    let mut core = ResistanceCore::new(identity, params.core_params().map_err(|_| "candle_invalid_resistance_params")?, ResistanceLimits::default())
        .map_err(|_| "candle_invalid_resistance_params")?;
    let mut frame = None;
    let mut at = start;
    while at < close {
        let (high, low, close) = *by_open
            .get(&at)
            .ok_or("candle_resistance_warmup_unavailable")?;
        frame = Some(
            core.step(
                at,
                Some(ResistanceHlc {
                    high,
                    low,
                    close,
                }),
            )
            .map_err(|_| "candle_indicator_unavailable")?,
        );
        at += 60;
    }
    Ok(frame)
}

fn timeframe_from_frame(
    job: &TelegramJob,
    settings: &TelegramImageSettings,
    frame: Option<&setups_indicators::ResistanceFrame>,
) -> Result<String, &'static str> {
    if settings.timeframe_mode == TimeframeMode::Fixed {
        return Ok(settings.timeframe.clone());
    }
    let source = settings
        .timeframe_source
        .as_deref()
        .ok_or("candle_timeframe_unavailable")?;
    if job.algorithm_id == RESISTANCE_SHORT_ALGORITHM_ID {
        let params = resistance_params(job)?;
        let close = job.payload["raw"]["closePrice"]
            .as_str()
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap_or(0.0);
        return match source {
            "imbalance" => {
                if let Some(frame) = frame {
                    let mut best: Option<(f64, &str)> = None;
                    for evidence in &frame.imbalances {
                        for part in &evidence.parts {
                            let lower = fixed_f64(part.lower);
                            let upper = fixed_f64(part.upper);
                            let distance = if close >= lower && close <= upper {
                                0.0
                            } else {
                                (lower - close).abs().min((upper - close).abs())
                            };
                            if best.is_none_or(|(current, _)| distance < current) {
                                best = Some((distance, evidence.timeframe.as_str()));
                            }
                        }
                    }
                    if let Some((_, timeframe)) = best {
                        return Ok(timeframe.to_owned());
                    }
                }
                params
                    .imbalance
                    .timeframes
                    .as_slice()
                    .first()
                    .map(|value| value.label().to_owned())
                    .ok_or("candle_timeframe_unavailable")
            }
            "rsi-divergence" => {
                if let Some(frame) = frame
                    && let Some(active) = frame
                        .divergences
                        .iter()
                        .find(|evidence| evidence.active.is_some())
                {
                    return Ok(timeframe_label(active.timeframe));
                }
                params
                    .divergence_timeframes
                    .as_slice()
                    .first()
                    .map(|value| value.label().to_owned())
                    .ok_or("candle_timeframe_unavailable")
            }
            _ => Err("candle_timeframe_unavailable"),
        };
    }
    if job.algorithm_id == "triangles_bullish" || job.algorithm_id == "triangles_bearish" {
        return triangle_timeframe(job);
    }
    Err("candle_timeframe_unavailable")
}

fn ray_overlays(frame: Option<&setups_indicators::ResistanceFrame>) -> Vec<RayOverlay> {
    frame
        .map(|frame| {
            frame
                .rays
                .iter()
                .map(|evidence| RayOverlay {
                    anchor_at: evidence.ray.anchor_at,
                    price: fixed_f64(evidence.ray.price),
                    ended_at: evidence.ray.ended_at,
                })
                .collect()
        })
        .unwrap_or_default()
}

fn imbalance_overlays(frame: Option<&setups_indicators::ResistanceFrame>) -> Vec<ImbalanceOverlay> {
    frame
        .map(|frame| {
            frame
                .imbalances
                .iter()
                .flat_map(|evidence| {
                    evidence.parts.iter().map(move |part| ImbalanceOverlay {
                        timeframe: evidence.timeframe.clone(),
                        bullish: evidence.direction == Direction::Bullish,
                        lower: fixed_f64(part.lower),
                        upper: fixed_f64(part.upper),
                        start_at: evidence.start_at,
                        end_at: None,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn divergence_overlays(frame: Option<&setups_indicators::ResistanceFrame>) -> Vec<DivergenceOverlay> {
    frame
        .map(|frame| {
            frame
                .divergences
                .iter()
                .filter_map(|evidence| {
                    evidence.active.as_ref().map(|zone| DivergenceOverlay {
                        bullish: zone.direction == Direction::Bullish,
                        start_at: zone.start_at,
                        end_at: zone.end_at,
                        through_at: zone.through_at,
                        price: fixed_f64(zone.price),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn triangle_overlay(job: &TelegramJob) -> Result<TriangleOverlay, &'static str> {
    let figure = &job.payload["raw"]["figure"];
    let text = |key: &str| -> Result<String, &'static str> {
        figure[key]
            .as_str()
            .map(str::to_owned)
            .ok_or("candle_invalid_triangle")
    };
    let number = |key: &str| -> Result<f64, &'static str> {
        figure[key]
            .as_str()
            .ok_or("candle_invalid_triangle")?
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite() && *value > 0.0)
            .ok_or("candle_invalid_triangle")
    };
    let direction = match figure["direction"].as_str() {
        Some("bullish") => Some(true),
        Some("bearish") => Some(false),
        Some("neutral") => None,
        _ => return Err("candle_invalid_triangle"),
    };
    let touches = figure["touches"]
        .as_array()
        .ok_or("candle_invalid_triangle")?
        .iter()
        .map(|touch| {
            Ok::<(i64, f64, bool), &'static str>((
                touch["at"].as_i64().ok_or("candle_invalid_triangle")?,
                touch["price"]
                    .as_str()
                    .ok_or("candle_invalid_triangle")?
                    .parse::<f64>()
                    .map_err(|_| "candle_invalid_triangle")?,
                touch["side"].as_str() == Some("upper"),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let pole = if figure["pole"].is_null() {
        None
    } else {
        Some((
            figure["pole"]["startAt"].as_i64().ok_or("candle_invalid_triangle")?,
            figure["pole"]["startPrice"]
                .as_str()
                .ok_or("candle_invalid_triangle")?
                .parse::<f64>()
                .map_err(|_| "candle_invalid_triangle")?,
            figure["pole"]["endAt"].as_i64().ok_or("candle_invalid_triangle")?,
            figure["pole"]["endPrice"]
                .as_str()
                .ok_or("candle_invalid_triangle")?
                .parse::<f64>()
                .map_err(|_| "candle_invalid_triangle")?,
        ))
    };
    Ok(TriangleOverlay {
        id: text("id")?,
        timeframe: text("timeframe")?,
        direction,
        start_at: figure["startAt"].as_i64().ok_or("candle_invalid_triangle")?,
        end_at: figure["endAt"].as_i64().ok_or("candle_invalid_triangle")?,
        upper_start: number("upperStart")?,
        upper_end: number("upperEnd")?,
        lower_start: number("lowerStart")?,
        lower_end: number("lowerEnd")?,
        touches,
        pole,
    })
}

fn visible(settings: &TelegramImageSettings, id: &str) -> bool {
    settings
        .visible_indicators
        .as_ref()
        .is_none_or(|visible| visible.iter().any(|value| value == id))
}

pub async fn render(
    pool: &PgPool,
    market: &MarketDataClient,
    cache: &CatalogCache,
    job: &TelegramJob,
    settings: &TelegramImageSettings,
    charts: &ChartRenderLane,
) -> Result<Vec<u8>, &'static str> {
    let (exchange, category, symbol) = instrument_parts(job)?;
    let instrument_id = cache
        .instrument_id(market, &exchange, &category, &symbol)
        .await?;
    let close = job.raw_close_unix;
    let is_resistance = job.algorithm_id == RESISTANCE_SHORT_ALGORITHM_ID;
    let is_triangle = job.algorithm_id == "triangles_bullish" || job.algorithm_id == "triangles_bearish";
    let frame = if is_resistance {
        let params = resistance_params(job)?;
        // Feed the core enough canonical minutes for every configured
        // imbalance/divergence timeframe, not only the pivot warmup. A weekly
        // imbalance needs prior weekly buckets; the PRD allows up to 30 days.
        let configured_minutes = params
            .imbalance
            .timeframes
            .as_slice()
            .iter()
            .chain(params.divergence_timeframes.as_slice().iter())
            .filter_map(|timeframe| tf_seconds(timeframe.label()))
            .map(|seconds| seconds / 60)
            .max()
            .unwrap_or(0);
        let warmup_minutes = (params.pivot.left_minutes as i64
            + params.pivot.right_minutes as i64
            + params.pivot.confirmation_minutes as i64)
        .max(configured_minutes * 2 + 1440)
        .max(1440)
        .min(43_200);
        let from = close
            .checked_sub(warmup_minutes * 60)
            .ok_or("candle_window_invalid")?;
        let minutes = fetch_minutes(market, instrument_id, from, close).await?;
        resistance_frame(job, &minutes, &exchange, &category, &symbol)?
    } else {
        None
    };
    let timeframe = timeframe_from_frame(job, settings, frame.as_ref())?;
    let candles = fetch_timeframe_candles(market, instrument_id, &timeframe, close, settings.candle_count).await?;
    let mut chart = CandleChart {
        symbol: symbol.clone(),
        timeframe: timeframe.clone(),
        candles,
        rays: Vec::new(),
        imbalances: Vec::new(),
        divergences: Vec::new(),
        triangles: Vec::new(),
    };
    if is_resistance {
        if visible(settings, "pivot-high-ray") {
            chart.rays = ray_overlays(frame.as_ref());
        }
        if visible(settings, "imbalance") {
            chart.imbalances = imbalance_overlays(frame.as_ref());
        }
        if visible(settings, "rsi-divergence") {
            chart.divergences = divergence_overlays(frame.as_ref());
        }
    }
    if is_triangle {
        let id = if job.algorithm_id == "triangles_bullish" {
            "triangles_bullish"
        } else {
            "triangles_bearish"
        };
        if visible(settings, id) {
            chart.triangles = vec![triangle_overlay(job)?];
        }
    }
    let started = Instant::now();
    let candle_count = chart.candles.len();
    let indicator_count =
        chart.rays.len() + chart.imbalances.len() + chart.divergences.len() + chart.triangles.len();
    let png = charts
        .render(move || {
            setups_analytics::candle_chart::render_png(&chart).map_err(|error: CandleChartError| {
                eprintln!("[candle-chart] code={}", error.code());
                "candle_render_unavailable"
            })
        })
        .await?;
    eprintln!(
        "[candle-chart] code=rendered timeframe={} candles={candle_count} indicators={indicator_count} elapsed_ms={}",
        timeframe,
        started.elapsed().as_millis()
    );
    let _ = pool;
    Ok(png)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn timeframe_seconds_are_explicit() {
        assert_eq!(tf_seconds("1m"), Some(60));
        assert_eq!(tf_seconds("1h"), Some(3600));
        assert_eq!(tf_seconds("1w"), Some(604_800));
        assert_eq!(tf_seconds("bad"), None);
    }

    #[test]
    fn fixed_price_conversion_is_exact_enough_for_display() {
        assert_eq!(fixed_f64(Fixed::ZERO), 0.0);
        assert_eq!(fixed_f64("1.5".parse().unwrap()), 1.5);
    }

    #[tokio::test]
    async fn one_minute_chart_reads_raw_candles_not_aggregates() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buffer = vec![0u8; 8192];
            let read = socket.read(&mut buffer).await.expect("read");
            let request = String::from_utf8_lossy(&buffer[..read]).to_string();
            assert!(request.starts_with("GET /v1/candles?"), "{request}");
            assert!(request.contains("instrumentId=1"), "{request}");
            let mut rows = Vec::new();
            for index in 0..264i64 {
                rows.push(serde_json::json!({
                    "instrumentId": 1,
                    "openTimeUnix": 1200 + index * 60,
                    "open": "100",
                    "high": "101",
                    "low": "99",
                    "close": "100",
                    "volume": "10",
                    "quoteTurnover": "1000"
                }));
            }
            let body = serde_json::json!({ "candles": rows, "nextCursorUnix": null }).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            socket
                .write_all(response.as_bytes())
                .await
                .expect("write");
        });
        let market = MarketDataClient::new(format!("http://{address}"), "test");
        let candles = fetch_timeframe_candles(&market, 1, "1m", 1200 + 264 * 60, 260)
            .await
            .expect("candles");
        assert_eq!(candles.len(), 260);
        assert_eq!(candles[0].open_at, 1200 + 4 * 60);
        assert_eq!(candles[0].close_at, 1200 + 5 * 60);
        assert_eq!(candles[259].open_at, 1200 + 263 * 60);
        server.await.expect("server");
    }
}
