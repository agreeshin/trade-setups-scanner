//! Inactive saved-only exact input acquisition. One operation owns its input,
//! one decoded page and bounded HTTP/control scratch; errors drop all of them.
use super::{JobError, MAX_HTTP_BYTES, PAGE_SIZE, SnapshotBudget, SnapshotPage, read, value};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use setups_analytics::OhlcCandle;
use setups_mdclient::{
    InstrumentsResponse, TailBatchQuery, TailReadGuard, TailReadGuardQuery, TailReadGuardStatus,
    TailReadToken,
};
use setups_optimizer::{
    ResistanceInputBar, ResistanceInstrumentInput, ResistanceSourceDescriptor,
    ResistanceStudyInput, StudyInstrument, resistance_snapshot_bytes,
};
use sha2::{Digest, Sha256};
use std::{fmt::Write as _, mem::size_of};
use tokio_util::sync::CancellationToken;

// Request/token/identity and one bounded serialized hash record, not a row cache.
const CONTROL_BYTES: usize = 4096;
const SOURCE: &str = "saved-canonical-1m-v1";

/// Closed-minute boundaries on the OPEN-time axis. No fixed warmup/tail can
/// replace the per-instrument canonical start. Analytics remains independent.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResistanceSnapshotBounds {
    pub through_unix: i64,
    pub candles_from_unix: i64,
    pub candles_to_unix: i64,
    pub observation_cutoff: i64,
}
impl ResistanceSnapshotBounds {
    fn validate(self) -> Result<(), JobError> {
        if [
            self.through_unix,
            self.candles_from_unix,
            self.candles_to_unix,
            self.observation_cutoff,
        ]
        .into_iter()
        .any(|t| t < 0 || t % 60 != 0)
            || self.through_unix > self.observation_cutoff
            || self.candles_from_unix > self.candles_to_unix
            || self.candles_to_unix > self.observation_cutoff
        {
            return Err(JobError::new(
                "invalid_request",
                "Invalid closed resistance input bounds",
            ));
        }
        Ok(())
    }
    fn read_end(self) -> i64 {
        self.through_unix
            .max(if self.candles_from_unix < self.candles_to_unix {
                self.candles_to_unix
            } else {
                0
            })
    }
}
fn cancelled() -> JobError {
    JobError::new("cancelled", "Resistance snapshot acquisition cancelled")
}
fn invalid() -> JobError {
    JobError::new(
        "invalid_market_data",
        "Invalid resistance source/page identity, values or order",
    )
}

struct Reader<'a> {
    client: reqwest::Client,
    url: &'a str,
    key: &'a str,
    budget: SnapshotBudget,
    cancel: &'a CancellationToken,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GuardResponse {
    checked_at: String,
    instruments: Vec<GuardInstrument>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GuardInstrument {
    instrument_id: i64,
    status: String,
    earliest_stored_open_time_unix: Option<i64>,
    read_guard: Option<TailReadGuard>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GuardRequest<'a> {
    #[serde(flatten)]
    query: TailBatchQuery,
    read_guards: &'a [TailReadGuardQuery],
}
impl Reader<'_> {
    async fn page(
        &self,
        id: i64,
        origin: i64,
        end: i64,
        cursor: Option<i64>,
        retained: usize,
    ) -> Result<(SnapshotPage, usize), JobError> {
        self.check()?;
        let remaining = self.budget.limit.saturating_sub(retained);
        if remaining < CONTROL_BYTES {
            return Err(self.budget.error());
        }
        let page_size = PAGE_SIZE.min(remaining / 2048).max(1);
        let mut request = self
            .client
            .get(format!("{}/v1/candles", self.url))
            .header("x-api-key", self.key)
            .query(&[
                ("instrumentId", id.to_string()),
                ("fromUnix", origin.to_string()),
                ("toUnix", end.to_string()),
                ("limit", page_size.to_string()),
            ]);
        if let Some(after) = cursor {
            request = request.query(&[("afterUnix", after)]);
        }
        let page: SnapshotPage = self.fetch(request, retained).await?;
        if page.candles.len() > page_size
            || (page.candles.is_empty() && page.next_cursor_unix.is_some())
        {
            return Err(invalid());
        }
        let bytes = page
            .candles
            .capacity()
            .saturating_mul(size_of::<super::SnapshotCandle>())
            .saturating_add(
                page.candles
                    .iter()
                    .map(|c| {
                        c.open.capacity()
                            + c.high.capacity()
                            + c.low.capacity()
                            + c.close.capacity()
                            + c.volume.capacity()
                            + c.quote_turnover.capacity()
                    })
                    .sum::<usize>(),
            );
        if bytes > remaining {
            return Err(self.budget.error());
        }
        Ok((page, bytes))
    }

    fn check(&self) -> Result<(), JobError> {
        if self.cancel.is_cancelled() {
            Err(cancelled())
        } else {
            Ok(())
        }
    }
    async fn fetch<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
        retained: usize,
    ) -> Result<T, JobError> {
        self.check()?;
        let remaining = self.budget.limit.saturating_sub(retained);
        if remaining < CONTROL_BYTES {
            return Err(self.budget.error());
        }
        // Before decoding, leave room for the wire buffer AND geometric Vec /
        // String allocations of these fixed DTOs. Check actual retained sizes too.
        let result = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(cancelled()),
            result = read(request, MAX_HTTP_BYTES.min(remaining / 8), self.budget) => result?,
        };
        self.check()?;
        Ok(result)
    }
    async fn guard(
        &self,
        id: i64,
        end: i64,
        previous: Option<TailReadToken>,
        retained: usize,
    ) -> Result<(i64, TailReadToken), JobError> {
        let query = TailBatchQuery {
            instrument_ids: vec![id],
            from_unix: 0,
            to_unix: 60,
        };
        query.validate().map_err(|_| invalid())?;
        // Include possible earlier-history insertion, not just the observed tail.
        let guard = TailReadGuardQuery {
            instrument_id: id,
            from_unix: 0,
            to_unix: end,
            previous,
        };
        let response: GuardResponse = self
            .fetch(
                self.client
                    .post(format!("{}/v1/candles/tail-batch", self.url))
                    .header("x-api-key", self.key)
                    .json(&GuardRequest {
                        query,
                        read_guards: std::slice::from_ref(&guard),
                    }),
                retained,
            )
            .await?;
        if response.checked_at.is_empty()
            || response.checked_at.len() > 64
            || response.instruments.len() != 1
        {
            return Err(invalid());
        }
        let item = response
            .instruments
            .into_iter()
            .next()
            .expect("one guarded instrument");
        if item.instrument_id != id || item.status != "known" {
            return Err(invalid());
        }
        let origin = item.earliest_stored_open_time_unix.ok_or_else(|| {
            JobError::new(
                "canonical_origin_unavailable",
                "Canonical first stored real minute is unavailable; no synthetic origin is allowed",
            )
        })?;
        if origin < 0 || origin % 60 != 0 {
            return Err(invalid());
        }
        let proof = item.read_guard.ok_or_else(|| {
            JobError::new(
                "source_guard_unavailable",
                "Source read guard is unavailable",
            )
        })?;
        if proof.token.as_ref().is_none_or(|t| t.validate().is_err()) {
            return Err(invalid());
        }
        let token = if guard.previous.is_some() {
            guard.validated_token(Some(&proof)).ok_or_else(|| {
                JobError::new(
                    "source_changed_or_unproven",
                    "Source prefix changed or its guard cannot prove compatibility",
                )
            })?
        } else {
            // Capture is not proof: an initial Unknown may carry a valid token.
            // A second request with previous=Some must prove the whole prefix.
            if proof.status == TailReadGuardStatus::Invalid {
                return Err(JobError::new(
                    "source_changed_or_unproven",
                    "Source guard capture failed",
                ));
            }
            proof.token.expect("validated capture token")
        };
        Ok((origin, token))
    }
}
fn hash_record<T: Serialize>(hash: &mut Sha256, value: &T) {
    let bytes = serde_json::to_vec(value).expect("bounded source DTO serializes");
    hash.update((bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}

/// Acquire only; never commits a manifest or admits an algorithm. The returned
/// snapshot_hash is a NEW tagged exact-acquisition digest, not a v1 prefix hash.
/// The later owner writes the v2 codec and commits its full-stream digest only
/// after this function succeeds. Caller-owned timeout may also drop this future.
pub(crate) async fn acquire_resistance(
    instruments: &[StudyInstrument],
    bounds: ResistanceSnapshotBounds,
    url: &str,
    key: &str,
    max_snapshot_bytes: usize,
    cancel: &CancellationToken,
) -> Result<ResistanceStudyInput, JobError> {
    bounds.validate()?;
    if instruments.len() > 1000
        || instruments.iter().enumerate().any(|(i, instrument)| {
            [
                &instrument.exchange,
                &instrument.category,
                &instrument.symbol,
            ]
            .into_iter()
            .any(|s| s.is_empty() || s.len() > 128 || s.chars().any(char::is_control))
                || instruments[..i].contains(instrument)
        })
    {
        return Err(JobError::new(
            "invalid_request",
            "Invalid resistance instrument scope",
        ));
    }
    let reader = Reader {
        client: reqwest::Client::new(),
        url: url.trim_end_matches('/'),
        key,
        budget: SnapshotBudget {
            limit: max_snapshot_bytes,
            setting: "max_snapshot_bytes",
        },
        cancel,
    };
    reader.check()?;
    let mut input = ResistanceStudyInput {
        instruments: Vec::new(),
        snapshot_hash: String::with_capacity(64),
        captured_at: chrono::Utc::now().to_rfc3339(),
    };
    let count = instruments.len();
    let mut retained = resistance_snapshot_bytes(&input)
        .saturating_add(CONTROL_BYTES)
        .saturating_add(
            count.saturating_mul(size_of::<ResistanceInstrumentInput>() + size_of::<i64>()),
        );
    if retained > max_snapshot_bytes {
        return Err(reader.budget.error());
    }
    input
        .instruments
        .try_reserve_exact(count)
        .map_err(|_| reader.budget.error())?;
    let mut ids = Vec::new();
    ids.try_reserve_exact(count)
        .map_err(|_| reader.budget.error())?;
    retained = resistance_snapshot_bytes(&input)
        .saturating_add(CONTROL_BYTES)
        .saturating_add(ids.capacity() * size_of::<i64>());
    if retained > max_snapshot_bytes {
        return Err(reader.budget.error());
    }
    let mut hash = Sha256::new();
    hash.update(b"resistance_exact_acquisition_v1\0");
    hash_record(&mut hash, &bounds);
    hash_record(&mut hash, &instruments.len());
    for instrument in instruments {
        reader.check()?;
        // Each identity fits control scratch; never serialize the whole scope.
        hash_record(&mut hash, instrument);
    }
    if !instruments.is_empty() {
        let catalog: InstrumentsResponse = reader
            .fetch(
                reader
                    .client
                    .get(format!("{}/v1/instruments", reader.url))
                    .header("x-api-key", key),
                retained,
            )
            .await?;
        let catalog_bytes = catalog
            .instruments
            .capacity()
            .saturating_mul(size_of::<setups_mdclient::CatalogInstrument>())
            .saturating_add(
                catalog
                    .instruments
                    .iter()
                    .map(|r| {
                        r.exchange.capacity()
                            + r.category.capacity()
                            + r.symbol.capacity()
                            + r.status.capacity()
                    })
                    .sum::<usize>(),
            );
        if retained.saturating_add(catalog_bytes) > max_snapshot_bytes {
            return Err(reader.budget.error());
        }
        for instrument in instruments {
            let mut matches = catalog.instruments.iter().filter(|row| {
                row.exchange == instrument.exchange
                    && row.category == instrument.category
                    && row.symbol == instrument.symbol
            });
            let row = matches.next().ok_or_else(|| {
                JobError::new(
                    "instrument_not_found",
                    "Instrument is absent from the source catalog",
                )
            })?;
            if matches.next().is_some()
                || !(1..=i64::from(i32::MAX)).contains(&row.id)
                || ids.contains(&row.id)
            {
                return Err(invalid());
            }
            ids.push(row.id);
        }
    }
    for (instrument, id) in instruments.iter().zip(ids.iter().copied()) {
        reader.check()?;
        let (origin, capture) = reader.guard(id, bounds.read_end(), None, retained).await?;
        let mut item = ResistanceInstrumentInput {
            source: ResistanceSourceDescriptor {
                instrument: instrument.clone(),
                instrument_id: id,
                source: SOURCE.into(),
                canonical_start_unix: origin,
                // Validate every raw HLC row against the entire closed read scope;
                // set the retained detector prefix boundary after acquisition.
                through_unix: bounds.read_end(),
                observation_cutoff: bounds.observation_cutoff,
                read_epoch: capture.epoch.clone(),
                read_revision: capture.revision.clone(),
            },
            bars: Vec::new(),
            candles: Vec::new(),
        };
        item.source.validate().map_err(|_| invalid())?;
        retained = retained.saturating_add(
            item.source.instrument.exchange.capacity()
                + item.source.instrument.category.capacity()
                + item.source.instrument.symbol.capacity()
                + item.source.source.capacity()
                + item.source.read_epoch.capacity()
                + item.source.read_revision.capacity(),
        );
        if retained > max_snapshot_bytes {
            return Err(reader.budget.error());
        }
        let mut cursor = None;
        while origin < bounds.read_end() {
            let (page, page_bytes) = reader
                .page(id, origin, bounds.read_end(), cursor, retained)
                .await?;
            let n_bars = page
                .candles
                .iter()
                .filter(|c| c.open_time_unix < bounds.through_unix)
                .count();
            let n_candles = page
                .candles
                .iter()
                .filter(|c| {
                    c.open_time_unix >= bounds.candles_from_unix
                        && c.open_time_unix < bounds.candles_to_unix
                })
                .count();
            let additional = n_bars
                .saturating_mul(size_of::<ResistanceInputBar>())
                .saturating_add(n_candles.saturating_mul(size_of::<OhlcCandle>()));
            if retained
                .saturating_add(page_bytes)
                .saturating_add(additional)
                > max_snapshot_bytes
            {
                return Err(reader.budget.error());
            }
            let before = item.bars.capacity() * size_of::<ResistanceInputBar>()
                + item.candles.capacity() * size_of::<OhlcCandle>();
            item.bars
                .try_reserve_exact(n_bars)
                .map_err(|_| reader.budget.error())?;
            item.candles
                .try_reserve_exact(n_candles)
                .map_err(|_| reader.budget.error())?;
            let after = item.bars.capacity() * size_of::<ResistanceInputBar>()
                + item.candles.capacity() * size_of::<OhlcCandle>();
            retained = retained.saturating_add(after.saturating_sub(before));
            if retained.saturating_add(page_bytes) > max_snapshot_bytes {
                return Err(reader.budget.error());
            }
            let mut last = cursor;
            for candle in page.candles {
                reader.check()?;
                let at = candle.open_time_unix;
                if candle.instrument_id != id
                    || at < origin
                    || at >= bounds.read_end()
                    || last.is_some_and(|p| at <= p)
                    || [&candle.open, &candle.volume, &candle.quote_turnover]
                        .into_iter()
                        .any(|s| s.len() > 128)
                    || [&candle.high, &candle.low, &candle.close]
                        .into_iter()
                        .any(|s| s.len() > 64)
                {
                    return Err(invalid());
                }
                let open = value(&candle.open, true)?;
                let high = value(&candle.high, true)?;
                let low = value(&candle.low, true)?;
                let close = value(&candle.close, true)?;
                value(&candle.volume, false)?;
                value(&candle.quote_turnover, false)?;
                if low > open || high < open {
                    return Err(invalid());
                }
                hash_record(&mut hash, &candle);
                let bar = ResistanceInputBar {
                    open_time_unix: at,
                    high: candle.high,
                    low: candle.low,
                    close: candle.close,
                };
                bar.validate(&item.source).map_err(|_| invalid())?;
                if at < bounds.through_unix {
                    retained = retained.saturating_add(
                        bar.high.capacity() + bar.low.capacity() + bar.close.capacity(),
                    );
                    item.bars.push(bar);
                }
                if at >= bounds.candles_from_unix && at < bounds.candles_to_unix {
                    item.candles.push(OhlcCandle {
                        open_time_unix: at,
                        open,
                        high,
                        low,
                        close,
                    });
                }
                if retained.saturating_add(page_bytes) > max_snapshot_bytes {
                    return Err(reader.budget.error());
                }
                last = Some(at);
            }
            match page.next_cursor_unix {
                None => break,
                Some(next) if last == Some(next) && cursor.is_none_or(|old| next > old) => {
                    cursor = Some(next)
                }
                _ => return Err(invalid()),
            }
        }
        let (confirmed_origin, token) = reader
            .guard(id, bounds.read_end(), Some(capture), retained)
            .await?;
        if confirmed_origin != origin {
            return Err(JobError::new(
                "source_changed_or_unproven",
                "Canonical origin changed during acquisition",
            ));
        }
        retained = retained
            .saturating_sub(
                item.source.read_epoch.capacity() + item.source.read_revision.capacity(),
            )
            .saturating_add(token.epoch.capacity() + token.revision.capacity());
        if retained > max_snapshot_bytes {
            return Err(reader.budget.error());
        }
        item.source.read_epoch = token.epoch;
        item.source.read_revision = token.revision;
        item.source.through_unix = bounds.through_unix;
        // Rows were checked incrementally, including their order and closure.
        // Do not reparse an entire retained prefix without cancellation points.
        item.source.validate().map_err(|_| invalid())?;
        if bounds.through_unix > origin
            && item.bars.first().map(|b| b.open_time_unix) != Some(origin)
        {
            return Err(invalid());
        }
        hash_record(&mut hash, &item.source);
        input.instruments.push(item);
    }
    reader.check()?;
    write!(&mut input.snapshot_hash, "{:x}", hash.finalize()).expect("fixed digest string");
    if retained > max_snapshot_bytes {
        return Err(reader.budget.error());
    }
    Ok(input)
}

#[cfg(test)]
#[path = "resistance_snapshot_tests.rs"]
mod tests;

#[path = "exact_snapshot.rs"]
pub(crate) mod exact;
