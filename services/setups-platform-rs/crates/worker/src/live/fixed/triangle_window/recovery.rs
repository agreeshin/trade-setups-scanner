use super::*;

type Gap = (i64, String, i64, i64);

#[tokio::test]
#[ignore = "isolated PostgreSQL 16"]
async fn fresh_history_only_requests_uncovered_ready_windows_once() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let db = super::super::tests::Database::create(url.parse().unwrap()).await;
    let pool = &db.pool;
    sqlx::raw_sql(r#"
        create table aggregation_targets(instrument_id bigint,timeframe text,enabled boolean,revision bigint);
        create table instrument_watermarks(instrument_id bigint,latest_open_time timestamptz);
        create table aggregation_jobs(idempotency_key text unique,status text,kind text,instrument_id bigint,
            timeframes text[],from_unix bigint,to_unix bigint,checkpoint jsonb);
        insert into aggregation_targets select id,tf,id<>3,7 from generate_series(1,5) id
            cross join unnest(array['15m','30m','1h']) tf;
        insert into instrument_watermarks select id,to_timestamp(1800000000-case when id=2 then 120 else 60 end)
            from generate_series(1,5) id;
        insert into aggregation_jobs(instrument_id,status,kind,checkpoint)
            select id,case id when 4 then 'done' when 5 then 'queued' else 'running' end,'live',
            '{"live":{"floors":{"15m":1800000000,"30m":1799998200,"1h":1800000000}}}'::jsonb
            from generate_series(1,5) id;
        insert into aggregation_jobs values
            ('live-warmup:window:1:1h:1799992800:1800000000:7','running','history',1,array['1h'],1799992800,1800000000),
            ('live-warmup:window:5:15m:1799999100:1800000000:7','done','history',5,array['15m'],1799999100,1800000000);
    "#).execute(pool).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(128);
    let app = axum::Router::new().route("/v1/aggregates/jobs", axum::routing::post(
        move |axum::Json(body): axum::Json<serde_json::Value>| async move { tx.send(body).await.unwrap() },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let market = Arc::new(MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let end = 1_800_000_000;
    let mut gaps = Vec::new();
    for id in 1..=5 {
        for (tf, width) in [("15m", 900), ("30m", 1800), ("1h", 3600)] {
            gaps.push((id, tf.to_owned(), end - width, end));
        }
    }
    gaps.push(gaps[0].clone());
    let send = || request_uncovered(pool.clone(), market.clone(), gaps.clone(), (0, String::new()));
    send().await.unwrap();
    assert_eq!(rx.len(), 2);
    let mut expected = BTreeSet::from([(1, "15m".to_owned(), 900), (5, "1h".to_owned(), 3600)]);
    while let Ok(body) = rx.try_recv() {
        let id = body["instrumentId"].as_i64().unwrap();
        let tf = body["timeframes"][0].as_str().unwrap();
        let lo = body["fromUnix"].as_i64().unwrap();
        assert!(expected.remove(&(id, tf.to_owned(), end - lo)));
        assert_eq!(body["toUnix"], end);
        let key = format!("live-warmup:window:{id}:{tf}:{lo}:{end}:7");
        assert_eq!(body["idempotencyKey"], key);
        sqlx::query("insert into aggregation_jobs values($1,'queued','history',$2,array[$3],$4,$5)")
            .bind(key).bind(id).bind(tf).bind(lo).bind(end).execute(pool).await.unwrap();
    }
    assert!(expected.is_empty());
    send().await.unwrap();
    assert!(rx.is_empty());
    sqlx::raw_sql(r#"
        truncate aggregation_jobs, aggregation_targets, instrument_watermarks;
        insert into aggregation_targets select id,tf,true,7 from generate_series(1,848) id
            cross join unnest(array['15m','30m','1h']) tf;
        insert into instrument_watermarks select id,to_timestamp(case when id=848 then 1799999940 else 1799999880 end)
            from generate_series(1,848) id;
        insert into aggregation_jobs(instrument_id,status,kind,checkpoint)
            select id,'running','live','{"live":{"floors":{"15m":1799999100,"30m":1799998200,"1h":1800000000}}}'::jsonb
            from generate_series(1,848) id;
    "#).execute(pool).await.unwrap();
    let mut batch = Vec::new();
    for id in 1..=848 {
        for (tf, width) in [("15m", 900), ("30m", 1800), ("1h", 3600)] {
            batch.push((id, tf.to_owned(), end - width, end));
        }
    }
    let run = |after| request_uncovered(pool.clone(), market.clone(), batch.clone(), after);
    let mut cursor = run((0, String::new())).await.unwrap().unwrap();
    assert_eq!(rx.len(), 1);
    assert_eq!(rx.try_recv().unwrap()["idempotencyKey"], "live-warmup:window:848:1h:1799996400:1800000000:7");
    sqlx::query("update instrument_watermarks set latest_open_time=to_timestamp(1799999940)").execute(pool).await.unwrap();
    for first in [1, 65] {
        cursor = run(cursor).await.unwrap().unwrap();
        assert_eq!(rx.len(), 64);
        let ids: BTreeSet<_> = (0..64).map(|_| rx.try_recv().unwrap()["instrumentId"].as_i64().unwrap()).collect();
        assert_eq!(ids, (first..first+64).collect());
    }
    server.abort();
    db.close().await;
}

type Cursor = (i64, String);

pub(super) fn reap_request(requests: &mut tokio::task::JoinSet<Result<Option<Cursor>, sqlx::Error>>, after: &mut Cursor) {
    match requests.try_join_next() {
        Some(Ok(Ok(Some(last)))) => *after = last,
        Some(Ok(Err(error))) => eprintln!("triangle warmup admission failed: {error}"),
        Some(Err(error)) => eprintln!("triangle warmup task failed: {error}"),
        _ => {}
    }
}

pub(super) fn rotate_ready(rows: &mut Vec<(i64, String, i64, i64, String)>, after: &Cursor) {
    rows.sort_unstable();
    let start = rows.partition_point(|g| (g.0, &g.1) <= (after.0, &after.1));
    rows.rotate_left(start);
    rows.truncate(64);
}

impl<const B: bool> Engine<B> {
    pub(super) fn fresh_gaps(
        &self,
        missing: &BTreeSet<(i64, usize, i64)>,
        frames: &[TriangleWarmupFrame],
        target: i64,
    ) -> Vec<Gap> {
        let mut gaps = Vec::new();
        for &(id, index, at) in missing {
            if at != target { continue; }
            let Some(state) = self.states.get(&id) else { continue };
            let Some(event) = state.windows[index].back() else { continue };
            if event.close_at != at || event.bar.is_some() { continue; }
            gaps.push((id, frames[index].timeframe.clone(), event.open_at, at));
        }
        gaps
    }

    pub(super) fn warmup_gaps(&self, items: &[CatalogInstrument], frames: &[TriangleWarmupFrame],
        minute: i64, offset: &mut (usize, usize)) -> Vec<Gap> {
        let mut gaps = Vec::new();
        let count = items.len() * frames.len();
        for _ in 0..count {
            let pos = offset.0 % count;
            let skip = offset.1;
            *offset = ((pos + 1) % count, 0);
            let id = items[pos / frames.len()].id;
            let index = pos % frames.len();
            let Some(state) = self.states.get(&id) else { continue };
            let window = &state.windows[index];
            let frame = &frames[index];
            if InstrumentState::frame_ready(frame, window) { continue; }
            let mut events = window.iter().rev().filter(|e| e.close_at <= minute).skip(skip).peekable();
            let mut consumed = skip;
            while let Some(last) = events.next() {
                consumed += 1;
                if last.bar.is_some() { continue; }
                let mut from = last.open_at;
                while let Some(earlier) = events.next_if(|e| e.bar.is_none()) {
                    from = earlier.open_at;
                    consumed += 1;
                }
                gaps.push((id, frame.timeframe.clone(), from, last.close_at));
                if gaps.len() == 64 {
                    if events.peek().is_some() { *offset = (pos, consumed); }
                    return gaps;
                }
            }
        }
        gaps
    }
}

// One bounded batch per engine. Dropping the run's JoinSet cancels outstanding I/O.
pub(super) async fn request_windows(pool: PgPool, market: Arc<MarketDataClient>, gaps: Vec<Gap>) -> Result<(), sqlx::Error> {
    request_batch(pool, market, gaps, None).await.map(|_| ())
}

pub(super) async fn request_uncovered(pool: PgPool, market: Arc<MarketDataClient>, gaps: Vec<Gap>, after: Cursor) -> Result<Option<Cursor>, sqlx::Error> {
    let rows = sqlx::query_as::<_, Gap>(
        "select distinct g.id,g.tf,g.lo,g.hi from unnest($1::bigint[],$2::text[],$3::bigint[],$4::bigint[]) g(id,tf,lo,hi)
         join aggregation_jobs j on j.instrument_id=g.id and j.kind='live' and j.status in ('queued','running')
         where (j.checkpoint->'live'->'floors'->>g.tf)::bigint >= g.hi")
        .bind(gaps.iter().map(|g| g.0).collect::<Vec<_>>())
        .bind(gaps.iter().map(|g| g.1.as_str()).collect::<Vec<_>>())
        .bind(gaps.iter().map(|g| g.2).collect::<Vec<_>>())
        .bind(gaps.iter().map(|g| g.3).collect::<Vec<_>>())
        .fetch_all(&pool).await?;
    if rows.is_empty() { return Ok(None); }
    request_batch(pool, market, rows, Some(after)).await
}

async fn request_batch(pool: PgPool, market: Arc<MarketDataClient>, gaps: Vec<Gap>, after: Option<Cursor>) -> Result<Option<Cursor>, sqlx::Error> {
    use futures::{stream, StreamExt};
    let mut rows = sqlx::query_as::<_, (i64, String, i64, i64, String)>(
        "with wanted as (select g.id,g.tf,g.lo,g.hi,t.revision,
          concat('live-warmup:window:',g.id,':',g.tf,':',g.lo,':',g.hi,':',t.revision) as key
          from unnest($1::bigint[],$2::text[],$3::bigint[],$4::bigint[]) g(id,tf,lo,hi)
          join aggregation_targets t on t.instrument_id=g.id and t.timeframe=g.tf and t.enabled
          join instrument_watermarks w on w.instrument_id=g.id and w.latest_open_time >= to_timestamp(g.hi-60))
         select id,tf,lo,hi,key from wanted w
         where not exists(select 1 from aggregation_jobs j where j.idempotency_key=w.key)
           and not exists(
             select 1 from aggregation_jobs j
             where j.kind='history' and j.status in ('queued','running')
               and j.instrument_id=w.id and j.timeframes=array[w.tf]
               and j.from_unix<=w.lo and j.to_unix>=w.hi
               and j.idempotency_key=concat('live-warmup:window:',w.id,':',w.tf,':',j.from_unix,':',j.to_unix,':',w.revision))")
        .bind(gaps.iter().map(|g| g.0).collect::<Vec<_>>())
        .bind(gaps.iter().map(|g| g.1.as_str()).collect::<Vec<_>>())
        .bind(gaps.iter().map(|g| g.2).collect::<Vec<_>>())
        .bind(gaps.iter().map(|g| g.3).collect::<Vec<_>>())
        .fetch_all(&pool).await?;
    let mut cursor = None;
    if let Some(after) = after {
        rotate_ready(&mut rows, &after);
        cursor = rows.last().map(|g| (g.0, g.1.clone()));
    }
    let rejected = stream::iter(rows).map(|(id, tf, from, to, key)| {
        let market = market.clone();
        async move {
            if setups_domain::live_priority::active() { return 0usize; }
            usize::from(market.create_aggregation_job(id, &[tf], from, to, &key, Duration::from_secs(5)).await.is_err())
        }
    }).buffer_unordered(4).fold(0, |sum, n| async move { sum + n }).await;
    if rejected > 0 { eprintln!("triangle warmup requests not admitted: {rejected}"); }
    Ok(cursor)
}

// Store ranges rather than expanding a long outage into one entry per close.
fn next<const B: bool>(
    params: &VersionedTrianglesParams<B>,
    from: i64,
) -> Result<i64, WorkerError> {
    let mut at = i64::MAX;
    for tf in &params.indicator_params().timeframes {
        let step = timeframe_seconds(tf)?;
        let origin = if tf == "1w" { 4 * 86400 } else { 0 };
        at = at.min(from.saturating_add((origin - from).rem_euclid(step)));
    }
    Ok(at)
}

impl WindowState {
    pub(super) fn defer<const B: bool>(
        &mut self,
        p: &VersionedTrianglesParams<B>,
        start: i64,
        end: i64,
    ) -> Result<(), WorkerError> {
        let start = next(p, start)?;
        if start > end {
            return Ok(());
        }
        self.pending.push((start, end));
        self.pending.sort_unstable();
        self.pending.dedup_by(|b, a| {
            if b.0 <= a.1 + 60 {
                a.1 = a.1.max(b.1);
                true
            } else {
                false
            }
        });
        // A fragmented history can be replayed conservatively: publication is idempotent.
        if self.pending.len() > MAX_PENDING {
            let end = self.pending.last().unwrap().1;
            self.pending.truncate(MAX_PENDING);
            self.pending[MAX_PENDING - 1].1 = end;
        }
        Ok(())
    }

    pub(super) fn finish<const B: bool>(
        &mut self,
        p: &VersionedTrianglesParams<B>,
        at: i64,
    ) -> Result<(), WorkerError> {
        if let Some(i) = self.pending.iter().position(|&(a, b)| a <= at && at <= b) {
            let (a, b) = self.pending.remove(i);
            self.defer(p, a, at - 60)?;
            self.defer(p, at + 60, b)?;
        }
        Ok(())
    }
}

impl<const B: bool> Engine<B> {
    pub(super) async fn admit_durable(
        &mut self,
        items: &[CatalogInstrument],
        minute: i64,
        stored: &[Value],
        stop: &AtomicBool,
    ) -> Result<(), WorkerError> {
        // A failed read can leave a frame allocated before all detectors loaded.
        if items.iter().any(|i| !self.states.contains_key(&i.id) || self.detectors.iter().any(|d|
            !d.states.contains_key(&i.id) && !d.missing_floor.contains(&i.id))) {
            self.load_states(items, &self.frames(minute)?).await?;
        }
        // An instrument is admitted as soon as any detector has no durable
        // cursor for it yet (a profile added to a running group, or a new listing).
        let fresh: Vec<_> = items
            .iter()
            .filter(|i| {
                self.detectors.iter().any(|detector| {
                    detector
                        .states
                        .get(&i.id)
                        .is_some_and(|state| state.generation == 0)
                })
            })
            .cloned()
            .collect();
        if !fresh.is_empty() {
            self.persist(&fresh, minute, &mut BatchOutcome::default(), stored, stop)
                .await?;
        }
        Ok(())
    }

    // One bounded historical batch between live passes. Rotate past still absent bars.
    pub(super) async fn recover(
        &mut self,
        items: &[CatalogInstrument],
        minute: i64,
        stored: &[Value],
        stop: &AtomicBool,
        after: &mut (i64, i64),
    ) -> Result<(), WorkerError> {
        // Keep the historical backoff, but don't spend a fresh signal's TTL on it.
        let paused = self.recovery_resume.is_some_and(|until| Instant::now() < until);
        // The first retry can start after the closing minute, before any cursor exists.
        let mut close = i64::MIN;
        for frame in self.frames(minute)? {
            let step = timeframe_seconds(&frame.timeframe)?;
            close = close.max(minute - (minute - frame.start_unix).rem_euclid(step));
        }
        let cooling = self.fresh_retry.is_some_and(|(at, until)| at == close && Instant::now() < until);
        if paused && cooling {
            return Ok(());
        }
        let fresh_only = paused || (self.fresh_turn && !cooling);
        let minute = if fresh_only { close } else { minute };
        if !paused && self.recovery_resume.take().is_some() {
            *after = (0, 0);
        }
        // A fresh attempt must neither skip history nor monopolize retries on failure.
        self.fresh_turn = false;
        let history_cursor = after;
        let after = if fresh_only { self.fresh_cursor } else { *history_cursor };
        let mut at = i64::MAX;
        for item in items {
            if !self.states.contains_key(&item.id) {
                continue;
            }
            for detector in &self.detectors {
                let Some(s) = detector.states.get(&item.id) else {
                    continue;
                };
                let lower = (after.0 + if item.id > after.1 { 0 } else { 60 }).max(s.emit_from + 60);
                if fresh_only {
                    // A late bar can leave the cursor behind without a pending entry.
                    if lower <= minute && (minute > s.committed_open
                        || s.pending.last().is_some_and(|&(a, b)| a <= minute && minute <= b)) {
                        at = minute;
                        break;
                    }
                    continue;
                }
                at = at.min(next(&self.params, lower.max(s.committed_open + 60))?);
                for &(a, b) in &s.pending {
                    let candidate = next(&self.params, lower.max(a))?;
                    if candidate <= b {
                        at = at.min(candidate);
                        break;
                    }
                }
            }
        }
        // History may reach the same close before the fresh retry is due.
        if cooling && at == close {
            return Ok(());
        }
        if at > minute {
            if fresh_only {
                // Skip one status tick only after a nonempty sweep of this close.
                if self.fresh_cursor.0 == close {
                    self.fresh_retry = Some((close, Instant::now() + STATUS_POLL * 2));
                }
                self.fresh_cursor = (0, 0);
                return Ok(());
            }
            if after.0 != 0 {
                self.recovery_resume = Some(Instant::now() + Duration::from_secs(60));
            }
            *history_cursor = (0, 0);
            return Ok(());
        }
        let mut batch: Vec<_> = items
            .iter()
            .filter(|i| {
                (at, i.id) > after
                    && self.states.contains_key(&i.id)
                    && self.detectors.iter().any(|detector| {
                        detector.states.get(&i.id).is_some_and(|s| {
                            at > s.emit_from
                                && (at > s.committed_open
                                    || s.pending.iter().any(|&(a, b)| a <= at && at <= b))
                        })
                    })
            })
            .collect();
        batch.sort_unstable_by_key(|i| i.id);
        let batch: Vec<_> = batch.into_iter().take(READ_BATCH).cloned().collect();
        let last = batch
            .last()
            .ok_or_else(|| invalid("empty triangle recovery batch"))?
            .id;
        let frames = self.frames(at)?;
        // The history engine carries the same detectors, so one historical read
        // is evaluated by every profile; its frames are discarded afterwards.
        let mut history = Engine::with_detectors(
            self.pool.clone(),
            self.market.clone(),
            self.algorithm_id,
            self.detectors
                .iter()
                .map(|detector| ProfileSpec {
                    profile_id: detector.profile_id,
                    epoch: detector.epoch,
                    params: detector.params.clone(),
                    version: detector.version.clone(),
                    fixed_analytics: detector.fixed_analytics.clone(),
                })
                .collect(),
        );
        for item in &batch {
            history.states.insert(item.id, InstrumentState::new(frames.len()));
            for (live, replay) in self.detectors.iter().zip(&mut history.detectors) {
                if live.missing_floor.contains(&item.id) { continue; }
                let emit_from = live.states[&item.id].emit_from;
                replay.states.insert(item.id, DetectorState::new(emit_from, live.config_hash.clone()));
            }
        }
        self.scan.recovery = Some(at);
        let read = history.warmup(&batch, &frames, at).await;
        self.scan.sql += history.scan.sql;
        self.scan.archive_lag = history.scan.archive_lag;
        read?;
        let incomplete: HashSet<_> = batch
            .iter()
            .filter(|item| history.states[&item.id].needs_replay(at))
            .map(|item| item.id)
            .collect();
        let mut outcome = BatchOutcome::default();
        let targets = HashSet::from([at]);
        let (memory, _) = self.lease.as_ref().expect("admitted recovery");
        let states = &history.states;
        let detectors = &history.detectors;
        let Some(results) = compute_batch(memory, &batch, |item| {
            let windows = &states[&item.id].windows;
            detectors
                .iter()
                .enumerate()
                .map(|(_index, detector)| {
                    let Some(state) = detector.states.get(&item.id) else { return Ok(Vec::new()); };
                    #[cfg(test)]
                    if self.fail_evaluation.contains(&(_index, item.id)) {
                        return Err(invalid("injected recovery detector error"));
                    }
                    evaluate_instrument(&detector.params, windows, &targets, state.emit_from)
                })
                .collect::<Vec<_>>()
        })? else {
            self.scan.blocked = Some("cpu");
            return Ok(());
        };
        let now = chrono::Utc::now().timestamp();
        let mut changed = Vec::new();
        for (item, per_detector) in batch.into_iter().zip(results) {
            let mut any_changed = false;
            for (detector_index, (detector, setups)) in
                self.detectors.iter().zip(per_detector).enumerate()
            {
                if detector.missing_floor.contains(&item.id) { continue; }
                let Ok(setups) = setups else {
                    outcome.failed.insert((detector_index, item.id));
                    continue;
                };
                let s = &detector.states[&item.id];
                let mut recent = s.recent.clone();
                recent.retain(|entry| entry.expires_at >= now);
                for setup in setups {
                    let fingerprint = fingerprint(&detector.params, &setup)?;
                    if recent.iter().any(|entry| entry.fingerprint == fingerprint) {
                        continue;
                    }
                    recent.push(RecentSetup {
                        fingerprint,
                        expires_at: now + LATE_DEDUP_SECONDS,
                    });
                    outcome.setups.push((detector_index, item.id, setup));
                    outcome.recent.entry((detector_index, item.id)).or_default();
                }
                if incomplete.contains(&item.id)
                    && at <= s.committed_open
                    && !outcome.recent.contains_key(&(detector_index, item.id))
                {
                    continue;
                }
                recent.drain(..recent.len().saturating_sub(MAX_RECENT));
                outcome.recent.insert((detector_index, item.id), recent);
                any_changed = true;
            }
            if any_changed {
                changed.push(item);
            }
        }
        self.scan.failed.clone_from(&outcome.failed);
        outcome.recovered = Some((at, incomplete));
        if !changed.is_empty() {
            self.persist(&changed, at, &mut outcome, stored, stop)
                .await?;
            // Only fill overlapping holes after commit. A historical batch can
            // end before the live tail and must never replace the whole window.
            for item in &changed {
                let live = self.states.get_mut(&item.id).unwrap();
                let source = &history.states[&item.id];
                for (index, window) in live.windows.iter_mut().enumerate() {
                    let past = &source.windows[index];
                    for slot in window.iter_mut().filter(|e| e.bar.is_none() && e.close_at <= at) {
                        let Ok(pos) = past.binary_search_by_key(&slot.close_at, |e| e.close_at) else {
                            continue;
                        };
                        if past[pos].bar.is_some() {
                            let stamp = source.versions[&index][&slot.close_at];
                            live.versions.entry(index).or_default().insert(slot.close_at, stamp);
                            *slot = past[pos].clone();
                        }
                    }
                }
            }
            self.scan.late = outcome.setups.len();
        }
        if fresh_only {
            self.fresh_cursor = (at, last);
        } else {
            *history_cursor = (at, last);
            self.fresh_turn = at < close && items.iter().any(|item| {
                self.detectors.iter().any(|d| d.states.get(&item.id).is_some_and(|s| {
                    close > s.emit_from && (close > s.committed_open
                        || s.pending.last().is_some_and(|&(a, b)| a <= close && close <= b))
                }))
            });
        }
        Ok(())
    }
}
