use super::*;

type Gap = (i64, String, i64, i64);

impl<const B: bool> Engine<B> {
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
    use futures::{stream, StreamExt};
    let rows = sqlx::query_as::<_, (i64, String, i64, i64, String)>(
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
    let rejected = stream::iter(rows).map(|(id, tf, from, to, key)| {
        let market = market.clone();
        async move {
            if setups_domain::live_priority::active() { return 0usize; }
            usize::from(market.create_aggregation_job(id, &[tf], from, to, &key, Duration::from_secs(5)).await.is_err())
        }
    }).buffer_unordered(4).fold(0, |sum, n| async move { sum + n }).await;
    if rejected > 0 { eprintln!("triangle warmup requests not admitted: {rejected}"); }
    Ok(())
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
        if self
            .recovery_resume
            .is_some_and(|until| Instant::now() < until)
        {
            return Ok(());
        }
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
        if at > minute {
            if after.0 != 0 {
                self.recovery_resume = Some(Instant::now() + Duration::from_secs(60));
            }
            *after = (0, 0);
            return Ok(());
        }
        let mut batch: Vec<_> = items
            .iter()
            .filter(|i| {
                (at, i.id) > *after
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
        *after = (at, last);
        Ok(())
    }
}
