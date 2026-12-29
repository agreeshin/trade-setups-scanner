use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{Instant, sleep_until},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Priority {
    Fresh,
    History,
}
#[derive(Debug, PartialEq, Eq)]
pub enum AdmissionError {
    Full,
    Stopped,
}

// One instance per Bybit client, shared across all request lanes.
pub struct Gate(
    Mutex<State>,
    pub(super) tokio::sync::watch::Sender<bool>,
    pub(super) Duration,
);

pub struct RestOptions {
    rps: usize,
    timeout: Duration,
}

impl RestOptions {
    pub fn from_env() -> Result<Self, String> {
        Self::parse(|key| std::env::var(key))
    }

    pub(super) fn parse(
        get: impl Fn(&str) -> Result<String, std::env::VarError>,
    ) -> Result<Self, String> {
        let bounded = super::bounded_options(get);
        Ok(Self {
            rps: bounded("BYBIT_REST_MAX_RPS", 30, 60)?,
            timeout: Duration::from_millis(bounded("BYBIT_REQUEST_TIMEOUT_MS", 5000, 60000)? as u64),
        })
    }
}

impl Default for RestOptions {
    fn default() -> Self {
        Self::parse(|_| Err(std::env::VarError::NotPresent)).expect("valid REST defaults")
    }
}
struct State {
    queue: VecDeque<(Priority, Arc<Notify>)>,
    starts: VecDeque<Instant>,
    active: usize,
    fresh: usize,
    interval_ms: u64,
    min_interval_ms: u64,
    max_per_window: usize,
    cooldown: Instant,
    stopped: bool,
}

impl State {
    fn next(&self) -> Option<&Arc<Notify>> {
        if self.active >= 8 {
            return None;
        }
        let preferred = if self.fresh < 6 {
            Priority::Fresh
        } else {
            Priority::History
        };
        self.queue
            .iter()
            .find(|(p, _)| *p == preferred)
            .or_else(|| self.queue.front())
            .map(|(_, n)| n)
    }
    fn wake(&self) {
        if let Some(n) = self.next() {
            n.notify_one();
        }
    }
    fn deadline(&mut self, now: Instant) -> Instant {
        let window = Duration::from_secs(5);
        // Pacing after a ban can outlast the rolling window.
        let mut due = self.cooldown;
        if let Some(last) = self.starts.back() {
            due = due.max(*last + Duration::from_millis(self.interval_ms));
        }
        while self.starts.front().is_some_and(|t| *t + window <= now) {
            self.starts.pop_front();
        }
        if self.starts.is_empty() {
            self.cooldown = due;
        }
        if self.starts.len() >= self.max_per_window {
            due = due.max(self.starts[0] + window);
        }
        due
    }
}

#[must_use = "hold the permit until the HTTP operation finishes"]
pub struct Permit<'a> {
    gate: &'a Gate,
    waiting: Option<Arc<Notify>>,
}
impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut s = self.gate.0.lock().unwrap();
        if let Some(n) = &self.waiting {
            s.queue.retain(|(_, w)| !Arc::ptr_eq(w, n));
        } else {
            s.active -= 1;
        }
        s.wake();
    }
}

impl Gate {
    pub fn new(cooldown: Instant) -> Self {
        Self::configured(cooldown, RestOptions::default())
    }
    pub(super) fn configured(cooldown: Instant, options: RestOptions) -> Self {
        let min_interval_ms = 1000_u64.div_ceil(options.rps as u64);
        Self(
            Mutex::new(State {
                queue: VecDeque::new(),
                starts: VecDeque::new(),
                active: 0,
                fresh: 0,
                interval_ms: min_interval_ms.max(100),
                min_interval_ms,
                max_per_window: options.rps * 5,
                cooldown,
                stopped: false,
            }),
            tokio::sync::watch::channel(false).0,
            options.timeout,
        )
    }
    pub async fn acquire(&self, priority: Priority) -> Result<Permit<'_>, AdmissionError> {
        let n = Arc::new(Notify::new());
        {
            let mut s = self.0.lock().unwrap();
            if s.stopped {
                return Err(AdmissionError::Stopped);
            }
            if s.queue.len() >= 256 {
                return Err(AdmissionError::Full);
            }
            s.queue.push_back((priority, n.clone()));
        }
        let mut permit = Permit {
            gate: self,
            waiting: Some(n.clone()),
        };
        loop {
            let due = {
                let mut s = self.0.lock().unwrap();
                if s.stopped {
                    return Err(AdmissionError::Stopped);
                }
                if s.next().is_some_and(|w| Arc::ptr_eq(w, &n)) {
                    let now = Instant::now();
                    let due = s.deadline(now);
                    if due <= now {
                        s.queue.retain(|(_, w)| !Arc::ptr_eq(w, &n));
                        permit.waiting = None;
                        s.active += 1;
                        s.starts.push_back(now);
                        s.fresh = if priority == Priority::Fresh {
                            (s.fresh + 1).min(6)
                        } else {
                            0
                        };
                        s.wake();
                        return Ok(permit);
                    }
                    Some(due)
                } else {
                    None
                }
            };
            if let Some(t) = due {
                tokio::select! {_=sleep_until(t)=>{},_=n.notified()=>{}}
            } else {
                n.notified().await;
            }
        }
    }
    pub fn success(&self) {
        let mut s = self.0.lock().unwrap();
        s.interval_ms -= (s.interval_ms - s.min_interval_ms).div_ceil(20);
        s.wake();
    }
    pub async fn restore(
        db: &mut sqlx::PgConnection,
        options: RestOptions,
    ) -> Result<Self, sqlx::Error> {
        let saved = sqlx::query_scalar::<_, Option<String>>(
            "SELECT value->>'cooldownUntilIso' FROM service_state WHERE key='bybit_gate'",
        )
        .fetch_optional(db)
        .await?
        .flatten();
        let remaining = match saved {
            Some(iso) => {
                let until = chrono::DateTime::parse_from_rfc3339(&iso)
                    .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
                until
                    .signed_duration_since(chrono::Utc::now())
                    .max(chrono::TimeDelta::zero())
                    .to_std()
                    .unwrap()
            }
            None => Duration::ZERO,
        };
        Ok(Self::configured(Instant::now() + remaining, options))
    }

    pub async fn persist_throttle<'a>(
        &self,
        db: impl sqlx::Executor<'a, Database = sqlx::Postgres>,
        until: Instant,
        ip_ban: bool,
    ) -> Result<(), sqlx::Error> {
        let deadline = self.throttle(until, ip_ban);
        let remaining = deadline.saturating_duration_since(Instant::now());
        let iso =
            (chrono::Utc::now() + remaining).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        // TS writes canonical UTC strings with fixed millisecond precision.
        sqlx::query("INSERT INTO service_state(key,value) VALUES ('bybit_gate',jsonb_build_object('cooldownUntilIso',$1::text))
            ON CONFLICT(key) DO UPDATE SET value=jsonb_build_object('cooldownUntilIso',
                greatest(service_state.value->>'cooldownUntilIso',$1::text)), updated_at=statement_timestamp()")
            .bind(iso).execute(db).await?;
        Ok(())
    }

    pub(super) fn throttle(&self, until: Instant, ip_ban: bool) -> Instant {
        let mut s = self.0.lock().unwrap();
        if ip_ban && !s.stopped {
            self.1.send_replace(false);
        }
        s.interval_ms = if ip_ban {
            10000
        } else {
            (s.interval_ms * 2).min(10000)
        };
        let min = if ip_ban {
            Duration::from_secs(600)
        } else {
            Duration::ZERO
        };
        s.cooldown = s.cooldown.max(until).max(Instant::now() + min);
        s.cooldown
    }
    pub fn stop(&self) {
        let mut s = self.0.lock().unwrap();
        s.stopped = true;
        self.1.send_replace(true);
        for (_, n) in s.queue.drain(..) {
            n.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Priority::*, *};
    #[tokio::test(start_paused = true)]
    async fn configured_rate() {
        for (rps, minimum) in [(1, 1000), (30, 34), (60, 17)] {
            let start = Instant::now();
            let gate = Gate::configured(
                start,
                RestOptions {
                    rps,
                    ..Default::default()
                },
            );
            drop(gate.acquire(History).await.unwrap());
            drop(gate.acquire(Fresh).await.unwrap());
            assert_eq!(start.elapsed(), Duration::from_millis(minimum.max(100)));
            for _ in 0..200 {
                gate.success();
            }
            let s = gate.0.lock().unwrap();
            assert_eq!(s.interval_ms, minimum);
            assert_eq!(s.max_per_window, 5 * rps);
        }
        for (key, value) in [
            ("BYBIT_REST_MAX_RPS", "61"),
            ("BYBIT_REQUEST_TIMEOUT_MS", "60001"),
            ("BYBIT_REST_MAX_RPS", "0"),
        ] {
            assert!(
                RestOptions::parse(|k| if k == key {
                    Ok(value.into())
                } else {
                    Err(std::env::VarError::NotPresent)
                })
                .is_err()
            );
        }
    }
    #[tokio::test(start_paused = true)]
    async fn cooldown() {
        let start = Instant::now();
        let gate = Gate::new(start + Duration::from_secs(2));
        drop(gate.acquire(History).await.unwrap());
        assert_eq!(start.elapsed().as_secs(), 2);
        gate.throttle(start + Duration::from_secs(3), false);
        drop(gate.acquire(Fresh).await.unwrap());
        assert_eq!(start.elapsed().as_secs(), 3);
        gate.success();
        assert_eq!(gate.0.lock().unwrap().interval_ms, 191);
        let end = gate.throttle(start, true);
        gate.throttle(start, false);
        drop(gate.acquire(History).await.unwrap());
        assert_eq!(Instant::now(), end);
        assert_eq!(start.elapsed().as_secs(), 603);
        drop(gate.acquire(Fresh).await.unwrap());
        assert_eq!(start.elapsed().as_secs(), 613);
    }
    #[tokio::test(start_paused = true)]
    async fn bounded_cancel_stop() {
        let gate = Arc::new(Gate::new(Instant::now()));
        let mut active = Vec::new();
        for _ in 0..8 {
            active.push(gate.acquire(Fresh).await.unwrap());
        }
        let mut tasks = Vec::new();
        for _ in 0..256 {
            let g = gate.clone();
            tasks.push(tokio::spawn(
                async move { g.acquire(History).await.map(drop) },
            ));
        }
        while gate.0.lock().unwrap().queue.len() < 256 {
            tokio::task::yield_now().await;
        }
        assert_eq!(gate.acquire(Fresh).await.err(), Some(AdmissionError::Full));
        let task = tasks.pop().unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(gate.0.lock().unwrap().queue.len(), 255);
        gate.stop();
        for task in tasks {
            assert_eq!(task.await.unwrap(), Err(AdmissionError::Stopped));
        }
        drop(active);
        assert_eq!(gate.0.lock().unwrap().active, 0);
    }
    #[tokio::test(start_paused = true)]
    async fn history_after_six() {
        let gate = Gate::new(Instant::now());
        for _ in 0..5 {
            drop(gate.acquire(Fresh).await.unwrap());
        }
        let request = async |p| {
            let _permit = gate.acquire(p).await.unwrap();
            Instant::now()
        };
        let (history, a, b) = tokio::join!(biased;request(History),request(Fresh),request(Fresh));
        assert!(a < history && history < b);
    }
}
