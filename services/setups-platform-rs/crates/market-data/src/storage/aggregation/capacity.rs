//! Admission for extra pages. The base live lane remains independent.
use std::sync::Mutex;
use tokio::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub enum Load {
    Low,
    Steady,
    Database,
    Runtime,
    Fresh,
}

/// Slot ceilings include already occupied catch-up slots and exclude other lanes' reserves.
#[derive(Clone, Copy)]
pub struct Sample {
    pub cpus: usize,
    pub memory_slots: usize,
    pub connection_slots: usize,
    pub load: Load,
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    pub configured: usize,
    pub cpu_ceiling: usize,
    pub limit: usize,
    pub busy: usize,
    pub last_claim_ms: Option<u64>,
    pub limited_by: Option<&'static str>,
}

struct State {
    fresh: usize,
    fresh_limit: usize,
    view: Snapshot,
    increase_after: Instant,
    pressure: Option<&'static str>,
}

pub struct Capacity(Mutex<State>, tokio::sync::watch::Sender<()>);

impl Sample {
    /// Sample off the async executor before updating the shared controller.
    pub fn detect(page_size: i64, connection_slots: usize, load: Load) -> Option<Self> {
        let threads = std::thread::available_parallelism().ok()?.get();
        let (cpus, free) = host_limits(threads, |p| std::fs::read_to_string(p).ok())?;
        let memory_slots = page_slots(free, u64::try_from(page_size).ok()?)?;
        Some(Self {
            cpus,
            memory_slots,
            connection_slots,
            load,
        })
    }
}

fn page_slots(free: u64, rows: u64) -> Option<usize> {
    let bytes = page_bytes(rows, super::FRAMES.len())?;
    usize::try_from(free.saturating_sub(512 << 20) / bytes).ok()
}

pub(super) fn page_bytes(rows: u64, frames: usize) -> Option<u64> {
    if rows == 0 || !(1..=super::FRAMES.len()).contains(&frames) {
        return None;
    }
    // Same probe, closed buckets and open heads as TS aggregationPageBudget.
    let projections = (rows.clamp(128, 1000) + 1) * frames as u64;
    rows.checked_add(1)?
        .checked_mul(4096)?
        .checked_add(projections * 12288)
}

fn host_limits(
    mut cpus: usize,
    read: impl Fn(&std::path::Path) -> Option<String>,
) -> Option<(usize, u64)> {
    use std::path::{Component, Path};
    let mut free = read(Path::new("/proc/meminfo"))?
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)?;
    let groups = read(Path::new("/proc/self/cgroup"))?;
    let group = groups.lines().find_map(|line| line.strip_prefix("0::/"))?;
    if Path::new(group)
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
    {
        return None;
    }
    let root = Path::new("/sys/fs/cgroup");
    for dir in root
        .join(group)
        .ancestors()
        .take_while(|d| d.starts_with(root))
    {
        let controllers = read(&dir.join("cgroup.controllers"))?;
        let inherited = |name| dir == root || !controllers.split_whitespace().any(|c| c == name);
        if let Some(cpu) = read(&dir.join("cpu.max")) {
            let mut fields = cpu.split_whitespace();
            let quota = fields.next()?;
            let period = fields.next()?.parse::<usize>().ok()?;
            if period == 0 {
                return None;
            }
            if quota != "max" {
                cpus = cpus.min((quota.parse::<usize>().ok()? / period).max(1));
            }
        } else if !inherited("cpu") {
            return None;
        }
        if let Some(max) = read(&dir.join("memory.max")) {
            if max.trim() != "max" {
                let used = read(&dir.join("memory.current"))?
                    .trim()
                    .parse::<u64>()
                    .ok()?;
                free = free.min(max.trim().parse::<u64>().ok()?.saturating_sub(used));
            }
        } else if !inherited("memory") {
            return None;
        }
    }
    Some((cpus, free))
}

impl Capacity {
    pub async fn monitor(
        &self,
        pool: &sqlx::PgPool,
        page_size: i64,
        pressure: &crate::bybit::websocket::Pressure,
        mut stop: tokio::sync::watch::Receiver<()>,
    ) -> Result<(), tokio::task::JoinError> {
        if self.snapshot().configured == 0 && self.fresh_workers() == 0 {
            return Ok(());
        }
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let scheduled =
                tokio::select! {biased; _=stop.changed()=>break, at=interval.tick()=>at};
            let lag = scheduled.elapsed();
            let slots = self.connection_slots(pool);
            let mut sample =
                tokio::task::spawn_blocking(move || Sample::detect(page_size, slots, Load::Steady))
                    .await?;
            if !matches!(stop.has_changed(), Ok(false)) {
                break;
            }
            if let Some(s) = &mut sample {
                s.load = Self::load(lag, pressure.allows_history());
            }
            self.update(sample);
        }
        self.update(None);
        Ok(())
    }

    fn load(lag: Duration, fresh_clear: bool) -> Load {
        // Provisional wake-up latency bands, not CPU utilization.
        if !fresh_clear {
            Load::Fresh
        } else if lag >= Duration::from_millis(100) {
            Load::Runtime
        } else if lag >= Duration::from_millis(20) {
            Load::Steady
        } else {
            Load::Low
        }
    }

    pub(super) fn fresh_workers(&self) -> usize {
        self.0.lock().unwrap().fresh
    }
    pub(super) fn fresh_limit(&self) -> usize {
        self.0.lock().unwrap().fresh_limit
    }

    /// Reserve dedicated Fresh lanes even while the base owners are starting.
    pub fn connection_slots(&self, pool: &sqlx::PgPool) -> usize {
        if pool.is_closed() {
            return 0;
        }
        pool.options()
            .get_max_connections()
            .saturating_sub(BASE_CONNECTIONS + self.fresh_workers() as u32) as usize
    }

    /// Never queue ahead of foreground requests, even if the last sample is stale.
    pub fn try_connection(
        &self,
        pool: &sqlx::PgPool,
    ) -> Option<(sqlx::pool::PoolConnection<sqlx::Postgres>, Permit<'_>)> {
        let slots = self.connection_slots(pool);
        let mut state = self.0.lock().unwrap();
        if state.view.busy >= state.view.limit.min(slots) {
            return None;
        }
        let db = pool.try_acquire()?;
        state.view.busy += 1;
        Some((db, Permit(self, Instant::now())))
    }
    pub fn new(configured: usize) -> Self {
        Self::with_fresh(configured, 0)
    }
    pub fn with_fresh(configured: usize, fresh: usize) -> Self {
        assert!(fresh <= 3);
        assert!(configured <= 16);
        Self(
            Mutex::new(State {
                fresh,
                fresh_limit: 0,
                view: Snapshot {
                    configured,
                    cpu_ceiling: 0,
                    limit: 0,
                    busy: 0,
                    last_claim_ms: None,
                    limited_by: Some(if configured == 0 {
                        "disabled"
                    } else {
                        "unknown"
                    }),
                },
                increase_after: Instant::now(),
                pressure: None,
            }),
            tokio::sync::watch::channel(()).0,
        )
    }

    pub fn inserted(&self, result: &crate::storage::InsertResult) {
        if result.inserted > 0 {
            self.1.send_replace(());
        }
    }

    pub fn subscribe_fresh(&self) -> tokio::sync::watch::Receiver<()> {
        self.1.subscribe()
    }

    pub fn snapshot(&self) -> Snapshot {
        self.0.lock().unwrap().view
    }

    pub fn foreground(&self, elapsed: Duration) {
        if elapsed >= Duration::from_secs(1) {
            self.slow("foreground", 0);
        }
    }

    fn slow(&self, reason: &'static str, ceiling: usize) {
        let mut state = self.0.lock().unwrap();
        if state.view.configured == 0 {
            return;
        }
        state.view.limit = state.view.limit.min(ceiling);
        state.pressure = Some(reason);
        state.view.limited_by = Some(reason);
        state.increase_after = Instant::now() + Duration::from_secs(2);
    }

    pub(super) async fn database<T, E>(
        &self,
        query: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let start = Instant::now();
        let result = query.await;
        if result.is_err() || start.elapsed() >= Duration::from_secs(1) {
            self.slow("database", 1);
        }
        result
    }

    pub fn update(&self, sample: Option<Sample>) {
        let mut state = self.0.lock().unwrap();
        let now = Instant::now();
        let mut view = state.view;
        let available = sample
            .filter(|s| s.cpus > 0)
            .map_or(0, |s| (s.cpus - 1).max(1).min(s.memory_slots));
        state.fresh_limit = state.fresh.min(available);
        let extra = available.saturating_sub(state.fresh_limit);
        if view.configured == 0 {
            return;
        }
        let Some(s) = sample.filter(|s| s.cpus > 0) else {
            state.view.cpu_ceiling = 0;
            state.view.limit = 0;
            state.view.limited_by = Some("unknown");
            return;
        };
        view.cpu_ceiling = view.configured.min((s.cpus - 1).max(1));
        let ceiling = view.cpu_ceiling.min(extra).min(s.connection_slots);
        view.limit = view.limit.min(ceiling);
        match s.load {
            Load::Database | Load::Runtime | Load::Fresh => {
                let fresh = matches!(s.load, Load::Fresh);
                view.limit = view.limit.min(usize::from(!fresh));
                state.pressure = Some(if fresh {
                    "fresh"
                } else if matches!(s.load, Load::Database) {
                    "database"
                } else {
                    "event_loop"
                });
                state.increase_after = now + Duration::from_secs(2);
            }
            Load::Low | Load::Steady if now >= state.increase_after => {
                state.pressure = None;
                if view.limit == 0 || matches!(s.load, Load::Low) {
                    view.limit = (view.limit + 1).min(ceiling);
                    state.increase_after = now + Duration::from_secs(1);
                }
            }
            _ => {}
        }
        view.limited_by = if view.limit < ceiling {
            Some(state.pressure.unwrap_or("recovery"))
        } else if ceiling < view.cpu_ceiling {
            Some(if s.memory_slots < s.connection_slots {
                "memory"
            } else {
                "database"
            })
        } else if ceiling < view.configured {
            Some("cpu")
        } else {
            None
        };
        state.view = view;
    }

    #[cfg(test)]
    fn try_acquire(&self) -> Option<Permit<'_>> {
        let mut state = self.0.lock().unwrap();
        if state.view.busy >= state.view.limit {
            return None;
        }
        state.view.busy += 1;
        Some(Permit(self, Instant::now()))
    }
}

#[must_use]
pub struct Permit<'a>(&'a Capacity, Instant);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.0.0.lock().unwrap();
        state.view.busy -= 1;
        state.view.last_claim_ms = Some(self.1.elapsed().as_millis() as u64);
    }
}

// Dedicated pool: live, history/repair, sequential reconciliation and ACK.
pub const BASE_CONNECTIONS: u32 = 3;

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn monitor_shutdown_and_lag() {
        assert!(matches!(
            Capacity::load(Duration::from_millis(19), true),
            Load::Low
        ));
        assert!(matches!(
            Capacity::load(Duration::from_millis(20), true),
            Load::Steady
        ));
        assert!(matches!(
            Capacity::load(Duration::from_millis(100), true),
            Load::Runtime
        ));
        assert!(matches!(
            Capacity::load(Duration::from_secs(1), false),
            Load::Fresh
        ));
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql:///unused")
            .unwrap();
        let pressure = Default::default();
        let c = Capacity::new(4);
        let (stop, rx) = tokio::sync::watch::channel(());
        let observe = async {
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let v = c.snapshot();
            if v.cpu_ceiling == 0 {
                assert_eq!(v.limit, 0);
            } else {
                assert!(v.limit <= v.cpu_ceiling);
            }
            eprintln!(
                "sample cpu_ceiling={} limit={} reason={:?}",
                v.cpu_ceiling, v.limit, v.limited_by
            );
            drop(stop);
        };
        let (result, ()) = tokio::join!(c.monitor(&pool, 1000, &pressure, rx), observe);
        result.unwrap();
        assert_eq!(c.snapshot().limit, 0);
    }
    #[tokio::test(start_paused = true)]
    async fn latency_feedback() {
        let c = Capacity::new(4);
        let sample = Some(Sample {
            cpus: 5,
            memory_slots: 4,
            connection_slots: 4,
            load: Load::Low,
        });
        c.update(sample);
        advance(Duration::from_secs(1)).await;
        c.update(sample);
        c.foreground(Duration::from_millis(999));
        assert_eq!(c.snapshot().limit, 2);
        c.database(async {
            advance(Duration::from_secs(1)).await;
            Ok::<_, ()>(())
        })
        .await
        .unwrap();
        assert_eq!(c.snapshot().limit, 1);
        assert_eq!(c.snapshot().limited_by, Some("database"));
        c.foreground(Duration::from_secs(1));
        c.update(sample);
        assert_eq!(c.snapshot().limit, 0);
        advance(Duration::from_secs(2)).await;
        c.update(sample);
        assert_eq!(c.snapshot().limit, 1);
        assert_eq!(c.database(async { Err::<(), _>(42) }).await, Err(42));
        assert_eq!(c.snapshot().limited_by, Some("database"));
    }
    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL"]
    async fn pool_reserve() -> Result<(), sqlx::Error> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .min_connections(4)
            .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await?;
        let c = Capacity::new(8);
        assert_eq!(c.connection_slots(&pool), 1);
        let sample = Sample {
            cpus: 8,
            memory_slots: 8,
            connection_slots: c.connection_slots(&pool),
            load: Load::Low,
        };
        c.update(Some(sample));
        let page = c.try_connection(&pool).unwrap();
        c.update(Some(Sample {
            connection_slots: 8,
            ..sample
        }));
        assert_eq!(c.connection_slots(&pool), 1);
        assert!(c.try_connection(&pool).is_none());
        assert_eq!(c.snapshot().last_claim_ms, None);
        assert_eq!(c.snapshot().busy, 1);
        let reserved = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::try_join!(pool.acquire(), pool.acquire(), pool.acquire())
        })
        .await
        .unwrap()?;
        assert!(pool.try_acquire().is_none());
        drop((reserved, page));
        assert_eq!(c.snapshot().busy, 0);
        pool.close().await;
        assert_eq!(c.connection_slots(&pool), 0);
        Ok(())
    }
    #[test]
    fn inherited_limits_and_page_reserve() {
        let sample = |used: &str| {
            host_limits(8, |p| {
                Some(
                    match p.to_str()? {
                        "/proc/self/cgroup" => "0::/parent/leaf",
                        "/proc/meminfo" => "MemAvailable: 1048576 kB",
                        "/sys/fs/cgroup/parent/cpu.max" => "350000 100000",
                        "/sys/fs/cgroup/parent/memory.max" => "2147483648",
                        "/sys/fs/cgroup/parent/memory.current" => used,
                        "/sys/fs/cgroup/parent/leaf/memory.max" => "max",
                        p if p.ends_with("cgroup.controllers") => "memory",
                        _ => return None,
                    }
                    .into(),
                )
            })
        };
        assert_eq!(sample("0"), Some((3, 1 << 30)));
        assert_eq!(sample("1610612736"), Some((3, 512 << 20)));
        assert_eq!(sample("bad"), None);
        let one = (512 << 20) + 1001 * (4096 + 11 * 12288);
        assert_eq!(page_slots(one - 1, 1000), Some(0));
        assert_eq!(page_slots(one, 1000), Some(1));
        assert_eq!(page_slots(one, u64::MAX), None);
    }
    use super::*;
    use tokio::time::advance;

    #[tokio::test(start_paused = true)]
    async fn ceilings_and_cleanup() {
        let mut s = Sample {
            cpus: 5,
            memory_slots: 3,
            connection_slots: 2,
            load: Load::Low,
        };
        let disabled = Capacity::new(0);
        disabled.update(Some(s));
        assert!(disabled.try_acquire().is_none());
        let c = Capacity::new(8);
        for expected in [1, 2, 2] {
            c.update(Some(s));
            assert_eq!(c.snapshot().limit, expected);
            advance(Duration::from_secs(1)).await;
        }
        let a = c.try_acquire().unwrap();
        let b = c.try_acquire().unwrap();
        assert!(c.try_acquire().is_none());
        s.memory_slots = 0;
        c.update(Some(s));
        assert_eq!(c.snapshot().limited_by, Some("memory"));
        assert_eq!(c.snapshot().busy, 2);
        advance(Duration::from_millis(17)).await;
        drop((a, b));
        assert_eq!(c.snapshot().last_claim_ms, Some(17));
        assert_eq!(c.snapshot().busy, 0);
        assert!(c.try_acquire().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn pressure_and_recovery() {
        let c = Capacity::new(6);
        let set = |load| {
            c.update(Some(Sample {
                cpus: 4,
                memory_slots: 8,
                connection_slots: 8,
                load,
            }))
        };
        for _ in 0..4 {
            set(Load::Low);
            advance(Duration::from_secs(1)).await;
        }
        assert_eq!(c.snapshot().limit, 3);
        set(Load::Database);
        assert_eq!(c.snapshot().limit, 1);
        advance(Duration::from_millis(1999)).await;
        set(Load::Low);
        assert_eq!(c.snapshot().limit, 1);
        advance(Duration::from_millis(1)).await;
        set(Load::Low);
        set(Load::Low);
        assert_eq!(c.snapshot().limit, 2);
        set(Load::Runtime);
        assert_eq!(c.snapshot().limit, 1);
        set(Load::Fresh);
        assert_eq!(c.snapshot().limited_by, Some("fresh"));
        assert!(c.try_acquire().is_none());
        advance(Duration::from_secs(2)).await;
        set(Load::Steady);
        assert_eq!(c.snapshot().limit, 1);
        c.update(None);
        assert!(c.try_acquire().is_none());
    }
}
