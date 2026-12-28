//! Admission for additional catch-up pages only. The base live lane remains independent.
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
    view: Snapshot,
    increase_after: Instant,
    pressure: Option<&'static str>,
}

pub struct Capacity(Mutex<State>);

impl Capacity {
    pub fn new(configured: usize) -> Self {
        assert!(configured <= 16);
        Self(Mutex::new(State {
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
        }))
    }

    pub fn snapshot(&self) -> Snapshot {
        self.0.lock().unwrap().view
    }

    pub fn update(&self, sample: Option<Sample>) {
        let mut state = self.0.lock().unwrap();
        let now = Instant::now();
        let mut view = state.view;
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
        let ceiling = view.cpu_ceiling.min(s.memory_slots).min(s.connection_slots);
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

    pub fn try_acquire(&self) -> Option<Permit<'_>> {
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

#[cfg(test)]
mod tests {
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
