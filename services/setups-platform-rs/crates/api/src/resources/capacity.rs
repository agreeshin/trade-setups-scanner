use std::path::{Component, Path};

pub(super) const HISTORY_PAGE_MAX: u64 = 149 << 20;

/// A point-in-time ceiling, not a reservation or a per-job allowance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostCapacity {
    pub cpu_threads: usize,
    /// Additional bytes available before the dispatcher's safety reserve.
    /// None means unknown, not unlimited.
    pub available_bytes: Option<u64>,
}

impl HostCapacity {
    pub fn detect() -> Self {
        Self::detect_with_history(HISTORY_PAGE_MAX)
    }

    pub(super) fn detect_with_history(history: u64) -> Self {
        // On Linux the standard library accounts for affinity and cpuset.
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        let colocated = std::env::var_os("MARKET_DATA_COLOCATED").as_deref() == Some("1".as_ref());
        let host = Self::sample(threads, if colocated { history } else { 0 }, |path| std::fs::read_to_string(path).ok());
        #[cfg(test)]
        if std::env::var("HISTORY_TEST_LARGE_CPU").as_deref() == Ok("1") {
            return Self { cpu_threads: 56, ..host };
        }
        host
    }

    // A sibling service shares host RAM, not this process's private cgroup.
    pub(super) fn host_free() -> Option<u64> {
        Self::mem_available(&std::fs::read_to_string("/proc/meminfo").ok()?)
    }

    fn mem_available(text: &str) -> Option<u64> {
        let available = text.lines().find_map(|line| {
            line.strip_prefix("MemAvailable:")?
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse::<u64>()
                .ok()?
                .checked_mul(1024)
        })?;
        #[cfg(test)]
        if let Some(cap) = std::env::var_os("MIXED_TEST_AVAILABLE_MIB") {
            let mib = cap.to_str().unwrap().parse::<u64>().unwrap();
            return Some(available.min(mib.checked_mul(1 << 20).unwrap()));
        }
        Some(available)
    }

    fn sample(threads: usize, history: u64, read: impl Fn(&Path) -> Option<String>) -> Self {
        let mut capacity = Self {
            cpu_threads: threads.max(1),
            available_bytes: None,
        };
        let Some(groups) = read(Path::new("/proc/self/cgroup")) else {
            return capacity;
        };
        let Some(group) = groups.lines().find_map(|s| s.strip_prefix("0::/")) else {
            return capacity;
        };
        if Path::new(group)
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
        {
            return capacity;
        }
        capacity.available_bytes = read(Path::new("/proc/meminfo")).as_deref().and_then(Self::mem_available);
        // Protect host headroom, not the sibling container's private quota.
        capacity.available_bytes = capacity.available_bytes.map(|free| free.saturating_sub(history));
        let root = Path::new("/sys/fs/cgroup");
        // A parent may be constrained even when the leaf reports `max`.
        for dir in root
            .join(group)
            .ancestors()
            .take_while(|d| d.starts_with(root))
        {
            let cpu = read(&dir.join("cpu.max"));
            let quota = cpu.as_deref().and_then(|s| {
                let mut parts = s.split_whitespace();
                let quota = parts.next()?;
                let period = parts.next()?.parse::<u64>().ok()?;
                if period == 0 {
                    return None;
                }
                if quota == "max" {
                    return Some(threads);
                }
                usize::try_from(quota.parse::<u64>().ok()? / period).ok()
            });
            // A parent may not delegate CPU to this child. In that case
            // cpu.max is absent by design; continue checking the ancestors.
            let inherited = cpu.is_none() && (dir == root || read(&dir.join("cgroup.controllers"))
                .is_some_and(|s| !s.split_whitespace().any(|name| name == "cpu")));
            if !inherited {
                capacity.cpu_threads = capacity.cpu_threads.min(quota.unwrap_or(1).max(1));
            }
            let limit = read(&dir.join("memory.max"));
            if dir == root
                && limit.is_none()
                && cpu.is_none()
                && read(&dir.join("cgroup.controllers")).is_some()
            {
                continue;
            }
            if limit.as_deref().map(str::trim) == Some("max") {
                continue;
            }
            capacity.available_bytes = capacity.available_bytes.and_then(|host| {
                let max = limit?.trim().parse::<u64>().ok()?;
                let used = read(&dir.join("memory.current"))?
                    .trim()
                    .parse::<u64>()
                    .ok()?;
                Some(host.min(max.saturating_sub(used)))
            });
        }
        capacity
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_memory_requires_valid_available_kib() {
        for text in ["MemFree: 123 kB", "MemAvailable: 32 MB", "MemAvailable: 18446744073709551615 kB"] {
            assert_eq!(HostCapacity::mem_available(text), None);
        }
        assert_eq!(HostCapacity::mem_available("MemAvailable: 0 kB"), Some(0));
        assert_eq!(HostCapacity::mem_available("MemAvailable: 839680 kB"), Some(820 << 20));
    }

    #[test]
    fn respects_affinity_and_parent_limits_without_multiplying_ram() {
        let sample = |threads, cpu: &str, current: Option<&str>, history| {
            HostCapacity::sample(threads, history, |p| {
                Some(
                    match p.to_str()? {
                        "/proc/self/cgroup" => "0::/jobs/manual\n",
                        "/proc/meminfo" => "MemAvailable:  1048576 kB\n",
                        "/sys/fs/cgroup/cgroup.controllers" => "cpu memory",
                        "/sys/fs/cgroup/jobs/manual/cgroup.controllers" => "memory pids",
                        "/sys/fs/cgroup/jobs/manual/memory.max" => "max",
                        "/sys/fs/cgroup/jobs/cpu.max" => cpu,
                        "/sys/fs/cgroup/jobs/memory.max" => "2147483648",
                        "/sys/fs/cgroup/jobs/memory.current" => current?,
                        _ => return None,
                    }
                    .to_owned(),
                )
            })
        };
        for threads in [8, 56] {
            let full = sample(threads, "max 100000", Some("0"), 0);
            assert_eq!(full.cpu_threads, threads);
            assert_eq!(full.available_bytes, Some(1 << 30));
            let shared = sample(threads, "max 100000", Some("0"), HISTORY_PAGE_MAX);
            assert_eq!(shared.available_bytes, Some(875 << 20));
            assert_eq!(sample(threads, "max 100000", Some("0"), 16 << 20).available_bytes, Some(1008 << 20));
            let limited = sample(threads, "250000 100000", Some("1610612736"), 16 << 20);
            assert_eq!(limited.cpu_threads, 2);
            assert_eq!(limited.available_bytes, Some(1 << 29));
        }
        assert_eq!(
            sample(8, "50000 100000", Some("2147483649"), HISTORY_PAGE_MAX),
            HostCapacity {
                cpu_threads: 1,
                available_bytes: Some(0)
            }
        );
        assert_eq!(
            sample(56, "invalid", None, HISTORY_PAGE_MAX),
            HostCapacity {
                cpu_threads: 1,
                available_bytes: None
            }
        );
    }
}
