use super::HostCapacity;
#[cfg(target_os = "linux")]
mod history_listener;
use super::capacity::HISTORY_PAGE_MAX;
use std::sync::{Arc, Mutex};
use std::time::Instant;

const MAX_EXTRA_ACTUAL_READS: usize = 3;

#[derive(Default)]
struct Usage {
    #[cfg(test)]
    history_releases: u64,
    #[cfg(target_os = "linux")]
    history_owner: Option<std::fs::File>,
    history_epoch: u128,
    history: HistoryPage,
    last_pressure: Option<Instant>,
    threads: usize,
    bytes: u64,
    pending: u64,
}

// Sequence numbers belong to one synchronized worker epoch. A restart always
// starts unknown; loss of transport is not evidence that the page finished.
#[derive(Default, Debug, PartialEq, Eq)]
enum HistoryPage {
    #[default]
    Unknown,
    Idle(u64),
    Active { sequence: u64, bytes: u64 },
}

impl HistoryPage {
    fn reserved(&self) -> u64 {
        match *self {
            Self::Unknown => HISTORY_PAGE_MAX,
            Self::Idle(_) => 0,
            Self::Active { bytes, .. } => bytes,
        }
    }
}

/// Share one instance across compute lanes. Waiters belong to the calling futures.
pub struct ComputeBudget {
    actual_reads: tokio::sync::Semaphore,
    admission: tokio::sync::Mutex<()>,
    fresh_pressure: setups_mdclient::FreshPressure,
    cpu_reserve: usize,
    memory_reserve: u64,
    memory_ceiling: u64,
    usage: Mutex<Usage>,
    released: tokio::sync::Notify,
}

/// Move into the worker, not the future awaiting its result.
#[must_use]
pub struct ComputeLease {
    owner: Arc<ComputeBudget>,
    threads: usize,
    bytes: u64,
    pending: u64,
}

#[derive(Clone, Copy, PartialEq)]
enum Admission {
    Packet,
    Memory,
    ReservedCpu,
}

impl ComputeBudget {
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn history_releases(&self) -> u64 {
        self.usage.lock().unwrap().history_releases
    }

    #[cfg(test)]
    pub(crate) fn admission_busy(&self) -> bool {
        self.admission.try_lock().is_err()
    }

    #[cfg(test)]
    pub(crate) fn compute_usage(&self) -> (usize,u64,u64) {
        let usage = self.usage.lock().unwrap();
        (usage.threads,usage.bytes,usage.pending)
    }

    #[cfg(test)]
    pub(crate) fn assert_compute_released(&self) {
        let usage = self.usage.lock().unwrap();
        assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
    }

    #[cfg(test)]
    pub(crate) fn io_reservation(&self) -> u64 {
        let usage = self.usage.lock().unwrap();
        assert_eq!(usage.threads, 0);
        assert_eq!(usage.bytes, usage.pending);
        usage.bytes
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn assert_manual_released(&self, history_active: bool) {
        self.assert_compute_released();
        let usage = self.usage.lock().unwrap();
        if history_active {
            assert!(matches!(usage.history, HistoryPage::Active { bytes: 1.., .. }));
        } else {
            assert_eq!(usage.history, HistoryPage::Idle(1));
        }
    }

    pub fn process() -> &'static Arc<Self> {
        static BUDGET: std::sync::LazyLock<Arc<ComputeBudget>> =
            std::sync::LazyLock::new(|| ComputeBudget::new(1, 512 << 20, u64::MAX));
        &BUDGET
    }

    pub fn new(cpu_reserve: usize, memory_reserve: u64, memory_ceiling: u64) -> Arc<Self> {
        Arc::new(Self {
            actual_reads: tokio::sync::Semaphore::new(MAX_EXTRA_ACTUAL_READS),
            admission: tokio::sync::Mutex::new(()),
            fresh_pressure: Default::default(),
            cpu_reserve,
            memory_reserve,
            memory_ceiling,
            usage: Mutex::new(Usage { history_epoch: rand::random(), ..Usage::default() }),
            released: tokio::sync::Notify::new(),
        })
    }

    pub fn fresh_pressure(&self) -> &setups_mdclient::FreshPressure {
        &self.fresh_pressure
    }

    // Only speculative inputs use this allowance. Keep room for the serial
    // input and its replay, and never wait for CPU while reserving extra I/O.
    pub(crate) fn try_actual_read(self: &Arc<Self>, bytes: u64) -> Option<impl Send + '_> {
        self.actual_read_with(bytes, HostCapacity::detect, self.fresh_pressure.overloaded())
    }

    fn actual_read_with(
        self: &Arc<Self>, bytes: u64, sample: impl FnOnce() -> HostCapacity, pressure: Option<bool>,
    ) -> Option<(tokio::sync::SemaphorePermit<'_>, ComputeLease)> {
        if pressure != Some(false) { return None; }
        let permit = self.actual_reads.try_acquire().ok()?;
        let _turn = self.admission.try_lock().ok()?;
        let mut usage = self.usage.lock().expect("compute budget poisoned");
        let host = sample();
        let readers = MAX_EXTRA_ACTUAL_READS - self.actual_reads.available_permits();
        if readers >= host.cpu_threads.saturating_sub(self.cpu_reserve)
            || host.available_bytes?.saturating_sub(self.memory_reserve).saturating_sub(usage.pending)
                .min(self.memory_ceiling.saturating_sub(usage.bytes)) < bytes.checked_mul(3)?
        {
            return None;
        }
        usage.bytes += bytes;
        usage.pending += bytes;
        Some((permit, ComputeLease { owner: self.clone(), threads: 0, bytes, pending: bytes }))
    }

    // Called only by blocking search workers. Keep FIFO position across control polls.
    pub(crate) fn search_packet(
        self: &Arc<Self>, wanted: usize, bytes: usize, deadline: Instant,
        stopped: impl Fn() -> bool,
    ) -> Option<(usize, Box<dyn Send>)> {
        tokio::runtime::Handle::current().block_on(async {
            let request = self.acquire_packet(wanted, bytes as u64, 0);
            tokio::pin!(request);
            while !stopped() {
                let remaining = deadline.checked_duration_since(Instant::now())?;
                if let Ok(lease) = tokio::time::timeout(remaining.min(std::time::Duration::from_millis(100)), &mut request).await {
                    return Some((lease.threads(), Box::new(lease) as Box<dyn Send>));
                }
            }
            None
        })
    }

    pub async fn acquire_replay_page(bars: usize) -> Box<dyn Send> {
        // Estimate transient detector output and JSON scratch; input is already resident.
        Box::new(Self::process().acquire_packet(1, (bars as u64) * 4096, 0).await)
    }

    pub(crate) async fn acquire_packet(
        self: &Arc<Self>,
        wanted: usize,
        shared: u64,
        scratch: u64,
    ) -> ComputeLease {
        self.acquire_packet_with(wanted, shared, scratch, HostCapacity::detect_with_history).await
    }

    async fn acquire_packet_with(
        self: &Arc<Self>,
        wanted: usize,
        shared: u64,
        scratch: u64,
        sample: impl Fn(u64) -> HostCapacity,
    ) -> ComputeLease {
        self.wait_for(|| self.acquire_with(wanted, shared, scratch, &sample)).await
    }

    pub fn fixed_reserve(self: &Arc<Self>) -> setups_worker::live::FixedReserve {
        let budget = Arc::clone(self);
        Arc::new(move |bytes| {
            let lease = budget.try_reserve_memory(bytes)?;
            Some(Box::new(move || lease.try_reserved_cpu().map(|grant| Box::new(grant) as Box<dyn Send>)))
        })
    }

    /// Nonblocking live I/O reservation. Do not jump an existing admission turn.
    pub fn try_reserve_memory(self: &Arc<Self>, bytes: u64) -> Option<ComputeLease> {
        if bytes == 0 { return None; }
        let _turn = self.admission.try_lock().ok()?;
        self.admit_kind(Admission::Memory, 0, bytes, 0, |history| {
            (HostCapacity::detect_with_history(history), self.fresh_pressure.overloaded(), Instant::now())
        })
    }

    pub(crate) async fn reserve_replay(self: &Arc<Self>, bytes: u64) -> Result<ComputeLease, u64> {
        if bytes > self.memory_ceiling { return Err(self.memory_ceiling); }
        self.wait_for(|| {
            let mut limit = self.memory_ceiling;
            let lease = self.admit_kind(Admission::Memory, 0, bytes, 0, |history| {
                let host = HostCapacity::detect_with_history(history);
                if host.available_bytes.is_none() { limit = limit.min(512 << 20); }
                (host, self.fresh_pressure.overloaded(), Instant::now())
            });
            if bytes > limit { Some(Err(limit)) } else { lease.map(Ok) }
        }).await
    }

    async fn wait_for<T>(&self, mut attempt: impl FnMut() -> Option<T>) -> T {
        loop {
            // Hold FIFO priority across releases, never during computation.
            // Rotate after a bounded turn if the requested memory cannot fit.
            let _turn = self.admission.lock().await;
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
            loop {
                let released = self.released.notified();
                if let Some(lease) = attempt() {
                    return lease;
                }
                if tokio::time::timeout_at(deadline, released).await.is_err() {
                    break;
                }
            }
        }
    }

    pub fn try_live_extra(self: &Arc<Self>, wanted: usize, scratch: u64) -> Option<(usize, Box<dyn Send>)> {
        self.live_extra_with(wanted, scratch, HostCapacity::detect_with_history)
    }

    fn live_extra_with(self: &Arc<Self>, wanted: usize, scratch: u64,
        sample: impl FnOnce(u64) -> HostCapacity) -> Option<(usize, Box<dyn Send>)> {
        if wanted == 0 || scratch == 0 { return None; }
        let _turn = self.admission.try_lock().ok()?;
        let lease = self.acquire_with(wanted, 0, scratch, |history| {
            let mut host = sample(history);
            // The serial lane already uses the reserved CPU. Never borrow the
            // last compute slot on a single CPU or without memory telemetry.
            if host.cpu_threads <= self.cpu_reserve || host.available_bytes.is_none() {
                host.available_bytes = Some(0);
            }
            host
        })?;
        Some((lease.threads(), Box::new(lease)))
    }

    /// Grant up to `wanted` workers and charge shared data only once.
    pub fn try_acquire(
        self: &Arc<Self>,
        wanted: usize,
        shared: u64,
        per_thread: u64,
    ) -> Option<ComputeLease> {
        let _turn = self.admission.try_lock().ok()?;
        self.acquire_with(wanted, shared, per_thread, HostCapacity::detect_with_history)
    }

    fn acquire_with(
        self: &Arc<Self>,
        wanted: usize,
        shared: u64,
        per_thread: u64,
        sample: impl FnOnce(u64) -> HostCapacity,
    ) -> Option<ComputeLease> {
        self.admit(wanted, shared, per_thread, |history| {
            (sample(history), self.fresh_pressure.overloaded(), Instant::now())
        })
    }

    fn admit(
        self: &Arc<Self>,
        wanted: usize,
        shared: u64,
        per_thread: u64,
        sample: impl FnOnce(u64) -> (HostCapacity, Option<bool>, Instant),
    ) -> Option<ComputeLease> {
        self.admit_kind(Admission::Packet, wanted, shared, per_thread, sample)
    }

    fn admit_kind(
        self: &Arc<Self>, kind: Admission, wanted: usize, shared: u64, per_thread: u64,
        sample: impl FnOnce(u64) -> (HostCapacity, Option<bool>, Instant),
    ) -> Option<ComputeLease> {
        // Serialize sampling with reservations and transitions to resident memory.
        let mut usage = self.usage.lock().expect("compute budget poisoned");
        let history = usage.history.reserved();
        #[cfg(target_os = "linux")]
        let history = match &usage.history_owner {
            // Idle describes the last page, not whether the next worker participates.
            Some(owner) if history < HISTORY_PAGE_MAX && !matches!(
                Self::try_history_lock(owner), Ok(None)
            ) => HISTORY_PAGE_MAX,
            _ => history,
        };
        let (host, pressure, now) = sample(history);
        let mut ceiling = host.cpu_threads.saturating_sub(self.cpu_reserve).max(1);
        if pressure == Some(true) {
            usage.last_pressure = Some(now);
        } else if pressure.is_none() {
            // Missing live samples are common during offline studies. Keep
            // headroom without indefinitely serializing the whole host.
            ceiling = ceiling.min((host.cpu_threads - host.cpu_threads.div_ceil(8)).max(1));
        }
        if let Some(last) = usage.last_pressure {
            // Restore one eighth per second, independent of polling frequency.
            let seconds = now.saturating_duration_since(last).as_secs().min(8) as usize;
            ceiling = ceiling.min(2 + seconds * host.cpu_threads.div_ceil(8));
        }
        let mut cpu = ceiling.saturating_sub(usage.threads);
        if pressure == Some(true) {
            cpu = cpu.min(1);
        }
        let free = match host.available_bytes {
            // No new memory: even a fully reserved host must be able to drain its work.
            _ if kind == Admission::ReservedCpu => {
                if host.available_bytes.is_none() { cpu = cpu.min(1usize.saturating_sub(usage.threads)); }
                0
            }
            Some(bytes) => bytes
                .checked_sub(self.memory_reserve)?
                .checked_sub(usage.pending)?,
            // Without telemetry allow only one bounded serial working set.
            None => {
                if usage.bytes != 0 || usage.threads != 0 { return None; }
                cpu = cpu.min(1usize.saturating_sub(usage.threads));
                512 << 20
            }
        }
        .min(self.memory_ceiling.checked_sub(usage.bytes)?);
        let scratch = free.checked_sub(shared)?;
        let mut threads = wanted.min(cpu);
        if per_thread != 0 {
            threads = threads.min(usize::try_from(scratch / per_thread).unwrap_or(usize::MAX));
        }
        if threads == 0 && kind != Admission::Memory {
            return None;
        }
        let bytes = shared + per_thread * threads as u64;
        usage.threads += threads;
        usage.bytes += bytes;
        usage.pending += bytes;
        Some(ComputeLease {
            owner: Arc::clone(self),
            threads,
            bytes,
            pending: bytes,
        })
    }
}

// Not exposed to clients until the colocated worker handshake fences old epochs.
#[allow(dead_code)]
impl ComputeBudget {
    #[cfg(target_os = "linux")]
    async fn serve_history_request(
        &self,
        socket: tokio::net::UnixStream,
        owner: &std::fs::File,
        deadline: tokio::time::Instant,
        slot: tokio::sync::OwnedSemaphorePermit,
    ) -> std::io::Result<()> {
        self.serve_history_request_with(socket, owner, HostCapacity::host_free, deadline, slot).await
    }

    #[cfg(target_os = "linux")]
    async fn serve_history_request_with(
        &self,
        mut socket: tokio::net::UnixStream,
        owner: &std::fs::File,
        host_free: impl FnOnce() -> Option<u64>,
        deadline: tokio::time::Instant,
        _slot: tokio::sync::OwnedSemaphorePermit,
    ) -> std::io::Result<()> {
        use std::io::ErrorKind;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        // One frame per connection. Never restart the clock on partial reads.
        tokio::time::timeout_at(deadline, async {
            let mut frame = Vec::new();
            BufReader::with_capacity(256, &mut socket).take(256).read_until(b'\n', &mut frame).await?;
            if tokio::time::Instant::now() >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
            let reply = self.history_request(&mut frame.as_slice(), owner, host_free)?;
            socket.write_all(format!("{reply}\n").as_bytes()).await
        }).await.map_err(|_| std::io::Error::from(ErrorKind::TimedOut))?
    }

    #[cfg(target_os = "linux")]
    fn history_request(
        &self,
        reader: &mut impl std::io::BufRead,
        owner: &std::fs::File,
        host_free: impl FnOnce() -> Option<u64>,
    ) -> std::io::Result<serde_json::Value> {
        use serde_json::{Value, json};
        use std::io::{BufRead, Error, ErrorKind, Read};
        let invalid = || Error::new(ErrorKind::InvalidData, "invalid history request");
        // The socket owner supplies I/O deadlines and closes on framing errors.
        let mut frame = Vec::new();
        reader.take(256).read_until(b'\n', &mut frame)?;
        if frame.last() != Some(&b'\n') {
            return Err(invalid());
        }
        let args: Vec<Value> = serde_json::from_slice(&frame).map_err(|_| invalid())?;
        let number = |v: &Value| v.as_u64().ok_or_else(invalid);
        let epoch = |v: &Value| {
            let text = v.as_str().ok_or_else(invalid)?;
            let id = text.parse::<u128>().map_err(|_| invalid())?;
            (id.to_string() == text).then_some(id).ok_or_else(invalid)
        };
        match args.as_slice() {
            [Value::String(op)] if op == "epoch" => {
                let id = self.usage.lock().expect("compute budget poisoned").history_epoch;
                Ok(json!(id.to_string()))
            }
            [Value::String(op), id] if op == "rotate" => {
                Ok(json!(self.rotate_history(epoch(id)?, owner)?.map(|e| e.to_string())))
            }
            [Value::String(op), id, seq, bytes] if op == "sync" => {
                let active = if bytes.is_null() { None } else { Some(number(bytes)?) };
                Ok(json!(self.sync_history(epoch(id)?, number(seq)?, active)))
            }
            [Value::String(op), id, seq, bytes] if op == "reserve" => {
                Ok(json!(self.reserve_history(epoch(id)?, number(seq)?, number(bytes)?, host_free)))
            }
            [Value::String(op), id, seq] if op == "release" => {
                Ok(json!(self.release_history(epoch(id)?, number(seq)?)))
            }
            _ => Err(invalid()),
        }
    }

    // Reopen the pinned inode: a cloned descriptor would share the same flock.
    #[cfg(target_os = "linux")]
    fn try_history_lock(owner: &std::fs::File) -> std::io::Result<Option<std::fs::File>> {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::MetadataExt;
        let guard = std::fs::File::open(format!("/proc/self/fd/{}", owner.as_raw_fd()))?;
        if guard.metadata()?.nlink() == 0 {
            return Err(std::io::ErrorKind::NotFound.into());
        }
        match guard.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
        Ok(Some(guard))
    }

    #[cfg(target_os = "linux")]
    fn rotate_history(&self, epoch: u128, owner: &std::fs::File) -> std::io::Result<Option<u128>> {
        // Admission must never mistake our rotation lock for a worker's lock.
        let mut usage = self.usage.lock().expect("compute budget poisoned");
        let Some(_guard) = Self::try_history_lock(owner)? else { return Ok(None) };
        if usage.history_epoch != epoch {
            return Ok(None);
        }
        usage.history_epoch = rand::random();
        usage.history = HistoryPage::Unknown;
        Ok(Some(usage.history_epoch))
    }

    fn sync_history(&self, epoch: u128, sequence: u64, active: Option<u64>) -> bool {
        let mut usage = self.usage.lock().expect("compute budget poisoned");
        if usage.history_epoch != epoch {
            return false;
        }
        let page = match active {
            None => HistoryPage::Idle(sequence),
            Some(bytes @ 1..=HISTORY_PAGE_MAX) => HistoryPage::Active { sequence, bytes },
            _ => return false,
        };
        if usage.history != HistoryPage::Unknown {
            return usage.history == page;
        }
        usage.history = page;
        drop(usage);
        self.released.notify_waiters();
        true
    }

    fn reserve_history(&self, epoch: u128, sequence: u64, bytes: u64, host_free: impl FnOnce() -> Option<u64>) -> bool {
        let mut usage = self.usage.lock().expect("compute budget poisoned");
        if usage.history_epoch != epoch { return false; }
        let page = HistoryPage::Active { sequence, bytes };
        let HistoryPage::Idle(previous) = usage.history else {
            return usage.history == page;
        };
        if previous.checked_add(1) != Some(sequence) || !(1..=HISTORY_PAGE_MAX).contains(&bytes) {
            return false;
        }
        // Node checks its own cgroup. Only unplaced Rust reservations compete here.
        let free = host_free().and_then(|n| n.checked_sub(self.memory_reserve))
            .and_then(|n| n.checked_sub(usage.pending));
        if !free.is_some_and(|n| n >= bytes) {
            return false;
        }
        usage.history = page;
        true
    }

    fn release_history(&self, epoch: u128, sequence: u64) -> bool {
        let mut usage = self.usage.lock().expect("compute budget poisoned");
        if usage.history_epoch != epoch { return false; }
        match usage.history {
            HistoryPage::Active { sequence: current, .. } if current == sequence => {
                usage.history = HistoryPage::Idle(sequence);
                #[cfg(test)]
                { usage.history_releases += 1; }
                drop(usage);
                self.released.notify_waiters();
                true
            }
            HistoryPage::Idle(last) => last == sequence,
            _ => false,
        }
    }
}

impl ComputeLease {
    pub(crate) fn trim_replay(&mut self, resident: u64, scratch: u64) {
        assert_eq!(self.threads, 0);
        assert_eq!(self.pending, self.bytes);
        let bytes = resident.checked_add(scratch).expect("replay reservation overflow");
        assert!(bytes <= self.bytes);
        let mut usage = self.owner.usage.lock().expect("compute budget poisoned");
        usage.bytes -= self.bytes - bytes;
        usage.pending -= self.pending - scratch;
        self.bytes = bytes;
        self.pending = scratch;
        drop(usage);
        self.owner.released.notify_waiters();
    }

    pub fn try_reserved_cpu(&self) -> Option<ComputeLease> {
        if self.threads != 0 || self.bytes == 0 { return None; }
        let _turn = self.owner.admission.try_lock().ok()?;
        self.owner.admit_kind(Admission::ReservedCpu, 1, 0, 0, |history| {
            (HostCapacity::detect_with_history(history), self.owner.fresh_pressure.overloaded(), Instant::now())
        })
    }

    pub(crate) async fn acquire_reserved_cpu(&self) -> ComputeLease {
        assert_eq!(self.threads, 0);
        self.owner.wait_for(|| self.owner.admit_kind(Admission::ReservedCpu, 1, 0, 0, |history| {
            (HostCapacity::detect_with_history(history), self.owner.fresh_pressure.overloaded(), Instant::now())
        })).await
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    /// Trim unused capacity before starting work, never after marking pages resident.
    pub(crate) fn trim_manual_wave(&mut self, shared: u64, scratch: u64, ceiling: u64) -> u64 {
        assert_eq!(self.pending, self.bytes);
        assert_eq!(self.bytes, shared + scratch * self.threads as u64);
        assert!(ceiling >= scratch);
        // Archived execution only supports widths 1, 2 and 4.
        let threads = if self.threads == 3 { 2 } else { self.threads };
        let wave = ceiling.min(scratch * threads as u64);
        let bytes = shared + wave;
        if threads != self.threads || bytes != self.bytes {
            let mut usage = self.owner.usage.lock().expect("compute budget poisoned");
            usage.threads -= self.threads - threads;
            usage.bytes -= self.bytes - bytes;
            usage.pending -= self.pending - bytes;
            self.threads = threads;
            self.bytes = bytes;
            self.pending = bytes;
            drop(usage);
            self.owner.released.notify_waiters();
        }
        wave
    }

    /// Only for pages already populated and retained until this lease ends.
    /// Scratch space that may be freed and reallocated must stay pending.
    pub fn mark_resident(&mut self, additional: u64) {
        assert!(
            additional <= self.pending,
            "resident memory exceeds reservation"
        );
        self.owner
            .usage
            .lock()
            .expect("compute budget poisoned")
            .pending -= additional;
        self.pending -= additional;
    }
}

impl Drop for ComputeLease {
    fn drop(&mut self) {
        let mut usage = self.owner.usage.lock().expect("compute budget poisoned");
        usage.threads -= self.threads;
        usage.bytes -= self.bytes;
        usage.pending -= self.pending;
        drop(usage);
        self.owner.released.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn history_worker_disconnect_restores_headroom_without_restarting_rust() -> std::io::Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let epoch = pool.usage.lock().unwrap().history_epoch;
        let root = std::env::temp_dir().join(format!("history-{epoch:x}"));
        std::fs::DirBuilder::new().mode(0o700).create(&root)?;
        let _cleanup = TestDir(root.clone());
        let stop = tokio_util::sync::CancellationToken::new();
        let server = pool.start_history_listener(Some(&root), true, stop.clone())?.unwrap();
        let manual = || pool.acquire_with(2, 24 << 20, 128 << 20,
            |page| capacity((820 << 20) - page));
        let worker = std::fs::File::open(root.join("owner"))?;
        worker.try_lock().unwrap();
        assert!(pool.sync_history(epoch, 0, None));
        assert!(pool.reserve_history(epoch, 1, 16 << 20, || Some(820 << 20)));
        let active = manual().unwrap();
        assert_eq!(active.threads(), 2);
        assert!(pool.release_history(epoch, 1));
        drop(worker);
        // The restored static reserve cannot revoke an earlier 280 MiB grant.
        // Check a full page while still coordinated, before switching to legacy.
        assert!(manual().is_none());
        let owner = std::fs::File::open(root.join("owner"))?;
        let full_page = || -> std::io::Result<bool> {
            let current = pool.usage.lock().unwrap().history_epoch;
            let next = pool.rotate_history(current, &owner)?.unwrap();
            let worker = std::fs::File::open(root.join("owner"))?;
            worker.try_lock().unwrap();
            assert!(pool.sync_history(next, 0, None));
            let admitted = pool.reserve_history(next, 1, HISTORY_PAGE_MAX, || Some(820 << 20));
            if admitted { assert!(pool.release_history(next, 1)); }
            Ok(admitted)
        };
        assert!(!full_page()?);
        drop(active);
        assert!(full_page()?);
        let last = pool.usage.lock().unwrap().history_epoch;
        owner.try_lock().unwrap();
        let active = manual().unwrap();
        assert_eq!(active.threads(), 2);
        stop.cancel();
        server.await.unwrap();
        assert!(!pool.sync_history(last, 1, None));
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), HISTORY_PAGE_MAX);
        assert!(manual().is_none());
        drop(active);
        assert_eq!(manual().unwrap().threads(), 1);
        drop(owner);
        assert_eq!(manual().unwrap().threads(), 1);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn history_listener_bounds_clients_and_restarts_after_cancellation() -> std::io::Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{UnixListener, UnixStream};
        use tokio::time::{Duration, timeout};
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let epoch = pool.usage.lock().unwrap().history_epoch;
        let root = std::env::temp_dir().join(format!("history-{epoch:x}"));
        std::fs::DirBuilder::new().mode(0o700).create(&root)?;
        let cleanup = TestDir(root.clone());
        let address = root.join("dispatcher.sock");
        let owner = std::fs::File::create_new(root.join("owner"))?;
        timeout(Duration::from_secs(3), async {
            let stop = tokio_util::sync::CancellationToken::new();
            let listener = history_listener::HistoryListener::bind(&address, owner.try_clone()?)?;
            let slots = listener.slots.clone();
            let server = tokio::spawn(listener.run(pool.clone(), stop.clone()));
            assert_eq!(UnixListener::bind(&address).unwrap_err().kind(), std::io::ErrorKind::AddrInUse);
            let mut bad = UnixStream::connect(&address).await?;
            bad.write_all(b"[\"invalid\"]\n").await?;
            assert_eq!(bad.read(&mut [0]).await?, 0);
            let mut first = UnixStream::connect(&address).await?;
            first.write_all(b"[\"epoch\"]").await?;
            while slots.available_permits() != 0 { tokio::task::yield_now().await; }
            let mut second = UnixStream::connect(&address).await?;
            second.write_all(b"[\"epoch\"]\n").await?;
            assert!(timeout(Duration::from_millis(20), second.readable()).await.is_err());
            first.write_all(b"\n").await?;
            for mut client in [first, second] {
                let mut reply = String::new();
                client.read_to_string(&mut reply).await?;
                assert_eq!(reply, format!("\"{epoch}\"\n"));
            }
            let mut stalled = UnixStream::connect(&address).await?;
            while slots.available_permits() != 0 { tokio::task::yield_now().await; }
            stop.cancel();
            server.await.unwrap()?;
            assert_eq!(stalled.read(&mut [0]).await?, 0);
            assert_eq!(slots.available_permits(), 1);
            assert!(!address.try_exists()?);

            let stop = tokio_util::sync::CancellationToken::new();
            let listener = history_listener::HistoryListener::bind(&address, owner.try_clone()?)?;
            let slots = listener.slots.clone();
            let server = tokio::spawn(listener.run(pool.clone(), stop.clone()));
            assert!(pool.sync_history(epoch, 0, None));
            let mut client = UnixStream::connect(&address).await?;
            client.write_all(format!("[\"reserve\",\"{epoch}\",1,1]\n").as_bytes()).await?;
            let mut reply = String::new();
            client.read_to_string(&mut reply).await?;
            let granted: bool = serde_json::from_str(&reply)?;
            std::fs::remove_file(&address)?;
            let replacement = UnixListener::bind(&address)?;
            stop.cancel();
            server.await.unwrap()?;
            let _peer = UnixStream::connect(&address).await?;
            replacement.accept().await?;
            assert_eq!(slots.available_permits(), 1);
            assert_eq!(pool.usage.lock().unwrap().history.reserved(), u64::from(granted));
            if granted { assert!(pool.release_history(epoch, 1)); }
            Ok::<(), std::io::Error>(())
        }).await??;
        drop(cleanup);
        assert!(!root.try_exists()?);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    struct TestDir(std::path::PathBuf);
    #[cfg(target_os = "linux")]
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires market-data dependencies, Node and util-linux flock"]
    async fn node_history_page_roundtrip() -> std::io::Result<()> {
        history_roundtrip(false).await
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires disposable AGGREGATION_GAPS_TEST_DATABASE_URL, Node and util-linux flock"]
    async fn postgres_history_page_roundtrip() -> std::io::Result<()> {
        assert!(std::env::var_os("AGGREGATION_GAPS_TEST_DATABASE_URL").is_some());
        history_roundtrip(true).await
    }

    #[cfg(target_os = "linux")]
    fn postgres_worker(path: &std::path::Path, socket: &std::path::Path) -> tokio::process::Command {
        let mut cmd = tokio::process::Command::new("npm");
        cmd.args(["test", "--", "test/integration/aggregation-gaps.test.ts", "-t"])
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../market-data"))
            .env("HISTORY_TEST_LOCK", path).env("HISTORY_TEST_SOCKET", socket)
            .env("HISTORY_TEST_MEMORY", "model").kill_on_drop(true);
        cmd
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires disposable AGGREGATION_GAPS_TEST_DATABASE_URL, Node and util-linux flock"]
    async fn measured_history_page_roundtrip() -> std::io::Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        use tokio::time::{Duration, timeout};
        assert!(std::env::var_os("AGGREGATION_GAPS_TEST_DATABASE_URL").is_some());
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let initial = pool.usage.lock().unwrap().history_epoch;
        let root = std::env::temp_dir().join(format!("history-{initial:x}"));
        std::fs::DirBuilder::new().mode(0o700).create(&root)?;
        let _cleanup = TestDir(root.clone());
        let path = root.join("owner");
        let address = root.join("dispatcher.sock");
        let stop = tokio_util::sync::CancellationToken::new();
        assert!(pool.start_history_listener(None, true, stop.clone())?.is_none());
        assert!(pool.start_history_listener(Some(&root), false, stop.clone()).is_err());
        assert!(!address.try_exists()?);
        let server = pool.start_history_listener(Some(&root), true, stop.clone())?.unwrap();
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), HISTORY_PAGE_MAX);
        let owner = std::fs::File::open(&path)?;
        let mut node = postgres_worker(&path, &address).arg("Rust history admission|bounds a sparse gap page")
            .env("HISTORY_TEST_MEMORY", "measured")
            .env("HISTORY_DISPATCH_DIR", &root).spawn()?;
        let status = timeout(Duration::from_secs(30), node.wait()).await;
        let after_exit = pool.acquire_with(2, 24 << 20, 128 << 20, |page| {
            assert_eq!(page, HISTORY_PAGE_MAX);
            capacity((820 << 20) - page)
        }).unwrap();
        assert_eq!(after_exit.threads(), 1);
        drop(after_exit);
        {
            let usage = pool.usage.lock().unwrap();
            assert_ne!(usage.history_epoch, initial);
            assert_eq!(usage.history, HistoryPage::Idle(1));
            assert_eq!(usage.history.reserved(), 0);
        }
        stop.cancel();
        server.await.unwrap();
        assert!(status??.success());
        assert!(!address.try_exists()?);
        owner.try_lock().unwrap();
        assert_eq!(pool.usage.lock().unwrap().history, HistoryPage::Unknown);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires local Docker and HISTORY_TEST_IMAGE built from infra/market-data/Dockerfile"]
    async fn alpine_history_listener_roundtrip() -> std::io::Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        use std::process::Stdio;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::time::{Duration, timeout};
        let image = std::env::var("HISTORY_TEST_IMAGE").unwrap();
        let root = std::env::temp_dir().join(format!("history-{:x}", rand::random::<u128>()));
        std::fs::DirBuilder::new().mode(0o700).create(&root)?;
        let _cleanup = TestDir(root.clone());
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let stop = tokio_util::sync::CancellationToken::new();
        let server = pool.start_history_listener(Some(&root), true, stop.clone())?.unwrap();
        let mut client = tokio::process::Command::new("docker")
            .args(["run", "--rm", "--pull=never", "-i", "--network=none", "-e", "BACKUP_SCOPE=test",
                "-e", "HISTORY_DISPATCH_DIR=/run/history-dispatch", "--mount"])
            .arg(format!("type=bind,src={},dst=/run/history-dispatch", root.display()))
            .arg(image).args(["node", "--input-type=module", "-e", r#"
                import { configuredHistoryOwner } from './dist/aggregation/history-socket.js';
                import { once } from 'node:events';
                const owner = configuredHistoryOwner(process.env.HISTORY_DISPATCH_DIR);
                const timer = setTimeout(() => process.exit(2), 10000);
                if (!await owner.runPage(16 << 20, async () => {
                    process.stdout.write('A');
                    const [signal] = await once(process.stdin, 'data');
                    process.stdin.pause();
                    if (signal.toString() !== 'R') throw Error('missing release');
                })) throw Error('page denied');
                clearTimeout(timer);
            "#]).stdin(Stdio::piped()).stdout(Stdio::piped()).kill_on_drop(true).spawn()?;
        timeout(Duration::from_secs(30), async {
            assert_eq!(client.stdout.take().unwrap().read_u8().await?, b'A');
            assert_eq!(pool.usage.lock().unwrap().history.reserved(), 16 << 20);
            let owner = std::fs::File::open(root.join("owner"))?;
            assert!(ComputeBudget::try_history_lock(&owner)?.is_none());
            let lease = pool.acquire_with(2, 24 << 20, 128 << 20, |page| capacity((820 << 20) - page)).unwrap();
            assert_eq!(lease.threads(), 2);
            client.stdin.take().unwrap().write_all(b"R").await?;
            assert!(client.wait().await?.success());
            assert_eq!(pool.usage.lock().unwrap().history, HistoryPage::Idle(1));
            assert!(ComputeBudget::try_history_lock(&owner)?.is_some());
            stop.cancel();
            server.await.unwrap();
            drop(lease);
            assert!(!root.join("dispatcher.sock").try_exists()?);
            Ok::<_, std::io::Error>(())
        }).await??;
        assert_eq!(Arc::strong_count(&pool), 1);
        drop(pool);
        let next = ComputeBudget::new(1, 512 << 20, u64::MAX);
        assert!(next.start_history_listener(None, true, Default::default())?.is_none());
        assert_eq!(next.usage.lock().unwrap().history.reserved(), HISTORY_PAGE_MAX);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    async fn history_roundtrip(postgres: bool) -> std::io::Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        use std::time::Duration;
        use tokio::time::{Instant, timeout};
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let initial = pool.usage.lock().unwrap().history_epoch;
        let root = std::env::temp_dir().join(format!("history-{initial:x}"));
        std::fs::DirBuilder::new().mode(0o700).create(&root)?;
        let cleanup = TestDir(root.clone());
        let path = root.join("owner");
        let address = root.join("dispatcher.sock");
        let owner = std::fs::File::create_new(&path)?;
        let listener = tokio::net::UnixListener::bind(&address)?;
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let mut command = if postgres {
            let mut cmd = postgres_worker(&path, &address);
            cmd.arg("Rust history admission");
            cmd
        } else {
            let mut cmd = tokio::process::Command::new("node");
            cmd.args(["--import", "tsx", "test/history-roundtrip.mjs"]).arg(&path).arg(&address);
            cmd
        };
        let mut node = command
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../market-data"))
            .kill_on_drop(true).spawn()?;
        let free = if postgres { 793 << 20 } else { 820 << 20 };
        let threads = || pool.acquire_with(2, 24 << 20, 128 << 20,
            |page| capacity(free - page)).unwrap().threads();
        let denied = ["epoch", "rotate", "sync", "deny"];
        for step in denied.into_iter().filter(|_| postgres)
            .chain(["epoch", "rotate", "sync", "reserve", "work", "release"]) {
            let (socket, _) = timeout(Duration::from_secs(15), listener.accept()).await??;
            if step == "reserve" { assert_eq!(threads(), 2); }
            if step == "work" {
                let epoch = pool.usage.lock().unwrap().history_epoch;
                assert!(pool.rotate_history(epoch, &owner)?.is_none());
                let expected = if postgres { 4 * 4096 + 129 * 12288 } else { 133 << 20 };
                assert_eq!(pool.usage.lock().unwrap().history.reserved(), expected);
                assert_eq!(threads(), 1);
            }
            let slot = slots.clone().try_acquire_owned().unwrap();
            assert!(slots.clone().try_acquire_owned().is_err());
            pool.serve_history_request_with(socket, &owner, || Some(if step == "deny" { 513 << 20 } else { free }),
                Instant::now() + Duration::from_secs(2), slot).await?;
            if step == "deny" { assert_eq!(pool.usage.lock().unwrap().history.reserved(), 0); }
            assert_eq!(slots.available_permits(), 1);
        }
        assert!(timeout(Duration::from_secs(5), node.wait()).await??.success());
        assert_eq!(threads(), 2);
        owner.try_lock().unwrap();
        drop((listener, owner, cleanup));
        assert!(!root.try_exists()?);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn history_deadline_returns_slot_after_slow_read_or_blocked_write() {
        use std::io::ErrorKind;
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::UnixStream;
        use tokio::time::Instant;
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let owner = std::fs::File::open("/dev/null").unwrap();
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let serve = |socket, deadline| pool.serve_history_request(
            socket, &owner, deadline, slots.clone().try_acquire_owned().unwrap(),
        );
        let (socket, mut peer) = UnixStream::pair().unwrap();
        let deadline = Instant::now() + Duration::from_millis(80);
        let drip = async {
            for byte in b"[\"epoch\"]\n" {
                if peer.write_all(&[*byte]).await.is_err() { break; }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        };
        let (result, ()) = tokio::join!(serve(socket, deadline), drip);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(slots.available_permits(), 1);

        let (socket, mut peer) = UnixStream::pair().unwrap();
        socket.writable().await.unwrap();
        loop {
            match socket.try_write(&[0; 4096]) {
                Ok(n) => assert!(n > 0),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
        peer.write_all(b"[\"epoch\"]\n").await.unwrap();
        let result = serve(socket, Instant::now() + Duration::from_millis(50)).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(slots.available_permits(), 1);

        let (socket, mut peer) = UnixStream::pair().unwrap();
        peer.write_all(b"[\"epoch\"]\n").await.unwrap();
        serve(socket, Instant::now() + Duration::from_secs(1)).await.unwrap();
        let mut reply = String::new();
        peer.read_to_string(&mut reply).await.unwrap();
        assert_eq!(reply, format!("\"{}\"\n", pool.usage.lock().unwrap().history_epoch));
        assert_eq!(slots.available_permits(), 1);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn history_socket_samples_host_and_charges_pending_short_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::UnixStream;
        let pool = ComputeBudget::new(1, 512 << 20, 280 << 20);
        let epoch = pool.usage.lock().unwrap().history_epoch;
        assert!(pool.sync_history(epoch, 0, None));
        let manual = pool.acquire_with(2, 24 << 20, 128 << 20, |_| capacity(820 << 20)).unwrap();
        assert_eq!(manual.threads(), 2);
        let owner = std::fs::File::open("/dev/null").unwrap();
        let frame = format!("[\"reserve\",\"{epoch}\",1,{}]\n", 28 << 20);
        for (free, expected) in [(None, false), (Some((820 << 20) - 1), false), (Some(820 << 20), true)] {
            assert_eq!(pool.history_request(&mut frame.as_bytes(), &owner, || free).unwrap(), expected);
        }
        assert!(pool.release_history(epoch, 1));
        drop(manual);
        let (socket, mut peer) = UnixStream::pair().unwrap();
        peer.write_all(format!("[\"reserve\",\"{epoch}\",2,1]\n").as_bytes()).await.unwrap();
        let slot = std::sync::Arc::new(tokio::sync::Semaphore::new(1)).try_acquire_owned().unwrap();
        let before = HostCapacity::host_free().unwrap();
        pool.serve_history_request(socket, &owner, tokio::time::Instant::now() + std::time::Duration::from_secs(1), slot).await.unwrap();
        let after = HostCapacity::host_free().unwrap();
        let mut reply = String::new();
        peer.read_to_string(&mut reply).await.unwrap();
        let granted: bool = serde_json::from_str(&reply).unwrap();
        if (before > 512 << 20) == (after > 512 << 20) {
            assert_eq!(granted, before > 512 << 20);
        }
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), u64::from(granted));
        if granted { assert!(pool.release_history(epoch, 2)); }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn history_frames_are_bounded_and_do_not_hold_budget_while_reading() {
        use std::io::{BufReader, ErrorKind, Write};
        use std::os::unix::net::UnixStream;
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let owner = std::fs::File::open("/dev/null").unwrap();
        let epoch = pool.usage.lock().unwrap().history_epoch;
        let request = |mut data: &[u8]| pool.history_request(&mut data, &owner, || None);
        for bad in ["[\"epoch\"]", "[\"epoch\",0]\n", "[\"work\"]\n", "[\"sync\",1,0,null]\n",
            "[\"release\",\"01\",1]\n", "[\"reserve\",\"1\",1,-1]\n", "{\n"] {
            assert_eq!(request(bad.as_bytes()).unwrap_err().kind(), ErrorKind::InvalidData);
        }
        assert_eq!(request(format!("{}[\"epoch\"]\n", " ".repeat(256)).as_bytes()).unwrap_err().kind(), ErrorKind::InvalidData);
        assert!(pool.sync_history(epoch, 0, None));
        assert_eq!(request(format!("[\"reserve\",\"{epoch}\",1,1]\n").as_bytes()).unwrap(), false);
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), 0);
        let (socket, mut peer) = UnixStream::pair().unwrap();
        socket.set_read_timeout(Some(std::time::Duration::from_secs(2))).unwrap();
        struct Delayed(UnixStream, std::sync::mpsc::Sender<()>);
        impl std::io::Read for Delayed {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.1.send(()).unwrap();
                self.0.read(buf)
            }
        }
        let (ready, waiting) = std::sync::mpsc::channel();
        let mut reader = BufReader::new(Delayed(socket, ready));
        std::thread::scope(|scope| {
            let task = scope.spawn(|| {
                pool.history_request(&mut reader, &owner, || None).unwrap()
            });
            waiting.recv_timeout(std::time::Duration::from_secs(1)).unwrap();
            peer.write_all(b"[\"epoch\"]").unwrap();
            waiting.recv_timeout(std::time::Duration::from_secs(1)).unwrap();
            assert!(pool.acquire_with(1, 1, 0, |_| capacity(820 << 20)).is_some());
            peer.write_all(b"\n").unwrap();
            assert_eq!(task.join().unwrap(), epoch.to_string());
        });
    }

    fn capacity(free: u64) -> HostCapacity {
        HostCapacity {
            cpu_threads: 8,
            available_bytes: Some(free),
        }
    }

    #[test]
    fn actual_reads_share_memory_without_taking_cpu_and_release_on_cancel() {
        let pool = ComputeBudget::new(1, 0, 512);
        let read = |pressure| pool.actual_read_with(100, || capacity(512), pressure);
        assert!(read(None).is_none());
        assert!(read(Some(true)).is_none());
        assert!(pool.actual_read_with(100, || capacity(299), Some(false)).is_none());
        for _ in 0..10 {
            let leases = (0..3).map(|_| read(Some(false)).unwrap()).collect::<Vec<_>>();
            assert!(read(Some(false)).is_none());
            let compute = pool.acquire_with(7, 212, 0, |_| capacity(512)).unwrap();
            assert_eq!(compute.threads(), 7);
            drop(compute);
            let pending = async move {
                std::future::pending::<()>().await;
                drop(leases);
            };
            drop(pending);
            pool.assert_compute_released();
            assert_eq!(pool.actual_reads.available_permits(), MAX_EXTRA_ACTUAL_READS);
        }
    }

    #[test]
    fn manual_wave_returns_excess_before_packet_completion() {
        for (requested, actual) in [(1, 1), (2, 2), (3, 2), (4, 4)] {
            let pool = ComputeBudget::new(1, 0, 536 << 20);
            let sample = |_| capacity(536 << 20);
            let mut manual = pool.acquire_with(requested, 24 << 20, 128 << 20, sample).unwrap();
            let wave = manual.trim_manual_wave(24 << 20, 128 << 20, 256 << 20);
            assert_eq!(manual.threads(), actual);
            assert_eq!(wave, if actual == 1 { 128 << 20 } else { 256 << 20 });
            let other = pool.acquire_with(7, (512 << 20) - wave, 0, sample).unwrap();
            assert_eq!(other.threads(), 7 - actual);
            assert!(pool.acquire_with(1, 1, 0, sample).is_none());
            drop((other, manual));
            let usage = pool.usage.lock().unwrap();
            assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
        }
    }

    #[tokio::test]
    #[ignore = "run alone: process-wide budget, at least four CPUs and loopback HTTP"]
    async fn live_pressure_blocks_third_replay_page_but_not_tail_reads() {
        use setups_mdclient::{MarketDataClient, TailBatchQuery};
        use std::time::Duration;
        let budget = ComputeBudget::process();
        let app = axum::Router::new().route("/v1/candles/tail-batch", axum::routing::post(|| async {
            ([("x-fresh-pressure", "1")], axum::Json(serde_json::json!({"checkedAt":"now", "instruments":[{
                "instrumentId":42, "status":"not_found", "candles":[],
                "missingRanges":[{"fromUnix":0,"toUnix":60}]
            }]})))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture")
            .with_fresh_pressure(budget.fresh_pressure().clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let query = TailBatchQuery { instrument_ids: vec![42], from_unix: 0, to_unix: 60 };
        let page = || tokio::time::timeout(Duration::from_secs(2), ComputeBudget::acquire_replay_page(5000));
        let first = page().await.unwrap();
        let second = page().await.unwrap();
        drop(page().await.unwrap());
        client.tail_batch(&query).await.unwrap();
        assert_eq!(budget.fresh_pressure().overloaded(), Some(true));
        let waiting = page();
        tokio::pin!(waiting);
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("third replay page admitted under live pressure"),
            _ = std::future::ready(()) => {}
        }
        tokio::time::timeout(Duration::from_secs(1), client.tail_batch(&query)).await.unwrap().unwrap();
        drop(first);
        let third = waiting.await.unwrap();
        drop((second, third));
        let usage = budget.usage.lock().unwrap();
        assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
        server.abort();
    }

    #[test]
    fn fresh_pressure_limits_new_grants_and_recovers_by_time() {
        for cores in [8usize, 56] {
            let pool = ComputeBudget::new(1, 0, u64::MAX);
            let start = Instant::now();
            let grant = |pressure, seconds| {
                pool.admit(cores, 0, 1, |_| (
                    HostCapacity { cpu_threads: cores, available_bytes: Some(1024) },
                    pressure, start + std::time::Duration::from_secs(seconds),
                ))
            };
            let active = grant(Some(false), 0).unwrap();
            assert!(grant(Some(true), 1).is_none());
            assert_eq!(active.threads(), cores - 1);
            drop(active);
            let manual = grant(Some(true), 1).unwrap();
            let continuous = grant(Some(true), 1).unwrap();
            assert_eq!((manual.threads(), continuous.threads()), (1, 1));
            assert!(grant(Some(true), 1).is_none());
            drop((manual, continuous));
            for _ in 0..10 {
                assert_eq!(grant(Some(false), 1).unwrap().threads(), 2);
            }
            assert_eq!(grant(Some(false), 2).unwrap().threads(), 2 + cores / 8);
            assert_eq!(grant(Some(false), 9).unwrap().threads(), cores - 1);
            assert_eq!(grant(Some(true), 10).unwrap().threads(), 1);
            assert_eq!(grant(None, 11).unwrap().threads(), 2 + cores / 8);
            assert_eq!(grant(None, 18).unwrap().threads(), cores - cores / 8);
        }
    }

    #[test]
    fn two_spike_pairs_and_short_share_recovery_after_fresh_pressure() {
        use std::time::Duration;
        for cores in [6usize, 12, 56] {
            let pool = ComputeBudget::new(1, 0, 536 << 20);
            let start = Instant::now();
            let grant = |shared, scratch, pressure, second| pool.admit(2, shared, scratch, |_| (
                HostCapacity { cpu_threads: cores, available_bytes: Some(536 << 20) },
                Some(pressure), start + Duration::from_secs(second),
            ));
            // Both spike searches discard a partial pair and continue serially.
            let pair = |pressure, second| grant(128 << 20, 0, pressure, second)
                .filter(|lease| lease.threads() == 2);
            for round in 0..32 {
                let now = round * 10;
                let short = grant(24 << 20, 128 << 20, true, now).unwrap();
                assert_eq!(short.threads(), 1);
                for _ in 0..2 {
                    assert!(pair(true, now).is_none());
                }
                let first = pair(false, now + 1).unwrap();
                if cores == 6 {
                    assert!(pair(false, now + 2).is_none());
                }
                let second = pair(false, now + 3).unwrap();
                {
                    let usage = pool.usage.lock().unwrap();
                    assert_eq!((usage.threads, usage.bytes, usage.pending), (5, 408 << 20, 408 << 20));
                }
                assert!(grant(129 << 20, 0, false, now + 3).is_none());
                drop((first, second, short));
                let usage = pool.usage.lock().unwrap();
                assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
            }
        }
    }

    #[test]
    fn history_page_shares_host_memory_without_taking_rust_cpu_or_private_quota() {
        let sample = |page| capacity((820 << 20) - page);
        for history_first in [true, false] {
            let pool = ComputeBudget::new(1, 512 << 20, 280 << 20);
            let manual = || pool.acquire_with(2, 24 << 20, 128 << 20, sample).unwrap();
            let epoch = pool.usage.lock().unwrap().history_epoch;
            let reserve = |bytes| pool.reserve_history(epoch, 1, bytes, || Some(820 << 20));
            assert_eq!(manual().threads(), 1);
            assert!(!reserve(1));
            assert!(pool.sync_history(epoch, 0, None));
            assert!(!pool.reserve_history(epoch, 1, 1, || None));
            if history_first { assert!(reserve(28 << 20)); }
            let active = manual();
            assert_eq!(active.threads(), 2);
            assert!(!reserve((28 << 20) + 1));
            assert!(reserve(28 << 20));
            assert!(reserve(28 << 20));
            assert!(!pool.sync_history(epoch, 1, None));
            assert!(!pool.reserve_history(epoch, 2, 1, || Some(820 << 20)));
            drop(active);
            assert!(pool.release_history(epoch, 1));
            assert!(pool.release_history(epoch, 1));
            assert!(!reserve(1));
            assert!(pool.reserve_history(epoch, 2, HISTORY_PAGE_MAX, || Some(820 << 20)));
            assert!(!pool.release_history(epoch, 1));
            assert_eq!(manual().threads(), 1);
            assert!(pool.release_history(epoch, 2));
            assert_eq!(manual().threads(), 2);
        }
    }

    #[test]
    fn restarted_budget_keeps_active_history_until_matching_release() {
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let epoch = pool.usage.lock().unwrap().history_epoch;
        assert!(!pool.sync_history(epoch, 7, Some(HISTORY_PAGE_MAX + 1)));
        assert!(!pool.release_history(epoch, 7));
        assert!(pool.sync_history(epoch, 7, Some(133 << 20)));
        assert!(!pool.release_history(epoch, 6));
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), 133 << 20);
        assert!(pool.release_history(epoch, 7));
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn history_epochs_reject_delayed_messages_even_when_sequence_repeats() {
        let original = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let old = original.usage.lock().unwrap().history_epoch;
        assert!(original.sync_history(old, 0, None));
        assert!(original.reserve_history(old, 1, 16 << 20, || Some(820 << 20)));
        drop(original);
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let current = pool.usage.lock().unwrap().history_epoch;
        assert!(!pool.sync_history(old, 0, None));
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), HISTORY_PAGE_MAX);
        for _ in 0..2 {
            assert!(pool.sync_history(current, 1, Some(16 << 20)));
            assert!(pool.reserve_history(current, 1, 16 << 20, || panic!("duplicate sampled")));
        }
        assert!(!pool.release_history(old, 1));
        let path = std::env::temp_dir().join(format!("history-{current:x}"));
        let owner = std::fs::File::create_new(&path).unwrap();
        owner.try_lock().unwrap();
        assert!(pool.rotate_history(current, &owner).unwrap().is_none());
        assert!(pool.release_history(current, 1));
        owner.unlock().unwrap();
        let next = pool.rotate_history(current, &owner).unwrap().unwrap();
        assert!(pool.rotate_history(current, &owner).unwrap().is_none());
        std::fs::remove_file(path).unwrap();
        assert_eq!(pool.rotate_history(next, &owner).unwrap_err().kind(), std::io::ErrorKind::NotFound);
        assert!(!pool.sync_history(current, 1, None));
        assert!(pool.sync_history(next, 0, None));
        assert!(!pool.reserve_history(current, 1, 1, || Some(820 << 20)));
        assert!(pool.reserve_history(next, 1, 16 << 20, || Some(820 << 20)));
        assert!(!pool.release_history(current, 1));
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), 16 << 20);
        assert!(pool.release_history(next, 1));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn history_start_race_and_live_worker_recovery_after_dispatcher_restart() {
        use std::fs::File;
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let initial = pool.usage.lock().unwrap().history_epoch;
        let path = std::env::temp_dir().join(format!("history-{initial:x}"));
        let owner = File::create_new(&path).unwrap();
        let first = File::open(&path).unwrap();
        let second = File::open(&path).unwrap();

        // A lost rotation reply is not permission to start. Read back the
        // current epoch and request a fresh one before taking the worker lock.
        pool.rotate_history(initial, &owner).unwrap().unwrap();
        assert!(pool.rotate_history(initial, &owner).unwrap().is_none());
        let observed = pool.usage.lock().unwrap().history_epoch;
        let stale = pool.rotate_history(observed, &owner).unwrap().unwrap();
        let winner = pool.rotate_history(stale, &owner).unwrap().unwrap();
        first.try_lock().unwrap();
        assert!(matches!(second.try_lock(), Err(std::fs::TryLockError::WouldBlock)));
        assert!(!pool.sync_history(stale, 0, None));
        assert!(!pool.reserve_history(stale, 1, 1, || Some(820 << 20)));
        first.unlock().unwrap();

        second.try_lock().unwrap();
        assert!(pool.rotate_history(winner, &owner).unwrap().is_none());
        assert!(pool.sync_history(winner, 0, None));
        assert!(pool.sync_history(winner, 0, None));
        assert!(pool.reserve_history(winner, 1, 16 << 20, || Some(820 << 20)));
        drop(pool);

        // A surviving worker must reconcile, not wait for rotation while
        // holding the very lock required by the dispatcher for rotation.
        let restarted = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let fresh = restarted.usage.lock().unwrap().history_epoch;
        assert!(restarted.rotate_history(fresh, &owner).unwrap().is_none());
        assert!(!restarted.sync_history(winner, 0, None));
        assert_eq!(restarted.usage.lock().unwrap().history.reserved(), HISTORY_PAGE_MAX);
        assert!(restarted.sync_history(fresh, 1, Some(16 << 20)));
        assert!(!restarted.release_history(winner, 1));
        assert_eq!(restarted.usage.lock().unwrap().history.reserved(), 16 << 20);
        assert!(restarted.release_history(fresh, 1));
        second.unlock().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires util-linux flock and Node"]
    fn crashed_history_worker_must_lose_lock_before_epoch_changes() {
        use std::io::Read;
        use std::process::{Command, Stdio};
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        let epoch = pool.usage.lock().unwrap().history_epoch;
        let path = std::env::temp_dir().join(format!("history-{epoch:x}"));
        let owner = std::fs::File::create_new(&path).unwrap();
        let start = || {
            let mut child = Command::new("flock").args(["-n", "-F"]).arg(&path)
                .args(["node", "-e", "process.stdout.write('1');process.stdin.resume()"])
                .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
            let mut ready = [0];
            child.stdout.take().unwrap().read_exact(&mut ready).unwrap();
            assert_eq!(ready, *b"1");
            child
        };
        let mut first = start();
        assert!(pool.sync_history(epoch, 1, Some(16 << 20)));
        assert!(pool.rotate_history(epoch, &owner).unwrap().is_none());
        first.kill().unwrap();
        first.wait().unwrap();
        let mut contender = start();
        assert!(pool.rotate_history(epoch, &owner).unwrap().is_none());
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), 16 << 20);
        drop(contender.stdin.take());
        assert!(contender.wait().unwrap().success());
        let next = pool.rotate_history(epoch, &owner).unwrap().unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(pool.usage.lock().unwrap().history.reserved(), HISTORY_PAGE_MAX);
        assert!(!pool.release_history(epoch, 1));
        assert!(!pool.reserve_history(next, 1, 1, || Some(820 << 20)));
        assert!(pool.sync_history(next, 0, None));
    }

    #[test]
    fn colocated_history_headroom_survives_either_start_order() {
        let pool = ComputeBudget::new(1, 512 << 20, u64::MAX);
        // 1 GiB host less 149 MiB protected for the next page. If history
        // started first its resident bytes are already absent from MemAvailable.
        for resident in [0, 149 << 20] {
            let sample = |history| capacity((1024 << 20) - resident - history);
            let max = (363 << 20) - resident;
            assert!(pool.acquire_with(1, max + 1, 0, sample).is_none());
            let lease = pool.acquire_with(1, max, 0, sample).unwrap();
            assert!(pool.acquire_with(1, 1, 0, sample).is_none());
            drop(lease);
        }
    }

    #[test]
    fn replay_peak_drains_without_new_memory_and_unknown_capacity_stays_serial() {
        let pool = ComputeBudget::new(0, 0, 512 << 20);
        let unknown = |_| (HostCapacity { cpu_threads: 4, available_bytes: None }, None, Instant::now());
        let mut memory = pool.admit_kind(Admission::Memory, 0, 256 << 20, 0, unknown).unwrap();
        assert_eq!(pool.io_reservation(), 256 << 20);
        assert!(pool.admit_kind(Admission::Memory, 0, 1, 0, unknown).is_none());
        assert!(pool.admit(1, 1, 0, unknown).is_none());
        memory.trim_replay(64 << 20, 64 << 20);
        let cpu = pool.admit_kind(Admission::ReservedCpu, 1, 0, 0, unknown).unwrap();
        assert_eq!(cpu.threads(), 1);
        assert!(pool.admit_kind(Admission::ReservedCpu, 1, 0, 0, unknown).is_none());
        drop(cpu);
        let second = pool.admit_kind(Admission::Memory, 0, 384 << 20, 0,
            |_| (capacity(512 << 20), None, Instant::now())).unwrap();
        let cpu = pool.admit_kind(Admission::ReservedCpu, 1, 0, 0,
            |_| (capacity(0), None, Instant::now())).unwrap();
        let usage = pool.usage.lock().unwrap();
        assert_eq!((usage.threads, usage.bytes, usage.pending), (1, 512 << 20, 448 << 20));
        drop(usage);
        drop((cpu, memory, second));
        pool.assert_compute_released();
    }

    #[test]
    fn missing_telemetry_allows_only_one_bounded_worker() {
        let pool = ComputeBudget::new(1, 100, u64::MAX);
        let unknown = |_| HostCapacity {
            cpu_threads: 56,
            available_bytes: None,
        };
        assert!(pool.acquire_with(1, 1 << 30, 0, unknown).is_none());
        let lease = pool.acquire_with(56, 0, 256 << 20, unknown).unwrap();
        assert_eq!(lease.threads(), 1);
        assert!(pool.acquire_with(1, 0, 1, unknown).is_none());
        drop(lease);
        assert!(pool.acquire_with(1, 0, 1, |_| capacity(0)).is_none());
    }

    #[test]
    fn shared_and_resident_memory_are_charged_once() {
        let pool = ComputeBudget::new(2, 100, 800);
        let mut first = pool.acquire_with(4, 300, 50, |_| capacity(900)).unwrap();
        assert_eq!(first.threads(), 4);
        assert!(pool.acquire_with(1, 301, 0, |_| capacity(900)).is_none());
        first.mark_resident(300);
        let second = pool.acquire_with(8, 100, 100, |_| capacity(600)).unwrap();
        assert_eq!(second.threads(), 2);
        drop(first);
        assert!(pool.acquire_with(1, 0, 1, |_| capacity(400)).is_none());
        assert!(pool.acquire_with(1, 501, 0, |_| capacity(2000)).is_none());
        drop(second);
        assert_eq!(
            pool.acquire_with(8, 450, 100, |_| capacity(900))
                .unwrap()
                .threads(),
            3
        );
    }

    #[tokio::test]
    async fn mixed_short_packets_progress_and_return_all_capacity() {
        use std::time::Duration;
        for cores in [8, 56] {
            let pool = ComputeBudget::new(1, 128 << 20, 640 << 20);
            let sample = |_| HostCapacity { cpu_threads: cores, available_bytes: Some(768 << 20) };
            let ceiling = cores - cores.div_ceil(8);
            let pool_ref = &pool;
            let lane = |wanted, shared: u64, scratch: u64, hold_ms| async move {
                let pool = pool_ref;
                let mut longest = Duration::ZERO;
                for _ in 0..24 {
                    let start = Instant::now();
                    let lease = tokio::time::timeout(
                        Duration::from_secs(2),
                        pool.acquire_packet_with(wanted, shared << 20, scratch << 20, sample),
                    ).await.expect("packet admission timed out");
                    longest = longest.max(start.elapsed());
                    {
                        let usage = pool.usage.lock().unwrap();
                        assert!(usage.threads <= ceiling && usage.bytes <= 640 << 20);
                        assert_eq!(usage.bytes, usage.pending);
                    }
                    tokio::time::sleep(Duration::from_millis(hold_ms)).await;
                    drop(lease);
                }
                longest
            };
            let waits = tokio::join!(
                biased;
                lane(cores, 24, 4, 8),
                lane(2, 24, 128, 3),
                lane(1, 40, 128, 6),
                lane(1, 0, 512, 15),
            );
            eprintln!("cores={cores} max_wait(validation,manual,continuous,replay)={waits:?}");
            let usage = pool.usage.lock().unwrap();
            assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
            drop(usage);
            assert_eq!(pool.acquire_with(cores, 640 << 20, 0, sample).unwrap().threads(), ceiling);
        }
    }

    #[tokio::test]
    async fn oversized_waiter_yields_to_smaller_packet_and_cancels_cleanly() {
        let pool = ComputeBudget::new(0, 0, 800);
        let mut oversized = Box::pin(pool.acquire_packet(1, 801, 0));
        let small = tokio::select! {
            biased;
            _ = &mut oversized => panic!("memory ceiling exceeded"),
            result = tokio::time::timeout(std::time::Duration::from_secs(2), pool.acquire_packet(1, 800, 0)) => result.unwrap(),
        };
        drop(oversized);
        drop(small);
        assert!(pool.try_acquire(1, 800, 0).is_some());
    }

    #[test]
    fn live_extra_never_waits_or_multiplies_the_shared_budget() {
        let pool = ComputeBudget::new(1, 0, 96 << 20);
        let host = |_| HostCapacity { cpu_threads: 4, available_bytes: Some(96 << 20) };
        let extra = || pool.live_extra_with(3, 32 << 20, host);
        for (cpu_threads, available_bytes) in [(1, Some(96 << 20)), (4, None), (4, Some(31 << 20))] {
            assert!(pool.live_extra_with(1, 32 << 20, |_| HostCapacity { cpu_threads, available_bytes }).is_none());
        }
        let turn = pool.admission.try_lock().unwrap();
        assert!(extra().is_none());
        drop(turn);
        for _ in 0..16 {
            let search = pool.acquire_with(1, 48 << 20, 0, host).unwrap();
            let (width, lease) = extra().unwrap();
            assert_eq!(width, 1);
            assert!(extra().is_none());
            drop(lease);
            drop(search);
            assert_eq!(extra().unwrap().0, 3);
            let usage = pool.usage.lock().unwrap();
            assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
        }
    }

    #[test]
    fn manual_wave_releases_partial_grants_under_cpu_and_memory_contention() {
        for cores in [6, 8, 56] {
            let pool = ComputeBudget::new(1, 0, 536 << 20);
            let host = |_| HostCapacity { cpu_threads: cores, available_bytes: Some(536 << 20) };
            let base = pool.acquire_with(2, 24 << 20, 128 << 20, host).unwrap();
            assert_eq!(base.threads(), 2);
            let wave = || {
                [6, 2].into_iter().find_map(|extra| {
                    pool.acquire_with(extra, 256 << 20, 0, host)
                        .filter(|grant| grant.threads() == extra)
                })
            };
            for _ in 0..32 {
                let full = wave().unwrap();
                assert_eq!(base.threads() + full.threads(), if cores == 56 { 8 } else { 4 });
                drop(full);
                let competitor = pool.acquire_with(cores - cores.div_ceil(8) - 4, 0, 0, host).unwrap();
                assert_eq!(wave().unwrap().threads(), 2);
                drop(competitor);
                let memory = pool.acquire_with(1, 1, 0, host).unwrap();
                assert!(wave().is_none());
                drop(memory);
                let usage = pool.usage.lock().unwrap();
                assert_eq!((usage.threads, usage.bytes, usage.pending), (2, 280 << 20, 280 << 20));
            }
            drop(base);
            let usage = pool.usage.lock().unwrap();
            assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
        }
    }

    #[tokio::test]
    async fn manual_extra_pair_yields_between_waves_and_after_fresh_pressure() {
        use std::time::Duration;
        for cores in [8, 56] {
            // Leave exactly four compute slots: a base pair and one contested pair.
            let pool = ComputeBudget::new(cores - 4, 0, 536 << 20);
            let host = |_| HostCapacity { cpu_threads: cores, available_bytes: Some(536 << 20) };
            let base = pool.acquire_packet_with(2, 24 << 20, 128 << 20, host).await;
            assert_eq!(base.threads(), 2);
            for _ in 0..64 {
                let extra = pool.acquire_with(2, 256 << 20, 0, host).unwrap();
                assert_eq!(extra.threads(), 2);
                let mut waiting = Box::pin(pool.acquire_packet_with(2, 256 << 20, 0, host));
                tokio::select! {
                    biased;
                    _ = &mut waiting => panic!("occupied pair granted twice"),
                    _ = std::future::ready(()) => {}
                }
                drop(extra);
                // Manual retries before the awakened waiter has been polled.
                assert!(pool.admission.try_lock().is_err());
                assert!(pool.try_acquire(2, 256 << 20, 0).is_none());
                let other = tokio::time::timeout(Duration::from_secs(1), waiting).await.unwrap();
                assert_eq!(other.threads(), 2);
                assert!(pool.acquire_with(2, 256 << 20, 0, host).is_none());
                drop(other);
            }
            let start = Instant::now();
            let pair = |pressure, ms| pool.admit(2, 256 << 20, 0, |history| {
                (host(history), Some(pressure), start + Duration::from_millis(ms))
            }).filter(|lease| lease.threads() == 2);
            assert!(pair(true, 0).is_none());
            let recovery = if cores == 8 { 2000 } else { 1000 };
            assert!(pair(false, recovery - 1).is_none());
            let restored = pair(false, recovery).expect("extra pair did not recover");
            drop((restored, base));
            let usage = pool.usage.lock().unwrap();
            assert_eq!((usage.threads, usage.bytes, usage.pending), (0, 0, 0));
        }
    }

    #[tokio::test]
    async fn repeated_reacquisition_cannot_overtake_a_waiting_packet() {
        let pool = ComputeBudget::new(usize::MAX, 0, 800);
        let mut active = pool.acquire_packet(1, 0, 1).await;
        for _ in 0..64 {
            let mut first = Box::pin(pool.acquire_packet(1, 0, 1));
            let mut cancelled = Box::pin(pool.acquire_packet(1, 0, 1));
            for waiter in [&mut first, &mut cancelled] {
                tokio::select! {
                    biased;
                    _ = waiter => panic!("occupied CPU was granted twice"),
                    _ = std::future::ready(()) => {}
                }
            }
            drop(active);
            let mut retry = Box::pin(pool.acquire_packet(1, 0, 1));
            let next = tokio::select! {
                biased;
                _ = &mut retry => panic!("new packet overtook the waiting packet"),
                lease = first => lease,
            };
            drop(cancelled);
            drop(next);
            active = tokio::time::timeout(std::time::Duration::from_secs(1), retry).await.unwrap();
        }
        drop(active);
        assert!(pool.try_acquire(1, 800, 0).is_some());
    }

    #[tokio::test]
    async fn cancelling_waiter_does_not_release_running_worker() {
        let pool = ComputeBudget::new(1, 100, 800);
        let (started, ready) = tokio::sync::oneshot::channel();
        let (finish, wait) = std::sync::mpsc::channel();
        let (released, done) = tokio::sync::oneshot::channel();
        let lease = pool.acquire_with(7, 800, 0, |_| capacity(900)).unwrap();
        let waiter = tokio::spawn(async move {
            tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
                drop(lease);
                released.send(()).unwrap();
            })
            .await
            .unwrap();
        });
        ready.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert!(pool.acquire_with(1, 0, 0, |_| capacity(900)).is_none());
        finish.send(()).unwrap();
        done.await.unwrap();
        assert_eq!(
            pool.acquire_with(8, 800, 0, |_| capacity(900))
                .unwrap()
                .threads(),
            7
        );
    }
}
