//! Bounded operation-owned sealed spools, never a process/restart cache. Files
//! cannot mint seals; every late read uses the genuine producer capability.
use super::*;
use setups_indicators::{
    ResistanceArchiveBinding, ResistanceArchiveLimits, ResistanceArchiveReader,
    ResistanceArchiveSeal, ResistanceArchiveWriter, ResistancePreparedFrame,
};
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy)]
pub struct ResistanceOperationArchiveLimits {
    pub codec: ResistanceArchiveLimits,
    pub max_entries: usize,
    pub max_disk_bytes: u64,
    pub max_metadata_bytes: usize,
}
impl Default for ResistanceOperationArchiveLimits {
    fn default() -> Self {
        Self {
            codec: ResistanceArchiveLimits {
                max_disk_bytes: 64 * 1024 * 1024,
                max_seal_metadata_bytes: 512 * 1024,
                max_pages: 8192,
                ..Default::default()
            },
            max_entries: 16,
            max_disk_bytes: 512 * 1024 * 1024,
            max_metadata_bytes: 8 * 1024 * 1024,
        }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResistanceOperationArchiveStats {
    pub widest_wave: usize,
    /// Actual successful producer calls, including a subsequently aborted spool.
    pub core_steps: u64,
    pub builds: u64,
    pub hits: u64,
    pub replayed_frames: u64,
    pub evictions: u64,
}
pub(crate) struct OwnedFile(PathBuf);
impl Drop for OwnedFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
pub(super) struct Entry {
    file: OwnedFile,
    seal: ResistanceArchiveSeal,
    used: u64,
    frame_bytes: usize,
    core_limits: ResistanceLimits,
}
type ExtraReaders = Box<dyn Fn(usize, usize) -> Option<Box<dyn Send>> + Send + Sync>;

pub struct ResistanceOperationArchives {
    pub(super) reader_threads: usize,
    pub(super) wave_bytes: usize,
    pub(super) extra_readers: Option<(usize, usize, ExtraReaders)>,
    pub(super) verified: Option<ResistanceVerifiedInput>,
    directory: PathBuf,
    limits: ResistanceOperationArchiveLimits,
    entries: Vec<Entry>,
    sequence: u64,
    stats: ResistanceOperationArchiveStats,
    replayed: AtomicU64,
    produced: AtomicU64,
}
pub(super) fn identity_bytes(ids: &[Identity]) -> usize {
    std::mem::size_of_val(ids) + ids.iter().map(|id| {
        id.venue.len() + id.instrument.len() + id.source.len() + id.snapshot.len()
    }).sum::<usize>()
}
impl ResistanceOperationArchives {
    pub fn set_reader_threads(&mut self, granted: usize) {
        self.reader_threads = granted.clamp(1, 8);
        self.wave_bytes = 0;
        self.extra_readers = None;
    }
    pub fn set_reader_budget(&mut self, granted: usize, bytes: usize) {
        self.set_reader_threads(granted);
        self.wave_bytes = bytes;
    }
    /// Borrow only the additional threads and bytes until all wave workers join.
    pub fn set_extra_readers(&mut self, width: usize, ceiling: usize,
        acquire: impl Fn(usize, usize) -> Option<Box<dyn Send>> + Send + Sync + 'static) {
        assert_eq!(self.reader_threads, 2);
        self.extra_readers = Some((width, ceiling, Box::new(acquire)));
    }
    pub(super) fn record_wave(&mut self, width: usize) {
        self.stats.widest_wave = self.stats.widest_wave.max(width);
    }
    /// root must exist. Only a fresh private child directory is ever removed.
    pub fn new(root: &Path, limits: ResistanceOperationArchiveLimits) -> Result<Self> {
        if !(1..=64).contains(&limits.max_entries)
            || limits.max_disk_bytes == 0
            || limits.max_metadata_bytes == 0
            || limits.codec.max_disk_bytes > limits.max_disk_bytes
            || limits
                .codec
                .max_seal_metadata_bytes
                .saturating_add(limits.max_entries * size_of::<Entry>())
                > limits.max_metadata_bytes
        {
            return Err(request("invalid operation archive quota"));
        }
        if !fs::metadata(root)
            .map_err(ResistanceEvaluationError::Io)?
            .is_dir()
        {
            return Err(request("archive root is not a directory"));
        }
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| request("archive clock before epoch"))?
            .as_nanos();
        for attempt in 0..16 {
            let directory = root.join(format!(
                "resistance-{}-{nonce:x}-{attempt}",
                std::process::id()
            ));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&directory) {
                Ok(()) => {
                    return Ok(Self {
                        reader_threads: 1,
                        wave_bytes: 0,
                        extra_readers: None,
                        verified: None,
                        directory,
                        limits,
                        entries: Vec::new(),
                        sequence: 0,
                        stats: Default::default(),
                        replayed: AtomicU64::new(0),
                        produced: AtomicU64::new(0),
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(ResistanceEvaluationError::Io(error)),
            }
        }
        Err(request(
            "cannot allocate unique operation archive directory",
        ))
    }
    pub fn stats(&self) -> ResistanceOperationArchiveStats {
        ResistanceOperationArchiveStats {
            replayed_frames: self.replayed.load(Ordering::Relaxed),
            core_steps: self.produced.load(Ordering::Relaxed),
            ..self.stats
        }
    }
    pub fn directory(&self) -> &Path {
        &self.directory
    }
    pub fn resident_archives(&self) -> usize {
        self.entries.len()
    }
    pub fn disk_bytes(&self) -> u64 {
        self.entries.iter().map(|e| e.seal.disk_bytes()).sum()
    }
    pub(super) fn binding_bytes(&self) -> usize {
        let Some(proof) = &self.verified else { return 0 };
        let identities = proof.identities.as_deref().map_or(0, identity_bytes);
        identities + proof.research.as_ref().map_or(0, |(_, hash)| hash.capacity())
    }
    pub fn metadata_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|e| e.seal.metadata_capacity_bytes() + e.file.0.capacity())
            .sum::<usize>()
            + self.entries.capacity() * size_of::<Entry>()
            + self.directory.capacity()
            + size_of::<Self>()
    }
    /// Includes simultaneous retained seals and a new writer, its fixed buffers,
    /// plus decoding scratch. Core/frame reservations belong to the evaluator.
    pub fn working_reservation(&self) -> usize {
        self.limits
            .max_metadata_bytes
            .saturating_add(self.binding_bytes())
            .saturating_add(self.limits.codec.max_seal_metadata_bytes)
            .saturating_add(self.limits.codec.working_buffer_bytes())
            .saturating_add(self.limits.max_entries * size_of::<Entry>())
    }
    fn evict(&mut self) -> Result<()> {
        let index = self
            .entries
            .iter()
            .enumerate()
            .min_by_key(|(_, entry)| entry.used)
            .map(|(i, _)| i)
            .ok_or_else(|| request("archive quota cannot admit one entry"))?;
        fs::remove_file(&self.entries[index].file.0).map_err(ResistanceEvaluationError::Io)?;
        self.entries.swap_remove(index);
        self.stats.evictions += 1;
        Ok(())
    }
    // A partial hit must not reorder entries before the serial fallback.
    pub(super) fn admit_readers<const N: usize>(
        &mut self,
        bindings: [&ResistanceArchiveBinding; N],
        core_limits: ResistanceLimits,
        frame_budget: usize,
    ) -> Result<Option<[usize; N]>> {
        if N == 0 || N > self.limits.max_entries {
            return Ok(None);
        }
        let mut indices = [0; N];
        for (index, binding) in indices.iter_mut().zip(bindings) {
            let Some(found) = self.entries.iter().position(|entry| {
                entry.seal.binding() == binding && entry.core_limits == core_limits
            }) else {
                return Ok(None);
            };
            *index = found;
        }
        if indices.iter().map(|&i| self.entries[i].frame_bytes).sum::<usize>() > frame_budget {
            return Ok(None);
        }
        let end = self.sequence.checked_add(N as u64)
            .ok_or_else(|| request("archive operation sequence overflow"))?;
        for (offset, index) in indices.iter().enumerate() {
            self.entries[*index].used = self.sequence + offset as u64 + 1;
        }
        self.sequence = end;
        self.stats.hits += N as u64;
        Ok(Some(indices))
    }
    // Admission updates LRU in visit order. Readers borrow immutable seals, so
    // eviction cannot run until every reader in the admitted wave has joined.
    pub(super) fn open_reader(&self, index: usize, binding: &ResistanceArchiveBinding) -> Result<FrameStream<'_>> {
        let entry = &self.entries[index];
        let file = File::open(&entry.file.0).map_err(ResistanceEvaluationError::Io)?;
        let reader = ResistanceArchiveReader::new(file, &entry.seal, binding, self.limits.codec)
            .map_err(ResistanceEvaluationError::Archive)?;
        Ok(FrameStream::Read {
            reader,
            replay: FrameCount { total: &self.replayed, frames: 0 },
            frame_bytes: entry.frame_bytes,
        })
    }
    pub(crate) fn frames<'a>(
        &'a mut self,
        identity: Identity,
        params: ResistanceParams,
        through: i64,
        core_limits: ResistanceLimits,
    ) -> Result<FrameStream<'a>> {
        let binding = ResistanceArchiveBinding::new(identity.clone(), params.clone(), through)
            .map_err(ResistanceEvaluationError::Archive)?;
        if let Some([index]) = self.admit_readers([&binding], core_limits, usize::MAX)? {
            return self.open_reader(index, &binding);
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| request("archive operation sequence overflow"))?;
        // Reserve a complete entry before production, not a partially written
        // spool followed by a second, unaccounted producer replay.
        let path = self.directory.join(format!("{}.frames", self.sequence));
        while self.entries.len() >= self.limits.max_entries
            || self.disk_bytes() > self.limits.max_disk_bytes - self.limits.codec.max_disk_bytes
            || self
                .metadata_bytes()
                .saturating_add(self.limits.codec.max_seal_metadata_bytes)
                .saturating_add(
                    usize::from(self.entries.len() == self.entries.capacity()) * size_of::<Entry>(),
                )
                .saturating_add(path.capacity())
                > self.limits.max_metadata_bytes
        {
            self.evict()?;
        }
        self.entries
            .try_reserve_exact(1)
            .map_err(ResistanceEvaluationError::Allocation)?;
        cap(
            "archive_metadata_bytes",
            self.metadata_bytes()
                .saturating_add(path.capacity())
                .saturating_add(self.limits.codec.max_seal_metadata_bytes) as u128,
            self.limits.max_metadata_bytes as u128,
        )?;
        let stream = Self::new_writer(path, self.sequence, binding, identity, params, core_limits,
            self.limits.codec, &self.produced)?;
        self.stats.builds += 1;
        Ok(stream)
    }

    pub(super) fn extra_stream_bytes(&self) -> usize {
        self.limits.codec.working_buffer_bytes()
            .saturating_add(self.limits.codec.max_seal_metadata_bytes)
    }

    pub(super) fn open_wave<const N: usize>(
        &mut self, keys: [ResistanceArchiveBinding; N], core_limits: ResistanceLimits,
        frame_budget: usize, remaining_steps: u64,
    ) -> Result<Option<Vec<FrameStream<'_>>>> {
        if let Some(indices) = self.admit_readers(keys.each_ref(), core_limits, frame_budget)? {
            return indices.into_iter().zip(&keys).map(|(i, key)| self.open_reader(i, key))
                .collect::<Result<Vec<_>>>().map(Some);
        }
        let steps = keys.iter().try_fold(0u64, |sum, key| sum.checked_add(key.record_count()));
        if !steps.is_some_and(|n| n <= remaining_steps)
            || !ResistanceCore::required_capacity_bytes(keys[0].params(), core_limits)
                .is_ok_and(|required| required <= frame_budget / N)
        {
            return Ok(None);
        }
        let bytes = self.working_reservation().saturating_add(self.extra_stream_bytes().saturating_mul(N - 1));
        Ok(self.writer_wave(keys, core_limits, bytes)?.map(Vec::from))
    }

    // Reserve the entire cold wave before evicting any existing entry.
    pub(super) fn writer_wave<const N: usize>(
        &mut self,
        keys: [ResistanceArchiveBinding; N],
        core_limits: ResistanceLimits,
        archive_bytes: usize,
    ) -> Result<Option<[FrameStream<'_>; N]>> {
        let codec = self.limits.codec;
        if N < 2 || self.limits.max_entries < N
            || self.working_reservation().saturating_add(self.extra_stream_bytes().saturating_mul(N - 1)) > archive_bytes
            || keys.iter().enumerate().any(|(i, key)| keys[..i].contains(key))
            || self.entries.iter().any(|e| e.core_limits == core_limits && keys.contains(e.seal.binding()))
        {
            return Ok(None);
        }
        // Credit only the LRU entries that must leave to make room.
        let victims = (self.entries.len() + N).saturating_sub(self.limits.max_entries);
        let mut free = self.limits.max_disk_bytes - self.disk_bytes();
        let mut last = 0;
        for _ in 0..victims {
            let oldest = self.entries.iter().filter(|e| e.used > last)
                .min_by_key(|e| e.used).expect("unique archive admission sequence");
            free += oldest.seal.disk_bytes();
            last = oldest.used;
        }
        if codec.max_disk_bytes > free / N as u64 {
            return Ok(None);
        }
        let end = self.sequence.checked_add(N as u64)
            .ok_or_else(|| request("archive operation sequence overflow"))?;
        let paths: [_; N] = std::array::from_fn(|i| {
            let n = self.sequence + i as u64 + 1;
            self.directory.join(format!("{n}.frames"))
        });
        let extra = paths.iter().fold(codec.max_seal_metadata_bytes.saturating_mul(N),
            |bytes, path| bytes.saturating_add(path.capacity()));
        let growth = (self.entries.len() + N - victims).saturating_sub(self.entries.capacity());
        if self.metadata_bytes().saturating_add(extra).saturating_add(growth * size_of::<Entry>())
            > self.limits.max_metadata_bytes
        {
            return Ok(None);
        }
        for _ in 0..victims {
            self.evict()?;
        }
        self.entries.try_reserve_exact(N).map_err(ResistanceEvaluationError::Allocation)?;
        if self.metadata_bytes().saturating_add(extra) > self.limits.max_metadata_bytes {
            return Ok(None);
        }
        let mut streams = [const { None }; N];
        for (i, (path, key)) in paths.into_iter().zip(keys).enumerate() {
            let identity = key.identity().clone();
            let params = key.params().clone();
            streams[i] = Some(Self::new_writer(path, self.sequence + i as u64 + 1, key,
                identity, params, core_limits, codec, &self.produced)?);
        }
        self.sequence = end;
        self.stats.builds += N as u64;
        Ok(Some(streams.map(Option::unwrap)))
    }

    #[allow(clippy::too_many_arguments)]
    fn new_writer(
        path: PathBuf, sequence: u64, binding: ResistanceArchiveBinding,
        identity: Identity, params: ResistanceParams, core_limits: ResistanceLimits,
        codec: ResistanceArchiveLimits, produced: &AtomicU64,
    ) -> Result<FrameStream<'_>> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&path).map_err(ResistanceEvaluationError::Io)?;
        let guard = OwnedFile(path);
        let writer = ResistanceArchiveWriter::new(file, binding, codec)
            .map_err(ResistanceEvaluationError::Archive)?;
        let core = ResistanceCore::new(identity, params, core_limits)
            .map_err(ResistanceEvaluationError::Core)?;
        Ok(FrameStream::Write {
            core,
            writer,
            guard,
            core_limits,
            produced: FrameCount { total: produced, frames: 0 },
            sequence,
        })
    }
    pub(super) fn publish(&mut self, entry: Entry) -> Result<()> {
        cap(
            "archive_metadata_bytes",
            (self.metadata_bytes() + entry.seal.metadata_capacity_bytes() + entry.file.0.capacity()) as u128,
            self.limits.max_metadata_bytes as u128,
        )?;
        cap(
            "archive_disk_bytes",
            u128::from(self.disk_bytes()) + u128::from(entry.seal.disk_bytes()),
            u128::from(self.limits.max_disk_bytes),
        )?;
        self.entries.push(entry);
        Ok(())
    }
    /// Observe cleanup errors at the operation boundary. Drop is best effort on
    /// unwind; it never broadens deletion outside this newly owned directory.
    pub fn close(mut self) -> Result<()> {
        self.entries.clear();
        fs::remove_dir_all(&self.directory).map_err(ResistanceEvaluationError::Io)?;
        self.directory = PathBuf::new();
        Ok(())
    }
}
impl Drop for ResistanceOperationArchives {
    fn drop(&mut self) {
        if !self.directory.as_os_str().is_empty() {
            let _ = fs::remove_dir_all(&self.directory);
        }
    }
}

pub(crate) struct FrameCount<'a> {
    total: &'a AtomicU64,
    frames: u64,
}
impl Drop for FrameCount<'_> {
    fn drop(&mut self) {
        self.total.fetch_add(self.frames, Ordering::Relaxed);
    }
}

pub(crate) enum FrameStream<'a> {
    Read {
        reader: ResistanceArchiveReader<'a, File>,
        replay: FrameCount<'a>,
        frame_bytes: usize,
    },
    Write {
        core: ResistanceCore,
        writer: ResistanceArchiveWriter<File>,
        guard: OwnedFile,
        core_limits: ResistanceLimits,
        produced: FrameCount<'a>,
        sequence: u64,
    },
}
impl FrameStream<'_> {
    pub fn uses_core(&self) -> bool {
        matches!(self, Self::Write { .. })
    }
    pub fn core_bytes(&self) -> usize {
        match self {
            Self::Write { core, .. } => core.reserved_capacity_bytes(),
            Self::Read { frame_bytes, .. } => *frame_bytes,
        }
    }
    pub fn next(
        &mut self,
        at: i64,
        value: Option<ResistanceHlc>,
    ) -> Result<ResistancePreparedFrame> {
        match self {
            Self::Read { reader, replay, .. } => {
                let frame = reader
                    .next_frame()
                    .map_err(ResistanceEvaluationError::Archive)?
                    .ok_or_else(|| {
                        ResistanceEvaluationError::InvalidInput("sealed archive ended early".into())
                    })?;
                if frame.frame().as_of != at + 60 {
                    return Err(ResistanceEvaluationError::InvalidInput(
                        "sealed archive cursor mismatch".into(),
                    ));
                }
                replay.frames += 1;
                Ok(frame)
            }
            Self::Write {
                core,
                writer,
                produced,
                ..
            } => {
                let frame = core
                    .step_shared(at, value)
                    .map_err(ResistanceEvaluationError::Core)?;
                produced.frames += 1;
                writer
                    .push(&frame)
                    .map_err(ResistanceEvaluationError::Archive)?;
                Ok(frame)
            }
        }
    }
    pub(super) fn finish(self) -> Result<Option<Entry>> {
        match self {
            Self::Read { mut reader, .. } => {
                if reader
                    .next_frame()
                    .map_err(ResistanceEvaluationError::Archive)?
                    .is_some()
                {
                    return Err(ResistanceEvaluationError::InvalidInput(
                        "sealed archive has unconsumed frames".into(),
                    ));
                }
                Ok(None)
            }
            Self::Write {
                writer,
                guard,
                sequence,
                core,
                core_limits,
                ..
            } => {
                let frame_bytes = core.reserved_capacity_bytes();
                let (file, seal) = writer
                    .finish()
                    .map_err(ResistanceEvaluationError::Archive)?;
                drop(file);
                Ok(Some(Entry {
                    file: guard,
                    seal,
                    used: sequence,
                    frame_bytes,
                    core_limits,
                }))
            }
        }
    }
}

#[cfg(test)]
#[path = "resistance_operation_archive_tests.rs"]
mod tests;
