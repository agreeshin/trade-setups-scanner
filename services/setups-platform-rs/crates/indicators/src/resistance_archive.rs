//! Operation-local prepared-frame spooling. The sink/source is caller-owned
//! temporary storage; dropping a handle releases it, but its owner must unlink
//! temporary files. Neither a file nor display JSON can recreate the seal.
use super::{
    ResistanceError, ResistanceFeatureQuery, ResistanceFrame, ResistanceParams,
    ResistancePreparedFrame,
};
use crate::{Identity, Timeframe};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    mem::size_of,
};

const FORMAT_VERSION: u16 = 1;
const BINDING_BUDGET: usize = 4096;
const LENGTH_BYTES: usize = 4;

/// A full canonical prefix, not a viewport or a consumer's assessment query.
/// `params` describe the producer's maximum band and divergence capability.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct ResistanceArchiveBinding {
    format_version: u16,
    compute_version: u16,
    feature_version: u16,
    pivot_version: u16,
    imbalance_version: u16,
    divergence_version: Option<u16>,
    identity: Identity,
    params: ResistanceParams,
    through_at: i64,
}

fn causal_params(params: ResistanceParams) -> ResistanceParams {
    let mut params = params.normalize();
    if !params.require_divergence {
        // Inactive candidate metadata is not a causal computation key.
        let defaults = ResistanceParams::default();
        params.divergence = defaults.divergence;
        params.divergence_timeframes = defaults.divergence_timeframes;
    }
    params
}

impl ResistanceArchiveBinding {
    pub fn new(
        identity: Identity,
        params: ResistanceParams,
        through_at: i64,
    ) -> Result<Self, ResistanceArchiveError> {
        identity.validate().map_err(ResistanceError::from)?;
        params.validate().map_err(ResistanceError::from)?;
        if identity.timeframe != Timeframe::MINUTE
            || through_at <= identity.canonical_start
            || through_at % 60 != 0
        {
            return Err(ResistanceArchiveError::Incompatible);
        }
        Ok(Self {
            format_version: FORMAT_VERSION,
            compute_version: crate::COMPUTE_VERSION,
            feature_version: 1,
            pivot_version: 2,
            imbalance_version: 1,
            divergence_version: params.require_divergence.then_some(2),
            identity: identity.bound_allocations(),
            params: causal_params(params),
            through_at,
        })
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub fn params(&self) -> &ResistanceParams {
        &self.params
    }

    pub fn through_at(&self) -> i64 {
        self.through_at
    }

    pub fn record_count(&self) -> u64 {
        ((i128::from(self.through_at) - i128::from(self.identity.canonical_start)) / 60) as u64
    }

    fn validate_frame(&self, frame: &ResistanceFrame) -> Result<(), ResistanceArchiveError> {
        if frame.identity != self.identity
            || causal_params(frame.params.clone()) != self.params
            || frame.version != self.feature_version
            || frame.pivot_version != self.pivot_version
            || frame.imbalance_version != self.imbalance_version
            || frame.divergence_version != self.divergence_version
        {
            return Err(ResistanceArchiveError::Incompatible);
        }
        Ok(())
    }

    fn digest(&self) -> [u8; 32] {
        Sha256::digest(serde_json::to_vec(self).expect("bounded typed archive binding")).into()
    }

    fn as_of(&self, index: u64) -> i64 {
        // Only called for indices below the already validated prefix length.
        (i128::from(self.identity.canonical_start) + (i128::from(index) + 1) * 60) as i64
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ResistanceArchiveLimits {
    pub max_record_bytes: usize,
    pub max_page_bytes: usize,
    pub max_records_per_page: usize,
    pub max_records: u64,
    pub max_pages: usize,
    pub max_disk_bytes: u64,
    pub max_seal_metadata_bytes: usize,
}

impl Default for ResistanceArchiveLimits {
    fn default() -> Self {
        Self {
            max_record_bytes: 1024 * 1024,
            max_page_bytes: 4 * 1024 * 1024,
            max_records_per_page: 128,
            max_records: 2_000_000,
            max_pages: 32_768,
            max_disk_bytes: 2 * 1024 * 1024 * 1024,
            max_seal_metadata_bytes: 2 * 1024 * 1024,
        }
    }
}

impl ResistanceArchiveLimits {
    fn validate(self) -> Result<(), ResistanceArchiveError> {
        if self.max_record_bytes == 0
            || self.max_record_bytes > 16 * 1024 * 1024
            || self.max_page_bytes < self.max_record_bytes + LENGTH_BYTES
            || self.max_page_bytes > 32 * 1024 * 1024
            || !(1..=4096).contains(&self.max_records_per_page)
            || !(1..=16_000_000).contains(&self.max_records)
            || !(1..=262_144).contains(&self.max_pages)
            || !(1..=64 * 1024 * 1024 * 1024).contains(&self.max_disk_bytes)
            || self.max_seal_metadata_bytes == 0
            || self.max_seal_metadata_bytes > 16 * 1024 * 1024
        {
            return Err(ResistanceArchiveError::InvalidLimits);
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ResistanceArchiveResource {
    RecordBytes,
    PageBytes,
    RecordsPerPage,
    Records,
    Pages,
    DiskBytes,
    SealMetadataBytes,
}

#[derive(Debug)]
pub enum ResistanceArchiveError {
    Features(ResistanceError),
    Io(io::Error),
    Codec(serde_json::Error),
    InvalidLimits,
    Incompatible,
    NonContiguous {
        expected_as_of: i64,
        actual: i64,
    },
    Incomplete {
        expected: u64,
        actual: u64,
    },
    CorruptPage {
        index: usize,
    },
    TruncatedPage {
        index: usize,
    },
    TrailingBytes,
    Failed,
    ResourceLimit {
        resource: ResistanceArchiveResource,
        required: u64,
        allowed: u64,
    },
}

impl From<ResistanceError> for ResistanceArchiveError {
    fn from(error: ResistanceError) -> Self {
        Self::Features(error)
    }
}

impl From<io::Error> for ResistanceArchiveError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl std::fmt::Display for ResistanceArchiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "resistance archive: {self:?}")
    }
}

impl std::error::Error for ResistanceArchiveError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Features(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Codec(error) => Some(error),
            _ => None,
        }
    }
}

fn limit(
    resource: ResistanceArchiveResource,
    required: u64,
    allowed: u64,
) -> Result<(), ResistanceArchiveError> {
    if required > allowed {
        Err(ResistanceArchiveError::ResourceLimit {
            resource,
            required,
            allowed,
        })
    } else {
        Ok(())
    }
}

#[derive(Debug)]
struct PageSeal {
    bytes: usize,
    records: usize,
    digest: [u8; 32],
}

fn metadata_bytes(pages: usize) -> usize {
    size_of::<ResistanceArchiveSeal>() + BINDING_BUDGET + pages * size_of::<PageSeal>()
}

fn page_digest(binding: [u8; 32], index: usize, records: usize, bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(binding);
    hash.update((index as u64).to_be_bytes());
    hash.update((records as u64).to_be_bytes());
    hash.update(bytes);
    hash.finalize().into()
}

/// Private, operation-local provenance minted only by a complete writer.
/// Retain/borrow (or Arc) it for late batches; it is not a restart checkpoint.
/// A checksum in an untrusted file cannot stand in for this capability.
///
/// ```compile_fail
/// use setups_indicators::ResistanceArchiveSeal;
/// let seal: ResistanceArchiveSeal = serde_json::from_str("{}").unwrap();
/// ```
#[derive(Debug)]
pub struct ResistanceArchiveSeal {
    binding: ResistanceArchiveBinding,
    binding_digest: [u8; 32],
    pages: Vec<PageSeal>,
    disk_bytes: u64,
    max_record_bytes: usize,
}

impl ResistanceArchiveSeal {
    pub fn binding(&self) -> &ResistanceArchiveBinding {
        &self.binding
    }
    pub fn record_count(&self) -> u64 {
        self.binding.record_count()
    }
    pub fn page_count(&self) -> usize {
        self.pages.len()
    }
    pub fn disk_bytes(&self) -> u64 {
        self.disk_bytes
    }
    /// Conservative retained allocation charge, including unused page capacity.
    pub fn metadata_capacity_bytes(&self) -> usize {
        metadata_bytes(self.pages.capacity())
    }
}

/// Owns the supplied storage handle and two fixed-capacity encoding buffers.
/// `push` accepts only opaque core-produced frames. Any error poisons the writer;
/// incomplete/cancelled/failed output cannot mint a seal. The operation adapter
/// must remove its temporary file on finish/error/cancel as appropriate.
/// Production adapters should supply a fresh operation-owned temporary file,
/// not an in-memory sink. Returned storage is positioned at the end; rewind or
/// reopen it at byte zero before constructing a reader.
///
/// ```compile_fail
/// use setups_indicators::{ResistanceFrame, ResistancePreparedFrame};
/// fn forge(frame: ResistanceFrame) -> ResistancePreparedFrame {
///     ResistancePreparedFrame { frame }
/// }
/// ```
pub struct ResistanceArchiveWriter<W: Write> {
    sink: W,
    binding: ResistanceArchiveBinding,
    binding_digest: [u8; 32],
    limits: ResistanceArchiveLimits,
    page: Vec<u8>,
    record: Vec<u8>,
    page_records: usize,
    pages: Vec<PageSeal>,
    records: u64,
    disk_bytes: u64,
    max_record_bytes: usize,
    failed: bool,
}

impl<W: Write> ResistanceArchiveWriter<W> {
    pub fn new(
        sink: W,
        binding: ResistanceArchiveBinding,
        limits: ResistanceArchiveLimits,
    ) -> Result<Self, ResistanceArchiveError> {
        limits.validate()?;
        limit(
            ResistanceArchiveResource::Records,
            binding.record_count(),
            limits.max_records,
        )?;
        let pages = limits.max_pages.min(binding.record_count() as usize);
        limit(
            ResistanceArchiveResource::SealMetadataBytes,
            metadata_bytes(pages) as u64,
            limits.max_seal_metadata_bytes as u64,
        )?;
        let binding_digest = binding.digest();
        Ok(Self {
            sink,
            binding,
            binding_digest,
            limits,
            page: Vec::with_capacity(limits.max_page_bytes),
            record: Vec::with_capacity(limits.max_record_bytes),
            page_records: 0,
            pages: Vec::with_capacity(pages),
            records: 0,
            disk_bytes: 0,
            max_record_bytes: 0,
            failed: false,
        })
    }

    pub fn records_written(&self) -> u64 {
        self.records
    }

    pub fn buffer_capacity_bytes(&self) -> usize {
        self.page.capacity() + self.record.capacity()
    }

    pub fn metadata_capacity_bytes(&self) -> usize {
        metadata_bytes(self.pages.capacity())
    }

    pub fn push(&mut self, frame: &ResistancePreparedFrame) -> Result<(), ResistanceArchiveError> {
        if self.failed {
            return Err(ResistanceArchiveError::Failed);
        }
        let result = self.push_inner(frame);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn push_inner(
        &mut self,
        frame: &ResistancePreparedFrame,
    ) -> Result<(), ResistanceArchiveError> {
        limit(
            ResistanceArchiveResource::Records,
            self.records + 1,
            self.binding.record_count(),
        )?;
        let expected = self.binding.as_of(self.records);
        if frame.frame.as_of != expected {
            return Err(ResistanceArchiveError::NonContiguous {
                expected_as_of: expected,
                actual: frame.frame.as_of,
            });
        }
        self.binding.validate_frame(&frame.frame)?;
        frame.assess(ResistanceFeatureQuery {
            approach_distance_pct: self.binding.params.approach_distance_pct,
            require_divergence: self.binding.params.require_divergence,
        })?;
        self.record.clear();
        let mut bounded = RecordBuffer {
            bytes: &mut self.record,
            limit: self.limits.max_record_bytes,
            overflow: None,
        };
        if let Err(error) = serde_json::to_writer(&mut bounded, &frame.frame) {
            return match bounded.overflow {
                Some(required) => Err(ResistanceArchiveError::ResourceLimit {
                    resource: ResistanceArchiveResource::RecordBytes,
                    required: required as u64,
                    allowed: self.limits.max_record_bytes as u64,
                }),
                None => Err(ResistanceArchiveError::Codec(error)),
            };
        }
        let bytes = LENGTH_BYTES + self.record.len();
        limit(
            ResistanceArchiveResource::DiskBytes,
            self.disk_bytes + self.page.len() as u64 + bytes as u64,
            self.limits.max_disk_bytes,
        )?;
        if self.page_records == self.limits.max_records_per_page
            || self.page.len() + bytes > self.limits.max_page_bytes
        {
            self.flush_page()?;
        }
        self.page
            .extend_from_slice(&(self.record.len() as u32).to_be_bytes());
        self.page.extend_from_slice(&self.record);
        self.page_records += 1;
        self.records += 1;
        self.max_record_bytes = self.max_record_bytes.max(self.record.len());
        Ok(())
    }

    fn flush_page(&mut self) -> Result<(), ResistanceArchiveError> {
        if self.page_records == 0 {
            return Ok(());
        }
        limit(
            ResistanceArchiveResource::Pages,
            self.pages.len() as u64 + 1,
            self.limits.max_pages as u64,
        )?;
        let digest = page_digest(
            self.binding_digest,
            self.pages.len(),
            self.page_records,
            &self.page,
        );
        self.sink.write_all(&self.page)?;
        self.pages.push(PageSeal {
            bytes: self.page.len(),
            records: self.page_records,
            digest,
        });
        self.disk_bytes += self.page.len() as u64;
        self.page.clear();
        self.page_records = 0;
        Ok(())
    }

    pub fn finish(mut self) -> Result<(W, ResistanceArchiveSeal), ResistanceArchiveError> {
        if self.failed {
            return Err(ResistanceArchiveError::Failed);
        }
        if self.records != self.binding.record_count() {
            return Err(ResistanceArchiveError::Incomplete {
                expected: self.binding.record_count(),
                actual: self.records,
            });
        }
        self.flush_page()?;
        self.sink.flush()?;
        Ok((
            self.sink,
            ResistanceArchiveSeal {
                binding: self.binding,
                binding_digest: self.binding_digest,
                pages: self.pages,
                disk_bytes: self.disk_bytes,
                max_record_bytes: self.max_record_bytes,
            },
        ))
    }

    /// No seal is returned; the owned storage handle and buffers are dropped.
    pub fn abort(self) {}
}

struct RecordBuffer<'a> {
    bytes: &'a mut Vec<u8>,
    limit: usize,
    overflow: Option<usize>,
}
impl Write for RecordBuffer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let required = self.bytes.len().saturating_add(bytes.len());
        if required > self.limit {
            self.overflow = Some(required);
            return Err(io::Error::other("archive record byte limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Borrows the genuine operation-local seal. Each page is read once into a
/// bounded buffer and fully digest-verified BEFORE any frame from it is decoded.
/// Decoding uses those same bytes, never a second file read (no TOCTOU window).
/// The returned frame belongs to the consumer; accumulating frames is not a
/// reader cache. Errors are terminal, and dropping the reader releases its handle.
pub struct ResistanceArchiveReader<'s, R: Read> {
    source: R,
    seal: &'s ResistanceArchiveSeal,
    page: Vec<u8>,
    page_index: usize,
    offset: usize,
    remaining: usize,
    records: u64,
    failed: bool,
}

impl<'s, R: Read> ResistanceArchiveReader<'s, R> {
    pub fn new(
        source: R,
        seal: &'s ResistanceArchiveSeal,
        expected: &ResistanceArchiveBinding,
        limits: ResistanceArchiveLimits,
    ) -> Result<Self, ResistanceArchiveError> {
        limits.validate()?;
        if &seal.binding != expected {
            return Err(ResistanceArchiveError::Incompatible);
        }
        for (resource, required, allowed) in [
            (
                ResistanceArchiveResource::Records,
                seal.record_count(),
                limits.max_records,
            ),
            (
                ResistanceArchiveResource::Pages,
                seal.pages.len() as u64,
                limits.max_pages as u64,
            ),
            (
                ResistanceArchiveResource::DiskBytes,
                seal.disk_bytes,
                limits.max_disk_bytes,
            ),
            (
                ResistanceArchiveResource::RecordBytes,
                seal.max_record_bytes as u64,
                limits.max_record_bytes as u64,
            ),
            (
                ResistanceArchiveResource::SealMetadataBytes,
                seal.metadata_capacity_bytes() as u64,
                limits.max_seal_metadata_bytes as u64,
            ),
        ] {
            limit(resource, required, allowed)?;
        }
        let mut max_page = 0;
        for page in &seal.pages {
            limit(
                ResistanceArchiveResource::PageBytes,
                page.bytes as u64,
                limits.max_page_bytes as u64,
            )?;
            limit(
                ResistanceArchiveResource::RecordsPerPage,
                page.records as u64,
                limits.max_records_per_page as u64,
            )?;
            max_page = max_page.max(page.bytes);
        }
        Ok(Self {
            source,
            seal,
            page: Vec::with_capacity(max_page),
            page_index: 0,
            offset: 0,
            remaining: 0,
            records: 0,
            failed: false,
        })
    }

    pub fn records_read(&self) -> u64 {
        self.records
    }
    pub fn buffer_capacity_bytes(&self) -> usize {
        self.page.capacity()
    }

    pub fn next_frame(
        &mut self,
    ) -> Result<Option<ResistancePreparedFrame>, ResistanceArchiveError> {
        if self.failed {
            return Err(ResistanceArchiveError::Failed);
        }
        let result = self.next_inner();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn next_inner(&mut self) -> Result<Option<ResistancePreparedFrame>, ResistanceArchiveError> {
        if self.records == self.seal.record_count() {
            return Ok(None);
        }
        if self.remaining == 0 {
            if self.offset != self.page.len() {
                return Err(ResistanceArchiveError::CorruptPage {
                    index: self.page_index - 1,
                });
            }
            self.load_page()?;
        }
        let invalid = || ResistanceArchiveError::CorruptPage {
            index: self.page_index - 1,
        };
        let prefix = self
            .page
            .get(self.offset..self.offset + LENGTH_BYTES)
            .ok_or_else(invalid)?;
        let length = u32::from_be_bytes(prefix.try_into().expect("four-byte length")) as usize;
        let start = self.offset + LENGTH_BYTES;
        let bytes = self.page.get(start..start + length).ok_or_else(invalid)?;
        let frame: ResistanceFrame =
            serde_json::from_slice(bytes).map_err(ResistanceArchiveError::Codec)?;
        self.seal.binding.validate_frame(&frame)?;
        if frame.as_of != self.seal.binding.as_of(self.records) {
            return Err(invalid());
        }
        self.offset = start + length;
        self.remaining -= 1;
        if self.remaining == 0 && self.offset != self.page.len() {
            return Err(invalid());
        }
        self.records += 1;
        Ok(Some(ResistancePreparedFrame { frame }))
    }

    fn load_page(&mut self) -> Result<(), ResistanceArchiveError> {
        let index = self.page_index;
        let page = self
            .seal
            .pages
            .get(index)
            .ok_or(ResistanceArchiveError::CorruptPage { index })?;
        self.page.resize(page.bytes, 0);
        if let Err(error) = self.source.read_exact(&mut self.page) {
            return if error.kind() == io::ErrorKind::UnexpectedEof {
                Err(ResistanceArchiveError::TruncatedPage { index })
            } else {
                Err(error.into())
            };
        }
        if page_digest(self.seal.binding_digest, index, page.records, &self.page) != page.digest {
            return Err(ResistanceArchiveError::CorruptPage { index });
        }
        if index + 1 == self.seal.pages.len() {
            let mut extra = [0];
            loop {
                match self.source.read(&mut extra) {
                    Ok(0) => break,
                    Ok(_) => return Err(ResistanceArchiveError::TrailingBytes),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error.into()),
                }
            }
        }
        self.page_index += 1;
        self.offset = 0;
        self.remaining = page.records;
        Ok(())
    }
}
