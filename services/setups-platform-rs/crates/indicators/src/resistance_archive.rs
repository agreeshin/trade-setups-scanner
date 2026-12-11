//! Operation-local prepared-frame spooling. The sink/source is caller-owned
//! temporary storage; dropping a handle releases it, but its owner must unlink
//! temporary files. Neither a file nor display JSON can recreate the seal.
use super::{
    ResistanceError, ResistanceFeatureQuery, ResistanceFrame, ResistanceParams,
    ResistancePreparedFrame,
};
use crate::{Identity, Timeframe};
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    mem::size_of,
};

#[path = "resistance_archive_zstd.rs"]
mod zstd;

pub use zstd::{compress_checkpoint, decompress_checkpoint};

const FORMAT_VERSION: u16 = 4;
const BINDING_BUDGET: usize = 4096;
const LENGTH_BYTES: usize = 4;
const ARCHIVE_HEADER_BYTES: usize = 48;
const PAGE_HEADER_BYTES: usize = 48;
const CODEC_STATE_RESERVATION: usize = zstd::COMPRESSION_RESERVATION;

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

    /// Compatibility invariant: a zlib fallback retains the exact v3 page
    /// header/payload/digest, even though its containing archive is now v4.
    fn v3_compatibility_digest(&self) -> [u8; 32] {
        let mut projection = self.clone();
        projection.format_version = 3;
        projection.digest()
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
    /// One operation owns these buffers and a fresh fixed-window codec per page.
    /// Codec phases never overlap; the reservation caps the largest native or
    /// zlib state, including rounded native allocation capacity.
    pub fn working_buffer_bytes(self) -> usize {
        self.transformed_page_capacity()
            .saturating_add(self.max_record_bytes)
            .saturating_add(self.max_record_bytes)
            .saturating_add(self.stored_page_capacity())
            .saturating_add(CODEC_STATE_RESERVATION)
    }

    fn stored_page_capacity(self) -> usize {
        // Bounded slack exceeds zlib's worst-case overhead even at the 32MiB cap.
        self.transformed_page_capacity().saturating_add(64 * 1024)
    }

    fn transformed_page_capacity(self) -> usize {
        self.max_page_bytes
            .saturating_add(self.max_records_per_page)
    }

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
    Compression(flate2::CompressError),
    NativeCodec(io::Error),
    CompressionIncomplete,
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
            Self::Compression(error) => Some(error),
            Self::NativeCodec(error) => Some(error),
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

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
#[repr(u8)]
enum PageCodec {
    Zlib = 0,
    Zstd = 3,
}
impl PageCodec {
    fn marker_bytes(self) -> usize {
        usize::from(self == Self::Zstd)
    }
}

#[derive(Debug)]
struct PageSeal {
    bytes: u32,
    stored_bytes: u32,
    records: u32,
    codec: PageCodec,
    digest: [u8; 32],
}

fn metadata_bytes(pages: usize) -> usize {
    size_of::<ResistanceArchiveSeal>() + BINDING_BUDGET + pages * size_of::<PageSeal>()
}

fn page_digest(
    binding: [u8; 32],
    index: usize,
    records: usize,
    expanded: usize,
    bytes: &[u8],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(binding);
    hash.update((index as u64).to_be_bytes());
    hash.update((records as u64).to_be_bytes());
    hash.update((expanded as u32).to_be_bytes());
    hash.update(((expanded + records) as u32).to_be_bytes());
    hash.update((bytes.len() as u32).to_be_bytes());
    hash.update(bytes);
    hash.finalize().into()
}

fn hybrid_page_digest(
    codec: PageCodec,
    v3: [u8; 32],
    v4: [u8; 32],
    index: usize,
    records: usize,
    expanded: usize,
    payload: &[u8],
) -> [u8; 32] {
    if codec == PageCodec::Zlib {
        return page_digest(v3, index, records, expanded, payload);
    }
    let mut hash = Sha256::new();
    hash.update(b"resistance-archive-v4-zstd\0");
    hash.update([PageCodec::Zstd as u8]);
    hash.update(page_digest(v4, index, records, expanded, payload));
    hash.finalize().into()
}

fn compress_zlib(input: &[u8], output: &mut [u8]) -> Result<usize, ResistanceArchiveError> {
    let mut compressor = Compress::new(Compression::new(6), true);
    let status = compressor
        .compress(input, output, FlushCompress::Finish)
        .map_err(ResistanceArchiveError::Compression)?;
    if status != Status::StreamEnd || compressor.total_in() != input.len() as u64 {
        return Err(ResistanceArchiveError::CompressionIncomplete);
    }
    Ok(compressor.total_out() as usize)
}

fn compress_page(
    input: &[u8],
    output: &mut [u8],
) -> Result<(PageCodec, usize), ResistanceArchiveError> {
    let baseline = compress_zlib(input, output)?;
    if let Some(limit) = baseline.checked_sub(2) {
        // The extra Zstd marker costs one byte; success must save at least two
        // payload bytes. Never grow the existing zlib output allocation.
        if let Some(n) = zstd::compress(input, &mut output[..limit])? {
            return Ok((PageCodec::Zstd, n));
        }
        // Native workspace has already dropped. Same bytes/backend/level give
        // exactly the original v3 payload, not a decoder-error fallback.
        if compress_zlib(input, output)? != baseline {
            return Err(ResistanceArchiveError::CompressionIncomplete);
        }
    }
    Ok((PageCodec::Zlib, baseline))
}

fn archive_header(binding: [u8; 32], records: u64) -> [u8; ARCHIVE_HEADER_BYTES] {
    let mut bytes = [0; ARCHIVE_HEADER_BYTES];
    bytes[..8].copy_from_slice(b"RSARCH04");
    bytes[8..10].copy_from_slice(&FORMAT_VERSION.to_be_bytes());
    bytes[10..12].copy_from_slice(&3_u16.to_be_bytes()); // RAW/XOR, strict zlib/Zstd hybrid.
    bytes[12..16].copy_from_slice(&(records as u32).to_be_bytes());
    bytes[16..].copy_from_slice(&binding);
    bytes
}

fn page_header(page: &PageSeal) -> [u8; PAGE_HEADER_BYTES] {
    let mut bytes = [0; PAGE_HEADER_BYTES];
    bytes[..4].copy_from_slice(&(page.bytes as u32).to_be_bytes());
    // One mode byte per record; no extra per-page retained metadata is needed.
    bytes[4..8].copy_from_slice(&((page.bytes + page.records) as u32).to_be_bytes());
    bytes[8..12].copy_from_slice(&(page.stored_bytes as u32).to_be_bytes());
    bytes[12..16].copy_from_slice(&(page.records as u32).to_be_bytes());
    bytes[16..].copy_from_slice(&page.digest);
    bytes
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
    v3_binding_digest: [u8; 32],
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
    pub fn expanded_bytes(&self) -> u64 {
        self.pages.iter().map(|page| page.bytes as u64).sum()
    }
    /// Conservative retained allocation charge, including unused page capacity.
    pub fn metadata_capacity_bytes(&self) -> usize {
        metadata_bytes(self.pages.capacity())
    }
}

/// Owns the supplied storage handle and bounded page/record/previous/codec buffers.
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
    v3_binding_digest: [u8; 32],
    limits: ResistanceArchiveLimits,
    page: Vec<u8>,
    record: Vec<u8>,
    previous: Vec<u8>,
    compressed: Vec<u8>,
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
        let v3_binding_digest = binding.v3_compatibility_digest();
        limit(
            ResistanceArchiveResource::DiskBytes,
            ARCHIVE_HEADER_BYTES as u64,
            limits.max_disk_bytes,
        )?;
        let header = archive_header(binding_digest, binding.record_count());
        let mut writer = Self {
            sink,
            binding,
            binding_digest,
            v3_binding_digest,
            limits,
            page: Vec::with_capacity(limits.transformed_page_capacity()),
            record: Vec::with_capacity(limits.max_record_bytes),
            previous: Vec::with_capacity(limits.max_record_bytes),
            compressed: vec![0; limits.stored_page_capacity()],
            page_records: 0,
            pages: Vec::with_capacity(pages),
            records: 0,
            disk_bytes: ARCHIVE_HEADER_BYTES as u64,
            max_record_bytes: 0,
            failed: false,
        };
        writer.sink.write_all(&header)?;
        Ok(writer)
    }

    pub fn records_written(&self) -> u64 {
        self.records
    }

    pub fn buffer_capacity_bytes(&self) -> usize {
        self.page.capacity()
            + self.record.capacity()
            + self.previous.capacity()
            + self.compressed.capacity()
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
        if self.page_records == self.limits.max_records_per_page
            || self.page.len() - self.page_records + bytes > self.limits.max_page_bytes
        {
            self.flush_page()?;
        }
        self.page
            .extend_from_slice(&(self.record.len() as u32).to_be_bytes());
        let mode = u8::from(self.page_records > 0);
        self.page.push(mode);
        for (index, byte) in self.record.iter().copied().enumerate() {
            self.page.push(
                byte ^ if mode == 1 {
                    self.previous.get(index).copied().unwrap_or(0)
                } else {
                    0
                },
            );
        }
        self.previous.clear();
        self.previous.extend_from_slice(&self.record);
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
        let (codec, stored_bytes) = compress_page(&self.page, &mut self.compressed)?;
        let physical = (PAGE_HEADER_BYTES + codec.marker_bytes() + stored_bytes) as u64;
        limit(
            ResistanceArchiveResource::DiskBytes,
            self.disk_bytes + physical,
            self.limits.max_disk_bytes,
        )?;
        let digest = hybrid_page_digest(
            codec,
            self.v3_binding_digest,
            self.binding_digest,
            self.pages.len(),
            self.page_records,
            self.page.len() - self.page_records,
            &self.compressed[..stored_bytes],
        );
        let page = PageSeal {
            bytes: (self.page.len() - self.page_records) as u32,
            stored_bytes: stored_bytes as u32,
            records: self.page_records as u32,
            codec,
            digest,
        };
        if codec == PageCodec::Zstd {
            self.sink.write_all(&[PageCodec::Zstd as u8])?;
        }
        self.sink.write_all(&page_header(&page))?;
        self.sink.write_all(&self.compressed[..stored_bytes])?;
        self.pages.push(page);
        self.disk_bytes += physical;
        self.page.clear();
        self.previous.clear();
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
                v3_binding_digest: self.v3_binding_digest,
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
    compressed: Vec<u8>,
    previous: Vec<u8>,
    max_record_bytes: usize,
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
        let mut max_stored = 0;
        let mut records = 0_u64;
        for (index, page) in seal.pages.iter().enumerate() {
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
            let invalid = || ResistanceArchiveError::CorruptPage { index };
            let transformed = (page.bytes as usize)
                .checked_add(page.records as usize)
                .ok_or_else(invalid)?;
            if page.records == 0
                || (page.records as usize)
                    .checked_mul(LENGTH_BYTES + 1)
                    .is_none_or(|minimum| (page.bytes as usize) < minimum)
                || transformed > limits.transformed_page_capacity()
                || page.stored_bytes == 0
                || page.stored_bytes as usize > limits.stored_page_capacity()
            {
                return Err(invalid());
            }
            records = records
                .checked_add(page.records as u64)
                .ok_or_else(invalid)?;
            max_page = max_page.max(transformed);
            max_stored = max_stored.max(page.stored_bytes as usize);
        }
        if records != seal.record_count() || seal.max_record_bytes == 0 {
            return Err(ResistanceArchiveError::CorruptPage { index: 0 });
        }
        Ok(Self {
            source,
            seal,
            page: Vec::with_capacity(max_page),
            compressed: Vec::with_capacity(max_stored),
            previous: Vec::with_capacity(seal.max_record_bytes),
            max_record_bytes: seal.max_record_bytes,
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
        self.page.capacity() + self.compressed.capacity() + self.previous.capacity()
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
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Order {
            as_of: i64,
        }
        let index = self.page_index;
        let page = self
            .seal
            .pages
            .get(index)
            .ok_or(ResistanceArchiveError::CorruptPage { index })?;
        if index == 0 {
            let mut header = [0; ARCHIVE_HEADER_BYTES];
            read_page_bytes(&mut self.source, &mut header, index)?;
            if header != archive_header(self.seal.binding_digest, self.seal.record_count()) {
                return Err(ResistanceArchiveError::CorruptPage { index });
            }
        }
        if page.codec == PageCodec::Zstd {
            let mut marker = [0];
            read_page_bytes(&mut self.source, &mut marker, index)?;
            if marker != [PageCodec::Zstd as u8] {
                return Err(ResistanceArchiveError::CorruptPage { index });
            }
        }
        let mut header = [0; PAGE_HEADER_BYTES];
        read_page_bytes(&mut self.source, &mut header, index)?;
        if header != page_header(page) {
            return Err(ResistanceArchiveError::CorruptPage { index });
        }
        self.compressed.resize(page.stored_bytes as usize, 0);
        read_page_bytes(&mut self.source, &mut self.compressed, index)?;
        if hybrid_page_digest(
            page.codec,
            self.seal.v3_binding_digest,
            self.seal.binding_digest,
            index,
            page.records as usize,
            page.bytes as usize,
            &self.compressed,
        ) != page.digest
        {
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
        let transformed = page.bytes as usize + page.records as usize;
        self.page.resize(transformed, 0);
        match page.codec {
            PageCodec::Zstd => zstd::decompress(&self.compressed, &mut self.page)?,
            PageCodec::Zlib => {
                let mut decoder = Decompress::new(true);
                let status = decoder
                    .decompress(&self.compressed, &mut self.page, FlushDecompress::Finish)
                    .map_err(|_| ResistanceArchiveError::CorruptPage { index })?;
                if status != Status::StreamEnd
                    || decoder.total_in() != page.stored_bytes as u64
                    || decoder.total_out() != transformed as u64
                {
                    return Err(ResistanceArchiveError::CorruptPage { index });
                }
            }
        }
        self.previous.clear();
        let mut offset = 0_usize;
        let mut output = 0_usize;
        for record_index in 0..page.records {
            let invalid = || ResistanceArchiveError::CorruptPage { index };
            let start = offset
                .checked_add(LENGTH_BYTES + 1)
                .filter(|end| *end <= self.page.len())
                .ok_or_else(invalid)?;
            let prefix = self.page.get(offset..start - 1).ok_or_else(invalid)?;
            let length = u32::from_be_bytes(prefix.try_into().expect("four-byte length")) as usize;
            let mode = self.page[start - 1];
            if length == 0 || length > self.max_record_bytes || mode != u8::from(record_index > 0) {
                return Err(invalid());
            }
            let end = start
                .checked_add(length)
                .filter(|end| *end <= self.page.len())
                .ok_or_else(invalid)?;
            let output_end = output
                .checked_add(LENGTH_BYTES + length)
                .filter(|end| *end <= page.bytes as usize)
                .ok_or_else(invalid)?;
            // Decoded bytes precede unread input, so no second page buffer is needed.
            self.page.copy_within(offset..start - 1, output);
            for byte_index in 0..length {
                self.page[output + LENGTH_BYTES + byte_index] = self.page[start + byte_index]
                    ^ if mode == 1 {
                        self.previous.get(byte_index).copied().unwrap_or(0)
                    } else {
                        0
                    };
            }
            self.previous.clear();
            self.previous
                .extend_from_slice(&self.page[output + LENGTH_BYTES..output_end]);
            // Validate ordering for the whole page before emitting its first frame.
            let order: Order =
                serde_json::from_slice(&self.page[output + LENGTH_BYTES..output_end])
                    .map_err(ResistanceArchiveError::Codec)?;
            if order.as_of != self.seal.binding.as_of(self.records + record_index as u64) {
                return Err(invalid());
            }
            offset = end;
            output = output_end;
        }
        if offset != self.page.len() || output != page.bytes as usize {
            return Err(ResistanceArchiveError::CorruptPage { index });
        }
        self.page.truncate(output);
        self.previous.clear();
        self.page_index += 1;
        self.offset = 0;
        self.remaining = page.records as usize;
        Ok(())
    }
}

fn read_page_bytes<R: Read>(
    source: &mut R,
    bytes: &mut [u8],
    index: usize,
) -> Result<(), ResistanceArchiveError> {
    source.read_exact(bytes).map_err(|error| {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            ResistanceArchiveError::TruncatedPage { index }
        } else {
            error.into()
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Fixed, ResistanceCore, ResistanceHlc, ResistanceLimits};
    use std::io::Cursor;

    fn fixture() -> (Vec<u8>, ResistanceArchiveSeal, ResistanceArchiveLimits) {
        let identity = Identity {
            venue: "venue".into(),
            instrument: "TEST".into(),
            source: "canonical-1m".into(),
            snapshot: "unit".into(),
            timeframe: Timeframe::MINUTE,
            canonical_start: 0,
        };
        let params = ResistanceParams::default();
        let binding = ResistanceArchiveBinding::new(identity.clone(), params.clone(), 240).unwrap();
        let limits = ResistanceArchiveLimits {
            max_record_bytes: 16 * 1024,
            max_page_bytes: 64 * 1024,
            max_records_per_page: 4,
            max_records: 16,
            max_pages: 16,
            max_disk_bytes: 4 * 1024 * 1024,
            max_seal_metadata_bytes: 16 * 1024,
        };
        let mut core = ResistanceCore::new(identity, params, ResistanceLimits::default()).unwrap();
        let mut writer = ResistanceArchiveWriter::new(Vec::new(), binding, limits).unwrap();
        for i in 0..4 {
            let hlc = ResistanceHlc {
                high: Fixed::from_units(3 * Fixed::SCALE).unwrap(),
                low: Fixed::from_units(Fixed::SCALE).unwrap(),
                close: Fixed::from_units(2 * Fixed::SCALE).unwrap(),
            };
            writer
                .push(&core.step_shared(i * 60, Some(hlc)).unwrap())
                .unwrap();
        }
        let (bytes, seal) = writer.finish().unwrap();
        (bytes, seal, limits)
    }

    #[test]
    fn authenticated_invalid_modes_lengths_order_and_zlib_emit_no_frames() {
        // Only this private test can alter an already genuine seal. Untrusted files cannot.
        for case in 0..12 {
            let (mut bytes, mut seal, limits) = fixture();
            let binding = seal.binding.clone();
            let mut reader =
                ResistanceArchiveReader::new(Cursor::new(&bytes), &seal, &binding, limits).unwrap();
            let mut frames = Vec::new();
            while let Some(frame) = reader.next_frame().unwrap() {
                frames.push(frame.frame);
            }
            drop(reader);
            let original_page = &seal.pages[0];
            let payload_start =
                ARCHIVE_HEADER_BYTES + PAGE_HEADER_BYTES + original_page.codec.marker_bytes();
            let mut transformed = Vec::new();
            if original_page.codec == PageCodec::Zstd {
                transformed.resize((original_page.bytes + original_page.records) as usize, 0);
                zstd::decompress(&bytes[payload_start..], &mut transformed).unwrap();
            } else {
                flate2::read::ZlibDecoder::new(&bytes[payload_start..])
                    .read_to_end(&mut transformed)
                    .unwrap();
            }
            let mut offsets = Vec::new();
            let mut at = 0;
            while at < transformed.len() {
                offsets.push(at);
                at += LENGTH_BYTES
                    + 1
                    + u32::from_be_bytes(transformed[at..at + 4].try_into().unwrap()) as usize;
            }
            match case {
                0 => transformed[4] = 1,
                1 => transformed[offsets[1] + 4] = 0,
                2 => transformed[offsets[3] + 4] = 2,
                3 => transformed[..4].copy_from_slice(&0_u32.to_be_bytes()),
                4 => transformed[..4].copy_from_slice(&u32::MAX.to_be_bytes()),
                5 => transformed[..4]
                    .copy_from_slice(&((seal.max_record_bytes + 1) as u32).to_be_bytes()),
                6 => {
                    transformed.pop();
                }
                7 => transformed.push(0),
                8 => {
                    frames.swap(2, 3);
                    transformed.clear();
                    let mut previous = Vec::new();
                    for (i, frame) in frames.iter().enumerate() {
                        let record = serde_json::to_vec(frame).unwrap();
                        transformed.extend_from_slice(&(record.len() as u32).to_be_bytes());
                        transformed.push(u8::from(i > 0));
                        transformed.extend(record.iter().enumerate().map(|(offset, byte)| {
                            byte ^ previous.get(offset).copied().unwrap_or(0)
                        }));
                        previous = record;
                    }
                }
                9 => transformed[4] = 2,
                _ => {}
            }
            let mut compressor = Compress::new(Compression::new(6), true);
            let mut payload = vec![0; limits.stored_page_capacity()];
            assert_eq!(
                compressor
                    .compress(&transformed, &mut payload, FlushCompress::Finish)
                    .unwrap(),
                Status::StreamEnd
            );
            payload.truncate(compressor.total_out() as usize);
            if case == 10 {
                payload.push(0);
            }
            if case == 11 {
                payload.pop();
            }
            let page = &mut seal.pages[0];
            page.codec = PageCodec::Zlib;
            page.stored_bytes = payload.len() as u32;
            page.digest = page_digest(
                seal.v3_binding_digest,
                0,
                page.records as usize,
                page.bytes as usize,
                &payload,
            );
            bytes.truncate(ARCHIVE_HEADER_BYTES);
            bytes.extend_from_slice(&page_header(page));
            bytes.extend_from_slice(&payload);
            seal.disk_bytes = bytes.len() as u64;
            let mut reader =
                ResistanceArchiveReader::new(Cursor::new(bytes), &seal, &binding, limits).unwrap();
            let capacity = reader.buffer_capacity_bytes();
            assert!(
                matches!(
                    reader.next_frame(),
                    Err(ResistanceArchiveError::CorruptPage { .. }
                        | ResistanceArchiveError::Codec(_))
                ),
                "case {case}"
            );
            assert_eq!(reader.records_read(), 0, "case {case}");
            assert_eq!(reader.buffer_capacity_bytes(), capacity, "case {case}");
            assert!(matches!(
                reader.next_frame(),
                Err(ResistanceArchiveError::Failed)
            ));
        }
    }

    #[test]
    fn hostile_seal_dimensions_fail_admission_without_reading_or_overflow() {
        for field in 0..5 {
            let (bytes, mut seal, limits) = fixture();
            let binding = seal.binding.clone();
            match field {
                0 => seal.pages[0].bytes = u32::MAX,
                1 => seal.pages[0].records = u32::MAX,
                2 => seal.pages[0].stored_bytes = u32::MAX,
                3 => seal.pages[0].records = 0,
                _ => seal.max_record_bytes = 0,
            }
            let mut source = Cursor::new(bytes);
            assert!(ResistanceArchiveReader::new(&mut source, &seal, &binding, limits).is_err());
            assert_eq!(source.position(), 0);
        }
    }

    #[test]
    fn hybrid_default_operation_metadata_and_working_reservation_remain_bounded() {
        let (_, seal, mut limits) = fixture();
        limits.max_record_bytes = 1024 * 1024;
        limits.max_page_bytes = 4 * 1024 * 1024;
        limits.max_records_per_page = 128;
        limits.max_pages = 8192;
        limits.max_records = 2_000_000;
        limits.max_disk_bytes = 64 * 1024 * 1024;
        limits.max_seal_metadata_bytes = 512 * 1024;
        let binding =
            ResistanceArchiveBinding::new(seal.binding.identity, seal.binding.params, 8193 * 60)
                .unwrap();
        let writer = ResistanceArchiveWriter::new(io::sink(), binding, limits).unwrap();
        assert_eq!(size_of::<PageSeal>(), 48);
        assert!(writer.metadata_capacity_bytes() <= 512 * 1024);
        assert_eq!(
            writer.buffer_capacity_bytes() + CODEC_STATE_RESERVATION,
            limits.working_buffer_bytes()
        );
        assert_eq!(limits.working_buffer_bytes(), 12_648_704);
        writer.abort();
    }

    #[test]
    fn byte_fixtures_preserve_exact_v3_fallback_and_authenticated_codec_domain() {
        // Byte-only codec fixtures; binding metadata is not a market input.
        let binding = ResistanceArchiveBinding::new(
            Identity {
                venue: "fixture".into(),
                instrument: "bytes".into(),
                source: "canonical-1m".into(),
                snapshot: "bytes".into(),
                timeframe: Timeframe::MINUTE,
                canonical_start: 0,
            },
            ResistanceParams::default(),
            60,
        )
        .unwrap();
        let mut old_projection = binding.clone();
        old_projection.format_version = 3;
        let v3 = old_projection.digest();
        assert_eq!(binding.v3_compatibility_digest(), v3);
        assert_ne!(binding.digest(), v3);
        let input = b"x";
        let mut output = vec![0; 65536];
        let n = compress_zlib(input, &mut output).unwrap();
        let original = output[..n].to_vec();
        let legacy = PageSeal {
            bytes: 1,
            stored_bytes: n as u32,
            records: 1,
            codec: PageCodec::Zlib,
            digest: page_digest(v3, 0, 1, 1, &original),
        };
        let old_header = page_header(&legacy);
        for _ in 0..8 {
            let (codec, actual) = compress_page(input, &mut output).unwrap();
            assert_eq!(codec, PageCodec::Zlib);
            assert_eq!(actual, n);
            assert_eq!(&output[..n], original);
            let digest = hybrid_page_digest(codec, v3, binding.digest(), 0, 1, 1, &output[..n]);
            assert_eq!(digest, legacy.digest);
            assert_eq!(page_header(&PageSeal { digest, ..legacy }), old_header);
        }
        let input = b"byte-level-fixed-pattern".repeat(8192);
        let baseline = compress_zlib(&input, &mut vec![0; input.len() + 65536]).unwrap();
        output.resize(input.len() + 65536, 0);
        let (codec, n) = compress_page(&input, &mut output).unwrap();
        assert_eq!(codec, PageCodec::Zstd);
        assert!(49 + n < 48 + baseline);
        let a = hybrid_page_digest(codec, v3, binding.digest(), 0, 1, input.len(), &output[..n]);
        assert_ne!(a, page_digest(v3, 0, 1, input.len(), &output[..n]));
        assert_ne!(
            a,
            hybrid_page_digest(codec, v3, binding.digest(), 1, 1, input.len(), &output[..n])
        );
    }

    #[test]
    fn authenticated_zstd_malformed_frames_and_codec_marker_emit_nothing() {
        // Reuse the pre-existing seal fixture; mutations are byte-level only.
        for case in 0..7 {
            let (mut bytes, mut seal, limits) = fixture();
            let binding = seal.binding.clone();
            let page = &seal.pages[0];
            let start = ARCHIVE_HEADER_BYTES + PAGE_HEADER_BYTES + page.codec.marker_bytes();
            let mut transformed = vec![0; (page.bytes + page.records) as usize];
            if page.codec == PageCodec::Zstd {
                zstd::decompress(&bytes[start..], &mut transformed).unwrap();
            } else {
                flate2::read::ZlibDecoder::new(&bytes[start..])
                    .read_exact(&mut transformed)
                    .unwrap();
            }
            let mut payload = vec![0; limits.stored_page_capacity()];
            let n = zstd::compress(&transformed, &mut payload).unwrap().unwrap();
            payload.truncate(n);
            match case {
                0 => payload.push(0),
                1 => {
                    let second = payload.clone();
                    payload.extend_from_slice(&second);
                }
                2 => payload = vec![0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0],
                3 => {
                    payload.pop();
                }
                4 => payload[0] ^= 1,
                5 => {
                    transformed.push(0);
                    let mut extra = vec![0; limits.stored_page_capacity()];
                    let n = zstd::compress(&transformed, &mut extra).unwrap().unwrap();
                    extra.truncate(n);
                    payload = extra;
                }
                _ => {}
            }
            let page = &mut seal.pages[0];
            page.codec = PageCodec::Zstd;
            page.stored_bytes = payload.len() as u32;
            page.digest = hybrid_page_digest(
                page.codec,
                seal.v3_binding_digest,
                seal.binding_digest,
                0,
                page.records as usize,
                page.bytes as usize,
                &payload,
            );
            bytes.truncate(ARCHIVE_HEADER_BYTES);
            bytes.push(if case == 6 { 2 } else { 3 });
            bytes.extend_from_slice(&page_header(page));
            bytes.extend_from_slice(&payload);
            seal.disk_bytes = bytes.len() as u64;
            let mut reader =
                ResistanceArchiveReader::new(Cursor::new(bytes), &seal, &binding, limits).unwrap();
            assert!(reader.next_frame().is_err(), "case {case}");
            assert_eq!(reader.records_read(), 0);
            assert!(matches!(
                reader.next_frame(),
                Err(ResistanceArchiveError::Failed)
            ));
        }
    }
}
