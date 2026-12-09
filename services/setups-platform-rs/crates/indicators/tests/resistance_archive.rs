use setups_indicators::{
    DivergenceParams, Fixed, Identity, PivotParams, ResistanceArchiveBinding as Binding,
    ResistanceArchiveError as ArchiveError, ResistanceArchiveLimits as Limits,
    ResistanceArchiveReader as Reader, ResistanceArchiveResource as Resource,
    ResistanceArchiveSeal as Seal, ResistanceArchiveWriter as Writer, ResistanceCore,
    ResistanceFeatureQuery, ResistanceFrame, ResistanceGate, ResistanceHlc, ResistanceLimits,
    ResistanceParams, ResistanceReadiness, Timeframe,
};
use std::{
    cell::{Cell, RefCell},
    io::{self, Cursor, Read, Write},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn f(value: i64) -> Fixed {
    Fixed::from_units(i128::from(value) * Fixed::SCALE).unwrap()
}
fn identity() -> Identity {
    Identity {
        venue: "venue".into(),
        instrument: "linear:TEST".into(),
        source: "canonical-1m".into(),
        snapshot: "frozen-1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}
fn params() -> ResistanceParams {
    ResistanceParams {
        approach_distance_pct: f(20),
        pivot: PivotParams {
            left_minutes: 1,
            right_minutes: 1,
        },
        pivot_confirmation_minutes: 5,
        imbalance_timeframes: vec!["15m".into()],
        require_divergence: true,
        divergence_timeframes: vec![Timeframe::MINUTE],
        divergence: DivergenceParams {
            length: 3,
            left_bars: 1,
            right_bars: 1,
            max_lag: 0,
            min_multiplicity: 1,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn limits() -> Limits {
    Limits {
        max_record_bytes: 16 * 1024,
        max_page_bytes: 64 * 1024,
        max_records_per_page: 4,
        max_records: 256,
        max_pages: 64,
        max_disk_bytes: 4 * 1024 * 1024,
        max_seal_metadata_bytes: 16 * 1024,
    }
}
fn bar(i: i64) -> ResistanceHlc {
    let (high, low, close) = match i {
        0..=14 => (120, 110, 115),
        15..=29 => (110, 100, 105),
        30..=44 => (100, 90, 95),
        45 => (106, 104, 105),
        _ => (99, 95, 99),
    };
    ResistanceHlc {
        high: f(high),
        low: f(low),
        close: f(close),
    }
}
fn binding(count: i64) -> Binding {
    Binding::new(identity(), params(), count * 60).unwrap()
}
fn core(p: ResistanceParams) -> ResistanceCore {
    ResistanceCore::new(identity(), p, ResistanceLimits::default()).unwrap()
}
fn archive(count: i64, gap: Option<i64>) -> (Vec<u8>, Seal, Binding, Vec<ResistanceFrame>) {
    let binding = binding(count);
    let mut producer = core(params());
    let mut writer = Writer::new(Vec::new(), binding.clone(), limits()).unwrap();
    let mut expected = Vec::new();
    for i in 0..count {
        let frame = producer
            .step_shared(i * 60, (gap != Some(i)).then(|| bar(i)))
            .unwrap();
        expected.push(frame.frame().clone());
        writer.push(&frame).unwrap();
        assert_eq!(writer.records_written(), (i + 1) as u64);
        assert_eq!(
            writer.buffer_capacity_bytes(),
            limits().working_buffer_bytes() - 2 * 1024 * 1024
        );
        assert!(writer.metadata_capacity_bytes() <= limits().max_seal_metadata_bytes);
    }
    let (bytes, seal) = writer.finish().unwrap();
    assert_eq!(seal.disk_bytes(), bytes.len() as u64);
    assert_eq!(seal.record_count(), count as u64);
    assert!(seal.metadata_capacity_bytes() <= limits().max_seal_metadata_bytes);
    (bytes, seal, binding, expected)
}

#[test]
fn late_batches_have_exact_standalone_assessment_parity_for_bands_split_roots_and_sticky_gaps() {
    let (bytes, seal, binding, wide) = archive(52, Some(48));
    assert_eq!(wide[46].imbalances[0].contributing_fragments, 2);
    assert_eq!(
        wide[48].readiness,
        ResistanceReadiness::HistoricalGap { from_at: 48 * 60 }
    );
    assert_eq!(wide[51].score, None);
    assert_eq!(wide[51].divergence_gate, ResistanceGate::Unavailable);
    // Producer is gone. Late batches use only the seal and archived bytes.
    for distance in [0, 5, 20] {
        for require_divergence in [false, true] {
            let mut candidate = params();
            candidate.approach_distance_pct = f(distance);
            candidate.require_divergence = require_divergence;
            let mut standalone = core(candidate.clone());
            let mut reader = Reader::new(Cursor::new(&bytes), &seal, &binding, limits()).unwrap();
            assert!(reader.buffer_capacity_bytes() <= limits().working_buffer_bytes());
            for i in 0..52 {
                let prepared = reader.next_frame().unwrap().unwrap();
                assert_eq!(prepared.frame(), &wide[i as usize]);
                let assessment = prepared
                    .assess(ResistanceFeatureQuery {
                        approach_distance_pct: f(distance),
                        require_divergence,
                    })
                    .unwrap();
                assert_eq!(
                    assessment.materialize(&candidate).unwrap(),
                    standalone.step(i * 60, (i != 48).then(|| bar(i)),).unwrap()
                );
            }
            assert_eq!(reader.records_read(), 52);
            assert!(reader.next_frame().unwrap().is_none());
            assert!(reader.next_frame().unwrap().is_none());
        }
    }
}

fn record_end(bytes: &[u8], records: usize) -> usize {
    let mut offset = 48;
    let mut count = 0;
    while count < records {
        if bytes[offset] == 3 {
            offset += 1;
        }
        let length =
            u32::from_be_bytes(bytes[offset + 8..offset + 12].try_into().unwrap()) as usize;
        count += u32::from_be_bytes(bytes[offset + 12..offset + 16].try_into().unwrap()) as usize;
        offset += 48 + length;
    }
    assert_eq!(count, records);
    offset
}

#[test]
fn corrupt_page_yields_no_frames_from_that_page_and_failure_is_terminal() {
    let (bytes, seal, binding, _) = archive(10, None);
    for (offset, good_prefix) in [(5, 0), (record_end(&bytes, 4) + 5, 4)] {
        let mut corrupt = bytes.clone();
        corrupt[offset] ^= 1;
        let mut reader = Reader::new(Cursor::new(corrupt), &seal, &binding, limits()).unwrap();
        for _ in 0..good_prefix {
            assert!(reader.next_frame().unwrap().is_some());
        }
        assert!(matches!(
            reader.next_frame(),
            Err(ArchiveError::CorruptPage { .. })
        ));
        assert_eq!(reader.records_read(), good_prefix);
        assert!(matches!(reader.next_frame(), Err(ArchiveError::Failed)));
    }
}

#[test]
fn truncated_missing_or_trailing_bytes_are_rejected() {
    let (bytes, seal, binding, _) = archive(10, None);
    for end in [0, record_end(&bytes, 4), bytes.len() - 1] {
        let mut reader =
            Reader::new(Cursor::new(&bytes[..end]), &seal, &binding, limits()).unwrap();
        loop {
            match reader.next_frame() {
                Ok(Some(_)) => {}
                Err(ArchiveError::TruncatedPage { .. }) => break,
                other => panic!("expected truncation, got {other:?}"),
            }
        }
    }
    let mut extra = bytes;
    extra.push(0);
    let mut reader = Reader::new(Cursor::new(extra), &seal, &binding, limits()).unwrap();
    for _ in 0..8 {
        reader.next_frame().unwrap();
    }
    assert!(matches!(
        reader.next_frame(),
        Err(ArchiveError::TrailingBytes)
    ));
    assert_eq!(
        reader.records_read(),
        8,
        "last page not admitted before EOF verification"
    );
}

struct MutableSource {
    bytes: Rc<RefCell<Vec<u8>>>,
    reads: Rc<Cell<usize>>,
    offset: usize,
}
impl Read for MutableSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.reads.set(self.reads.get() + 1);
        let bytes = self.bytes.borrow();
        let length = out.len().min(bytes.len() - self.offset);
        out[..length].copy_from_slice(&bytes[self.offset..self.offset + length]);
        self.offset += length;
        Ok(length)
    }
}

#[test]
fn remaining_page_records_decode_the_same_verified_buffer_without_rereading_storage() {
    let (bytes, seal, binding, expected) = archive(8, None);
    let end = record_end(&bytes, 4);
    let first_page_reads = if bytes[48] == 3 { 4 } else { 3 };
    let bytes = Rc::new(RefCell::new(bytes));
    let reads = Rc::new(Cell::new(0));
    let source = MutableSource {
        bytes: bytes.clone(),
        reads: reads.clone(),
        offset: 0,
    };
    let mut reader = Reader::new(source, &seal, &binding, limits()).unwrap();
    assert_eq!(reader.next_frame().unwrap().unwrap().frame(), &expected[0]);
    assert_eq!(reads.get(), first_page_reads);
    bytes.borrow_mut()[..end].fill(0);
    for frame in &expected[1..4] {
        assert_eq!(reader.next_frame().unwrap().unwrap().frame(), frame);
    }
    assert_eq!(
        reads.get(),
        first_page_reads,
        "no second read between validation and decoding"
    );
    for frame in &expected[4..] {
        assert_eq!(reader.next_frame().unwrap().unwrap().frame(), frame);
    }
    assert!(reader.next_frame().unwrap().is_none());
}

#[test]
fn binding_checks_source_prefix_config_band_and_divergence_capability() {
    let (bytes, seal, binding, _) = archive(2, None);
    let mut wrong_identity = identity();
    wrong_identity.snapshot.push('2');
    let mut changed = Vec::new();
    changed.push(Binding::new(wrong_identity, params(), 120).unwrap());
    changed.push(Binding::new(identity(), params(), 180).unwrap());
    for field in ["band", "capability", "pivot", "divergence"] {
        let mut p = params();
        match field {
            "band" => p.approach_distance_pct = f(21),
            "capability" => p.require_divergence = false,
            "pivot" => p.pivot_confirmation_minutes += 1,
            _ => p.divergence.min_multiplicity += 1,
        }
        changed.push(Binding::new(identity(), p, 120).unwrap());
    }
    for expected in changed {
        assert!(matches!(
            Reader::new(Cursor::new(&bytes), &seal, &expected, limits()),
            Err(ArchiveError::Incompatible)
        ));
    }
    assert_eq!(seal.binding(), &binding);
    assert_eq!(seal.binding().through_at(), 120);
    assert_eq!(seal.binding().identity(), &identity());
    assert_eq!(seal.binding().params().approach_distance_pct, f(20));
}

#[test]
fn tf_order_and_inactive_divergence_metadata_normalize_without_changing_stored_frames() {
    for required in [false, true] {
        let mut original = params();
        original.require_divergence = required;
        original.imbalance_timeframes = vec!["1h".into(), "15m".into()];
        original.divergence_timeframes.push(Timeframe::Fixed {
            seconds: 300,
            alignment_offset_seconds: 0,
        });
        let mut reordered = original.clone();
        reordered.imbalance_timeframes.reverse();
        reordered.divergence_timeframes.reverse();
        if !required {
            reordered.divergence.length += 1;
            reordered.divergence_timeframes = vec![Timeframe::MONDAY_WEEK];
        }
        let expected = Binding::new(identity(), reordered, 60).unwrap();
        let binding = Binding::new(identity(), original.clone(), 60).unwrap();
        assert_eq!(binding, expected);
        let mut producer = core(original);
        let frame = producer.step_shared(0, Some(bar(0))).unwrap();
        let mut writer = Writer::new(Vec::new(), binding, limits()).unwrap();
        writer.push(&frame).unwrap();
        let (bytes, seal) = writer.finish().unwrap();
        let mut reader = Reader::new(Cursor::new(bytes), &seal, &expected, limits()).unwrap();
        assert_eq!(reader.next_frame().unwrap().unwrap().frame(), frame.frame());
    }
}

#[test]
fn incomplete_out_of_order_noncanonical_and_wrong_producer_frames_cannot_seal() {
    let mut producer = core(params());
    let first = producer.step_shared(0, Some(bar(0))).unwrap();
    let mut incomplete = Writer::new(Vec::new(), binding(2), limits()).unwrap();
    incomplete.push(&first).unwrap();
    assert!(matches!(
        incomplete.finish(),
        Err(ArchiveError::Incomplete {
            expected: 2,
            actual: 1
        })
    ));
    let mut duplicate = Writer::new(Vec::new(), binding(2), limits()).unwrap();
    duplicate.push(&first).unwrap();
    assert!(matches!(
        duplicate.push(&first),
        Err(ArchiveError::NonContiguous { .. })
    ));
    assert!(matches!(duplicate.finish(), Err(ArchiveError::Failed)));
    let later = producer.step_shared(120, Some(bar(2))).unwrap();
    let mut tail = Writer::new(Vec::new(), binding(3), limits()).unwrap();
    assert!(matches!(
        tail.push(&later),
        Err(ArchiveError::NonContiguous { .. })
    ));
    let mut p = params();
    p.require_divergence = false;
    let different = core(p).step_shared(0, Some(bar(0))).unwrap();
    let mut writer = Writer::new(Vec::new(), binding(1), limits()).unwrap();
    assert!(matches!(
        writer.push(&different),
        Err(ArchiveError::Incompatible)
    ));
    assert!(matches!(writer.push(&first), Err(ArchiveError::Failed)));
}

#[test]
fn writer_record_page_count_disk_and_seal_metadata_limits_are_explicit() {
    let mut producer = core(params());
    let first = producer.step_shared(0, Some(bar(0))).unwrap();
    let mut l = limits();
    l.max_record_bytes = 128;
    let mut writer = Writer::new(Vec::new(), binding(1), l).unwrap();
    assert!(matches!(
        writer.push(&first),
        Err(ArchiveError::ResourceLimit {
            resource: Resource::RecordBytes,
            ..
        })
    ));
    assert!(matches!(writer.finish(), Err(ArchiveError::Failed)));
    l = limits();
    l.max_disk_bytes = 1;
    assert!(matches!(
        Writer::new(Vec::new(), binding(1), l),
        Err(ArchiveError::ResourceLimit {
            resource: Resource::DiskBytes,
            ..
        })
    ));
    l = limits();
    l.max_records = 1;
    assert!(matches!(
        Writer::new(Vec::new(), binding(2), l),
        Err(ArchiveError::ResourceLimit {
            resource: Resource::Records,
            ..
        })
    ));
    l = limits();
    l.max_seal_metadata_bytes = 1;
    assert!(matches!(
        Writer::new(Vec::new(), binding(1), l),
        Err(ArchiveError::ResourceLimit {
            resource: Resource::SealMetadataBytes,
            ..
        })
    ));
    l = limits();
    l.max_pages = 1;
    l.max_records_per_page = 1;
    let mut writer = Writer::new(Vec::new(), binding(3), l).unwrap();
    writer.push(&first).unwrap();
    let second = producer.step_shared(60, Some(bar(1))).unwrap();
    writer.push(&second).unwrap();
    let third = producer.step_shared(120, Some(bar(2))).unwrap();
    assert!(matches!(
        writer.push(&third),
        Err(ArchiveError::ResourceLimit {
            resource: Resource::Pages,
            ..
        })
    ));
    assert!(matches!(writer.finish(), Err(ArchiveError::Failed)));
}

#[test]
fn reader_admission_applies_all_resource_budgets_before_reading() {
    let (bytes, seal, binding, _) = archive(8, None);
    for resource in [
        Resource::Records,
        Resource::Pages,
        Resource::DiskBytes,
        Resource::SealMetadataBytes,
        Resource::RecordBytes,
        Resource::RecordsPerPage,
        Resource::PageBytes,
    ] {
        let mut l = limits();
        match resource {
            Resource::Records => l.max_records = 1,
            Resource::Pages => l.max_pages = 1,
            Resource::DiskBytes => l.max_disk_bytes = 1,
            Resource::SealMetadataBytes => l.max_seal_metadata_bytes = 1,
            Resource::RecordBytes => l.max_record_bytes = 1,
            Resource::RecordsPerPage => l.max_records_per_page = 1,
            Resource::PageBytes => {
                let mut offset = 0;
                let mut max_record = 0;
                let expanded = expanded_wire(&bytes).0;
                while offset < expanded.len() {
                    let length =
                        u32::from_be_bytes(expanded[offset..offset + 4].try_into().unwrap())
                            as usize;
                    max_record = max_record.max(length);
                    offset += 4 + length;
                }
                l.max_record_bytes = max_record;
                l.max_page_bytes = max_record + 4;
            }
        }
        assert!(
            matches!(Reader::new(Cursor::new(&bytes), &seal, &binding, l),
            Err(ArchiveError::ResourceLimit { resource: actual, .. }) if actual == resource),
            "{resource:?}"
        );
    }
    for field in [
        "record",
        "page",
        "records_per_page",
        "records",
        "pages",
        "disk",
        "metadata",
    ] {
        let mut l = limits();
        match field {
            "record" => l.max_record_bytes = 17 * 1024 * 1024,
            "page" => l.max_page_bytes = 33 * 1024 * 1024,
            "records_per_page" => l.max_records_per_page = 0,
            "records" => l.max_records = 16_000_001,
            "pages" => l.max_pages = 262_145,
            "disk" => l.max_disk_bytes = 64 * 1024 * 1024 * 1024 + 1,
            _ => l.max_seal_metadata_bytes = 17 * 1024 * 1024,
        }
        assert!(
            matches!(
                Writer::new(Vec::new(), binding.clone(), l),
                Err(ArchiveError::InvalidLimits)
            ),
            "{field}"
        );
    }
}

struct ProbeSink {
    drops: Arc<AtomicUsize>,
    fail_write: bool,
    fail_flush: bool,
}
impl Write for ProbeSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.fail_write {
            Err(io::Error::other("injected write failure"))
        } else {
            Ok(bytes.len())
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.fail_flush {
            Err(io::Error::other("injected flush failure"))
        } else {
            Ok(())
        }
    }
}
impl Drop for ProbeSink {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn cancel_incomplete_and_io_failure_release_handles_and_never_return_a_seal() {
    let drops = Arc::new(AtomicUsize::new(0));
    for i in 0..20 {
        let sink = ProbeSink {
            drops: drops.clone(),
            fail_write: false,
            fail_flush: false,
        };
        let mut writer = Writer::new(sink, binding(2), limits()).unwrap();
        writer
            .push(&core(params()).step_shared(0, Some(bar(0))).unwrap())
            .unwrap();
        writer.abort();
        assert_eq!(drops.load(Ordering::SeqCst), i + 1);
    }
    let sink = ProbeSink {
        drops: drops.clone(),
        fail_write: false,
        fail_flush: false,
    };
    let writer = Writer::new(sink, binding(1), limits()).unwrap();
    assert!(matches!(
        writer.finish(),
        Err(ArchiveError::Incomplete { .. })
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 21);
    for fail_write in [true, false] {
        let sink = ProbeSink {
            drops: drops.clone(),
            fail_write,
            fail_flush: !fail_write,
        };
        if fail_write {
            assert!(matches!(
                Writer::new(sink, binding(1), limits()),
                Err(ArchiveError::Io(_))
            ));
        } else {
            let mut writer = Writer::new(sink, binding(1), limits()).unwrap();
            writer
                .push(&core(params()).step_shared(0, Some(bar(0))).unwrap())
                .unwrap();
            assert!(matches!(writer.finish(), Err(ArchiveError::Io(_))));
        }
    }
    assert_eq!(drops.load(Ordering::SeqCst), 23);
}

#[test]
fn archive_does_not_change_standalone_shared_behavior_or_legacy_checkpoint_bytes() {
    let mut producer = core(params());
    let mut standalone = core(params());
    let mut writer = Writer::new(Vec::new(), binding(52), limits()).unwrap();
    for i in 0..52 {
        let input = (i != 48).then(|| bar(i));
        let prepared = producer.step_shared(i * 60, input).unwrap();
        assert_eq!(prepared.frame(), &standalone.step(i * 60, input).unwrap());
        let checkpoint = producer.encode_checkpoint().unwrap();
        writer.push(&prepared).unwrap();
        assert_eq!(producer.encode_checkpoint().unwrap(), checkpoint);
        assert_eq!(standalone.encode_checkpoint().unwrap(), checkpoint);
    }
    writer.finish().unwrap();
}

#[test]
fn page_byte_rollover_and_exact_metadata_boundary_remain_bounded() {
    let (encoded, _, _, _) = archive(8, None);
    let baseline = expanded_wire(&encoded).0;
    let mut offset = 0;
    let mut max_record = 0;
    while offset < baseline.len() {
        let length = u32::from_be_bytes(baseline[offset..offset + 4].try_into().unwrap()) as usize;
        max_record = max_record.max(length);
        offset += 4 + length;
    }
    let mut l = limits();
    l.max_record_bytes = max_record;
    l.max_page_bytes = max_record + 4;
    let mut writer = Writer::new(Vec::new(), binding(8), l).unwrap();
    let metadata = writer.metadata_capacity_bytes();
    let mut producer = core(params());
    for i in 0..8 {
        writer
            .push(&producer.step_shared(i * 60, Some(bar(i))).unwrap())
            .unwrap();
        assert_eq!(writer.metadata_capacity_bytes(), metadata);
        assert_eq!(
            writer.buffer_capacity_bytes(),
            l.working_buffer_bytes() - 2 * 1024 * 1024
        );
    }
    let (bytes, seal) = writer.finish().unwrap();
    assert_eq!(
        seal.page_count(),
        8,
        "byte budget, not record count, closes pages"
    );
    let mut reader = Reader::new(Cursor::new(&bytes), &seal, seal.binding(), l).unwrap();
    while reader.next_frame().unwrap().is_some() {}
    assert_eq!(reader.records_read(), 8);
    l.max_seal_metadata_bytes = metadata;
    assert!(Writer::new(Vec::new(), binding(8), l).is_ok());
    l.max_seal_metadata_bytes -= 1;
    assert!(matches!(
        Writer::new(Vec::new(), binding(8), l),
        Err(ArchiveError::ResourceLimit {
            resource: Resource::SealMetadataBytes,
            ..
        })
    ));
}

struct ProbeSource {
    inner: Cursor<Vec<u8>>,
    drops: Arc<AtomicUsize>,
    fail: bool,
}
impl Read for ProbeSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.fail {
            Err(io::Error::other("injected read failure"))
        } else {
            self.inner.read(out)
        }
    }
}
impl Drop for ProbeSource {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn reader_cancel_and_read_error_release_the_owned_source_handle() {
    let (bytes, seal, binding, _) = archive(8, None);
    let drops = Arc::new(AtomicUsize::new(0));
    for i in 0..20 {
        let source = ProbeSource {
            inner: Cursor::new(bytes.clone()),
            drops: drops.clone(),
            fail: false,
        };
        let mut reader = Reader::new(source, &seal, &binding, limits()).unwrap();
        reader.next_frame().unwrap();
        drop(reader);
        assert_eq!(drops.load(Ordering::SeqCst), i + 1);
    }
    let source = ProbeSource {
        inner: Cursor::new(bytes),
        drops: drops.clone(),
        fail: true,
    };
    let mut reader = Reader::new(source, &seal, &binding, limits()).unwrap();
    assert!(matches!(reader.next_frame(), Err(ArchiveError::Io(_))));
    assert!(matches!(reader.next_frame(), Err(ArchiveError::Failed)));
    drop(reader);
    assert_eq!(drops.load(Ordering::SeqCst), 21);
}

fn expanded_wire(bytes: &[u8]) -> (Vec<u8>, [usize; 3]) {
    assert_eq!(&bytes[..8], b"RSARCH04");
    let mut offset = 48;
    let mut expanded = Vec::new();
    let mut modes = [0; 3];
    while offset < bytes.len() {
        let native = bytes[offset] == 3;
        if native {
            offset += 1;
        }
        let length = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let transformed =
            u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let stored =
            u32::from_be_bytes(bytes[offset + 8..offset + 12].try_into().unwrap()) as usize;
        let records =
            u32::from_be_bytes(bytes[offset + 12..offset + 16].try_into().unwrap()) as usize;
        assert_eq!(transformed, length + records);
        let start = offset + 48;
        let mut page = Vec::new();
        if native {
            // Test-only wire oracle; uses the same header-checked C shim without
            // exposing archive internals as a public reconstruction API.
            unsafe extern "C" {
                fn setups_archive_zstd_d_size() -> usize;
                fn setups_archive_zstd_error(code: usize) -> u32;
                fn setups_archive_zstd_decompress(
                    workspace: *mut std::ffi::c_void,
                    size: usize,
                    input: *const u8,
                    input_size: usize,
                    output: *mut u8,
                    output_size: usize,
                ) -> usize;
            }
            let size = unsafe { setups_archive_zstd_d_size() };
            assert!(size <= 256 * 1024);
            let mut workspace = vec![0_u64; size.div_ceil(8)];
            page.resize(transformed, 0);
            let n = unsafe {
                setups_archive_zstd_decompress(
                    workspace.as_mut_ptr().cast(),
                    workspace.len() * 8,
                    bytes[start..].as_ptr(),
                    stored,
                    page.as_mut_ptr(),
                    page.len(),
                )
            };
            assert_eq!(unsafe { setups_archive_zstd_error(n) }, 0);
            assert_eq!(n, transformed);
        } else {
            flate2::read::ZlibDecoder::new(&bytes[start..start + stored])
                .take(transformed as u64 + 1)
                .read_to_end(&mut page)
                .unwrap();
        }
        assert_eq!(page.len(), transformed);
        let initial = expanded.len();
        let mut at = 0;
        let mut previous = Vec::new();
        for index in 0..records {
            let n = u32::from_be_bytes(page[at..at + 4].try_into().unwrap()) as usize;
            let mode = page[at + 4];
            assert_eq!(mode, u8::from(index > 0));
            if mode == 0 {
                modes[0] += 1;
            } else {
                modes[1] += usize::from(n > previous.len());
                modes[2] += usize::from(n < previous.len());
            }
            expanded.extend_from_slice(&(n as u32).to_be_bytes());
            let mut original = page[at + 5..at + 5 + n].to_vec();
            if mode == 1 {
                for (i, byte) in original.iter_mut().enumerate() {
                    *byte ^= previous.get(i).copied().unwrap_or(0);
                }
            }
            expanded.extend_from_slice(&original);
            previous = original;
            at += 5 + n;
        }
        assert_eq!(at, transformed);
        assert_eq!(expanded.len() - initial, length);
        offset = start + stored;
    }
    assert_eq!(offset, bytes.len());
    (expanded, modes)
}

#[test]
fn hybrid_preserves_v3_modes_longer_shorter_records_and_original_page_boundary() {
    let mut producer = core(params());
    let frames: Vec<_> = (0..3)
        .map(|i| {
            let close = if i == 1 { 1_000_000 } else { 100 };
            producer
                .step_shared(
                    i * 60,
                    Some(ResistanceHlc {
                        high: f(close + 1),
                        low: f(close - 1),
                        close: f(close),
                    }),
                )
                .unwrap()
        })
        .collect();
    let json: Vec<_> = frames
        .iter()
        .map(|frame| serde_json::to_vec(frame.frame()).unwrap())
        .collect();
    assert!(json[1].len() > json[0].len());
    assert!(json[2].len() < json[1].len());
    let mut quota = limits();
    quota.max_record_bytes = json.iter().map(Vec::len).max().unwrap();
    quota.max_page_bytes = json.iter().map(|record| record.len() + 4).sum();
    let mut writer = Writer::new(Vec::new(), binding(3), quota).unwrap();
    for frame in &frames {
        writer.push(frame).unwrap();
    }
    let (bytes, seal) = writer.finish().unwrap();
    let (expanded, modes) = expanded_wire(&bytes);
    assert_eq!(&bytes[8..10], &4_u16.to_be_bytes());
    assert_eq!(&bytes[10..12], &3_u16.to_be_bytes());
    assert_eq!(
        seal.page_count(),
        1,
        "mode bytes must not cause earlier rollover"
    );
    assert_eq!(modes, [1, 1, 1]);
    let expected: Vec<_> = json
        .iter()
        .flat_map(|record| {
            (record.len() as u32)
                .to_be_bytes()
                .into_iter()
                .chain(record.iter().copied())
        })
        .collect();
    assert_eq!(expanded, expected);
    assert_eq!(seal.expanded_bytes(), quota.max_page_bytes as u64);
    let mut reader = Reader::new(Cursor::new(bytes), &seal, &binding(3), quota).unwrap();
    for frame in frames {
        assert_eq!(reader.next_frame().unwrap().unwrap().frame(), frame.frame());
    }
    assert!(reader.next_frame().unwrap().is_none());
}

#[test]
fn compressed_pages_preserve_exact_framed_json_and_physical_quota() {
    let (bytes, seal, _, frames) = archive(52, Some(48));
    let expanded = expanded_wire(&bytes).0;
    let mut expected = Vec::new();
    for frame in frames {
        let record = serde_json::to_vec(&frame).unwrap();
        expected.extend_from_slice(&(record.len() as u32).to_be_bytes());
        expected.extend_from_slice(&record);
    }
    assert_eq!(expanded, expected);
    assert!(bytes.len() < expanded.len());
    assert_eq!(seal.disk_bytes(), bytes.len() as u64);
    assert_eq!(seal.expanded_bytes(), expanded.len() as u64);
    for deficit in [0, 1] {
        let mut quota = limits();
        quota.max_disk_bytes = bytes.len() as u64 - deficit;
        let mut writer = Writer::new(Vec::new(), binding(52), quota).unwrap();
        let mut producer = core(params());
        for i in 0..52 {
            writer
                .push(
                    &producer
                        .step_shared(i * 60, (i != 48).then(|| bar(i)))
                        .unwrap(),
                )
                .unwrap();
        }
        match (deficit, writer.finish()) {
            (0, Ok((actual, seal))) => {
                assert_eq!(actual, bytes);
                assert_eq!(seal.disk_bytes(), actual.len() as u64);
            }
            (
                1,
                Err(ArchiveError::ResourceLimit {
                    resource: Resource::DiskBytes,
                    required,
                    allowed,
                }),
            ) => {
                assert_eq!(required, bytes.len() as u64);
                assert_eq!(allowed + 1, required);
            }
            (_, result) => panic!("unexpected exact physical quota result: {result:?}"),
        }
    }
}

#[test]
fn compressed_envelopes_authenticate_all_fields_and_page_order_before_emitting() {
    let (bytes, seal, binding, _) = archive(8, None);
    for offset in [0, 8, 10, 12, 16, 48, 52, 56, 60, 64, 96] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 0x80;
        let mut reader = Reader::new(Cursor::new(damaged), &seal, &binding, limits()).unwrap();
        assert!(
            matches!(
                reader.next_frame(),
                Err(ArchiveError::CorruptPage { index: 0 })
            ),
            "offset {offset}"
        );
        assert_eq!(reader.records_read(), 0);
        assert!(matches!(reader.next_frame(), Err(ArchiveError::Failed)));
    }
    let split = record_end(&bytes, 4);
    let mut reordered = bytes[..48].to_vec();
    reordered.extend_from_slice(&bytes[split..]);
    reordered.extend_from_slice(&bytes[48..split]);
    let mut reader = Reader::new(Cursor::new(reordered), &seal, &binding, limits()).unwrap();
    assert!(matches!(
        reader.next_frame(),
        Err(ArchiveError::CorruptPage { index: 0 })
    ));
    assert_eq!(reader.records_read(), 0);
}

#[test]
fn oversized_expansion_is_rejected_before_payload_read_or_buffer_growth() {
    let (original, seal, binding, _) = archive(8, None);
    for field in [48, 52] {
        let mut bytes = original.clone();
        bytes[field..field + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        let reads = Rc::new(Cell::new(0));
        let source = MutableSource {
            bytes: Rc::new(RefCell::new(bytes)),
            reads: reads.clone(),
            offset: 0,
        };
        let mut reader = Reader::new(source, &seal, &binding, limits()).unwrap();
        let capacity = reader.buffer_capacity_bytes();
        assert!(matches!(
            reader.next_frame(),
            Err(ArchiveError::CorruptPage { index: 0 })
        ));
        assert_eq!(
            reads.get(),
            2,
            "only archive/page headers, no compressed payload"
        );
        assert_eq!(reader.buffer_capacity_bytes(), capacity);
        assert_eq!(reader.records_read(), 0);
    }
}
