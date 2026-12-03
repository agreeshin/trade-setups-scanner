//! Separate v2 records. No legacy record enum, writer or checkpoint changes.
use super::{Stream, error, exact_vec, valid_limits};
use crate::{
    checkpoint::BoundedBytes,
    types::resistance_input::{candle_valid, header_valid, invalid},
    *,
};
use serde::{Deserialize, Serialize};
use setups_analytics::OhlcCandle;
use std::{
    io::{Read, Write},
    mem::size_of,
};

// Every admitted record fits this bound, including maximum-length identity and
// decimal fields. Reject hostile frames before allocation, even with loose limits.
const MAX_RECORD_BYTES: usize = 4096;

#[derive(Serialize)]
enum ResistanceRecordRef<'a> {
    Header {
        version: u32,
        kind: ResistanceFrozenInputKind,
        instruments: usize,
        snapshot_hash: &'a str,
        captured_at: &'a str,
    },
    Instrument {
        source: &'a ResistanceSourceDescriptor,
        bar_count: usize,
        candle_count: usize,
    },
    Hlc(&'a ResistanceInputBar),
    Candle(&'a OhlcCandle),
    EndInstrument,
    End,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum ResistanceRecord {
    Header {
        version: u32,
        kind: ResistanceFrozenInputKind,
        instruments: usize,
        snapshot_hash: String,
        captured_at: String,
    },
    Instrument {
        source: ResistanceSourceDescriptor,
        bar_count: usize,
        candle_count: usize,
    },
    Hlc(ResistanceInputBar),
    Candle(OhlcCandle),
    EndInstrument,
    End,
}

/// Write only the explicit v2 HLC format. An error may leave an uncommitted
/// prefix in the writer; publish a manifest only after successful completion.
pub fn write_resistance_frozen_input<W: Write>(
    input: &ResistanceStudyInput,
    writer: &mut W,
    limits: &FrozenInputCodecLimits,
) -> Result<FrozenInputDigest, StudyError> {
    valid_limits(limits)?;
    crate::evaluation::limit(
        "snapshot_bytes",
        resistance_snapshot_bytes(input),
        limits.max_decoded_bytes,
    )?;
    input.validate()?;
    let mut stream = Stream::new();
    let record_limit = limits.max_record_bytes.min(MAX_RECORD_BYTES);
    let mut buffer = BoundedBytes {
        bytes: Vec::with_capacity(record_limit),
        limit: record_limit,
    };
    let mut write = |record: ResistanceRecordRef<'_>| -> Result<(), StudyError> {
        buffer.bytes.clear();
        ciborium::ser::into_writer(&record, &mut buffer).map_err(error)?;
        let header = (buffer.bytes.len() as u64).to_le_bytes();
        stream.account(&header, &buffer.bytes, limits)?;
        writer
            .write_all(&header)
            .and_then(|_| writer.write_all(&buffer.bytes))
            .map_err(error)
    };
    write(ResistanceRecordRef::Header {
        version: RESISTANCE_FROZEN_INPUT_VERSION,
        kind: ResistanceFrozenInputKind::ResistanceHlc1m,
        instruments: input.instruments.len(),
        snapshot_hash: &input.snapshot_hash,
        captured_at: &input.captured_at,
    })?;
    for data in &input.instruments {
        write(ResistanceRecordRef::Instrument {
            source: &data.source,
            bar_count: data.bars.len(),
            candle_count: data.candles.len(),
        })?;
        for bar in &data.bars {
            write(ResistanceRecordRef::Hlc(bar))?;
        }
        for candle in &data.candles {
            write(ResistanceRecordRef::Candle(candle))?;
        }
        write(ResistanceRecordRef::EndInstrument)?;
    }
    write(ResistanceRecordRef::End)?;
    Ok(stream.finish())
}

/// Return the actual full-stream digest. The owner must compare it with its
/// committed manifest and validate requested source/scope before execution.
pub fn read_resistance_frozen_input<R: Read>(
    reader: &mut R,
    limits: &FrozenInputCodecLimits,
) -> Result<(ResistanceStudyInput, FrozenInputDigest), StudyError> {
    valid_limits(limits)?;
    let mut stream = Stream::new();
    let mut next = |reader: &mut R| -> Result<ResistanceRecord, StudyError> {
        let mut header = [0; 8];
        reader.read_exact(&mut header).map_err(error)?;
        let size = usize::try_from(u64::from_le_bytes(header)).map_err(error)?;
        if size == 0
            || size > limits.max_record_bytes.min(MAX_RECORD_BYTES)
            || stream.bytes.saturating_add(8).saturating_add(size as u64) > limits.max_encoded_bytes
            || stream.records >= limits.max_records
        {
            return Err(invalid("record/stream limit exceeded"));
        }
        let mut bytes = vec![0; size];
        reader.read_exact(&mut bytes).map_err(error)?;
        stream.account(&header, &bytes, limits)?;
        let mut cursor = std::io::Cursor::new(bytes.as_slice());
        let record = ciborium::de::from_reader(&mut cursor).map_err(error)?;
        if cursor.position() != size as u64 {
            return Err(invalid("trailing record bytes"));
        }
        Ok(record)
    };
    let ResistanceRecord::Header {
        version: RESISTANCE_FROZEN_INPUT_VERSION,
        kind: ResistanceFrozenInputKind::ResistanceHlc1m,
        instruments,
        mut snapshot_hash,
        mut captured_at,
    } = next(reader)?
    else {
        return Err(invalid("missing/unsupported resistance header"));
    };
    header_valid(&snapshot_hash, &captured_at)?;
    if instruments > 1000 {
        return Err(invalid("too many instruments"));
    }
    snapshot_hash.shrink_to_fit();
    captured_at.shrink_to_fit();
    let mut bytes =
        size_of::<ResistanceStudyInput>() + snapshot_hash.capacity() + captured_at.capacity();
    let mut input = ResistanceStudyInput {
        instruments: exact_vec(instruments, &mut bytes, limits.max_decoded_bytes)?,
        snapshot_hash,
        captured_at,
    };
    for _ in 0..instruments {
        let ResistanceRecord::Instrument {
            mut source,
            bar_count,
            candle_count,
        } = next(reader)?
        else {
            return Err(invalid("expected resistance instrument"));
        };
        source.validate()?;
        if input.instruments.iter().any(|old| {
            old.source.instrument == source.instrument
                || old.source.instrument_id == source.instrument_id
        }) {
            return Err(invalid("duplicate instrument identity"));
        }
        if (bar_count as u64)
            .checked_add(candle_count as u64)
            .is_none_or(|n| n > limits.max_records)
        {
            return Err(invalid("declared row count exceeds stream limit"));
        }
        source.compact();
        for value in source.strings() {
            bytes = bytes.saturating_add(value.capacity());
        }
        let mut data = ResistanceInstrumentInput {
            source,
            bars: exact_vec(bar_count, &mut bytes, limits.max_decoded_bytes)?,
            candles: exact_vec(candle_count, &mut bytes, limits.max_decoded_bytes)?,
        };
        let mut candles_started = false;
        loop {
            match next(reader)? {
                ResistanceRecord::Hlc(mut bar) if !candles_started => {
                    if data.bars.len() >= bar_count
                        || data
                            .bars
                            .last()
                            .is_some_and(|old| old.open_time_unix >= bar.open_time_unix)
                    {
                        return Err(invalid("HLC count/order"));
                    }
                    bar.validate(&data.source)?;
                    bar.high.shrink_to_fit();
                    bar.low.shrink_to_fit();
                    bar.close.shrink_to_fit();
                    bytes = bytes.saturating_add(bar.owned_bytes());
                    crate::evaluation::limit(
                        "decoded_snapshot_bytes",
                        bytes,
                        limits.max_decoded_bytes,
                    )?;
                    data.bars.push(bar);
                }
                ResistanceRecord::Candle(candle) => {
                    candles_started = true;
                    if data.bars.len() != bar_count
                        || data.candles.len() >= candle_count
                        || data
                            .candles
                            .last()
                            .is_some_and(|old| old.open_time_unix >= candle.open_time_unix)
                    {
                        return Err(invalid("analytics count/order"));
                    }
                    candle_valid(&candle, &data.source)?;
                    data.candles.push(candle);
                }
                ResistanceRecord::EndInstrument => {
                    if data.bars.len() != bar_count || data.candles.len() != candle_count {
                        return Err(invalid("incomplete instrument counts"));
                    }
                    data.prefix_valid()?;
                    break;
                }
                _ => return Err(invalid("unexpected resistance record")),
            }
        }
        input.instruments.push(data);
    }
    if !matches!(next(reader)?, ResistanceRecord::End) {
        return Err(invalid("missing stream end"));
    }
    if reader.read(&mut [0]).map_err(error)? != 0 {
        return Err(invalid("trailing stream bytes"));
    }
    crate::evaluation::limit(
        "snapshot_bytes",
        resistance_snapshot_bytes(&input),
        limits.max_decoded_bytes,
    )?;
    // The full framed digest binds exact HLC, origin, tokens, scope, gaps and
    // analytics. It is not the legacy close/turnover prefix or acquisition hash.
    Ok((input, stream.finish()))
}

#[cfg(test)]
#[path = "resistance_input_tests.rs"]
mod tests;
