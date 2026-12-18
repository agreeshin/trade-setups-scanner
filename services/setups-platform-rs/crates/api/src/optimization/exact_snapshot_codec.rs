use super::{ExactSnapshot, InstrumentsResponse, TailReadToken};
use serde::{Deserialize, Serialize};
use setups_indicators::Fixed;
use setups_mdclient::CatalogInstrument;
use setups_optimizer::{
    ExactOhlcv, FrozenInputCodecLimits, FrozenInputDigest, StudyError, StudyRequest,
    triangle_input_codec::{Frames, request_hash},
};
use std::{
    io::{Read, Write},
    mem::size_of,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Record {
    TrianglesExact1m {
        version: u32,
        request: [u8; 32],
        cutoff: i64,
        instruments: usize,
    },
    Source {
        captured_at: String,
        instrument: CatalogInstrument,
        start: i64,
        token: TailReadToken,
        rows: usize,
    },
    Minute(i64, ExactOhlcv),
    End,
}

fn invalid() -> StudyError {
    StudyError::InvalidInput("invalid triangles@1 frozen snapshot or identity".into())
}

fn source(
    i: &CatalogInstrument,
    start: i64,
    cutoff: i64,
    token: &TailReadToken,
    rows: usize,
    manual: bool,
) -> Result<usize, StudyError> {
    if !(1..=i64::from(i32::MAX)).contains(&i.id)
        || i.status.len() > 256
        || token.validate().is_err()
        || start < 0
        || start % 60 != 0
        || start > cutoff
        || cutoff % 60 != 0
        || (rows == 0 && !(manual && start == cutoff && cutoff > 0))
        || rows as u64 > ((cutoff - start) / 60) as u64
    {
        return Err(invalid());
    }
    Ok(i.exchange.capacity()
        + i.category.capacity()
        + i.symbol.capacity()
        + i.status.capacity()
        + token.epoch.capacity()
        + token.revision.capacity())
}

fn minute(
    at: i64,
    row: ExactOhlcv,
    start: i64,
    cutoff: i64,
    previous: Option<i64>,
) -> Result<(), StudyError> {
    if previous.map_or(at != start, |last| at <= last)
        || at % 60 != 0
        || at >= cutoff
        || row.low == Fixed::ZERO
        || row.low > row.open.min(row.close)
        || row.high < row.open.max(row.close)
    {
        return Err(invalid());
    }
    Ok(())
}

impl ExactSnapshot {
    /// Publish the digest only after the entire stream has been written successfully.
    pub(crate) fn write_frozen(
        snapshots: &[Self],
        catalog: &InstrumentsResponse,
        spec: &StudyRequest,
        writer: &mut impl Write,
        limits: &FrozenInputCodecLimits,
    ) -> Result<FrozenInputDigest, StudyError> {
        let request = request_hash(spec)?;
        Self::encode(snapshots, catalog, spec, request, writer, limits, true)
    }

    pub(crate) fn write_bound(
        snapshots: &[Self], catalog: &InstrumentsResponse, spec: &StudyRequest, request: [u8; 32],
        writer: &mut impl Write, limits: &FrozenInputCodecLimits,
    ) -> Result<FrozenInputDigest, StudyError> {
        Self::encode(snapshots, catalog, spec, request, writer, limits, false)
    }

    fn encode(
        snapshots: &[Self], catalog: &InstrumentsResponse, spec: &StudyRequest, request: [u8; 32],
        writer: &mut impl Write, limits: &FrozenInputCodecLimits, manual: bool,
    ) -> Result<FrozenInputDigest, StudyError> {
        let mut frames = Frames::new(limits)?;
        let cutoff = snapshots.first().ok_or_else(invalid)?.cutoff;
        if snapshots.len() != spec.instruments.len() || cutoff < spec.to_unix - 60 {
            return Err(invalid());
        }
        frames.charge(snapshots.len() * (size_of::<Self>() + size_of::<CatalogInstrument>()))?;
        frames.write(
            writer,
            &Record::TrianglesExact1m {
                version: 2,
                request,
                cutoff,
                instruments: snapshots.len(),
            },
        )?;
        for expected in &spec.instruments {
            let mut matches = catalog.instruments.iter().filter(|i| {
                i.exchange == expected.exchange
                    && i.category == expected.category
                    && i.symbol == expected.symbol
            });
            let i = matches.next().ok_or_else(invalid)?;
            if matches.next().is_some()
                || catalog.instruments.iter().filter(|v| v.id == i.id).count() != 1
            {
                return Err(invalid());
            }
            let s = snapshots
                .iter()
                .find(|s| s.instrument_id == i.id)
                .ok_or_else(invalid)?;
            if s.cutoff != cutoff {
                return Err(invalid());
            }
            frames.charge(source(
                i,
                s.canonical_start,
                cutoff,
                &s.token,
                s.rows.len(),
                manual,
            )?)?;
            frames.charge(s.rows.capacity() * size_of::<(i64, ExactOhlcv)>())?;
            frames.charge(s.captured_at.capacity())?;
            frames.write(
                writer,
                &Record::Source {
                    captured_at: s.captured_at.clone(),
                    instrument: i.clone(),
                    start: s.canonical_start,
                    token: s.token.clone(),
                    rows: s.rows.len(),
                },
            )?;
            let mut previous = None;
            for &(at, row) in &s.rows {
                minute(at, row, s.canonical_start, cutoff, previous)?;
                frames.write(writer, &Record::Minute(at, row))?;
                previous = Some(at);
            }
        }
        frames.write(writer, &Record::End)?;
        Ok(frames.finish())
    }

    /// `expected` comes from trusted storage, never from the stream being checked.
    pub(crate) fn read_frozen(
        reader: &mut impl Read,
        spec: &StudyRequest,
        expected: &FrozenInputDigest,
        limits: &FrozenInputCodecLimits,
    ) -> Result<(Vec<Self>, InstrumentsResponse), StudyError> {
        Self::decode(reader, spec, request_hash(spec)?, expected, limits, true)
    }

    pub(crate) fn read_bound(
        reader: &mut impl Read, spec: &StudyRequest, expected_request: [u8; 32],
        expected: &FrozenInputDigest, limits: &FrozenInputCodecLimits,
    ) -> Result<(Vec<Self>, InstrumentsResponse), StudyError> {
        Self::decode(reader, spec, expected_request, expected, limits, false)
    }

    fn decode(
        reader: &mut impl Read, spec: &StudyRequest, expected_request: [u8; 32],
        expected: &FrozenInputDigest, limits: &FrozenInputCodecLimits, manual: bool,
    ) -> Result<(Vec<Self>, InstrumentsResponse), StudyError> {
        if expected.encoded_bytes > limits.max_encoded_bytes {
            return Err(invalid());
        }
        let limits = FrozenInputCodecLimits {
            max_encoded_bytes: expected.encoded_bytes,
            ..limits.clone()
        };
        let mut frames = Frames::new(&limits)?;
        let Record::TrianglesExact1m {
            version: 2,
            request,
            cutoff,
            instruments,
        } = frames.read(reader)?
        else {
            return Err(invalid());
        };
        if request != expected_request
            || instruments != spec.instruments.len()
            || cutoff < spec.to_unix - 60
        {
            return Err(invalid());
        }
        let mut snapshots = frames.reserve::<Self>(instruments)?;
        let mut catalog = frames.reserve::<CatalogInstrument>(instruments)?;
        for identity in &spec.instruments {
            let Record::Source {
                captured_at,
                instrument: i,
                start,
                token,
                rows,
            } = frames.read(reader)?
            else {
                return Err(invalid());
            };
            if captured_at.len()>64 || chrono::DateTime::parse_from_rfc3339(&captured_at).is_err()
                || i.exchange != identity.exchange
                || i.category != identity.category
                || i.symbol != identity.symbol
                || catalog.iter().any(|old| old.id == i.id)
            {
                return Err(invalid());
            }
            frames.charge(source(&i, start, cutoff, &token, rows, manual)?)?;
            frames.charge(captured_at.capacity())?;
            let mut data = frames.reserve(rows)?;
            let mut previous = None;
            for _ in 0..rows {
                let Record::Minute(at, row) = frames.read(reader)? else {
                    return Err(invalid());
                };
                minute(at, row, start, cutoff, previous)?;
                data.push((at, row));
                previous = Some(at);
            }
            snapshots.push(Self {
                captured_at,
                instrument_id: i.id,
                canonical_start: start,
                cutoff,
                token,
                rows: data,
            });
            catalog.push(i);
        }
        if !matches!(frames.read(reader)?, Record::End)
            || frames.finish() != *expected
            || reader
                .read(&mut [0])
                .map_err(|e| StudyError::InvalidInput(e.to_string()))?
                != 0
        {
            return Err(invalid());
        }
        Ok((
            snapshots,
            InstrumentsResponse {
                instruments: catalog,
            },
        ))
    }
}
