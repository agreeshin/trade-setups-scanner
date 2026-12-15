//! Bounded frames for the API-owned exact snapshot. No legacy wire changes.
use super::{Stream, error, exact_vec, valid_limits};
use crate::{FrozenInputCodecLimits, FrozenInputDigest, StudyError};
use serde::{Serialize, de::DeserializeOwned};
use std::io::{Cursor, Read, Write};

pub fn acquisition_cutoff(spec: &crate::StudyRequest, closed: i64) -> Result<i64, StudyError> {
    let bounds = crate::validation::input_bounds_with_warmup(spec, 0)?;
    if bounds.detector_to_unix > closed {
        return Err(StudyError::InvalidRequest("Invalid triangle input bounds".into()));
    }
    Ok(bounds.candles_to_unix.min(closed))
}

pub fn request_hash(spec: &crate::StudyRequest) -> Result<[u8; 32], StudyError> {
    use setups_domain::triangles::{TRIANGLES_IDENTITY, TrianglesParams};
    use sha2::{Digest, Sha256};
    if spec.algorithm_id == TRIANGLES_IDENTITY.algorithm_id {
        if spec.algorithm_version != TRIANGLES_IDENTITY.version {
            return Err(error("expected triangles@1"));
        }
        crate::validation::validate_study_coordinates(spec, false)?;
        let _: TrianglesParams =
            serde_json::from_value(serde_json::json!(spec.algorithm_params)).map_err(error)?;
    } else {
        crate::search::validate_directional_search(spec)?;
    }
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, spec).map_err(error)?;
    Ok(hash.finalize().into())
}

pub struct Frames<'a> {
    stream: Stream,
    limits: &'a FrozenInputCodecLimits,
    decoded: usize,
    buffer: [u8; 4096],
}

impl<'a> Frames<'a> {
    pub fn new(limits: &'a FrozenInputCodecLimits) -> Result<Self, StudyError> {
        valid_limits(limits)?;
        Ok(Self {
            stream: Stream::new(),
            limits,
            decoded: 0,
            buffer: [0; 4096],
        })
    }

    pub fn charge(&mut self, bytes: usize) -> Result<(), StudyError> {
        self.decoded = self
            .decoded
            .checked_add(bytes)
            .ok_or_else(|| error("size overflow"))?;
        crate::evaluation::limit(
            "decoded_snapshot_bytes",
            self.decoded,
            self.limits.max_decoded_bytes,
        )
    }

    pub fn reserve<T>(&mut self, count: usize) -> Result<Vec<T>, StudyError> {
        if count as u64 > self.limits.max_records.saturating_sub(self.stream.records)
            || count as u64
                > self
                    .limits
                    .max_encoded_bytes
                    .saturating_sub(self.stream.bytes)
                    / 9
        {
            return Err(error("impossible record count"));
        }
        exact_vec(count, &mut self.decoded, self.limits.max_decoded_bytes)
    }

    pub fn write(
        &mut self,
        writer: &mut impl Write,
        record: &impl Serialize,
    ) -> Result<(), StudyError> {
        let cap = self.limits.max_record_bytes.min(self.buffer.len());
        let mut cursor = Cursor::new(&mut self.buffer[..cap]);
        ciborium::ser::into_writer(record, &mut cursor).map_err(error)?;
        let size = cursor.position();
        let header = size.to_le_bytes();
        let body = &self.buffer[..size as usize];
        self.stream.account(&header, body, self.limits)?;
        writer
            .write_all(&header)
            .and_then(|_| writer.write_all(body))
            .map_err(error)
    }

    pub fn read<T: DeserializeOwned>(&mut self, reader: &mut impl Read) -> Result<T, StudyError> {
        let mut header = [0; 8];
        reader.read_exact(&mut header).map_err(error)?;
        let size = u64::from_le_bytes(header);
        if size == 0
            || size > self.buffer.len().min(self.limits.max_record_bytes) as u64
            || self.stream.records >= self.limits.max_records
            || size + 8
                > self
                    .limits
                    .max_encoded_bytes
                    .saturating_sub(self.stream.bytes)
        {
            return Err(error("record/stream limit exceeded"));
        }
        let body = &mut self.buffer[..size as usize];
        reader.read_exact(body).map_err(error)?;
        self.stream.account(&header, body, self.limits)?;
        let mut cursor = Cursor::new(body);
        let record = ciborium::de::from_reader(&mut cursor).map_err(error)?;
        if cursor.position() != size {
            return Err(error("trailing record bytes"));
        }
        Ok(record)
    }

    pub fn finish(self) -> FrozenInputDigest {
        self.stream.finish()
    }
}
