use super::ResistanceArchiveError;
use std::{
    ffi::{CStr, c_char, c_uint, c_void},
    io,
};

// Caps include allocator-visible rounded workspace capacity, not just estimates.
pub(super) const COMPRESSION_RESERVATION: usize = 2 * 1024 * 1024;
const DECOMPRESSION_RESERVATION: usize = 256 * 1024;

unsafe extern "C" {
    fn setups_archive_zstd_c_size() -> usize;
    fn setups_archive_zstd_d_size() -> usize;
    fn setups_archive_zstd_error(code: usize) -> c_uint;
    fn setups_archive_zstd_small(code: usize) -> c_uint;
    fn setups_archive_zstd_error_name(code: usize) -> *const c_char;
    fn setups_archive_zstd_compress(
        workspace: *mut c_void,
        size: usize,
        input: *const u8,
        input_size: usize,
        output: *mut u8,
        output_size: usize,
    ) -> usize;
    fn setups_archive_zstd_decompress(
        workspace: *mut c_void,
        size: usize,
        input: *const u8,
        input_size: usize,
        output: *mut u8,
        output_size: usize,
    ) -> usize;
}

fn error(message: impl std::fmt::Display) -> ResistanceArchiveError {
    ResistanceArchiveError::NativeCodec(io::Error::other(message.to_string()))
}
fn checked(value: usize) -> Result<usize, ResistanceArchiveError> {
    if unsafe { setups_archive_zstd_error(value) } != 0 {
        // The shim returns libzstd's static, NUL-terminated error names.
        Err(error(
            unsafe { CStr::from_ptr(setups_archive_zstd_error_name(value)) }.to_string_lossy(),
        ))
    } else {
        Ok(value)
    }
}
fn workspace(estimate: usize, reservation: usize) -> Result<Vec<u64>, ResistanceArchiveError> {
    let bytes = checked(estimate)?
        .checked_add(7)
        .map(|n| n & !7)
        .filter(|n| *n > 0 && *n <= reservation)
        .ok_or_else(|| error("native codec workspace exceeds reservation"))?;
    let mut words = Vec::new();
    words.try_reserve_exact(bytes / 8).map_err(error)?;
    if words
        .capacity()
        .checked_mul(8)
        .is_none_or(|n| n > reservation)
    {
        return Err(error("native codec allocation exceeds reservation"));
    }
    words.resize(bytes / 8, 0);
    Ok(words)
}

/// No source/destination overlap. Workspace and static context die before return,
/// including capacity miss and error, so zlib fallback cannot overlap their state.
pub(super) fn compress(
    input: &[u8],
    output: &mut [u8],
) -> Result<Option<usize>, ResistanceArchiveError> {
    let mut words = workspace(
        unsafe { setups_archive_zstd_c_size() },
        COMPRESSION_RESERVATION,
    )?;
    let result = unsafe {
        setups_archive_zstd_compress(
            words.as_mut_ptr().cast(),
            words.len() * 8,
            input.as_ptr(),
            input.len(),
            output.as_mut_ptr(),
            output.len(),
        )
    };
    if unsafe { setups_archive_zstd_small(result) } != 0 {
        return Ok(None);
    }
    let n = checked(result)?;
    if n > output.len() {
        return Err(error("native codec destination invariant"));
    }
    Ok(Some(n))
}
pub(super) fn decompress(input: &[u8], output: &mut [u8]) -> Result<(), ResistanceArchiveError> {
    let mut words = workspace(
        unsafe { setups_archive_zstd_d_size() },
        DECOMPRESSION_RESERVATION,
    )?;
    let n = checked(unsafe {
        setups_archive_zstd_decompress(
            words.as_mut_ptr().cast(),
            words.len() * 8,
            input.as_ptr(),
            input.len(),
            output.as_mut_ptr(),
            output.len(),
        )
    })?;
    if n != output.len() {
        return Err(error("native codec expanded-size invariant"));
    }
    Ok(())
}

/// Checkpoint callers own the destination and its lifetime; the same static
/// workspace and single-frame validation as the archive codec apply.
pub fn compress_checkpoint(input: &[u8], output: &mut [u8]) -> Result<Option<usize>, ResistanceArchiveError> {
    if input.is_empty() || input.len() > crate::MAX_CHECKPOINT_BYTES || output.len() > crate::MAX_CHECKPOINT_BYTES {
        return Err(error("checkpoint codec size limit"));
    }
    compress(input, output)
}

pub fn decompress_checkpoint(input: &[u8], output: &mut [u8]) -> Result<(), ResistanceArchiveError> {
    if input.is_empty() || output.is_empty() || input.len() > crate::MAX_CHECKPOINT_BYTES || output.len() > crate::MAX_CHECKPOINT_BYTES {
        return Err(error("checkpoint codec size limit"));
    }
    decompress(input, output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_fixtures_prove_bounded_destination_frame_policy_and_workspace_admission() {
        // Byte-level codec fixtures only, not market bars or scientific inputs.
        let input = b"bounded-byte-fixture".repeat(4096);
        let mut payload = vec![0; input.len() + 65536];
        let n = compress(&input, &mut payload).unwrap().unwrap();
        payload.truncate(n);
        let mut exact = vec![0; n];
        // A tight destination can legitimately need more encoder block
        // headroom than the final frame. Such misses fall back, never retry
        // with compressBound or enlarge the already allocated output.
        assert!(
            compress(&input, &mut exact)
                .unwrap()
                .is_none_or(|written| written <= n)
        );
        let mut guarded = vec![0xa7; n + 16];
        assert_eq!(compress(&input, &mut guarded[..n - 1]).unwrap(), None);
        assert!(guarded[n - 1..].iter().all(|b| *b == 0xa7));
        let mut decoded = vec![0; input.len()];
        decompress(&payload, &mut decoded).unwrap();
        assert_eq!(decoded, input);
        for case in 0..7 {
            let mut bad = payload.clone();
            match case {
                0 => bad.push(0),
                1 => bad.extend_from_slice(&payload),
                2 => bad = vec![0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0],
                3 => {
                    bad.pop();
                }
                4 => {
                    decoded.pop();
                }
                5 => bad[0] ^= 1,
                _ => {
                    // Keep the genuine frame's exact content size/body so
                    // only its advertised 8MiB window violates admission.
                    assert!(bad[4] >> 6 > 0);
                    if bad[4] & 0x20 != 0 {
                        bad[4] &= !0x20;
                        bad.insert(5, 104);
                    } else {
                        bad[5] = 104;
                    }
                }
            }
            assert!(decompress(&bad, &mut decoded).is_err(), "case {case}");
            decoded.resize(input.len(), 0);
        }
        assert!(workspace(0, COMPRESSION_RESERVATION).is_err());
        assert!(workspace(COMPRESSION_RESERVATION + 1, COMPRESSION_RESERVATION).is_err());
        assert!(checked(usize::MAX).is_err());
        let words = workspace(
            unsafe { setups_archive_zstd_c_size() },
            COMPRESSION_RESERVATION,
        )
        .unwrap();
        assert_eq!(words.as_ptr() as usize % 8, 0);
        assert!(words.capacity() * 8 <= COMPRESSION_RESERVATION);
        drop(words);
    }
}
