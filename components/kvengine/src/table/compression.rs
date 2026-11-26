// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::convert::{TryFrom, TryInto};

use crate::table::{Error, Result};

pub(crate) fn lz4_compress_bound_checked(src_len: usize) -> Result<i32> {
    let src_len_i32 = i32::try_from(src_len).map_err(|_| Error::Lz4CompressBoundFailed {
        input_size: src_len,
    })?;
    let compress_bound = unsafe { lz4::liblz4::LZ4_compressBound(src_len_i32) };
    if compress_bound <= 0 {
        return Err(Error::Lz4CompressBoundFailed {
            input_size: src_len,
        });
    }
    Ok(compress_bound)
}

pub(crate) unsafe fn lz4_compress_checked(
    src: *const libc::c_char,
    src_len: i32,
    dst: *mut libc::c_char,
    dst_capacity: i32,
) -> Result<usize> {
    let size = lz4::liblz4::LZ4_compress_default(src, dst, src_len, dst_capacity);
    if size <= 0 {
        return Err(Error::Lz4CompressionFailed {
            input_size: src_len as usize,
        });
    }
    Ok(size as usize)
}

pub(crate) fn lz4_compress_append(src: &[u8], dst: &mut Vec<u8>) -> Result<()> {
    let src_len = src.len();
    let compress_bound = lz4_compress_bound_checked(src_len)?;
    // Safe because `lz4_compress_bound_checked` already verified `src_len <=
    // i32::MAX`.
    let src_len_i32 = src_len as i32;

    unsafe {
        let dst_off = dst.len();
        dst.reserve(compress_bound as usize);
        let dst_ptr = dst.as_mut_ptr().add(dst_off) as *mut libc::c_char;
        let size = lz4_compress_checked(
            src.as_ptr() as *const libc::c_char,
            src_len_i32,
            dst_ptr,
            compress_bound,
        )?;
        dst.set_len(dst_off + size);
    }
    Ok(())
}

/// Decodes a CSE size-prefixed LZ4 block with checked input and output lengths.
///
/// The four-byte little-endian decoded length must match the native decoder's
/// result exactly. Invalid prefixes/sizes return `InvalidInput`. Native decoder
/// errors and decoded-length mismatches return `InvalidData`; some noncanonical
/// streams, such as zero-offset matches, are accepted by native LZ4.
#[allow(
    clippy::slow_vector_initialization,
    reason = "Keep ordinary allocation plus explicit initialization instead of the allocator's zeroed-allocation path"
)]
pub(crate) fn lz4_decompress_checked(src: &[u8]) -> std::io::Result<Vec<u8>> {
    use std::io::{Error as IoError, ErrorKind};

    // lz4 1.24's get_decompressed_size is private. Match its signed prefix
    // validation and use the public compress_bound for the same LZ4 size limit.
    let prefix = src
        .get(..4)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidInput, "missing LZ4 size prefix"))?;
    let declared_len = i32::from_le_bytes(prefix.try_into().unwrap());
    let decoded_len = usize::try_from(declared_len)
        .map_err(|_| IoError::new(ErrorKind::InvalidInput, "negative LZ4 decoded size"))?;
    lz4::block::compress_bound(decoded_len)?;
    // The public wrapper casts the payload length to i32 internally.
    i32::try_from(src[4..].len())
        .map_err(|_| IoError::new(ErrorKind::InvalidInput, "LZ4 compressed input too long"))?;

    let mut output = Vec::with_capacity(decoded_len);
    output.resize(decoded_len, 0);
    let written = lz4::block::decompress_to_buffer(src, None, &mut output)?;
    if written != decoded_len {
        return Err(IoError::new(
            ErrorKind::InvalidData,
            format!("LZ4 decoded length mismatch: expected {declared_len}, got {written}"),
        ));
    }
    Ok(output)
}

pub(crate) fn zstd_compress_bound_checked(src_len: usize) -> Result<usize> {
    let compress_bound = unsafe { zstd_sys::ZSTD_compressBound(src_len) };
    if unsafe { zstd_sys::ZSTD_isError(compress_bound) } != 0u32 {
        let err_name_ptr = unsafe { zstd_sys::ZSTD_getErrorName(compress_bound) };
        let reason = unsafe { std::ffi::CStr::from_ptr(err_name_ptr) }
            .to_string_lossy()
            .into_owned();
        return Err(Error::ZstdCompressBoundFailed {
            input_size: src_len,
            reason,
        });
    }
    Ok(compress_bound)
}

pub(crate) unsafe fn zstd_compress_checked(
    src: *const libc::c_void,
    src_len: usize,
    dst: *mut libc::c_void,
    dst_capacity: usize,
    compression_lvl: libc::c_int,
) -> Result<usize> {
    let size = zstd_sys::ZSTD_compress(dst, dst_capacity, src, src_len, compression_lvl);
    if zstd_sys::ZSTD_isError(size) != 0u32 {
        let err_name_ptr = zstd_sys::ZSTD_getErrorName(size);
        let reason = std::ffi::CStr::from_ptr(err_name_ptr)
            .to_string_lossy()
            .into_owned();
        return Err(Error::ZstdCompressionFailed {
            input_size: src_len,
            reason,
        });
    }
    Ok(size)
}

pub(crate) fn zstd_compress_append(
    src: &[u8],
    compression_lvl: i32,
    dst: &mut Vec<u8>,
) -> Result<()> {
    let src_len = src.len();
    let compress_bound = zstd_compress_bound_checked(src_len)?;
    unsafe {
        let dst_off = dst.len();
        dst.reserve(compress_bound);
        let dst_ptr = dst.as_mut_ptr().add(dst_off) as *mut libc::c_void;
        let size = zstd_compress_checked(
            src.as_ptr() as *const libc::c_void,
            src_len,
            dst_ptr,
            compress_bound,
            compression_lvl as libc::c_int,
        )?;
        dst.set_len(dst_off + size);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lz4_decode_checked_matches_stock_and_cse_encoding() {
        use rand::{RngCore, SeedableRng, rngs::StdRng};

        let mut rng = StdRng::seed_from_u64(20261025);
        for len in [0usize, 1, 255, 32767, 32768, 32769, 33810, 65536] {
            let mut random = vec![0; len];
            rng.fill_bytes(&mut random);
            let structured = (0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>();
            for data in [vec![0; len], structured, random] {
                let encoded = lz4::block::compress(&data, None, true).unwrap();
                let decoded = lz4_decompress_checked(&encoded).unwrap();
                assert_eq!(decoded, data);
                assert_eq!(decoded, lz4::block::decompress(&encoded, None).unwrap());

                // Exercise the encoder used by SST builders, including its prefix.
                let mut cse_encoded = (len as u32).to_le_bytes().to_vec();
                lz4_compress_append(&data, &mut cse_encoded).unwrap();
                assert_eq!(lz4_decompress_checked(&cse_encoded).unwrap(), data);
            }
        }
    }

    #[test]
    fn test_lz4_decode_checked_accepts_native_zero_offset_streams() {
        // Native LZ4 initializes the match even though offset zero is noncanonical.
        // Cover both the short/safe path and the x86 fast-loop-sized path.
        for tail in [b"abcdefgh".to_vec(), vec![b'a'; 76]] {
            let mut frame = ((4 + tail.len()) as u32).to_le_bytes().to_vec();
            frame.extend_from_slice(&[0, 0, 0]);
            if tail.len() < 15 {
                frame.push((tail.len() as u8) << 4);
            } else {
                frame.extend_from_slice(&[0xf0, (tail.len() - 15) as u8]);
            }
            frame.extend_from_slice(&tail);
            let mut expected = vec![0; 4];
            expected.extend_from_slice(&tail);
            assert_eq!(lz4_decompress_checked(&frame).unwrap(), expected);
            assert_eq!(lz4::block::decompress(&frame, None).unwrap(), expected);
        }
    }

    #[test]
    fn test_lz4_decode_checked_rejects_invalid_prefix() {
        for len in 0..4 {
            let err = lz4_decompress_checked(&[0; 4][..len]).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
        // Negative signed lengths and sizes beyond LZ4's compression bound.
        for size in [u32::MAX, 0x8000_0000, i32::MAX as u32, 0x7e00_0001] {
            let prefix = size.to_le_bytes();
            let err = lz4_decompress_checked(&prefix).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
            assert_eq!(
                err.kind(),
                lz4::block::decompress(&prefix, None).unwrap_err().kind()
            );
        }
    }

    #[test]
    fn test_lz4_decode_checked_rejects_wrong_declared_length() {
        let encoded = lz4::block::compress(b"abc", None, true).unwrap();
        for declared in [0u32, 2, 4] {
            let mut malformed = encoded.clone();
            malformed[..4].copy_from_slice(&declared.to_le_bytes());
            let err = lz4_decompress_checked(&malformed).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            if declared == 4 {
                // Stock decoding silently leaves a zero-filled tail on short success.
                assert_eq!(lz4::block::decompress(&malformed, None).unwrap(), b"abc\0");
            }
        }
    }

    #[test]
    fn test_lz4_decode_checked_rejects_truncated_or_invalid_payload() {
        let encoded = lz4::block::compress(b"a complete literal payload", None, true).unwrap();
        for end in 4..encoded.len() {
            let err = lz4_decompress_checked(&encoded[..end]).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "end={end}");
        }
        // Missing literal-length extension, or fewer literals than the token declares.
        for payload in [&[0xf0][..], &[0x30, b'a'][..]] {
            let mut malformed = 16u32.to_le_bytes().to_vec();
            malformed.extend_from_slice(payload);
            let err = lz4_decompress_checked(&malformed).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn test_zstd_compress_error_is_handled() {
        let src = vec![0u8; 1000];
        let mut dst = Vec::<u8>::with_capacity(1);
        let err = unsafe {
            zstd_compress_checked(
                src.as_ptr() as *const libc::c_void,
                src.len(),
                dst.as_mut_ptr() as *mut libc::c_void,
                dst.capacity(),
                3,
            )
            .unwrap_err()
        };
        match err {
            Error::ZstdCompressionFailed { input_size, .. } => {
                assert_eq!(input_size, src.len());
            }
            other => panic!("unexpected error: {:?}", other),
        }
    }

    #[test]
    fn test_zstd_compress_bound_error_is_handled() {
        let max_input_size = if usize::BITS == 64 {
            0xFF00FF00FF00FF00usize
        } else {
            0xFF00FF00usize
        };
        let err = zstd_compress_bound_checked(max_input_size).unwrap_err();
        match err {
            Error::ZstdCompressBoundFailed { input_size, .. } => {
                assert_eq!(input_size, max_input_size);
            }
            other => panic!("unexpected error: {:?}", other),
        }
    }

    #[test]
    fn test_zstd_compress_append_appends_output() {
        let src = vec![0u8; 1024];
        let prefix = vec![7u8, 8u8, 9u8];
        let mut dst = prefix.clone();

        zstd_compress_append(&src, 3, &mut dst).unwrap();

        assert!(dst.len() > prefix.len());
        assert_eq!(&dst[..prefix.len()], prefix.as_slice());
        let compressed_len = dst.len() - prefix.len();
        assert!(compressed_len <= zstd_compress_bound_checked(src.len()).unwrap());
    }

    #[test]
    fn test_lz4_compress_error_is_handled() {
        let src = vec![0u8; 1000];
        let mut dst = Vec::<u8>::with_capacity(1);
        let err = unsafe {
            lz4_compress_checked(
                src.as_ptr() as *const libc::c_char,
                src.len() as i32,
                dst.as_mut_ptr() as *mut libc::c_char,
                dst.capacity() as i32,
            )
            .unwrap_err()
        };
        match err {
            Error::Lz4CompressionFailed { input_size } => {
                assert_eq!(input_size, src.len());
            }
            other => panic!("unexpected error: {:?}", other),
        }
    }

    #[test]
    fn test_lz4_compress_append_appends_output() {
        let src = vec![0u8; 1024];
        let prefix = vec![1u8, 2u8, 3u8];
        let mut dst = prefix.clone();

        lz4_compress_append(&src, &mut dst).unwrap();

        assert!(dst.len() > prefix.len());
        assert_eq!(&dst[..prefix.len()], prefix.as_slice());
        let compressed_len = dst.len() - prefix.len();
        assert!((compressed_len as i32) <= lz4_compress_bound_checked(src.len()).unwrap());
    }

    #[test]
    fn test_lz4_compress_bound_error_is_handled() {
        let too_large = i32::MAX as usize + 1;
        let err = lz4_compress_bound_checked(too_large).unwrap_err();
        match err {
            Error::Lz4CompressBoundFailed { input_size } => {
                assert_eq!(input_size, too_large);
            }
            other => panic!("unexpected error: {:?}", other),
        }
    }
}
