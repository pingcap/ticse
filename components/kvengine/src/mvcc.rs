// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use byteorder::{ByteOrder, LittleEndian};
use bytes::{BufMut, Bytes, BytesMut};
use tikv_util::codec::number::NumberEncoder;

pub const WRITE_CF: usize = 0;
pub const LOCK_CF: usize = 1;
pub const EXTRA_CF: usize = 2;
pub const CF_NAMES: [&str; 3] = ["write", "lock", "extra"];

pub const USER_META_FORMAT_V1: u8 = 1;

// format(1) + start_ts(8) + commit_ts(8)
pub const USER_META_SIZE: usize = 1 + std::mem::size_of::<UserMeta>();

#[derive(Clone, Copy, Serialize, Deserialize, Debug)]
pub struct UserMeta {
    pub start_ts: u64,
    pub commit_ts: u64,
}

impl UserMeta {
    pub fn from_slice(buf: &[u8]) -> Self {
        assert_eq!(buf[0], USER_META_FORMAT_V1);
        Self {
            start_ts: LittleEndian::read_u64(&buf[1..]),
            commit_ts: LittleEndian::read_u64(&buf[9..]),
        }
    }

    pub fn new(start_ts: u64, commit_ts: u64) -> Self {
        Self {
            start_ts,
            commit_ts,
        }
    }

    pub fn to_array(&self) -> [u8; USER_META_SIZE] {
        let mut array = [0u8; USER_META_SIZE];
        array[0] = USER_META_FORMAT_V1;
        LittleEndian::write_u64(&mut array[1..], self.start_ts);
        LittleEndian::write_u64(&mut array[9..], self.commit_ts);
        array
    }

    pub fn is_rollback(&self) -> bool {
        self.commit_ts == 0
    }

    pub fn is_commit(&self) -> bool {
        self.commit_ts > 0
    }
}

/// Encode EXTRA_CF key using the default write-path encoding.
///
/// Uses TiKV's descending timestamp suffix (`!start_ts` as big-endian), but
/// keeps the logical key raw. Unlike a complete TiKV MVCC key, this encoding
/// is not order-preserving when one raw key is a prefix of another. Read path
/// remains backward-compatible with the legacy `reverse_bits` format.
pub fn encode_extra_txn_status_key(key: &[u8], start_ts: u64) -> Bytes {
    encode_extra_txn_status_key_desc(key, start_ts)
}

/// Encode EXTRA_CF key using the legacy (pre-#3484) format.
///
/// The suffix is `start_ts.reverse_bits()` stored as big-endian u64.
pub fn encode_extra_txn_status_key_revbits(key: &[u8], start_ts: u64) -> Bytes {
    let mut buf = BytesMut::with_capacity(key.len() + 8);
    buf.extend_from_slice(key);
    buf.put_u64(start_ts.reverse_bits());
    buf.freeze()
}

/// Encode EXTRA_CF key using TiKV's descending timestamp suffix.
///
/// The suffix is `<BigEndian>::(!start_ts)` (see `encode_u64_desc`).
///
/// NOTE: This function must be used in write path only after every TiKV server
/// in the cluster has been upgraded to a version that can decode both legacy
/// and new EXTRA_CF encodings.
pub fn encode_extra_txn_status_key_desc(key: &[u8], start_ts: u64) -> Bytes {
    let mut buf = vec![];
    buf.extend_from_slice(key);
    buf.encode_u64_desc(start_ts).unwrap();
    buf.into()
}

#[cfg(test)]
mod tests {

    use tikv_util::{codec::number::decode_u64_desc, time::Instant};

    use super::*;

    #[test]
    fn test_extra_txn_status_key_encoding() {
        let raw_key = b"test_tidb_123";

        let ts = Instant::now();
        let encoded_key = encode_extra_txn_status_key_desc(raw_key, ts.second() as u64);
        let len = encoded_key.len();
        let mut decoded_key = &encoded_key[(len - 8)..];
        let decoded_ts = decode_u64_desc(&mut decoded_key).unwrap();
        assert_eq!(decoded_ts, ts.second() as u64);
    }

    #[test]
    fn test_extra_txn_status_encoding_is_not_order_preserving_for_prefix_keys() {
        let shorter = b"_sys_user_a";
        let longer = b"_sys_user_admin";

        assert!(shorter.as_slice() < longer.as_slice());

        let shorter_physical = encode_extra_txn_status_key_desc(shorter, 0);
        let longer_physical = encode_extra_txn_status_key_desc(longer, 0);

        // The next byte of `longer` is `d`, while the timestamp suffix of
        // `shorter` starts with 0xff. Appending a fixed-width timestamp can
        // therefore reverse the logical order of prefix-related raw keys.
        assert!(shorter_physical > longer_physical);
    }
}
