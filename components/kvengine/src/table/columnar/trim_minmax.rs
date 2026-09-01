// Copyright 2026 PingCAP, Inc.

//! Trim min-max index for DATE / DATETIME / TIMESTAMP columns.
//!
//! Ordinary pack min-max is inflated by sparse sentinel / outlier timestamps
//! (for example `2100-01-01`). A pack that is mostly recent data plus one
//! far-future value ends up with a huge `[min, max]`, so narrow recent-time
//! predicates cannot prune that pack.
//!
//! [`TrimMinMaxIndex`] fixes this by maintaining a second min/max over values
//! inside a half-open effective range `E = [lower_bound, upper_bound)` (default
//! roughly `[1900-01-01, 2099-12-01)`), and recording whether each pack has
//! low/high outliers via [`pack_mark`]. Rough-check uses the tighter trim
//! range when the predicate constants are themselves inside `E`; outliers are
//! handled conservatively through [`TrimPredicateClass`] /
//! [`TrimMinMaxIndex::apply_none_correction`].
//!
//! On disk the index is an optional `TRMM` trailer after the ordinary min-max
//! payload inside `compressed_min_max_pack`.

use std::sync::OnceLock;

use bytes::{Buf, BufMut};
use tidb_query_datatype::{FieldTypeTp, codec::mysql::time::Time, expr::EvalContext};

use super::columnar::{ColumnBuffer, MinMaxIndex, field_cmp};

pub(crate) const TRIM_MINMAX_MAGIC: u32 = 0x4D4D_5254; // 'TRMM'
pub(crate) const TRIM_MINMAX_FORMAT_VERSION: u32 = 1;

/// Per-pack flags stored in the trim trailer (`pack_marks[i]`).
///
/// Bits 4..7 must be zero ([`RESERVED_MASK`]); non-zero reserved bits are a
/// hard parse error.
pub(crate) mod pack_mark {
    pub const NULL: u8 = 0x01;
    /// Pack has at least one non-null value `< lower_bound`.
    pub const TRIMMED_LOW: u8 = 0x02;
    /// Pack has at least one non-null value `>= upper_bound`.
    pub const TRIMMED_HIGH: u8 = 0x04;
    /// Pack has at least one non-null value inside `[lower_bound,
    /// upper_bound)`.
    pub const HAS_VALUE: u8 = 0x08;
    pub const RESERVED_MASK: u8 = 0xF0;
}

/// Classifies comparison predicates for trim rough-check and `None→Some`
/// correction when outliers may still match after a raw trim miss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrimPredicateClass {
    /// `=` / `IN` (and similar bounded predicates): never correct `None` via
    /// outliers.
    EqualityOrInOrBounded,
    /// `>` / `>=`: high-side outliers may still satisfy the predicate.
    LowerBounded,
    /// `<` / `<=`: low-side outliers may still satisfy the predicate.
    UpperBounded,
}

/// Pack-level min/max over temporal values inside `[lower_bound, upper_bound)`.
///
/// Complements ordinary [`MinMaxIndex`]: ordinary covers all non-deleted
/// non-null values (including sentinels), while trim excludes outliers so
/// recent-time filters can prune packs that would otherwise look unbounded.
///
/// Layout inside the trailer payload: min/max [`ColumnBuffer`] (2 values per
/// pack) followed by one [`pack_mark`] byte per pack. Bounds and pack count
/// live in the trailer header.
pub(crate) struct TrimMinMaxIndex {
    pub(crate) min_max: ColumnBuffer,
    pub(crate) pack_marks: Vec<u8>,
    pub(crate) lower_bound: u64,
    pub(crate) upper_bound: u64,
    pub(crate) format_version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrimParseError {
    TooShort,
    BadMagic,
    UnsupportedVersion,
    InvalidBounds,
    PackCountMismatch,
    InvalidPackMarks,
}

impl std::fmt::Display for TrimParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TrimParseError::TooShort => write!(f, "trim min-max trailer too short"),
            TrimParseError::BadMagic => write!(f, "trim min-max trailer bad magic"),
            TrimParseError::UnsupportedVersion => {
                write!(f, "unsupported trim min-max format version")
            }
            TrimParseError::InvalidBounds => write!(f, "invalid trim min-max bounds"),
            TrimParseError::PackCountMismatch => write!(f, "trim min-max pack count mismatch"),
            TrimParseError::InvalidPackMarks => write!(f, "invalid trim min-max pack marks"),
        }
    }
}

pub(crate) fn is_supported_temporal_type(tp: FieldTypeTp) -> bool {
    matches!(
        tp,
        FieldTypeTp::Date | FieldTypeTp::NewDate | FieldTypeTp::DateTime | FieldTypeTp::Timestamp
    )
}

struct DefaultBounds {
    date_lower: u64,
    date_upper: u64,
    datetime_lower: u64,
    datetime_upper: u64,
}

fn default_bounds() -> &'static DefaultBounds {
    static BOUNDS: OnceLock<DefaultBounds> = OnceLock::new();
    BOUNDS.get_or_init(|| {
        let mut ctx = EvalContext::default();
        let date_lower = Time::parse_date(&mut ctx, "1900-01-01")
            .unwrap()
            .to_packed_u64(&mut ctx)
            .unwrap();
        let date_upper = Time::parse_date(&mut ctx, "2099-12-01")
            .unwrap()
            .to_packed_u64(&mut ctx)
            .unwrap();
        let datetime_lower = Time::parse_datetime(&mut ctx, "1900-01-01 00:00:00", 0, false)
            .unwrap()
            .to_packed_u64(&mut ctx)
            .unwrap();
        let datetime_upper = Time::parse_datetime(&mut ctx, "2099-12-01 00:00:00", 0, false)
            .unwrap()
            .to_packed_u64(&mut ctx)
            .unwrap();
        DefaultBounds {
            date_lower,
            date_upper,
            datetime_lower,
            datetime_upper,
        }
    })
}

pub(crate) fn default_lower_bound(tp: FieldTypeTp) -> u64 {
    let bounds = default_bounds();
    match tp {
        FieldTypeTp::Date | FieldTypeTp::NewDate => bounds.date_lower,
        FieldTypeTp::DateTime | FieldTypeTp::Timestamp => bounds.datetime_lower,
        _ => bounds.datetime_lower,
    }
}

pub(crate) fn default_upper_bound(tp: FieldTypeTp) -> u64 {
    let bounds = default_bounds();
    match tp {
        FieldTypeTp::Date | FieldTypeTp::NewDate => bounds.date_upper,
        FieldTypeTp::DateTime | FieldTypeTp::Timestamp => bounds.datetime_upper,
        _ => bounds.datetime_upper,
    }
}

pub(crate) fn in_half_open_range(value: u64, lower: u64, upper: u64) -> bool {
    value >= lower && value < upper
}

impl TrimMinMaxIndex {
    pub fn new(col_id: i32, fixed_size: usize, nullable: bool, tp: FieldTypeTp) -> Self {
        Self {
            min_max: ColumnBuffer::new(col_id, fixed_size, nullable),
            pack_marks: vec![],
            lower_bound: default_lower_bound(tp),
            upper_bound: default_upper_bound(tp),
            format_version: TRIM_MINMAX_FORMAT_VERSION,
        }
    }

    pub fn pack_count(&self) -> usize {
        self.pack_marks.len()
    }

    pub fn has_any_trimmed_value(&self) -> bool {
        self.pack_marks
            .iter()
            .any(|mark| (mark & (pack_mark::TRIMMED_LOW | pack_mark::TRIMMED_HIGH)) != 0)
    }

    pub fn push_pack_mark(&mut self, mark: u8) {
        debug_assert_eq!(mark & pack_mark::RESERVED_MASK, 0, "invalid trim pack mark");
        self.pack_marks.push(mark);
    }

    pub fn push_value(&mut self, data: &[u8]) {
        self.min_max.push_value(data);
    }

    pub fn push_null(&mut self) {
        self.min_max.push_null();
    }

    pub fn pack_mark(&self, pack_idx: usize) -> u8 {
        self.pack_marks[pack_idx]
    }

    pub fn has_null(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::NULL) != 0
    }

    pub fn has_trimmed_low(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::TRIMMED_LOW) != 0
    }

    pub fn has_trimmed_high(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::TRIMMED_HIGH) != 0
    }

    pub fn has_value(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::HAS_VALUE) != 0
    }

    pub fn write_payload_to(&self, buf: &mut Vec<u8>) {
        self.min_max.append_to(buf);
        buf.extend_from_slice(&self.pack_marks);
    }

    pub fn parse_payload<'a>(
        &mut self,
        mut buf: &'a [u8],
        col_id: i32,
        fixed_size: usize,
        nullable: bool,
        expected_pack_count: usize,
    ) -> Result<&'a [u8], TrimParseError> {
        self.min_max = ColumnBuffer::new(col_id, fixed_size, nullable);
        buf = self.min_max.parse(buf);
        let pack_count = self.min_max.length() / 2;
        if pack_count != expected_pack_count {
            return Err(TrimParseError::PackCountMismatch);
        }
        if buf.len() < pack_count {
            return Err(TrimParseError::TooShort);
        }
        self.pack_marks.clear();
        self.pack_marks.extend_from_slice(&buf[..pack_count]);
        for mark in &self.pack_marks {
            if mark & pack_mark::RESERVED_MASK != 0 {
                return Err(TrimParseError::InvalidPackMarks);
            }
        }
        Ok(&buf[pack_count..])
    }

    pub fn write_trailer_to(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(TRIM_MINMAX_MAGIC);
        buf.put_u32_le(self.format_version);
        buf.put_u64_le(self.lower_bound);
        buf.put_u64_le(self.upper_bound);
        buf.put_u64_le(self.pack_count() as u64);
        self.write_payload_to(buf);
    }

    pub fn try_parse_trailer(
        buf: &[u8],
        col_id: i32,
        fixed_size: usize,
        nullable: bool,
        expected_pack_count: usize,
    ) -> Result<(&[u8], Option<Self>), TrimParseError> {
        if buf.len() < 4 {
            return Ok((buf, None));
        }
        let mut cursor = buf;
        let magic = cursor.get_u32_le();
        if magic != TRIM_MINMAX_MAGIC {
            return Ok((buf, None));
        }
        if cursor.len() < 4 + 8 + 8 + 8 {
            return Err(TrimParseError::TooShort);
        }
        let format_version = cursor.get_u32_le();
        if format_version != TRIM_MINMAX_FORMAT_VERSION {
            return Err(TrimParseError::UnsupportedVersion);
        }
        let lower_bound = cursor.get_u64_le();
        let upper_bound = cursor.get_u64_le();
        if lower_bound >= upper_bound {
            return Err(TrimParseError::InvalidBounds);
        }
        let pack_count = cursor.get_u64_le() as usize;
        if pack_count != expected_pack_count {
            return Err(TrimParseError::PackCountMismatch);
        }
        let mut trim = Self {
            min_max: ColumnBuffer::new(col_id, fixed_size, nullable),
            pack_marks: vec![],
            lower_bound,
            upper_bound,
            format_version,
        };
        let remaining =
            trim.parse_payload(cursor, col_id, fixed_size, nullable, expected_pack_count)?;
        Ok((remaining, Some(trim)))
    }

    pub fn is_trim_eligible_value(&self, value: u64) -> bool {
        in_half_open_range(value, self.lower_bound, self.upper_bound)
    }

    pub fn is_trim_eligible_values(&self, values: &[u64]) -> bool {
        values.iter().all(|v| self.is_trim_eligible_value(*v))
    }

    pub fn check_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
            && field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    pub fn check_less(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        field_cmp(value, min, field_type, is_unsigned) == std::cmp::Ordering::Greater
    }

    pub fn check_less_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
    }

    pub fn check_greater(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, max, field_type, is_unsigned) == std::cmp::Ordering::Less
    }

    pub fn check_greater_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    pub fn check_in(
        &self,
        pack_idx: usize,
        values: &[Vec<u8>],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        values
            .iter()
            .any(|value| self.check_equal(pack_idx, value, field_type, is_unsigned))
    }

    /// After a raw trim check returns false (`None`), decide whether outliers
    /// may still match and force the result back to `Some`.
    ///
    /// - [`TrimPredicateClass::LowerBounded`]: `TRIMMED_HIGH` may match
    /// - [`TrimPredicateClass::UpperBounded`]: `TRIMMED_LOW` may match
    /// - [`TrimPredicateClass::EqualityOrInOrBounded`]: never correct
    pub fn apply_none_correction(
        &self,
        pack_idx: usize,
        predicate_class: TrimPredicateClass,
    ) -> bool {
        let mark = self.pack_marks[pack_idx];
        match predicate_class {
            TrimPredicateClass::EqualityOrInOrBounded => false,
            TrimPredicateClass::LowerBounded => (mark & pack_mark::TRIMMED_HIGH) != 0,
            TrimPredicateClass::UpperBounded => (mark & pack_mark::TRIMMED_LOW) != 0,
        }
    }
}

impl std::fmt::Debug for TrimMinMaxIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrimMinMaxIndex")
            .field("pack_marks", &self.pack_marks)
            .field("lower_bound", &self.lower_bound)
            .field("upper_bound", &self.upper_bound)
            .field("format_version", &self.format_version)
            .field("pack_count", &self.pack_count())
            .finish()
    }
}

impl MinMaxIndex {
    pub(crate) fn parse_prefix<'a>(&mut self, buf: &'a [u8]) -> &'a [u8] {
        let mut remaining = buf;
        self.min_max.reset();
        remaining = self.min_max.parse(remaining);
        let length = self.min_max.length() / 2;
        self.has_null_marks.clear();
        self.has_null_marks.extend_from_slice(&remaining[..length]);
        remaining = &remaining[length..];
        self.has_value_marks.clear();
        self.has_value_marks.extend_from_slice(&remaining[..length]);
        &remaining[length..]
    }
}

pub(crate) fn decode_u64_le(value: &[u8]) -> Option<u64> {
    if value.len() < 8 {
        return None;
    }
    let mut cursor = value;
    Some(cursor.get_u64_le())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trim_payload_roundtrip() {
        let mut trim = TrimMinMaxIndex::new(1, 8, true, FieldTypeTp::DateTime);
        trim.push_value(&100_u64.to_le_bytes());
        trim.push_value(&200_u64.to_le_bytes());
        trim.push_pack_mark(pack_mark::HAS_VALUE | pack_mark::TRIMMED_HIGH);
        trim.push_null();
        trim.push_null();
        trim.push_pack_mark(pack_mark::NULL | pack_mark::TRIMMED_HIGH);

        let mut payload = vec![];
        trim.write_payload_to(&mut payload);

        let mut parsed = TrimMinMaxIndex::new(1, 8, true, FieldTypeTp::DateTime);
        parsed.parse_payload(&payload, 1, 8, true, 2).unwrap();
        assert_eq!(parsed.pack_marks, trim.pack_marks);
        assert_eq!(parsed.min_max.length(), 4);
    }

    #[test]
    fn test_trim_trailer_roundtrip() {
        let mut trim = TrimMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        trim.push_value(&1000_u64.to_le_bytes());
        trim.push_value(&1000_u64.to_le_bytes());
        trim.push_pack_mark(pack_mark::HAS_VALUE | pack_mark::TRIMMED_HIGH);

        let mut buf = vec![];
        trim.write_trailer_to(&mut buf);
        let parsed = TrimMinMaxIndex::try_parse_trailer(&buf, 1, 8, false, 1)
            .unwrap()
            .1
            .unwrap();
        assert_eq!(parsed.lower_bound, trim.lower_bound);
        assert_eq!(parsed.upper_bound, trim.upper_bound);
        assert!(parsed.has_trimmed_high(0));
        assert!(parsed.has_value(0));
    }

    #[test]
    fn test_trim_trailer_roundtrip_with_remaining() {
        let mut trim = TrimMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        trim.push_value(&1000_u64.to_le_bytes());
        trim.push_value(&1000_u64.to_le_bytes());
        trim.push_pack_mark(pack_mark::HAS_VALUE | pack_mark::TRIMMED_HIGH);

        let mut buf = vec![];
        trim.write_trailer_to(&mut buf);
        buf.extend_from_slice(b"future-index");

        let (remaining, parsed) = TrimMinMaxIndex::try_parse_trailer(&buf, 1, 8, false, 1).unwrap();
        let parsed = parsed.unwrap();
        assert_eq!(remaining, b"future-index");
        assert!(parsed.has_trimmed_high(0));
    }

    #[test]
    fn test_trim_trailer_no_magic_returns_unchanged_buf() {
        let buf = b"not-a-trim-trailer-padding";
        let (remaining, parsed) = TrimMinMaxIndex::try_parse_trailer(buf, 1, 8, false, 1).unwrap();
        assert!(parsed.is_none());
        assert_eq!(remaining, buf);
    }

    #[test]
    fn test_trim_trailer_invalid_reserved_bits() {
        let mut trim = TrimMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        trim.push_null();
        trim.push_null();
        trim.pack_marks.push(0x10);

        let mut buf = vec![];
        trim.write_trailer_to(&mut buf);
        assert!(matches!(
            TrimMinMaxIndex::try_parse_trailer(&buf, 1, 8, false, 1),
            Err(TrimParseError::InvalidPackMarks)
        ));
    }

    #[test]
    fn test_none_correction_one_sided() {
        let mut trim = TrimMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        trim.push_null();
        trim.push_null();
        trim.push_pack_mark(pack_mark::TRIMMED_HIGH);

        assert!(trim.apply_none_correction(0, TrimPredicateClass::LowerBounded));
        assert!(!trim.apply_none_correction(0, TrimPredicateClass::UpperBounded));
    }

    #[test]
    fn test_default_bounds_half_open() {
        let lower = default_lower_bound(FieldTypeTp::DateTime);
        let upper = default_upper_bound(FieldTypeTp::DateTime);
        assert!(in_half_open_range(lower, lower, upper));
        assert!(!in_half_open_range(upper, lower, upper));
    }
}
