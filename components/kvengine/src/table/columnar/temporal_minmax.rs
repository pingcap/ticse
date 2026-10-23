// Copyright 2026 PingCAP, Inc.

//! Temporal min-max index for DATE / DATETIME / TIMESTAMP columns.
//!
//! Ordinary pack min-max is inflated by sparse sentinel / outlier timestamps
//! (for example `2100-01-01`). A pack that is mostly recent data plus one
//! far-future value ends up with a huge `[min, max]`, so narrow recent-time
//! predicates cannot prune that pack.
//!
//! [`TemporalMinMaxIndex`] holds both views behind one per-pack [`pack_mark`]
//! byte (same layout in memory and in the `TRMM` trailer):
//! - ordinary: all non-deleted non-null values (including sentinels);
//! - trim: values inside a half-open effective range `E = [lower_bound,
//!   upper_bound)` (default roughly `[1900-01-01, 2099-12-01)`), plus outlier
//!   flags.
//!
//! Rough-check uses the tighter trim range when predicate constants are inside
//! `E`; outliers are handled conservatively through [`TrimPredicateClass`] /
//! [`TemporalMinMaxIndex::apply_none_correction`]. Otherwise it falls back to
//! the ordinary view.
//!
//! On disk: ordinary min-max prefix (values + separate has_null / has_value
//! byte arrays for legacy MinMax compatibility) inside
//! `compressed_min_max_pack`, with an optional `TRMM` trailer that stores
//! trim values and the same unified `pack_marks` bytes. Unknown trailer
//! `format_version` is soft-ignored (ordinary only); see
//! `MAINTAINER_GUIDE.md` §17.3.

use std::sync::OnceLock;

use bytes::{Buf, BufMut};
use tidb_query_datatype::{FieldTypeTp, codec::mysql::time::Time, expr::EvalContext};

use super::{
    columnar::{ColumnBuffer, MinMaxIndex, field_cmp},
    filter_type::{FilterOpResult, FilterType},
};

pub(crate) const TRIM_MINMAX_MAGIC: u32 = 0x4D4D_5254; // 'TRMM'
pub(crate) const TRIM_MINMAX_FORMAT_VERSION: u32 = 1;

/// Per-pack flags (`pack_marks[i]`), identical in memory and in the TRMM
/// trailer.
///
/// Bits 5..7 must be zero ([`RESERVED_MASK`]); non-zero reserved bits are a
/// hard parse error.
pub(crate) mod pack_mark {
    pub const NULL: u8 = 0x01;
    /// Pack has at least one non-null value (including outliers).
    pub const ORDINARY_HAS_VALUE: u8 = 0x02;
    /// Pack has at least one non-null value `< lower_bound`.
    pub const TRIMMED_LOW: u8 = 0x04;
    /// Pack has at least one non-null value `>= upper_bound`.
    pub const TRIMMED_HIGH: u8 = 0x08;
    /// Pack has at least one non-null value inside `[lower_bound,
    /// upper_bound)`.
    pub const TRIM_HAS_VALUE: u8 = 0x10;
    pub const RESERVED_MASK: u8 = 0xE0;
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

fn trim_predicate_class(op: FilterType) -> Option<TrimPredicateClass> {
    match op {
        FilterType::Equal | FilterType::In => Some(TrimPredicateClass::EqualityOrInOrBounded),
        FilterType::Greater | FilterType::GreaterEqual => Some(TrimPredicateClass::LowerBounded),
        FilterType::Less | FilterType::LessEqual => Some(TrimPredicateClass::UpperBounded),
        _ => None,
    }
}

/// Pack index for temporal columns: ordinary + trim views.
///
/// [`Self::write_ordinary_prefix_to`] emits the legacy MinMax prefix (values +
/// expanded has_null / has_value). [`Self::write_trailer_to`] emits the
/// optional TRMM trailer (trim values + the same [`pack_marks`] bytes) when any
/// pack has trimmed outliers.
pub(crate) struct TemporalMinMaxIndex {
    pub(crate) ordinary_values: ColumnBuffer,
    pub(crate) trim_values: ColumnBuffer,
    pub(crate) pack_marks: Vec<u8>,
    pub(crate) lower_bound: u64,
    pub(crate) upper_bound: u64,
    pub(crate) format_version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrimParseError {
    TooShort,
    #[allow(dead_code)]
    BadMagic,
    InvalidBounds,
    PackCountMismatch,
    InvalidPackMarks,
}

impl std::fmt::Display for TrimParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TrimParseError::TooShort => write!(f, "trim min-max trailer too short"),
            TrimParseError::BadMagic => write!(f, "trim min-max trailer bad magic"),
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

impl TemporalMinMaxIndex {
    pub fn new(col_id: i32, fixed_size: usize, nullable: bool, tp: FieldTypeTp) -> Self {
        Self {
            ordinary_values: ColumnBuffer::new(col_id, fixed_size, nullable),
            trim_values: ColumnBuffer::new(col_id, fixed_size, nullable),
            pack_marks: vec![],
            lower_bound: default_lower_bound(tp),
            upper_bound: default_upper_bound(tp),
            format_version: TRIM_MINMAX_FORMAT_VERSION,
        }
    }

    pub fn pack_count(&self) -> usize {
        self.pack_marks.len()
    }

    /// True after a TRMM trailer has been built or parsed (trim values
    /// present).
    ///
    /// Clean packs may omit the trailer on disk; after ordinary-prefix-only
    /// parse this is false and callers must use the ordinary rough-check path.
    pub fn has_trim_trailer(&self) -> bool {
        self.trim_values.length() > 0
    }

    pub fn has_any_trimmed_value(&self) -> bool {
        self.pack_marks
            .iter()
            .any(|mark| (mark & (pack_mark::TRIMMED_LOW | pack_mark::TRIMMED_HIGH)) != 0)
    }

    /// Push one pack's ordinary/trim min-max and unified [`pack_mark`] flags.
    pub fn push_pack(
        &mut self,
        ordinary: Option<(&[u8], &[u8])>,
        trim: Option<(&[u8], &[u8])>,
        mark: u8,
    ) {
        debug_assert_eq!(mark & pack_mark::RESERVED_MASK, 0, "invalid pack mark");
        match ordinary {
            Some((min, max)) => {
                debug_assert!(
                    (mark & pack_mark::ORDINARY_HAS_VALUE) != 0,
                    "ordinary values require ORDINARY_HAS_VALUE"
                );
                self.ordinary_values.push_value(min);
                self.ordinary_values.push_value(max);
            }
            None => {
                debug_assert!(
                    (mark & pack_mark::ORDINARY_HAS_VALUE) == 0,
                    "ORDINARY_HAS_VALUE without ordinary values"
                );
                self.ordinary_values.push_null();
                self.ordinary_values.push_null();
            }
        }
        match trim {
            Some((min, max)) => {
                debug_assert!(
                    (mark & pack_mark::TRIM_HAS_VALUE) != 0,
                    "trim values require TRIM_HAS_VALUE"
                );
                self.trim_values.push_value(min);
                self.trim_values.push_value(max);
            }
            None => {
                debug_assert!(
                    (mark & pack_mark::TRIM_HAS_VALUE) == 0,
                    "TRIM_HAS_VALUE without trim values"
                );
                self.trim_values.push_null();
                self.trim_values.push_null();
            }
        }
        self.pack_marks.push(mark);
    }

    pub fn has_null(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::NULL) != 0
    }

    pub fn ordinary_has_value(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::ORDINARY_HAS_VALUE) != 0
    }

    pub fn has_trimmed_low(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::TRIMMED_LOW) != 0
    }

    pub fn has_trimmed_high(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::TRIMMED_HIGH) != 0
    }

    /// Trim view: pack has at least one value inside `E`.
    pub fn has_value(&self, pack_idx: usize) -> bool {
        (self.pack_marks[pack_idx] & pack_mark::TRIM_HAS_VALUE) != 0
    }

    /// Encode ordinary view as the legacy MinMax prefix (values | has_null[] |
    /// has_value[]).
    pub fn write_ordinary_prefix_to(&self, buf: &mut Vec<u8>) {
        buf.clear();
        self.ordinary_values.append_to(buf);
        for mark in &self.pack_marks {
            buf.push(((mark & pack_mark::NULL) != 0) as u8);
        }
        for mark in &self.pack_marks {
            buf.push(((mark & pack_mark::ORDINARY_HAS_VALUE) != 0) as u8);
        }
    }

    pub fn parse_ordinary_prefix<'a>(
        &mut self,
        buf: &'a [u8],
        col_id: i32,
        fixed_size: usize,
        nullable: bool,
    ) -> &'a [u8] {
        self.ordinary_values = ColumnBuffer::new(col_id, fixed_size, nullable);
        let mut remaining = self.ordinary_values.parse(buf);
        let pack_count = self.ordinary_values.length() / 2;
        let has_null = &remaining[..pack_count];
        remaining = &remaining[pack_count..];
        let has_value = &remaining[..pack_count];
        remaining = &remaining[pack_count..];
        self.pack_marks.clear();
        self.pack_marks.reserve(pack_count);
        for i in 0..pack_count {
            let mut mark = 0u8;
            if has_null[i] != 0 {
                mark |= pack_mark::NULL;
            }
            if has_value[i] != 0 {
                mark |= pack_mark::ORDINARY_HAS_VALUE;
            }
            self.pack_marks.push(mark);
        }
        remaining
    }

    fn write_trim_payload_to(&self, buf: &mut Vec<u8>) {
        self.trim_values.append_to(buf);
        buf.extend_from_slice(&self.pack_marks);
    }

    fn parse_trim_payload<'a>(
        &mut self,
        mut buf: &'a [u8],
        col_id: i32,
        fixed_size: usize,
        nullable: bool,
        expected_pack_count: usize,
    ) -> Result<&'a [u8], TrimParseError> {
        self.trim_values = ColumnBuffer::new(col_id, fixed_size, nullable);
        buf = self.trim_values.parse(buf);
        let pack_count = self.trim_values.length() / 2;
        if pack_count != expected_pack_count {
            return Err(TrimParseError::PackCountMismatch);
        }
        if buf.len() < pack_count {
            return Err(TrimParseError::TooShort);
        }
        // Trailer marks are the authoritative unified pack_marks (same layout
        // as memory); replace any ordinary-only bits filled from the prefix.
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
        buf.put_u64_le(self.pack_marks.len() as u64);
        self.write_trim_payload_to(buf);
    }

    /// Parse optional TRMM trailer into the trim view. Returns unchanged `buf`
    /// when magic is absent.
    ///
    /// Unknown `format_version` is soft-ignored: the already-parsed ordinary
    /// prefix is kept and trim stays disabled (`has_trim_trailer() == false`).
    /// Corrupt v1 trailers still fail hard.
    pub fn try_parse_trailer_into<'a>(
        &mut self,
        buf: &'a [u8],
        col_id: i32,
        fixed_size: usize,
        nullable: bool,
        expected_pack_count: usize,
    ) -> Result<&'a [u8], TrimParseError> {
        if buf.len() < 4 {
            return Ok(buf);
        }
        let mut cursor = buf;
        let magic = cursor.get_u32_le();
        if magic != TRIM_MINMAX_MAGIC {
            return Ok(buf);
        }
        if cursor.len() < 4 + 8 + 8 + 8 {
            return Err(TrimParseError::TooShort);
        }
        let format_version = cursor.get_u32_le();
        if format_version != TRIM_MINMAX_FORMAT_VERSION {
            // Forward-compatible: v2+ trailer layouts are unknown to this
            // reader. Ordinary prefix in front remains valid; drop trim only.
            // The rest of this min-max blob is bounded by the outer length, so
            // skip chaining further trailers after an unknown TRMM version.
            debug!(
                "ignoring unsupported TRMM format_version {}; falling back to ordinary min-max",
                format_version
            );
            return Ok(&[]);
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
        self.lower_bound = lower_bound;
        self.upper_bound = upper_bound;
        self.format_version = format_version;
        self.parse_trim_payload(cursor, col_id, fixed_size, nullable, expected_pack_count)
    }

    pub fn is_trim_eligible_value(&self, value: u64) -> bool {
        in_half_open_range(value, self.lower_bound, self.upper_bound)
    }

    pub fn is_trim_eligible_values(&self, values: &[u64]) -> bool {
        values.iter().all(|v| self.is_trim_eligible_value(*v))
    }

    /// Rough-check one pack for a **single-leaf** comparison (`Eq` / `In` /
    /// `Lt` / `Le` / `Gt` / `Ge`).
    ///
    /// Called from [`super::filter::FilterOperator::handle_comparison`] when
    /// the leaf was not rewritten into [`FilterType::DateRange`]. One-sided
    /// predicates still apply [`Self::apply_none_correction`] so outlier packs
    /// can be retained.
    ///
    /// When `enable_trim_minmax` is set and the trim view applies, uses the
    /// tighter trim range (with outlier correction). Otherwise falls back to
    /// the ordinary view (includes sentinels / outliers).
    ///
    /// For a top-level And that was normalized into a joint interval, use
    /// [`Self::check_date_range`] instead.
    pub fn check(
        &self,
        op: FilterType,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        values: &[Vec<u8>],
        enable_trim_minmax: bool,
    ) -> FilterOpResult {
        if enable_trim_minmax {
            if let Some(result) = self.try_trim_check(op, pack_idx, field_type, is_unsigned, values)
            {
                return result;
            }
        }
        self.ordinary_check(op, pack_idx, field_type, is_unsigned, values)
    }

    /// Joint rough-check for a [`FilterType::DateRange`] leaf (optional lower
    /// and/or upper bound, with inclusive flags).
    ///
    /// Called from [`super::filter::FilterOperator::handle_date_range`] after
    /// top-level And normalize merges opposite one-sided compares on the same
    /// column. Both bounds present use
    /// [`TrimPredicateClass::EqualityOrInOrBounded`] so outliers are **not**
    /// corrected — unlike two independent [`Self::check`] leaves whose
    /// `None→Some` corrections would otherwise keep sentinel packs.
    ///
    /// Trim path requires trailer + endpoints in `E`; otherwise falls back to
    /// the ordinary min-max view.
    pub fn check_date_range(
        &self,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        lower: Option<&[u8]>,
        lower_inclusive: bool,
        upper: Option<&[u8]>,
        upper_inclusive: bool,
        predicate_class: TrimPredicateClass,
        enable_trim_minmax: bool,
    ) -> FilterOpResult {
        if enable_trim_minmax {
            if let Some(result) = self.try_trim_date_range(
                pack_idx,
                field_type,
                is_unsigned,
                lower,
                lower_inclusive,
                upper,
                upper_inclusive,
                predicate_class,
            ) {
                return result;
            }
        }
        self.ordinary_date_range(
            pack_idx,
            field_type,
            is_unsigned,
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
        )
    }

    /// Attempt trim-view rough-check for one pack.
    ///
    /// Returns:
    /// - `None` when trim cannot be used (no trailer, unsupported predicate, or
    ///   predicate constants outside `E`) — caller should use ordinary check;
    /// - `Some(FilterOpResult)` when trim applies (retain or prune), after
    ///   applying [`Self::apply_none_correction`] for one-sided predicates.
    fn try_trim_check(
        &self,
        op: FilterType,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        values: &[Vec<u8>],
    ) -> Option<FilterOpResult> {
        if !self.has_trim_trailer() {
            return None;
        }
        let predicate_class = trim_predicate_class(op)?;
        let packed_values: Vec<u64> = values.iter().filter_map(|v| decode_u64_le(v)).collect();
        if packed_values.len() != values.len() || !self.is_trim_eligible_values(&packed_values) {
            return None;
        }
        if self.trim_view_matches(op, pack_idx, field_type, is_unsigned, values) {
            return Some(FilterOpResult::Some);
        }
        if self.apply_none_correction(pack_idx, predicate_class) {
            return Some(FilterOpResult::Some);
        }
        Some(FilterOpResult::None)
    }

    fn trim_view_matches(
        &self,
        op: FilterType,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        values: &[Vec<u8>],
    ) -> bool {
        match op {
            FilterType::Equal => self.check_equal(pack_idx, &values[0], field_type, is_unsigned),
            FilterType::Less => self.check_less(pack_idx, &values[0], field_type, is_unsigned),
            FilterType::LessEqual => {
                self.check_less_equal(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::Greater => {
                self.check_greater(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::GreaterEqual => {
                self.check_greater_equal(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::In => self.check_in(pack_idx, values, field_type, is_unsigned),
            _ => false,
        }
    }

    fn check_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.trim_values.get_not_null_value(pack_idx * 2);
        let max = self.trim_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
            && field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    fn check_less(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.trim_values.get_not_null_value(pack_idx * 2);
        field_cmp(value, min, field_type, is_unsigned) == std::cmp::Ordering::Greater
    }

    fn check_less_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.trim_values.get_not_null_value(pack_idx * 2);
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
    }

    fn check_greater(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let max = self.trim_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, max, field_type, is_unsigned) == std::cmp::Ordering::Less
    }

    fn check_greater_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let max = self.trim_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    fn check_in(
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
    fn apply_none_correction(&self, pack_idx: usize, predicate_class: TrimPredicateClass) -> bool {
        match predicate_class {
            TrimPredicateClass::EqualityOrInOrBounded => false,
            TrimPredicateClass::LowerBounded => self.has_trimmed_high(pack_idx),
            TrimPredicateClass::UpperBounded => self.has_trimmed_low(pack_idx),
        }
    }

    fn try_trim_date_range(
        &self,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        lower: Option<&[u8]>,
        lower_inclusive: bool,
        upper: Option<&[u8]>,
        upper_inclusive: bool,
        predicate_class: TrimPredicateClass,
    ) -> Option<FilterOpResult> {
        if !self.has_trim_trailer() {
            return None;
        }
        if !self.date_range_endpoints_eligible(lower, upper) {
            return None;
        }
        if self.trim_date_range_matches(
            pack_idx,
            field_type,
            is_unsigned,
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
        ) {
            return Some(FilterOpResult::Some);
        }
        if self.apply_none_correction(pack_idx, predicate_class) {
            return Some(FilterOpResult::Some);
        }
        Some(FilterOpResult::None)
    }

    fn date_range_endpoints_eligible(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
        for endpoint in [lower, upper].iter().copied().flatten() {
            let Some(packed) = decode_u64_le(endpoint) else {
                return false;
            };
            if !self.is_trim_eligible_value(packed) {
                return false;
            }
        }
        true
    }

    fn trim_date_range_matches(
        &self,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        lower: Option<&[u8]>,
        lower_inclusive: bool,
        upper: Option<&[u8]>,
        upper_inclusive: bool,
    ) -> bool {
        if !self.has_value(pack_idx) {
            return false;
        }
        let min = self.trim_values.get_not_null_value(pack_idx * 2);
        let max = self.trim_values.get_not_null_value(pack_idx * 2 + 1);
        range_overlaps_minmax(
            min,
            max,
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
            field_type,
            is_unsigned,
        )
    }
}

/// Ordinary-view rough-check helpers (includes sentinels / outliers).
impl TemporalMinMaxIndex {
    /// Ordinary-view rough-check for one pack.
    ///
    /// Uses unrestricted pack min/max (including outliers outside `E`). This is
    /// the fallback when trim is disabled or [`Self::try_trim_check`] returns
    /// `None`.
    fn ordinary_check(
        &self,
        op: FilterType,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        values: &[Vec<u8>],
    ) -> FilterOpResult {
        let pass = match op {
            FilterType::Equal => {
                self.ordinary_check_equal(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::NotEqual => {
                self.ordinary_check_not_equal(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::Less => {
                self.ordinary_check_less(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::LessEqual => {
                self.ordinary_check_less_equal(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::Greater => {
                self.ordinary_check_greater(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::GreaterEqual => {
                self.ordinary_check_greater_equal(pack_idx, &values[0], field_type, is_unsigned)
            }
            FilterType::In => self.ordinary_check_in(pack_idx, values, field_type, is_unsigned),
            FilterType::NotIn => {
                self.ordinary_check_not_in(pack_idx, values, field_type, is_unsigned)
            }
            FilterType::IsNull => self.has_null(pack_idx),
            _ => unreachable!("Invalid filter type for temporal rough-check"),
        };
        if pass {
            FilterOpResult::Some
        } else {
            FilterOpResult::None
        }
    }

    fn ordinary_check_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        let min = self.ordinary_values.get_not_null_value(pack_idx * 2);
        let max = self.ordinary_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
            && field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    fn ordinary_check_not_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        if self.has_null(pack_idx) {
            return true;
        }
        let min = self.ordinary_values.get_not_null_value(pack_idx * 2);
        let max = self.ordinary_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, min, field_type, is_unsigned) != std::cmp::Ordering::Equal
            || field_cmp(value, max, field_type, is_unsigned) != std::cmp::Ordering::Equal
    }

    fn ordinary_check_less(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        let min = self.ordinary_values.get_not_null_value(pack_idx * 2);
        field_cmp(value, min, field_type, is_unsigned) == std::cmp::Ordering::Greater
    }

    fn ordinary_check_less_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        let min = self.ordinary_values.get_not_null_value(pack_idx * 2);
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
    }

    fn ordinary_check_greater(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        let max = self.ordinary_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, max, field_type, is_unsigned) == std::cmp::Ordering::Less
    }

    fn ordinary_check_greater_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        let max = self.ordinary_values.get_not_null_value(pack_idx * 2 + 1);
        field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    fn ordinary_check_in(
        &self,
        pack_idx: usize,
        values: &[Vec<u8>],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        values
            .iter()
            .any(|value| self.ordinary_check_equal(pack_idx, value, field_type, is_unsigned))
    }

    fn ordinary_check_not_in(
        &self,
        pack_idx: usize,
        values: &[Vec<u8>],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.ordinary_has_value(pack_idx) {
            return false;
        }
        if self.has_null(pack_idx) {
            return true;
        }
        let min = self.ordinary_values.get_not_null_value(pack_idx * 2);
        let max = self.ordinary_values.get_not_null_value(pack_idx * 2 + 1);
        if field_cmp(min, max, field_type, is_unsigned) == std::cmp::Ordering::Equal {
            for value in values {
                if field_cmp(min, value, field_type, is_unsigned) == std::cmp::Ordering::Equal {
                    return false;
                }
            }
        }
        true
    }

    fn ordinary_date_range(
        &self,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned: bool,
        lower: Option<&[u8]>,
        lower_inclusive: bool,
        upper: Option<&[u8]>,
        upper_inclusive: bool,
    ) -> FilterOpResult {
        if !self.ordinary_has_value(pack_idx) {
            return FilterOpResult::None;
        }
        let min = self.ordinary_values.get_not_null_value(pack_idx * 2);
        let max = self.ordinary_values.get_not_null_value(pack_idx * 2 + 1);
        if range_overlaps_minmax(
            min,
            max,
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
            field_type,
            is_unsigned,
        ) {
            FilterOpResult::Some
        } else {
            FilterOpResult::None
        }
    }
}

impl std::fmt::Debug for TemporalMinMaxIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TemporalMinMaxIndex")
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

/// Whether pack `[min, max]` overlaps the (possibly one-sided) query range.
fn range_overlaps_minmax(
    min: &[u8],
    max: &[u8],
    lower: Option<&[u8]>,
    lower_inclusive: bool,
    upper: Option<&[u8]>,
    upper_inclusive: bool,
    field_type: FieldTypeTp,
    is_unsigned: bool,
) -> bool {
    if let Some(lower) = lower {
        let passes = if lower_inclusive {
            // pack max >= lower
            field_cmp(lower, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
        } else {
            // pack max > lower
            field_cmp(lower, max, field_type, is_unsigned) == std::cmp::Ordering::Less
        };
        if !passes {
            return false;
        }
    }
    if let Some(upper) = upper {
        let passes = if upper_inclusive {
            // pack min <= upper
            field_cmp(upper, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
        } else {
            // pack min < upper
            field_cmp(upper, min, field_type, is_unsigned) == std::cmp::Ordering::Greater
        };
        if !passes {
            return false;
        }
    }
    true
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
        let mut idx = TemporalMinMaxIndex::new(1, 8, true, FieldTypeTp::DateTime);
        idx.push_pack(
            Some((&50_u64.to_le_bytes(), &250_u64.to_le_bytes())),
            Some((&100_u64.to_le_bytes(), &200_u64.to_le_bytes())),
            pack_mark::NULL
                | pack_mark::ORDINARY_HAS_VALUE
                | pack_mark::TRIM_HAS_VALUE
                | pack_mark::TRIMMED_HIGH,
        );
        idx.push_pack(None, None, pack_mark::NULL | pack_mark::TRIMMED_HIGH);

        let mut payload = vec![];
        idx.write_trim_payload_to(&mut payload);

        let mut parsed = TemporalMinMaxIndex::new(1, 8, true, FieldTypeTp::DateTime);
        parsed.parse_trim_payload(&payload, 1, 8, true, 2).unwrap();
        assert_eq!(parsed.pack_marks, idx.pack_marks);
        assert_eq!(parsed.trim_values.length(), 4);
        assert!(parsed.ordinary_has_value(0));
        assert!(parsed.has_value(0));
    }

    #[test]
    fn test_ordinary_prefix_roundtrip_bit_marks() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, true, FieldTypeTp::DateTime);
        idx.push_pack(
            Some((&10_u64.to_le_bytes(), &20_u64.to_le_bytes())),
            Some((&10_u64.to_le_bytes(), &20_u64.to_le_bytes())),
            pack_mark::NULL | pack_mark::ORDINARY_HAS_VALUE | pack_mark::TRIM_HAS_VALUE,
        );
        idx.push_pack(None, None, 0);

        let mut buf = vec![];
        idx.write_ordinary_prefix_to(&mut buf);

        let mut parsed = TemporalMinMaxIndex::new(1, 8, true, FieldTypeTp::DateTime);
        let remaining = parsed.parse_ordinary_prefix(&buf, 1, 8, true);
        assert!(remaining.is_empty());
        // Prefix only restores ordinary bits; trim bits are trailer-only.
        assert_eq!(
            parsed.pack_marks[0],
            pack_mark::NULL | pack_mark::ORDINARY_HAS_VALUE
        );
        assert_eq!(parsed.pack_marks[1], 0);
        assert!(parsed.has_null(0));
        assert!(parsed.ordinary_has_value(0));
        assert!(!parsed.has_null(1));
        assert!(!parsed.ordinary_has_value(1));
        assert!(!parsed.has_trim_trailer());
    }

    #[test]
    fn test_prefix_plus_trailer_restores_unified_marks() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        idx.push_pack(
            Some((&1000_u64.to_le_bytes(), &2100_u64.to_le_bytes())),
            Some((&1000_u64.to_le_bytes(), &1000_u64.to_le_bytes())),
            pack_mark::ORDINARY_HAS_VALUE | pack_mark::TRIM_HAS_VALUE | pack_mark::TRIMMED_HIGH,
        );

        let mut buf = vec![];
        idx.write_ordinary_prefix_to(&mut buf);
        idx.write_trailer_to(&mut buf);

        let mut parsed = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        let remaining = parsed.parse_ordinary_prefix(&buf, 1, 8, false);
        parsed
            .try_parse_trailer_into(remaining, 1, 8, false, 1)
            .unwrap();
        assert_eq!(parsed.pack_marks, idx.pack_marks);
        assert!(parsed.has_trim_trailer());
        assert!(parsed.has_trimmed_high(0));
        assert!(parsed.has_value(0));
        assert!(parsed.ordinary_has_value(0));
    }

    #[test]
    fn test_trim_trailer_roundtrip() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        idx.push_pack(
            Some((&1000_u64.to_le_bytes(), &2100_u64.to_le_bytes())),
            Some((&1000_u64.to_le_bytes(), &1000_u64.to_le_bytes())),
            pack_mark::ORDINARY_HAS_VALUE | pack_mark::TRIM_HAS_VALUE | pack_mark::TRIMMED_HIGH,
        );

        let mut buf = vec![];
        idx.write_trailer_to(&mut buf);
        let mut parsed = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        parsed.try_parse_trailer_into(&buf, 1, 8, false, 1).unwrap();
        assert_eq!(parsed.lower_bound, idx.lower_bound);
        assert_eq!(parsed.upper_bound, idx.upper_bound);
        assert_eq!(parsed.pack_marks, idx.pack_marks);
        assert!(parsed.has_trimmed_high(0));
        assert!(parsed.has_value(0));
    }

    #[test]
    fn test_trim_trailer_roundtrip_with_remaining() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        idx.push_pack(
            Some((&1000_u64.to_le_bytes(), &1000_u64.to_le_bytes())),
            Some((&1000_u64.to_le_bytes(), &1000_u64.to_le_bytes())),
            pack_mark::ORDINARY_HAS_VALUE | pack_mark::TRIM_HAS_VALUE | pack_mark::TRIMMED_HIGH,
        );

        let mut buf = vec![];
        idx.write_trailer_to(&mut buf);
        buf.extend_from_slice(b"future-index");

        let mut parsed = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        let remaining = parsed.try_parse_trailer_into(&buf, 1, 8, false, 1).unwrap();
        assert_eq!(remaining, b"future-index");
        assert!(parsed.has_trimmed_high(0));
    }

    #[test]
    fn test_trim_trailer_no_magic_returns_unchanged_buf() {
        let buf = b"not-a-trim-trailer-padding";
        let mut parsed = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        let remaining = parsed.try_parse_trailer_into(buf, 1, 8, false, 1).unwrap();
        assert_eq!(remaining, buf);
        assert!(!parsed.has_trim_trailer());
    }

    #[test]
    fn test_trim_trailer_unknown_version_falls_back_to_ordinary() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        idx.push_pack(
            Some((&1000_u64.to_le_bytes(), &2100_u64.to_le_bytes())),
            Some((&1000_u64.to_le_bytes(), &1000_u64.to_le_bytes())),
            pack_mark::ORDINARY_HAS_VALUE | pack_mark::TRIM_HAS_VALUE | pack_mark::TRIMMED_HIGH,
        );

        let mut buf = vec![];
        idx.write_ordinary_prefix_to(&mut buf);
        let ordinary_len = buf.len();
        idx.write_trailer_to(&mut buf);
        // Bump TRMM format_version in place (after magic).
        let version_off = ordinary_len + 4;
        buf[version_off..version_off + 4].copy_from_slice(&2u32.to_le_bytes());

        let mut parsed = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        let remaining = parsed.parse_ordinary_prefix(&buf, 1, 8, false);
        let after_trailer = parsed
            .try_parse_trailer_into(remaining, 1, 8, false, 1)
            .unwrap();
        assert!(after_trailer.is_empty());
        assert!(!parsed.has_trim_trailer());
        // Ordinary prefix must still be usable.
        assert!(parsed.ordinary_has_value(0));
        let expected_min = 1000_u64.to_le_bytes();
        assert_eq!(
            parsed.ordinary_values.get_not_null_value(0),
            expected_min.as_slice()
        );
    }

    #[test]
    fn test_trim_trailer_invalid_reserved_bits() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        idx.trim_values.push_null();
        idx.trim_values.push_null();
        idx.pack_marks.push(0x20); // bit 5 is reserved

        let mut buf = vec![];
        idx.write_trailer_to(&mut buf);
        let mut parsed = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        assert!(matches!(
            parsed.try_parse_trailer_into(&buf, 1, 8, false, 1),
            Err(TrimParseError::InvalidPackMarks)
        ));
    }

    #[test]
    fn test_none_correction_one_sided() {
        let mut idx = TemporalMinMaxIndex::new(1, 8, false, FieldTypeTp::DateTime);
        idx.push_pack(None, None, pack_mark::TRIMMED_HIGH);

        assert!(idx.apply_none_correction(0, TrimPredicateClass::LowerBounded));
        assert!(!idx.apply_none_correction(0, TrimPredicateClass::UpperBounded));
    }

    #[test]
    fn test_default_bounds_half_open() {
        let lower = default_lower_bound(FieldTypeTp::DateTime);
        let upper = default_upper_bound(FieldTypeTp::DateTime);
        assert!(in_half_open_range(lower, lower, upper));
        assert!(!in_half_open_range(upper, lower, upper));
    }
}
