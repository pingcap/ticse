// Copyright 2026 PingCAP, Inc.

use std::ops::{BitAnd, BitOr, Not};

/// Columnar rough-check / expression filter operator kinds.
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
pub enum FilterType {
    #[default]
    Unsupported = 0,

    // logical
    Not = 1,
    Or,
    And,
    // compare
    Equal,
    NotEqual,
    Greater,
    GreaterEqual,
    Less,
    LessEqual,

    In,
    NotIn,
    Like,
    NotLike,
    IsNull,
    /// Rough-check-only temporal interval (or one-sided bound) produced by
    /// top-level And normalize when trim min-max is enabled.
    DateRange,
}

impl FilterType {
    pub(crate) fn new_from_sig(sig: tipb::ScalarFuncSig) -> Self {
        match sig {
            tipb::ScalarFuncSig::LtInt => FilterType::Less,
            tipb::ScalarFuncSig::LtReal => FilterType::Less,
            tipb::ScalarFuncSig::LtString => FilterType::Less,
            tipb::ScalarFuncSig::LtDecimal => FilterType::Less,
            tipb::ScalarFuncSig::LtTime => FilterType::Less,
            tipb::ScalarFuncSig::LtDuration => FilterType::Less,
            tipb::ScalarFuncSig::LtJson => FilterType::Less,

            tipb::ScalarFuncSig::LeInt => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeReal => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeString => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeDecimal => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeTime => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeDuration => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeJson => FilterType::LessEqual,

            tipb::ScalarFuncSig::GtInt => FilterType::Greater,
            tipb::ScalarFuncSig::GtReal => FilterType::Greater,
            tipb::ScalarFuncSig::GtString => FilterType::Greater,
            tipb::ScalarFuncSig::GtDecimal => FilterType::Greater,
            tipb::ScalarFuncSig::GtTime => FilterType::Greater,
            tipb::ScalarFuncSig::GtDuration => FilterType::Greater,
            tipb::ScalarFuncSig::GtJson => FilterType::Greater,

            tipb::ScalarFuncSig::GeInt => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeReal => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeString => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeDecimal => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeTime => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeDuration => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeJson => FilterType::GreaterEqual,

            tipb::ScalarFuncSig::EqInt => FilterType::Equal,
            tipb::ScalarFuncSig::EqReal => FilterType::Equal,
            tipb::ScalarFuncSig::EqString => FilterType::Equal,
            tipb::ScalarFuncSig::EqDecimal => FilterType::Equal,
            tipb::ScalarFuncSig::EqTime => FilterType::Equal,
            tipb::ScalarFuncSig::EqDuration => FilterType::Equal,
            tipb::ScalarFuncSig::EqJson => FilterType::Equal,

            tipb::ScalarFuncSig::NeInt => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeReal => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeString => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeDecimal => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeTime => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeDuration => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeJson => FilterType::NotEqual,

            tipb::ScalarFuncSig::LogicalAnd => FilterType::And,
            tipb::ScalarFuncSig::LogicalOr => FilterType::Or,

            tipb::ScalarFuncSig::UnaryNotDecimal => FilterType::Not,
            tipb::ScalarFuncSig::UnaryNotInt => FilterType::Not,
            tipb::ScalarFuncSig::UnaryNotReal => FilterType::Not,

            tipb::ScalarFuncSig::DecimalIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::DurationIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::RealIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::StringIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::TimeIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::IntIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::JsonIsNull => FilterType::IsNull,

            tipb::ScalarFuncSig::InInt => FilterType::In,
            tipb::ScalarFuncSig::InReal => FilterType::In,
            tipb::ScalarFuncSig::InString => FilterType::In,
            tipb::ScalarFuncSig::InDecimal => FilterType::In,
            tipb::ScalarFuncSig::InTime => FilterType::In,
            tipb::ScalarFuncSig::InDuration => FilterType::In,

            _ => FilterType::Unsupported,
        }
    }
}

/// Rough-check outcome for one pack (or the combined logical result).
#[derive(PartialEq, Debug, Clone, Copy)]
pub enum FilterOpResult {
    Unknown,
    Some,
    None,
}

impl BitAnd for FilterOpResult {
    type Output = Self;

    fn bitand(self, rhs: Self) -> Self::Output {
        if self == FilterOpResult::None || rhs == FilterOpResult::None {
            FilterOpResult::None
        } else {
            FilterOpResult::Some
        }
    }
}

impl BitOr for FilterOpResult {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        if self == FilterOpResult::None && rhs == FilterOpResult::None {
            FilterOpResult::None
        } else {
            FilterOpResult::Some
        }
    }
}

impl Not for FilterOpResult {
    type Output = Self;

    fn not(self) -> Self::Output {
        match self {
            FilterOpResult::None => FilterOpResult::Some,
            FilterOpResult::Some => FilterOpResult::None,
            FilterOpResult::Unknown => FilterOpResult::Unknown,
        }
    }
}

pub type FilterOpResults = Vec<FilterOpResult>;
