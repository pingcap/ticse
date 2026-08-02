// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact prepared-statement inventory emitted by Sysbench 1.0.20.

use super::schema::SysbenchTable;

pub(crate) const SYSBENCH_STATEMENT_KIND_COUNT: usize = 11;
#[cfg(test)]
pub(crate) const SYSBENCH_PREPARED_TEMPLATE_COUNT: usize =
    SYSBENCH_STATEMENT_KIND_COUNT * super::schema::SYSBENCH_TABLE_COUNT;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum SysbenchStatementKind {
    PointSelect,
    SimpleRange,
    SumRange,
    OrderRange,
    DistinctRange,
    IndexUpdate,
    NonIndexUpdate,
    Delete,
    Insert,
    RandomPoints,
    RandomRanges,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SysbenchParameterType {
    SignedInt,
    Text { max_bytes: u64 },
}

impl SysbenchStatementKind {
    pub(crate) const ALL: [Self; SYSBENCH_STATEMENT_KIND_COUNT] = [
        Self::PointSelect,
        Self::SimpleRange,
        Self::SumRange,
        Self::OrderRange,
        Self::DistinctRange,
        Self::IndexUpdate,
        Self::NonIndexUpdate,
        Self::Delete,
        Self::Insert,
        Self::RandomPoints,
        Self::RandomRanges,
    ];

    pub(crate) const fn parameter_count(self) -> usize {
        match self {
            Self::PointSelect | Self::IndexUpdate | Self::Delete => 1,
            Self::SimpleRange
            | Self::SumRange
            | Self::OrderRange
            | Self::DistinctRange
            | Self::NonIndexUpdate => 2,
            Self::Insert => 4,
            Self::RandomPoints => 10,
            Self::RandomRanges => 20,
        }
    }

    pub(crate) fn parameter_type(self, index: usize) -> Option<SysbenchParameterType> {
        use SysbenchParameterType::{SignedInt, Text};
        let parameter = match self {
            Self::NonIndexUpdate if index == 0 => Text { max_bytes: 120 },
            Self::Insert if index == 2 => Text { max_bytes: 120 },
            Self::Insert if index == 3 => Text { max_bytes: 60 },
            _ if index < self.parameter_count() => SignedInt,
            _ => return None,
        };
        Some(parameter)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct SysbenchStatementId {
    table: SysbenchTable,
    kind: SysbenchStatementKind,
}

impl SysbenchStatementId {
    pub(crate) const fn new(table: SysbenchTable, kind: SysbenchStatementKind) -> Self {
        Self { table, kind }
    }

    pub(crate) const fn table(self) -> SysbenchTable {
        self.table
    }

    pub(crate) const fn kind(self) -> SysbenchStatementKind {
        self.kind
    }

    pub(crate) const fn parameter_count(self) -> usize {
        self.kind.parameter_count()
    }

    pub(crate) fn all() -> impl Iterator<Item = Self> {
        SysbenchTable::all().flat_map(|table| {
            SysbenchStatementKind::ALL
                .iter()
                .copied()
                .map(move |kind| Self::new(table, kind))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn inventory_is_complete_unique_and_bounded() {
        let inventory = SysbenchStatementId::all().collect::<Vec<_>>();
        assert_eq!(inventory.len(), SYSBENCH_PREPARED_TEMPLATE_COUNT);
        assert_eq!(
            inventory.iter().copied().collect::<BTreeSet<_>>().len(),
            SYSBENCH_PREPARED_TEMPLATE_COUNT
        );
        assert_eq!(
            inventory
                .iter()
                .map(|statement| statement.parameter_count())
                .max(),
            Some(20)
        );
        for statement in inventory {
            assert_eq!(
                (0..statement.parameter_count())
                    .filter_map(|index| statement.kind().parameter_type(index))
                    .count(),
                statement.parameter_count()
            );
        }
    }
}
