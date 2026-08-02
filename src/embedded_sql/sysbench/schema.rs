// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Fixed object identities for the Table Group Sysbench profile.

use std::{convert::TryFrom, fmt};

use crate::embedded_sql::tpcc::schema::{
    ColumnTemplate, PrimaryHandleTemplate, SecondaryIndexTemplate, TableSchema,
};

pub(crate) const SYSBENCH_DATABASE_NAME: &str = "sbtest";
pub(crate) const SYSBENCH_TABLE_COUNT: usize = 32;
pub(crate) const SYSBENCH_COLUMN_COUNT_PER_TABLE: usize = 4;
pub(crate) const SYSBENCH_SECONDARY_INDEX_COUNT_PER_TABLE: usize = 1;

const TABLE_NAMES: [&str; SYSBENCH_TABLE_COUNT] = [
    "sbtest1", "sbtest2", "sbtest3", "sbtest4", "sbtest5", "sbtest6", "sbtest7", "sbtest8",
    "sbtest9", "sbtest10", "sbtest11", "sbtest12", "sbtest13", "sbtest14", "sbtest15", "sbtest16",
    "sbtest17", "sbtest18", "sbtest19", "sbtest20", "sbtest21", "sbtest22", "sbtest23", "sbtest24",
    "sbtest25", "sbtest26", "sbtest27", "sbtest28", "sbtest29", "sbtest30", "sbtest31", "sbtest32",
];

const SECONDARY_INDEX_NAMES: [&str; SYSBENCH_TABLE_COUNT] = [
    "k_1", "k_2", "k_3", "k_4", "k_5", "k_6", "k_7", "k_8", "k_9", "k_10", "k_11", "k_12", "k_13",
    "k_14", "k_15", "k_16", "k_17", "k_18", "k_19", "k_20", "k_21", "k_22", "k_23", "k_24", "k_25",
    "k_26", "k_27", "k_28", "k_29", "k_30", "k_31", "k_32",
];

const SYSBENCH_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("id", false),
    ColumnTemplate::int("k", false),
    ColumnTemplate::char("c", 120, false),
    ColumnTemplate::char("pad", 60, false),
];
const SYSBENCH_LOAD_COLUMNS: &[&str] = &["id", "k", "c", "pad"];

macro_rules! sysbench_schema {
    ($table:literal, $index:literal) => {
        TableSchema::new(
            SYSBENCH_DATABASE_NAME,
            $table,
            SYSBENCH_COLUMNS,
            PrimaryHandleTemplate::Clustered(&[1]),
            &[SecondaryIndexTemplate {
                name: $index,
                columns: &[2],
                unique: false,
            }],
            SYSBENCH_LOAD_COLUMNS,
        )
    };
}

pub(crate) const SYSBENCH_TABLES: &[TableSchema; SYSBENCH_TABLE_COUNT] = &[
    sysbench_schema!("sbtest1", "k_1"),
    sysbench_schema!("sbtest2", "k_2"),
    sysbench_schema!("sbtest3", "k_3"),
    sysbench_schema!("sbtest4", "k_4"),
    sysbench_schema!("sbtest5", "k_5"),
    sysbench_schema!("sbtest6", "k_6"),
    sysbench_schema!("sbtest7", "k_7"),
    sysbench_schema!("sbtest8", "k_8"),
    sysbench_schema!("sbtest9", "k_9"),
    sysbench_schema!("sbtest10", "k_10"),
    sysbench_schema!("sbtest11", "k_11"),
    sysbench_schema!("sbtest12", "k_12"),
    sysbench_schema!("sbtest13", "k_13"),
    sysbench_schema!("sbtest14", "k_14"),
    sysbench_schema!("sbtest15", "k_15"),
    sysbench_schema!("sbtest16", "k_16"),
    sysbench_schema!("sbtest17", "k_17"),
    sysbench_schema!("sbtest18", "k_18"),
    sysbench_schema!("sbtest19", "k_19"),
    sysbench_schema!("sbtest20", "k_20"),
    sysbench_schema!("sbtest21", "k_21"),
    sysbench_schema!("sbtest22", "k_22"),
    sysbench_schema!("sbtest23", "k_23"),
    sysbench_schema!("sbtest24", "k_24"),
    sysbench_schema!("sbtest25", "k_25"),
    sysbench_schema!("sbtest26", "k_26"),
    sysbench_schema!("sbtest27", "k_27"),
    sysbench_schema!("sbtest28", "k_28"),
    sysbench_schema!("sbtest29", "k_29"),
    sysbench_schema!("sbtest30", "k_30"),
    sysbench_schema!("sbtest31", "k_31"),
    sysbench_schema!("sbtest32", "k_32"),
];

pub(crate) fn table_schema(name: &str) -> Option<&'static TableSchema> {
    SYSBENCH_TABLES.iter().find(|table| table.name == name)
}

/// One fixed Sysbench table and its corresponding Table Group fragment.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct SysbenchTable(u8);

impl SysbenchTable {
    pub(crate) const MIN_NUMBER: u8 = 1;
    pub(crate) const MAX_NUMBER: u8 = SYSBENCH_TABLE_COUNT as u8;

    pub(crate) fn new(number: u8) -> Option<Self> {
        (Self::MIN_NUMBER..=Self::MAX_NUMBER)
            .contains(&number)
            .then_some(Self(number))
    }

    pub(crate) fn from_name(name: &str) -> Option<Self> {
        let suffix = name.strip_prefix("sbtest")?;
        let number = suffix.parse().ok()?;
        let table = Self::new(number)?;
        (table.name() == name).then_some(table)
    }

    pub(crate) const fn number(self) -> u8 {
        self.0
    }

    pub(crate) const fn fragment_id(self) -> u32 {
        (self.0 - 1) as u32
    }

    pub(crate) fn name(self) -> &'static str {
        TABLE_NAMES[usize::from(self.0 - 1)]
    }

    pub(crate) fn secondary_index_name(self) -> &'static str {
        SECONDARY_INDEX_NAMES[usize::from(self.0 - 1)]
    }

    pub(crate) fn all() -> impl ExactSizeIterator<Item = Self> {
        (Self::MIN_NUMBER..=Self::MAX_NUMBER).map(Self)
    }
}

impl TryFrom<u8> for SysbenchTable {
    type Error = ();

    fn try_from(number: u8) -> Result<Self, Self::Error> {
        Self::new(number).ok_or(())
    }
}

impl fmt::Debug for SysbenchTable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SysbenchTable")
            .field(&self.number())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn thirty_two_tables_map_one_to_one_onto_fragments() {
        let tables = SysbenchTable::all().collect::<Vec<_>>();
        assert_eq!(tables.len(), SYSBENCH_TABLE_COUNT);
        assert_eq!(
            tables
                .iter()
                .map(|table| table.name())
                .collect::<BTreeSet<_>>()
                .len(),
            SYSBENCH_TABLE_COUNT
        );
        assert_eq!(
            tables
                .iter()
                .map(|table| table.secondary_index_name())
                .collect::<BTreeSet<_>>()
                .len(),
            SYSBENCH_TABLE_COUNT
        );
        assert_eq!(
            tables
                .iter()
                .map(|table| table.fragment_id())
                .collect::<Vec<_>>(),
            (0..SYSBENCH_TABLE_COUNT as u32).collect::<Vec<_>>()
        );
        for table in tables {
            assert_eq!(SysbenchTable::from_name(table.name()), Some(table));
            let schema = table_schema(table.name()).unwrap();
            assert_eq!(schema.database_name, SYSBENCH_DATABASE_NAME);
            assert_eq!(schema.columns.len(), SYSBENCH_COLUMN_COUNT_PER_TABLE);
            assert_eq!(
                schema.secondary_indexes.len(),
                SYSBENCH_SECONDARY_INDEX_COUNT_PER_TABLE
            );
            assert_eq!(
                schema.secondary_indexes[0].name,
                table.secondary_index_name()
            );
        }
    }

    #[test]
    fn malformed_and_out_of_range_table_names_are_rejected() {
        for name in [
            "", "sbtest", "sbtest0", "sbtest01", "sbtest33", "SBTEST1", "sbtest1x",
        ] {
            assert_eq!(SysbenchTable::from_name(name), None, "{name}");
        }
    }
}
