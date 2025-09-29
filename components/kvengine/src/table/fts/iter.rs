// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::Result;

/// Iterator trait for iterating over sorted primary keys for **FTS files**.
pub trait OrderedPkIterator {
    /// Returns the next (pk_bytes, version, is_deleted) tuple.
    /// For int PKs, i64 pk **in memory comparable form** is returned.
    /// For common PKs, pk in bytes is returned.
    /// None is returned when the iteration is finished.
    #[allow(async_fn_in_trait)]
    async fn next(&mut self) -> Result<Option<(&[u8], u64, u8)>>;
}

pub trait PkType {
    const IS_INT: bool;
    const NAME: &'static str = if Self::IS_INT { "int" } else { "common" };
}

pub struct IntPk;

pub struct CommonPk;

impl PkType for IntPk {
    const IS_INT: bool = true;
}

impl PkType for CommonPk {
    const IS_INT: bool = false;
}

/// (super) visibility to restrict the usage within this module. It should be
/// only used by dedicated_file and packed_file modules. It should not be used
/// by other modules.
pub(super) trait PkAt<Pk: PkType> {
    fn raw_pk_at(&self, i: usize) -> Result<&[u8]>;
}

/// Find whether there is a newer version of a specified PK.
///
/// We suppose PKs and versions are ordered in the following way and accessed
/// through a xxx_at() fn:
///
/// N:       4
/// PK:      [1, 1, 3,   7] (ascending order)
/// Version: [3, 1, 100, 2] (newer version comes first for the same PK)
///
/// Internally, we treat it as a globally sorted sequence of (PK, !version)
/// tuples: (1, !3), (1, !1), (3, !100), (7, !2)
/// and then we perform a binary search to find the first position
/// where (PK, !version) >= (target_pk, !target_max_version).
///
/// Returns true, if the `target_pk` is found and it has a version that is newer
/// than `target_version` and not newer than `target_max_version`.
///
/// (super) visibility to restrict the usage within this module. It should be
/// only used by dedicated_file and packed_file modules. It should not be used
/// by other modules.
pub(super) fn has_newer_version<PK: Ord>(
    target_pk: PK,
    target_version: u64,
    target_max_version: u64,

    n: usize,
    version_at: impl Fn(usize) -> Result<u64>,
    pk_at: impl Fn(usize) -> Result<PK>,
) -> Result<bool> {
    use std::cmp::Ordering;
    // Find the first position `pos` such that:
    // `pk_at(pos) >= target_pk` AND `version_at(pos) <= target_max_version`.
    let pos = crate::table::try_search::<anyhow::Error>(n, |i| match pk_at(i)?.cmp(&target_pk) {
        Ordering::Less => Ok(false),
        Ordering::Greater => Ok(true),
        Ordering::Equal => Ok(version_at(i)? <= target_max_version),
    })?;
    if pos >= n {
        return Ok(false);
    }

    let pk = pk_at(pos)?;
    if pk == target_pk {
        let version = version_at(pos)?;
        // We already know version <= target_max_version from the search.
        // We just need to check if version > target_version.
        if version > target_version {
            return Ok(true);
        }
    }

    Ok(false)
}

#[test]
fn test_has_newer_version() {
    // Test data: PK: [1, 1, 3, 7], Version: [3, 1, 100, 2]
    // This represents: (1,3), (1,1), (3,100), (7,2)
    let pk_data = [1u64, 1, 3, 7];
    let versions = [3u64, 1, 100, 2];

    let version_at = |i: usize| -> Result<u64> { Ok(versions[i]) };
    let pk_at = |i: usize| -> Result<u64> { Ok(pk_data[i]) };

    // PK=1, version=0, max_version=5 -> should find (1,v3) and (1,v1)
    assert!(has_newer_version(1u64, 0, 5, pk_data.len(), version_at, pk_at).unwrap());

    // PK=1, version=1, max_version=5 -> should find (1,v3)
    assert!(has_newer_version(1u64, 1, 5, pk_data.len(), version_at, pk_at).unwrap());

    // PK=1, version=2, max_version=5 -> should find (1,v3)
    assert!(has_newer_version(1u64, 2, 5, pk_data.len(), version_at, pk_at).unwrap());

    // PK=1, version=3, max_version=5 -> no version > 3
    assert!(!has_newer_version(1u64, 3, 5, pk_data.len(), version_at, pk_at).unwrap());

    // PK=1, version=10, max_version=150 -> no version > 10
    assert!(!has_newer_version(1u64, 10, 150, pk_data.len(), version_at, pk_at).unwrap());

    // PK=1, version=0, max_version=2 -> should find (1,v3)
    assert!(has_newer_version(1u64, 0, 2, pk_data.len(), version_at, pk_at).unwrap());

    // PK=2, not exists
    assert!(!has_newer_version(2u64, 0, 1000, pk_data.len(), version_at, pk_at).unwrap());

    // PK=3, version=50, max_version=150 -> should find (3,100)
    assert!(has_newer_version(3u64, 50, 150, pk_data.len(), version_at, pk_at).unwrap());

    // PK=3, version=50, max_version=100 -> should find (3,100)
    assert!(has_newer_version(3u64, 50, 100, pk_data.len(), version_at, pk_at).unwrap());

    // PK=3, version=1, max_version=50 -> (3,100) is newer than
    // 1 but exceeds max_version
    assert!(!has_newer_version(3u64, 1, 50, pk_data.len(), version_at, pk_at).unwrap());

    // PK=7, version=1, max_version=3 -> should find (7,2)
    assert!(has_newer_version(7u64, 1, 3, pk_data.len(), version_at, pk_at).unwrap());

    // PK=999, not exists
    assert!(!has_newer_version(999u64, 0, 1000, pk_data.len(), version_at, pk_at).unwrap());

    // Edge case: empty data
    assert!(!has_newer_version(1u64, 0, 1000, 0, version_at, pk_at).unwrap());

    // Edge case: exact version match with max_version
    assert!(!has_newer_version(1u64, 3, 3, pk_data.len(), version_at, pk_at).unwrap());
    assert!(has_newer_version(1u64, 2, 3, pk_data.len(), version_at, pk_at).unwrap());
}
