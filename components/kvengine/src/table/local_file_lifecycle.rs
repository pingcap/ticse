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

//! Process-local ownership of files that readers may reopen or writers publish.
//! All GC workers sharing a directory must use this registry. Independent
//! processes must have exclusive directory ownership; leases are not persisted.

use std::{
    collections::hash_map::DefaultHasher,
    fs::{self, Metadata},
    hash::{Hash, Hasher},
    io,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

use collections::HashMap;

// Stripe the registry to reduce contention between file owners and GC.
// 64 is an initial heuristic balancing contention and per-bucket overhead;
// workload measurements are still needed to tune it. Correctness only requires
// a nonzero count, independent of the number of TiKV Regions.
const SHARDS: usize = 64;
type Owners = Mutex<HashMap<PathBuf, usize>>;

fn owners(path: &Path) -> &'static Owners {
    static OWNERS: OnceLock<[Owners; SHARDS]> = OnceLock::new();
    let mut hash = DefaultHasher::new();
    path.hash(&mut hash);
    &OWNERS.get_or_init(|| std::array::from_fn(|_| Mutex::default()))
        [hash.finish() as usize % SHARDS]
}

fn identity(path: &Path) -> io::Result<PathBuf> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "local file path has no filename",
        )
    })?;
    // Resolve directory aliases before creation; the file need not exist yet.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent.canonicalize()?.join(name))
}

/// Keeps a physical file out of GC while an operation or reader can use it.
/// Acquire before creating/opening the file and retain through publication and
/// transfer to its reader. Cloning a reader's Arc keeps its lease alive.
#[derive(Debug)]
pub struct LocalFileLease {
    path: PathBuf,
}

impl LocalFileLease {
    /// Registers ownership before opening or creating a file.
    pub fn acquire(path: &Path) -> io::Result<Self> {
        let path = identity(path)?;
        *owners(&path)
            .lock()
            .unwrap()
            .entry(path.clone())
            .or_default() += 1;
        Ok(Self { path })
    }
}

impl Drop for LocalFileLease {
    fn drop(&mut self) {
        let mut owners = owners(&self.path).lock().unwrap();
        let count = owners.get_mut(&self.path).unwrap();
        *count -= 1;
        if *count == 0 {
            owners.remove(&self.path);
        }
    }
}

/// Removes an unused, eligible file while excluding new leases through unlink.
/// The age check runs under the same lock to avoid deleting a newly published
/// replacement using stale metadata. `before_remove` may evict FDs, but must
/// not acquire or drop leases. Owning object caches must be released
/// beforehand. Returns false for a referenced or ineligible file; IO errors are
/// propagated. Cache eviction and corruption invalidation have separate
/// semantics from GC.
pub fn remove_if_unused(
    path: &Path,
    eligible: impl FnOnce(&Metadata) -> bool,
    before_remove: impl FnOnce(),
) -> io::Result<bool> {
    let key = identity(path)?;
    let owners = owners(&key).lock().unwrap();
    if owners.contains_key(&key) || !eligible(&fs::metadata(path)?) {
        return Ok(false);
    }
    before_remove();
    fs::remove_file(path)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_leases_cover_creation_and_multiple_owners() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.tmp");
        let writer = LocalFileLease::acquire(&path).unwrap();
        fs::write(&path, b"data").unwrap();
        let reader = LocalFileLease::acquire(&path).unwrap();
        drop(writer);
        assert!(!remove_if_unused(&path, |_| true, || {}).unwrap());
        assert_eq!(fs::read(&path).unwrap(), b"data");
        drop(reader);
        assert!(!remove_if_unused(&path, |_| false, || {}).unwrap());
        assert!(remove_if_unused(&path, |_| true, || {}).unwrap());
    }

    #[test]
    fn test_full_file_and_metadata_have_independent_lifetimes() {
        let dir = tempfile::tempdir().unwrap();
        let full = dir.path().join("1.sst");
        let meta = dir.path().join("1.sst.meta");
        fs::write(&full, b"full").unwrap();
        fs::write(&meta, b"meta").unwrap();
        let reader = LocalFileLease::acquire(&meta).unwrap();
        assert!(remove_if_unused(&full, |_| true, || {}).unwrap());
        assert!(!remove_if_unused(&meta, |_| true, || {}).unwrap());
        drop(reader);
        assert!(remove_if_unused(&meta, |_| true, || {}).unwrap());
    }

    #[test]
    fn test_directory_alias_shares_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(dir.path(), &alias).unwrap();
        let path = dir.path().join("file.sst");
        fs::write(&path, b"data").unwrap();
        let lease = LocalFileLease::acquire(&alias.join("file.sst")).unwrap();
        assert!(!remove_if_unused(&path, |_| true, || {}).unwrap());
        drop(lease);
        assert!(remove_if_unused(&path, |_| true, || {}).unwrap());
    }
}
