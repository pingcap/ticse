// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::{HashMap, hash_map::Entry},
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicI32, AtomicU64, Ordering},
};

use fail::fail_point;
pub use kvproto::disk_usage::DiskUsage;

// The following variables are used to store the disk capacity, used size, and
// available size.
static DISK_CAPACITY: AtomicU64 = AtomicU64::new(0);
static DISK_USED_SIZE: AtomicU64 = AtomicU64::new(0);
static DISK_AVAILABLE_SIZE: AtomicU64 = AtomicU64::new(0);

#[inline]
pub fn set_disk_capacity(v: u64) {
    DISK_CAPACITY.store(v, Ordering::Release)
}

#[inline]
pub fn get_disk_capacity() -> u64 {
    DISK_CAPACITY.load(Ordering::Acquire)
}

#[inline]
pub fn set_disk_used_size(v: u64) {
    DISK_USED_SIZE.store(v, Ordering::Release)
}

#[inline]
pub fn get_disk_used_size() -> u64 {
    DISK_USED_SIZE.load(Ordering::Acquire)
}

#[inline]
pub fn set_disk_available_size(v: u64) {
    DISK_AVAILABLE_SIZE.store(v, Ordering::Release)
}

#[inline]
pub fn get_disk_available_size() -> u64 {
    DISK_AVAILABLE_SIZE.load(Ordering::Acquire)
}

// DISK_RESERVED_SPACE means if left space is less than this, tikv will
// turn to maintenance mode. There are another 2 value derived from this,
// 50% for a migration only mode and 20% for disk space holder size.
// Percent is not configurable, But if you want to change, please make sure
// the percent in both the init fs and store monitor are keep the same.
static DISK_RESERVED_SPACE: AtomicU64 = AtomicU64::new(0);
static RAFT_DISK_RESERVED_SPACE: AtomicU64 = AtomicU64::new(0);
static DISK_STATUS: AtomicI32 = AtomicI32::new(0);

pub fn set_disk_reserved_space(v: u64) {
    DISK_RESERVED_SPACE.store(v, Ordering::Release)
}

pub fn get_disk_reserved_space() -> u64 {
    DISK_RESERVED_SPACE.load(Ordering::Acquire)
}

pub fn set_raft_disk_reserved_space(v: u64) {
    RAFT_DISK_RESERVED_SPACE.store(v, Ordering::Release)
}

pub fn get_raft_disk_reserved_space() -> u64 {
    RAFT_DISK_RESERVED_SPACE.load(Ordering::Acquire)
}

pub fn set_disk_status(status: DiskUsage) {
    let v = match status {
        DiskUsage::Normal => 0,
        DiskUsage::AlmostFull => 1,
        DiskUsage::AlreadyFull => 2,
    };
    DISK_STATUS.store(v, Ordering::Release);
}

pub fn get_disk_status(_store_id: u64) -> DiskUsage {
    fail_point!("disk_almost_full_peer_1", _store_id == 1, |_| {
        DiskUsage::AlmostFull
    });
    fail_point!("disk_almost_full_peer_2", _store_id == 2, |_| {
        DiskUsage::AlmostFull
    });
    fail_point!("disk_almost_full_peer_3", _store_id == 3, |_| {
        DiskUsage::AlmostFull
    });
    fail_point!("disk_almost_full_peer_4", _store_id == 4, |_| {
        DiskUsage::AlmostFull
    });
    fail_point!("disk_almost_full_peer_5", _store_id == 5, |_| {
        DiskUsage::AlmostFull
    });
    fail_point!("disk_already_full_peer_1", _store_id == 1, |_| {
        DiskUsage::AlreadyFull
    });
    fail_point!("disk_already_full_peer_2", _store_id == 2, |_| {
        DiskUsage::AlreadyFull
    });
    fail_point!("disk_already_full_peer_3", _store_id == 3, |_| {
        DiskUsage::AlreadyFull
    });
    fail_point!("disk_already_full_peer_4", _store_id == 4, |_| {
        DiskUsage::AlreadyFull
    });
    fail_point!("disk_already_full_peer_5", _store_id == 5, |_| {
        DiskUsage::AlreadyFull
    });

    let s = DISK_STATUS.load(Ordering::Acquire);
    match s {
        0 => DiskUsage::Normal,
        1 => DiskUsage::AlmostFull,
        2 => DiskUsage::AlreadyFull,
        _ => panic!("Disk Status Value not meet expectations"),
    }
}

pub fn get_capacity(dir: impl AsRef<Path>) -> io::Result<u64> {
    fs2::total_space(dir)
}

/// Returns total and effective available disk space in bytes.
pub fn get_disks_stats(dirs: &[PathBuf]) -> io::Result<(u64, u64)> {
    get_disks_stats_with_observer(dirs, |_, _, _| {})
}

/// Also reports each device's first directory index, capacity and available
/// bytes, before adjusting for shared devices or uneven free space. No samples
/// are published if any directory cannot be inspected.
pub fn get_disks_stats_with_observer(
    dirs: &[PathBuf],
    mut observe: impl FnMut(usize, u64, u64),
) -> io::Result<(u64, u64)> {
    fail_point!("mock_disk_space_stats", |stats| {
        let stats = stats.unwrap();
        let values = stats.split(',').collect::<Vec<_>>();
        Ok((
            values[0].parse::<u64>().unwrap(),
            values[1].parse::<u64>().unwrap(),
        ))
    });
    struct Device {
        first_dir: usize,
        dir_count: u64,
        stats: fs2::FsStats,
    }
    let mut devices = HashMap::new();
    for (index, dir) in dirs.iter().enumerate() {
        match devices.entry(dir.metadata()?.dev()) {
            Entry::Vacant(entry) => {
                entry.insert(Device {
                    first_dir: index,
                    dir_count: 1,
                    stats: fs2::statvfs(dir)?,
                });
            }
            Entry::Occupied(mut entry) => entry.get_mut().dir_count += 1,
        }
    }

    // Hash placement gives each directory an equal share of future writes.
    let mut total = 0;
    let mut min_per_dir = u64::MAX;
    for device in devices.into_values() {
        let capacity = device.stats.total_space();
        let available = device.stats.available_space();
        observe(device.first_dir, capacity, available);
        total += capacity;
        min_per_dir = min_per_dir.min(available / device.dir_count);
    }
    Ok((total, min_per_dir * dirs.len() as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disk_stats_report_each_device_once_before_sharing_space() {
        let dir = tempfile::tempdir().unwrap();
        let child = dir.path().join("child");
        std::fs::create_dir(&child).unwrap();
        let mut dirs = vec![dir.path().to_owned(), child, PathBuf::from("/dev")];
        let mut samples = Vec::new();
        let (capacity, available) = get_disks_stats_with_observer(&dirs, |index, cap, avail| {
            samples.push((index, cap, avail));
        })
        .unwrap();
        samples.sort_unstable();
        let [(first, cap1, avail1), (second, cap2, avail2)] = samples[..] else {
            panic!("expected two devices, got {:?}", samples);
        };
        assert_eq!((first, second), (0, 2));
        assert_eq!(capacity, cap1 + cap2);
        assert_eq!(available, (avail1 / 2).min(avail2) * 3);

        dirs.push(dir.path().join("missing"));
        get_disks_stats_with_observer(&dirs, |_, _, _| panic!("partial sample")).unwrap_err();
    }
}
