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

//! Provider-neutral cloud I/O capacity facts.
//!
//! Providers must leave unavailable dimensions as `None`. In particular, an
//! implementation must not infer IOPS from throughput or use burst ceilings as
//! sustained capacity.

use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;

use crate::Result;

/// Bounds each provider query stage below the observer's overall round timeout.
/// Capacity and modification stages each get a budget, so a stalled optional
/// query can return an issue without discarding an already fetched capacity.
pub const CAPACITY_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalDeviceRole {
    Data,
    Raft,
    DataAndRaft,
}

/// Whether a volume is a provider-managed cloud block device.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolumeStorageKind {
    CloudBlock,
    Local,
    Unknown,
}

impl VolumeStorageKind {
    /// Returns the stable metric label for this storage kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CloudBlock => "cloud_block",
            Self::Local => "local",
            Self::Unknown => "unknown",
        }
    }
}

impl LocalDeviceRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::Raft => "raft",
            Self::DataAndRaft => "data_and_raft",
        }
    }

    /// Combines roles that resolve to the same physical device.
    pub fn merge(self, other: Self) -> Self {
        if self == other {
            self
        } else {
            Self::DataAndRaft
        }
    }
}

/// One configured local path resolved to its backing kernel block device.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalDevice {
    pub path: PathBuf,
    pub role: LocalDeviceRole,
    pub st_dev: u64,
    /// Whole-disk device number used to deduplicate partitions. `st_dev` keeps
    /// the original filesystem device number.
    pub disk_dev: u64,
    pub serial: Option<String>,
    /// Kernel name of the whole disk, not a partition name.
    pub kernel_device: Option<String>,
    /// Local lookup diagnostics, carried to the observer's single mapping WARN.
    pub identity_error: Option<String>,
}

impl LocalDevice {
    /// Adds local lookup context to a provider mapping failure without logging
    /// a second warning at the device-resolution layer.
    pub fn mapping_issue(&self, reason: &str) -> CapacityProbeIssue {
        CapacityProbeIssue::DeviceMapping(format!(
            "{reason}; path={:?}, role={}, major={}, minor={}, kernel_device={:?}, diagnostics={}",
            self.path,
            self.role.as_str(),
            libc::major(self.st_dev as libc::dev_t),
            libc::minor(self.st_dev as libc::dev_t),
            self.kernel_device,
            self.identity_error.as_deref().unwrap_or("none"),
        ))
    }
}

/// Resolves a local path through `st_dev` and Linux sysfs.
pub fn discover_local_device(path: &Path, role: LocalDeviceRole) -> Result<LocalDevice> {
    let metadata = fs::metadata(path)?;
    let st_dev = metadata.dev();
    let major = libc::major(st_dev as libc::dev_t) as u64;
    let minor = libc::minor(st_dev as libc::dev_t) as u64;
    discover_local_device_from_sysfs(
        path,
        role,
        st_dev,
        major,
        minor,
        Path::new("/sys/dev/block"),
    )
}

fn discover_local_device_from_sysfs(
    path: &Path,
    role: LocalDeviceRole,
    st_dev: u64,
    major: u64,
    minor: u64,
    sysfs_block_root: &Path,
) -> Result<LocalDevice> {
    let block_path = sysfs_block_root.join(format!("{major}:{minor}"));
    let mut identity_error = None;
    let mut disk_path = match fs::canonicalize(&block_path) {
        Ok(path) => Some(path),
        Err(error) => {
            identity_error = Some(format!(
                "stage=sysfs_resolve, attempted={block_path:?}: {error:?}"
            ));
            None
        }
    };
    let mut disk_dev = st_dev;
    if let Some(disk) = disk_path.as_mut() {
        // Only a kernel-declared partition has a single authoritative parent.
        // Do not walk through device-mapper/RAID slaves or infer from names.
        if disk.join("partition").try_exists()? {
            disk.pop();
            let dev = fs::read_to_string(disk.join("dev"))?;
            let invalid_dev =
                || io::Error::new(io::ErrorKind::InvalidData, "invalid disk device number");
            let (major, minor) = dev.trim().split_once(':').ok_or_else(invalid_dev)?;
            let major = major.parse::<u32>().map_err(|_| invalid_dev())?;
            let minor = minor.parse::<u32>().map_err(|_| invalid_dev())?;
            disk_dev = libc::makedev(major as _, minor as _) as u64;
        }
    }
    let kernel_device = disk_path.as_ref().and_then(|path| {
        path.file_name()
            .map(|name| name.to_string_lossy().into_owned())
    });
    let serial = disk_path
        .as_ref()
        .and_then(|disk| match read_device_serial(disk) {
            Ok(serial) => Some(serial),
            Err(error) => {
                identity_error = Some(error);
                None
            }
        });
    Ok(LocalDevice {
        path: path.to_owned(),
        role,
        st_dev,
        disk_dev,
        serial,
        kernel_device,
        identity_error,
    })
}

fn read_device_serial(disk: &Path) -> std::result::Result<String, String> {
    let primary = disk.join("device/serial");
    let fallback = disk.join("serial");
    read_sysfs_value(&primary).or_else(|first| {
        read_sysfs_value(&fallback).map_err(|second| {
            format!("stage=serial_read, attempted={primary:?}: {first:?}; attempted={fallback:?}: {second:?}")
        })
    })
}

fn read_sysfs_value(path: &Path) -> io::Result<String> {
    let value = fs::read_to_string(path)?.trim().to_owned();
    if value.is_empty() {
        Err(io::Error::new(io::ErrorKind::InvalidData, "empty serial"))
    } else {
        Ok(value)
    }
}

/// Capacity reported for aggregate, read, and write directions.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IoDimension {
    pub aggregate: Option<u64>,
    pub read: Option<u64>,
    pub write: Option<u64>,
}

/// Bandwidth and operation-rate capacity for one resource and tier.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IoCapacity {
    pub bytes_per_sec: IoDimension,
    pub iops: IoDimension,
}

/// Provider-reported state of a volume specification change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapacityModificationState {
    Modifying,
    Optimizing,
    Completed,
    Failed,
}

impl CapacityModificationState {
    /// Returns whether the provider still considers the capacity change active.
    pub fn in_progress(self) -> bool {
        matches!(self, Self::Modifying | Self::Optimizing)
    }

    /// Returns the stable metric label for this lifecycle state.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Modifying => "modifying",
            Self::Optimizing => "optimizing",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// Provider-reported details of a volume specification change.
///
/// AWS exposes both endpoints of a change, while Aliyun currently exposes
/// only that an asynchronous disk-spec task is in progress. Keeping those
/// cases distinct prevents consumers from claiming capacity values the
/// provider did not report.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CapacityModification {
    WithCapacities {
        state: CapacityModificationState,
        original: IoCapacity,
        target: IoCapacity,
    },
    StateOnly {
        state: CapacityModificationState,
    },
}

impl CapacityModification {
    /// Returns the provider-reported lifecycle state.
    pub fn state(&self) -> CapacityModificationState {
        match self {
            Self::WithCapacities { state, .. } | Self::StateOnly { state } => *state,
        }
    }
}

/// Capacity and device identity facts for one provider volume.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeCapacity {
    pub st_dev: u64,
    pub volume_id: String,
    /// Whether this is a provider-managed cloud block volume.
    pub storage_kind: VolumeStorageKind,
    pub baseline: IoCapacity,
    pub sustained: IoCapacity,
    pub burst: IoCapacity,
    pub modification: Option<CapacityModification>,
}

/// One provider observation of the resolved volumes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoCapacitySnapshot {
    pub provider: String,
    pub observed_at: SystemTime,
    pub volumes: Vec<VolumeCapacity>,
    /// Failed observation stages; mapping failures invalidate capacity
    /// publication.
    pub issues: Vec<CapacityProbeIssue>,
}

/// Mapping failures invalidate capacity; modification failures leave it usable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CapacityProbeIssue {
    DeviceMapping(String),
    Modification(String),
}

impl IoCapacitySnapshot {
    /// Capacity is publishable only when every device mapping is trustworthy.
    pub fn capacity_complete(&self) -> bool {
        !self
            .issues
            .iter()
            .any(|issue| matches!(issue, CapacityProbeIssue::DeviceMapping(_)))
    }

    /// A failed modification query means unknown, not an absence of changes.
    pub fn modifications_complete(&self) -> bool {
        !self
            .issues
            .iter()
            .any(|issue| matches!(issue, CapacityProbeIssue::Modification(_)))
    }

    pub fn modification_in_progress(&self) -> bool {
        self.volumes.iter().any(|volume| {
            volume
                .modification
                .as_ref()
                .is_some_and(|modification| modification.state().in_progress())
        })
    }
}

/// Discovers capacity facts for locally resolved devices.
#[async_trait]
pub trait IoCapacityProvider: Send + Sync {
    async fn detect(&self, devices: &[LocalDevice]) -> Result<IoCapacitySnapshot>;
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::symlink};

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn resolves_serial_and_kernel_device_from_fake_sysfs() {
        let temp = TempDir::new().unwrap();
        let target = temp.path().join("nvme0n1");
        fs::create_dir_all(target.join("device")).unwrap();
        fs::write(target.join("device/serial"), "vol0123\n").unwrap();
        symlink(&target, temp.path().join("8:1")).unwrap();

        let device = discover_local_device_from_sysfs(
            Path::new("/data"),
            LocalDeviceRole::Data,
            99,
            8,
            1,
            temp.path(),
        )
        .unwrap();

        assert_eq!(device.serial.as_deref(), Some("vol0123"));
        assert_eq!(device.kernel_device.as_deref(), Some("nvme0n1"));
        assert_eq!(device.st_dev, 99);
        assert_eq!(device.disk_dev, 99);
        assert!(device.identity_error.is_none());
    }

    #[test]
    fn partitions_resolve_to_parent_disk_for_nvme_and_virtio() {
        let temp = TempDir::new().unwrap();
        let sysfs_root = temp.path().join("sys");
        let block_root = sysfs_root.join("dev/block");
        fs::create_dir_all(&block_root).unwrap();
        for (major, name, serial_path) in [(259, "nvme0n1", "device/serial"), (8, "vdb", "serial")]
        {
            let disk = sysfs_root.join("devices").join(name);
            fs::create_dir_all(disk.join("device")).unwrap();
            fs::write(disk.join(serial_path), "disk-serial\n").unwrap();
            fs::write(disk.join("dev"), format!("{major}:0\n")).unwrap();
            symlink(&disk, block_root.join(format!("{major}:0"))).unwrap();
            for minor in 1..=2 {
                let partition = disk.join(format!("{name}p{minor}"));
                fs::create_dir(&partition).unwrap();
                fs::write(partition.join("partition"), minor.to_string()).unwrap();
                symlink(&partition, block_root.join(format!("{major}:{minor}"))).unwrap();
            }
            for minor in 0..=2 {
                let st_dev = libc::makedev(major as _, minor as _) as u64;
                let device = discover_local_device_from_sysfs(
                    Path::new("/data"),
                    LocalDeviceRole::Data,
                    st_dev,
                    major,
                    minor,
                    &block_root,
                )
                .unwrap();
                assert_eq!(device.st_dev, st_dev);
                assert_eq!(device.disk_dev, libc::makedev(major as _, 0) as u64);
                assert_eq!(device.serial.as_deref(), Some("disk-serial"));
                assert_eq!(device.kernel_device.as_deref(), Some(name));
                assert!(device.identity_error.is_none());
            }
            // A partition without an authoritative parent identity must not be guessed.
            for dev in [Some("invalid"), None] {
                if let Some(dev) = dev {
                    fs::write(disk.join("dev"), dev).unwrap();
                } else {
                    fs::remove_file(disk.join("dev")).unwrap();
                }
                discover_local_device_from_sysfs(
                    Path::new("/data"),
                    LocalDeviceRole::Data,
                    99,
                    major,
                    1,
                    &block_root,
                )
                .unwrap_err();
            }
        }
    }

    #[test]
    fn unresolved_identity_preserves_diagnostics_and_fallback_success_clears_them() {
        let temp = TempDir::new().unwrap();
        let link = temp.path().join("8:1");
        let disk = temp.path().join("vdb");
        let resolve = || {
            discover_local_device_from_sysfs(
                Path::new("/data"),
                LocalDeviceRole::Data,
                libc::makedev(8, 1) as u64,
                8,
                1,
                temp.path(),
            )
            .unwrap()
        };

        let device = resolve();
        assert!(device.serial.is_none());
        let CapacityProbeIssue::DeviceMapping(message) = device.mapping_issue("unmapped") else {
            panic!("expected device mapping issue");
        };
        for context in [
            "path=\"/data\"",
            "role=data",
            "major=8",
            "minor=1",
            "kernel_device=None",
            "stage=sysfs_resolve",
        ] {
            assert!(message.contains(context), "{}", message);
        }
        assert!(message.contains(&format!("{:?}", fs::canonicalize(&link).unwrap_err())));
        assert!(message.contains(link.to_str().unwrap()));

        fs::create_dir_all(disk.join("device")).unwrap();
        symlink(&disk, &link).unwrap();
        fs::write(disk.join("device/serial"), " \n").unwrap();
        let device = resolve();
        let error = device.identity_error.unwrap();
        for context in [
            "stage=serial_read",
            "device/serial",
            "InvalidData",
            "empty serial",
            "NotFound",
        ] {
            assert!(error.contains(context), "{}", error);
        }
        assert!(error.contains(&format!(
            "{:?}",
            fs::read_to_string(disk.join("serial")).unwrap_err()
        )));
        assert_eq!(device.kernel_device.as_deref(), Some("vdb"));

        fs::write(disk.join("serial"), "disk-id\n").unwrap();
        let device = resolve();
        assert_eq!(device.serial.as_deref(), Some("disk-id"));
        assert!(device.identity_error.is_none());
    }
}
