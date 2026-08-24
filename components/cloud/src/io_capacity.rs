// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Provider-neutral cloud I/O capacity facts.
//!
//! Providers must leave unavailable dimensions as `None`. In particular, an
//! implementation must not infer IOPS from throughput or use burst ceilings as
//! sustained capacity.

use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::SystemTime,
};

use async_trait::async_trait;

use crate::Result;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalDeviceRole {
    Data,
    Raft,
    DataAndRaft,
}

/// How a volume consumes instance-level storage capacity.
///
/// Only `CloudBlock` volumes are bounded by the provider's shared block-storage
/// capacity reported in [`InstanceCapacity`]. Local and unknown devices must
/// not be combined with that ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolumeStorageKind {
    CloudBlock,
    Local,
    Unknown,
}

impl VolumeStorageKind {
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
    pub serial: Option<String>,
    pub kernel_device: Option<String>,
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
    let serial = fs::read_to_string(block_path.join("device/serial"))
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    let kernel_device = fs::canonicalize(&block_path).ok().and_then(|path| {
        path.file_name()
            .map(|name| name.to_string_lossy().into_owned())
    });
    Ok(LocalDevice {
        path: path.to_owned(),
        role,
        st_dev,
        serial,
        kernel_device,
    })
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

/// Instance-wide block-storage capacity reported by a cloud provider.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceCapacity {
    pub instance_id: String,
    pub instance_type: String,
    pub baseline: IoCapacity,
    pub sustained: IoCapacity,
    pub burst: IoCapacity,
}

/// Provider-reported state of a volume specification change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapacityModificationState {
    Modifying,
    Optimizing,
    Completed,
    Failed,
}

/// Capacity and device identity facts for one provider volume.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeCapacity {
    pub st_dev: u64,
    pub volume_id: String,
    pub volume_type: String,
    /// Whether this volume shares the instance block-storage channel.
    pub storage_kind: VolumeStorageKind,
    pub baseline: IoCapacity,
    pub sustained: IoCapacity,
    pub burst: IoCapacity,
    pub modification: Option<CapacityModificationState>,
}

/// One provider observation of the current instance and resolved volumes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoCapacitySnapshot {
    pub provider: String,
    pub observed_at: SystemTime,
    pub instance: InstanceCapacity,
    pub volumes: Vec<VolumeCapacity>,
    /// Non-fatal failures while reading optional facts.
    pub issues: Vec<CapacityProbeIssue>,
}

/// A non-fatal failure from an optional provider subprobe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapacityProbeIssue {
    pub stage: String,
    pub error: String,
}

impl CapacityProbeIssue {
    /// Creates an issue that can be logged and counted by the refresh loop.
    pub fn new(stage: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            stage: stage.into(),
            error: error.into(),
        }
    }
}

impl IoCapacitySnapshot {
    pub fn modification_in_progress(&self) -> bool {
        self.volumes.iter().any(|volume| {
            volume.modification.is_some_and(|modification| {
                matches!(
                    modification,
                    CapacityModificationState::Modifying | CapacityModificationState::Optimizing
                )
            })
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
    }
}
