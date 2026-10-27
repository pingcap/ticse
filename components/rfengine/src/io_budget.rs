// Copyright 2026 PingCAP, Inc.

//! Immutable local-copy layout and conservative physical IO quotes.
//!
//! Device sampling is deduplicated; destination writes are not. Bounds use
//! uncompressed data, filesystem allocation units and complete Ready counts.

use std::{
    collections::HashSet,
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use uuid::Uuid;

use crate::{
    disk_budget::{BudgetError, DeviceCharge, DeviceId, DeviceLimit, DiskBudget, WriteReservation},
    utils::filesystem_allocation_unit,
};

#[derive(Debug, Clone)]
struct Destination {
    path: PathBuf,
    device: DeviceId,
    allocation_unit: u64,
}

impl Destination {
    fn open(path: &Path) -> std::io::Result<Self> {
        let path = path.canonicalize()?;
        let file = File::open(&path)?;
        let metadata = file.metadata()?;
        if !metadata.is_dir() {
            return Err(std::io::Error::other(
                "rfengine IO destination is not a directory",
            ));
        }
        Ok(Self {
            path,
            device: metadata.dev(),
            allocation_unit: filesystem_allocation_unit(&file)?,
        })
    }

    fn charge(&self, bytes: u64, allocations: u64) -> Result<DeviceCharge, BudgetError> {
        let overhead = self
            .allocation_unit
            .checked_mul(allocations)
            .ok_or(BudgetError::Invalid("allocation overhead overflow"))?;
        let rounded = bytes
            .checked_add(self.allocation_unit - 1)
            .map(|size| size / self.allocation_unit)
            .and_then(|blocks| blocks.checked_mul(self.allocation_unit))
            .and_then(|size| size.checked_add(overhead))
            .ok_or(BudgetError::Invalid("allocation bound overflow"))?;
        Ok(DeviceCharge {
            device: self.device,
            bytes: rounded,
        })
    }
}

/// Every configured local WAL copy plus the rlog/MANIFEST destination. Paths
/// must already exist; a path changing filesystems invalidates later samples.
#[derive(Debug)]
pub struct LocalIoLayout {
    identity: Uuid,
    data: Destination,
    primary: Destination,
    secondary: Option<Destination>,
    asynchronous: Option<Destination>,
    devices: Vec<Destination>,
    rlog_file_size: u64,
    barrier_rotations: u64,
}

/// A complete owner's upper bound, including future metadata state writes.
/// `uncompressed_bytes` includes custom PeerBatch framing and every full state
/// image, not only Entry.data or compressed WAL size. Metadata projections must
/// include existing ShardMeta copied into split children/checkpoints.
#[derive(Clone, Copy, Debug)]
pub struct OwnerIoLimits {
    /// Sum of uncompressed encoded Ready batches admitted by this owner.
    pub uncompressed_bytes: u64,
    /// Maximum number of actual log entries across those batches.
    pub log_entries: u64,
    /// Maximum peer images per Ready, including Store metadata and split
    /// children.
    pub peer_images: u64,
    /// Maximum Ready batches, including state-only/control writes.
    pub ready_batches: u64,
    /// Maximum increase of the complete retained MANIFEST image. This is an
    /// independent bound, not inferred from raw log bytes.
    pub manifest_growth_bytes: u64,
}

/// Backend-issued quote, retaining each physical copy separately. Callers may
/// inspect charges for diagnosis but cannot construct a certified owner bundle
/// by summing bytes from unrelated devices.
#[derive(Debug)]
pub struct OwnerIoQuote {
    layout_identity: Uuid,
    limits: OwnerIoLimits,
    primary: DeviceCharge,
    secondary: Option<DeviceCharge>,
    asynchronous: Option<DeviceCharge>,
    rlog: DeviceCharge,
    manifest: DeviceCharge,
    manifest_growth: DeviceCharge,
}

/// Atomic prepayment for a complete owner footprint. Only a quote from the
/// immutable local-copy layout can create this bundle. IO routing must split
/// this original ticket; it must not reserve each copy independently later.
#[derive(Debug)]
pub struct OwnerIoBundle {
    quote: OwnerIoQuote,
    reservation: WriteReservation,
}

impl LocalIoLayout {
    /// Captures all configured filesystems after directory bootstrap and before
    /// admitting Raft traffic. Different WAL roles cannot name the same file
    /// tree.
    pub fn open(
        data: &Path,
        primary: Option<&Path>,
        secondary: Option<&Path>,
        rlog_file_size: u64,
        delayed_compaction_epochs: u64,
    ) -> std::io::Result<Self> {
        if rlog_file_size == 0 {
            return Err(std::io::Error::other("zero rlog file size"));
        }
        let data = Destination::open(data)?;
        let separate_sync = primary.is_some();
        let primary = primary
            .map(Destination::open)
            .transpose()?
            .unwrap_or_else(|| data.clone());
        if separate_sync && primary.path == data.path {
            return Err(std::io::Error::other(
                "sync and async WAL copies share a directory",
            ));
        }
        let asynchronous = separate_sync.then(|| data.clone());
        let secondary = secondary.map(Destination::open).transpose()?;
        if secondary.as_ref().is_some_and(|path| {
            path.path == primary.path
                || asynchronous
                    .as_ref()
                    .is_some_and(|other| other.path == path.path)
        }) {
            return Err(std::io::Error::other("WAL copies share a directory"));
        }
        let mut devices = vec![data.clone()];
        for path in std::iter::once(&primary).chain(secondary.iter()) {
            if !devices.iter().any(|device| device.device == path.device) {
                devices.push(path.clone());
            }
        }
        let barrier_rotations = delayed_compaction_epochs
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("compaction barrier overflow"))?;
        Ok(Self {
            identity: Uuid::new_v4(),
            data,
            primary,
            secondary,
            asynchronous,
            devices,
            rlog_file_size,
            barrier_rotations,
        })
    }

    /// Creates an unknown-capacity ledger. Its mandatory floor is only the
    /// irreducible filesystem minimum; Store drain headroom is additional
    /// policy.
    pub fn new_budget(&self, minimum_free: u64) -> Result<Arc<DiskBudget>, BudgetError> {
        DiskBudget::new(
            &self
                .devices
                .iter()
                .map(|device| DeviceLimit {
                    device: device.device,
                    minimum_free,
                })
                .collect::<Vec<_>>(),
        )
    }

    /// Samples each distinct device outside the ledger mutex. A failed or
    /// changed path invalidates that device instead of keeping an old free
    /// value.
    pub fn refresh_space(&self, budget: &DiskBudget) -> bool {
        let attempt = budget.begin_sample();
        let invalid: HashSet<_> = std::iter::once(&self.data)
            .chain(std::iter::once(&self.primary))
            .chain(self.secondary.iter())
            .chain(self.asynchronous.iter())
            .filter(|path| {
                path.path
                    .metadata()
                    .map_or(true, |metadata| metadata.dev() != path.device)
            })
            .map(|path| path.device)
            .collect();
        let observations = self
            .devices
            .iter()
            .map(|device| {
                if invalid.contains(&device.device) {
                    return None;
                }
                tikv_util::sys::disk::get_disks_stats(std::slice::from_ref(&device.path))
                    .ok()
                    .map(|(_, free)| free)
            })
            .collect::<Vec<_>>();
        budget.finish_sample(attempt, &observations)
    }

    /// Quotes every local copy from independent uncompressed and metadata
    /// bounds. All arithmetic is checked before mutating a ledger.
    pub fn quote_owner(&self, limits: OwnerIoLimits) -> Result<OwnerIoQuote, BudgetError> {
        if limits.ready_batches == 0 || limits.peer_images == 0 {
            return Err(BudgetError::Invalid("empty owner Ready bound"));
        }
        let batches = limits
            .ready_batches
            .checked_add(self.barrier_rotations)
            .ok_or(BudgetError::Invalid("Ready bound overflow"))?;
        // LZ4_compressBound(n) = n + n/255 + 16. Sum it over bounded
        // batches, including framing, alignment, EOF and a rotation header.
        let overhead = batches
            .checked_mul(16 + 12 + 8 + 4095 + 4096 + 8192)
            .ok_or(BudgetError::Invalid("WAL overhead overflow"))?;
        let wal = limits
            .uncompressed_bytes
            .checked_add(limits.uncompressed_bytes / 255)
            .and_then(|size| size.checked_add(overhead))
            .ok_or(BudgetError::Invalid("WAL bound overflow"))?;
        let allocations = batches
            .checked_mul(2)
            .ok_or(BudgetError::Invalid("WAL allocation bound overflow"))?;
        let primary = self.primary.charge(wal, allocations)?;
        let secondary = self
            .secondary
            .as_ref()
            .map(|path| path.charge(wal, allocations))
            .transpose()?;
        let asynchronous = self
            .asynchronous
            .as_ref()
            .map(|path| path.charge(wal, allocations))
            .transpose()?;
        let payload = limits
            .log_entries
            .checked_mul(8)
            .and_then(|extra| extra.checked_add(limits.uncompressed_bytes))
            .ok_or(BudgetError::Invalid("rlog payload overflow"))?;
        // A next-fit split has at most one sparse tail per peer/epoch; every
        // pair of other adjacent files exceeds the target payload size.
        let tails = limits
            .peer_images
            .checked_mul(batches)
            .ok_or(BudgetError::Invalid("rlog tail bound overflow"))?;
        let files = payload
            .checked_div(self.rlog_file_size)
            .and_then(|full| full.checked_mul(2))
            .and_then(|full| full.checked_add(tails))
            .ok_or(BudgetError::Invalid("rlog file bound overflow"))?
            .min(limits.log_entries);
        let rlog_bytes = files
            .checked_mul(20)
            .and_then(|headers| headers.checked_add(payload))
            .ok_or(BudgetError::Invalid("rlog header bound overflow"))?;
        let rlog = self.data.charge(
            rlog_bytes,
            files
                .checked_mul(2)
                .ok_or(BudgetError::Invalid("rlog allocation overflow"))?,
        )?;
        // Protobuf peer/file/state wrappers plus the full state bytes. The
        // uncompressed envelope must include all full ShardMeta images.
        let manifest_bytes = limits
            .uncompressed_bytes
            .checked_mul(2)
            .and_then(|bytes| {
                files
                    .checked_mul(96)
                    .and_then(|metadata| bytes.checked_add(metadata))
            })
            .and_then(|bytes| {
                tails
                    .checked_mul(128)
                    .and_then(|metadata| bytes.checked_add(metadata))
            })
            .ok_or(BudgetError::Invalid("manifest append bound overflow"))?;
        let manifest = self.data.charge(manifest_bytes, batches)?;
        let manifest_growth = self.data.charge(
            limits.manifest_growth_bytes,
            if limits.manifest_growth_bytes == 0 {
                0
            } else {
                limits.peer_images
            },
        )?;
        Ok(OwnerIoQuote {
            layout_identity: self.identity,
            limits,
            primary,
            secondary,
            asynchronous,
            rlog,
            manifest,
            manifest_growth,
        })
    }
}

impl OwnerIoQuote {
    /// Reports all actual per-copy and future-output charges. Same-device
    /// entries deliberately repeat and are summed atomically by the ledger.
    pub fn charges(&self) -> Vec<DeviceCharge> {
        std::iter::once(self.primary)
            .chain(self.secondary)
            .chain(self.asynchronous)
            .chain([self.rlog, self.manifest, self.manifest_growth])
            .collect()
    }

    /// Prepays the complete quote under one ledger transaction. The caller
    /// chooses Store policy headroom, never a reduced subset of destination
    /// disks.
    pub fn reserve(
        self,
        budget: &Arc<DiskBudget>,
        additional_headroom: u64,
    ) -> Result<OwnerIoBundle, BudgetError> {
        let reservation = budget.try_reserve(&self.charges(), additional_headroom)?;
        Ok(OwnerIoBundle {
            quote: self,
            reservation,
        })
    }
}

impl OwnerIoBundle {
    /// Returns the authoritative limits covered by this backend-issued bundle.
    pub fn limits(&self) -> OwnerIoLimits {
        self.quote.limits
    }

    /// Returns its complete per-device obligations for diagnosis.
    pub fn charges(&self) -> Vec<DeviceCharge> {
        self.quote.charges()
    }

    /// Returns the normalized, still-pending obligations of the original
    /// ticket.
    pub fn remaining_charges(&self) -> &[DeviceCharge] {
        self.reservation.charges()
    }

    /// Rejects a bundle quoted for different configured local writers.
    pub fn belongs_to_layout(&self, layout: &LocalIoLayout) -> bool {
        self.quote.layout_identity == layout.identity
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> OwnerIoLimits {
        OwnerIoLimits {
            uncompressed_bytes: 1 << 20,
            log_entries: 1024,
            peer_images: 2,
            ready_batches: 128,
            manifest_growth_bytes: 1 << 20,
        }
    }

    fn destination(name: &str, device: u64) -> Destination {
        Destination {
            path: PathBuf::from(name),
            device,
            allocation_unit: 4096,
        }
    }

    fn independent_layout() -> LocalIoLayout {
        let data = destination("data", 1);
        let primary = destination("sync", 2);
        let secondary = destination("secondary", 3);
        LocalIoLayout {
            identity: Uuid::new_v4(),
            data: data.clone(),
            primary: primary.clone(),
            secondary: Some(secondary.clone()),
            asynchronous: Some(data.clone()),
            devices: vec![data, primary, secondary],
            rlog_file_size: 1 << 20,
            barrier_rotations: 1,
        }
    }

    #[test]
    fn test_owner_bundle_atomically_funds_every_independent_wal_device() {
        let layout = independent_layout();
        let budget = layout.new_budget(100).unwrap();
        let quote = layout.quote_owner(limits()).unwrap();
        let primary = quote.primary.bytes;
        assert!(budget.finish_sample(
            budget.begin_sample(),
            &[Some(1 << 30), Some(primary + 99), Some(1 << 30)]
        ));
        assert!(matches!(
            quote.reserve(&budget, 0),
            Err(BudgetError::Exhausted(2))
        ));
        assert_eq!(
            budget.available_bytes(1).unwrap(),
            1 << 30,
            "no partial reservation on the other devices"
        );
        assert!(budget.finish_sample(
            budget.begin_sample(),
            &[Some(1 << 30), Some(1 << 30), Some(1 << 30)]
        ));
        let bundle = layout
            .quote_owner(limits())
            .unwrap()
            .reserve(&budget, 0)
            .unwrap();
        assert_eq!(bundle.remaining_charges().len(), 3);
        assert!(bundle.belongs_to_layout(&layout));
        assert!(!bundle.belongs_to_layout(&independent_layout()));
        for device in [1, 2, 3] {
            assert!(
                bundle
                    .remaining_charges()
                    .iter()
                    .any(|charge| charge.device == device && charge.bytes > 0)
            );
        }
    }

    #[test]
    fn test_same_device_wal_copies_are_added_not_deduplicated() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let primary = dir.path().join("sync");
        let secondary = dir.path().join("secondary");
        for path in [&data, &primary, &secondary] {
            std::fs::create_dir(path).unwrap();
        }
        let layout =
            LocalIoLayout::open(&data, Some(&primary), Some(&secondary), 1 << 20, 1).unwrap();
        assert_eq!(layout.devices.len(), 1);
        let budget = layout.new_budget(100).unwrap();
        let quote = layout.quote_owner(limits()).unwrap();
        assert_eq!(quote.primary.bytes, quote.secondary.unwrap().bytes);
        assert_eq!(quote.primary.bytes, quote.asynchronous.unwrap().bytes);
        let complete: u64 = quote.charges().iter().map(|charge| charge.bytes).sum();
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(complete + 100)]));
        let bundle = quote.reserve(&budget, 0).unwrap();
        assert_eq!(
            bundle.remaining_charges(),
            &[DeviceCharge {
                device: data.metadata().unwrap().dev(),
                bytes: complete
            }]
        );
        assert_eq!(
            budget
                .available_bytes(data.metadata().unwrap().dev())
                .unwrap(),
            100
        );
    }

    #[test]
    fn test_owner_quote_uses_uncompressed_and_ready_count_bounds() {
        let layout = independent_layout();
        let mut small = limits();
        small.ready_batches = 1;
        small.uncompressed_bytes = 32 << 20;
        let single = layout.quote_owner(small).unwrap();
        assert!(
            single.rlog.bytes >= 32 << 20,
            "a compressed WAL cannot shrink future rlog allocation"
        );
        small.ready_batches = 1024;
        let fragmented = layout.quote_owner(small).unwrap();
        assert!(fragmented.primary.bytes > single.primary.bytes + 1023 * 4096);
        small.uncompressed_bytes = u64::MAX;
        assert!(layout.quote_owner(small).is_err());
        small = limits();
        small.ready_batches = 0;
        assert!(layout.quote_owner(small).is_err());
    }

    #[test]
    fn test_manifest_full_image_growth_is_independent_of_raw_log_bytes() {
        let layout = independent_layout();
        let small = limits();
        let mut duplicated_shard_meta = small;
        duplicated_shard_meta.manifest_growth_bytes = 64 << 20;
        let initial = layout.quote_owner(small).unwrap();
        let expanded = layout.quote_owner(duplicated_shard_meta).unwrap();
        assert_eq!(initial.primary, expanded.primary);
        assert!(expanded.manifest_growth.bytes > initial.manifest_growth.bytes + (62 << 20));
    }

    #[test]
    fn test_missing_same_device_secondary_path_invalidates_its_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let secondary = dir.path().join("secondary");
        std::fs::create_dir(&data).unwrap();
        std::fs::create_dir(&secondary).unwrap();
        let layout = LocalIoLayout::open(&data, None, Some(&secondary), 1 << 20, 0).unwrap();
        let budget = layout.new_budget(100).unwrap();
        assert!(layout.refresh_space(&budget));
        assert!(
            budget
                .available_bytes(data.metadata().unwrap().dev())
                .is_ok()
        );
        std::fs::remove_dir(&secondary).unwrap();
        assert!(layout.refresh_space(&budget));
        assert!(matches!(
            budget.available_bytes(data.metadata().unwrap().dev()),
            Err(BudgetError::UnknownSpace(_))
        ));
    }

    #[test]
    fn test_wal_directory_alias_cannot_create_two_writers_on_one_file() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let alias = dir.path().join("alias");
        std::fs::create_dir(&data).unwrap();
        std::os::unix::fs::symlink(&data, &alias).unwrap();
        assert!(LocalIoLayout::open(&data, Some(&alias), None, 1 << 20, 0).is_err());
        assert!(LocalIoLayout::open(&data, None, Some(&alias), 1 << 20, 0).is_err());
    }
}
