// Copyright 2026 PingCAP, Inc.

//! Immutable local-copy layout and conservative physical IO quotes.
//!
//! Device sampling is deduplicated; destination writes are not. Bounds use
//! uncompressed data, filesystem allocation units and complete Ready counts.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};

use uuid::Uuid;

use crate::{
    WriteBatch,
    budgeted_io::{BatchIoStages, ClearCompletion, IoStage, PreparedIo},
    disk_budget::{BudgetError, DeviceCharge, DeviceId, DeviceLimit, DiskBudget, WriteReservation},
    io_metadata::MetadataProjection,
    reclamation::{
        DRAIN_OWNER_STATE_KEY, OwnerIoRegistry, OwnerIoSession, OwnerIoToken, PendingReclamation,
        PendingReclamationState, ReclamationBarrier,
    },
    utils::filesystem_allocation_unit,
};

/// Complete uncompressed Ready limit in physical admission mode. Its LZ4
/// worst-case block plus framing remains below the iterator's 256 MiB limit.
/// Producers must apply this to the projected complete batch before Raft step.
pub const MAX_PREPAID_WAL_BATCH_SIZE: u64 = 255 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct Destination {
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

    pub(crate) fn charge(&self, bytes: u64, allocations: u64) -> Result<DeviceCharge, BudgetError> {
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
    pub(crate) data: Destination,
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
    backend_rotations: u64,
}

/// Atomic prepayment for a complete owner footprint. Only a quote from the
/// immutable local-copy layout can create this bundle. IO routing must split
/// this original ticket; it must not reserve each copy independently later.
#[derive(Debug)]
pub struct OwnerIoBundle {
    quote: OwnerIoQuote,
    reservation: WriteReservation,
    runtime: Weak<IoRuntime>,
    usage: OwnerIoUsage,
    backend: Option<BackendCredits>,
    owner: Option<(Uuid, u64)>,
}

#[derive(Debug)]
struct BackendCredits {
    reservation: WriteReservation,
    rotations: u64,
    last_revision: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct SealIo {
    pub(crate) copies: BatchIoStages,
    pub(crate) future_manifest: IoStage,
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

    pub(crate) fn footprint(
        &self,
        wb: &WriteBatch,
    ) -> Result<(OwnerIoLimits, Vec<(u64, u64)>), BudgetError> {
        let encoded = wb.estimated_size() as u64;
        let mut entries = 0u64;
        let mut files = Vec::with_capacity(wb.len());
        let mut growth = 0u64;
        for (&peer_id, peer) in &wb.peers {
            entries = entries
                .checked_add(peer.raft_logs.len() as u64)
                .ok_or(BudgetError::Invalid("entry count overflow"))?;
            let mut count = 0u64;
            let mut current = 0u64;
            for log in &peer.raft_logs {
                let bytes = (log.encoded_len() as u64)
                    .checked_add(4)
                    .ok_or(BudgetError::Invalid("rlog payload overflow"))?;
                if current != 0
                    && current
                        .checked_add(bytes)
                        .is_none_or(|size| size > self.rlog_file_size)
                {
                    count += 1;
                    current = 0;
                }
                current = current
                    .checked_add(bytes)
                    .ok_or(BudgetError::Invalid("rlog file bound overflow"))?;
            }
            if current != 0 {
                count += 1;
            }
            files.push((peer_id, count));
            growth = growth
                .checked_add(128)
                .and_then(|bytes| {
                    count
                        .checked_mul(96)
                        .and_then(|files| bytes.checked_add(files))
                })
                .ok_or(BudgetError::Invalid("peer metadata growth overflow"))?;
            for (key, value) in &peer.states {
                if !value.is_empty() {
                    growth = growth
                        .checked_add(key.len() as u64)
                        .and_then(|bytes| bytes.checked_add(value.len() as u64))
                        .and_then(|bytes| bytes.checked_add(18))
                        .ok_or(BudgetError::Invalid("state metadata growth overflow"))?;
                }
            }
        }
        Ok((
            OwnerIoLimits {
                uncompressed_bytes: encoded,
                log_entries: entries,
                peer_images: (wb.len() as u64).max(1),
                ready_batches: 1,
                manifest_growth_bytes: growth,
            },
            files,
        ))
    }

    /// Covers full reused slots, migration/secondary recopy and header repair.
    /// Valid-prefix offsets alone do not bound a whole-file copy.
    pub(crate) fn bootstrap_charges(
        &self,
        slots: usize,
        include_copies: bool,
    ) -> crate::Result<Vec<DeviceCharge>> {
        let destinations = std::iter::once(&self.data)
            .chain(std::iter::once(&self.primary))
            .chain(self.secondary.iter())
            .collect::<Vec<_>>();
        let mut copied = 0u64;
        if include_copies {
            for slot in 0..slots {
                let mut maximum = 0u64;
                for destination in &destinations {
                    match destination.path.join(format!("{}.wal", slot)).metadata() {
                        Ok(metadata) => maximum = maximum.max(metadata.len()),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                copied = copied
                    .checked_add(maximum)
                    .ok_or(BudgetError::Invalid("bootstrap WAL copy overflow"))?;
            }
        }
        // An interrupted main-to-sync migration can be followed by a repair
        // from a faster secondary, rewriting the same destination twice.
        copied = copied
            .checked_mul(2)
            .ok_or(BudgetError::Invalid("bootstrap copy peak overflow"))?;
        let headers = (slots as u64)
            .checked_add(2)
            .and_then(|slots| slots.checked_mul(8192))
            .ok_or(BudgetError::Invalid("bootstrap header overflow"))?;
        // The same physical device is deliberately charged for each WAL role.
        let mut charges = std::iter::once(&self.primary)
            .chain(self.secondary.iter())
            .chain(self.asynchronous.iter())
            .map(|destination| {
                destination.charge(
                    copied
                        .checked_add(headers)
                        .ok_or(BudgetError::Invalid("bootstrap write overflow"))?,
                    slots as u64 + 4,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        charges.push(self.data.charge(8192, slots as u64 + 4)?);
        Ok(charges)
    }

    /// Durably finishes bootstrap mutations on every configured path before
    /// replacing their conservative ticket with a fresh space observation.
    pub(crate) fn sync_bootstrap(&self, slots: usize) -> std::io::Result<()> {
        let mut paths = HashSet::new();
        for destination in std::iter::once(&self.data)
            .chain(std::iter::once(&self.primary))
            .chain(self.secondary.iter())
        {
            if !paths.insert(&destination.path) {
                continue;
            }
            for slot in 0..slots {
                let path = destination.path.join(format!("{}.wal", slot));
                match File::open(path) {
                    Ok(file) => file.sync_all()?,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            file_system::sync_dir(&destination.path)?;
        }
        if let Ok(file) = File::open(self.data.path.join("MANIFEST")) {
            file.sync_all()?;
        }
        Ok(())
    }

    pub(crate) fn recovery_charges(
        &self,
        limits: OwnerIoLimits,
    ) -> Result<Vec<DeviceCharge>, BudgetError> {
        let quote = self.quote(limits, 0)?;
        Ok(quote
            .asynchronous
            .into_iter()
            .chain([quote.rlog, quote.manifest])
            .collect())
    }

    /// Quotes every local copy from independent uncompressed and metadata
    /// bounds. All arithmetic is checked before mutating a ledger.
    pub fn quote_owner(&self, limits: OwnerIoLimits) -> Result<OwnerIoQuote, BudgetError> {
        // A CONTROL Ready can dirty the epoch after a previous barrier. The
        // final remaining Ready must still have one last complete seal round.
        let rotations = limits
            .ready_batches
            .checked_add(1)
            .and_then(|rounds| rounds.checked_mul(self.barrier_rotations))
            .ok_or(BudgetError::Invalid("seal plan overflow"))?;
        let mut funded = limits;
        funded.uncompressed_bytes = funded
            .uncompressed_bytes
            .checked_add(4096)
            .ok_or(BudgetError::Invalid("clear marker bound overflow"))?;
        let mut quote = self.quote(
            funded,
            rotations
                .checked_add(1)
                .ok_or(BudgetError::Invalid("clear Ready overflow"))?,
        )?;
        quote.limits = limits;
        quote.backend_rotations = rotations;
        Ok(quote)
    }

    pub(crate) fn quote(
        &self,
        limits: OwnerIoLimits,
        rotations: u64,
    ) -> Result<OwnerIoQuote, BudgetError> {
        if (limits.ready_batches == 0 && rotations == 0) || limits.peer_images == 0 {
            return Err(BudgetError::Invalid("empty owner Ready bound"));
        }
        let batches = limits
            .ready_batches
            .checked_add(rotations)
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
        // Ready scopes round independently on each filesystem. A single
        // aggregate rounding would underprice many tiny batches.
        let partition_rounding = batches.saturating_sub(1);
        let allocations = batches
            .checked_mul(2)
            .and_then(|count| count.checked_add(partition_rounding))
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
                .and_then(|count| count.checked_add(partition_rounding))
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
        let manifest = self.data.charge(
            manifest_bytes,
            batches
                .checked_add(partition_rounding)
                .ok_or(BudgetError::Invalid("manifest allocation overflow"))?,
        )?;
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
            backend_rotations: 0,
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
            runtime: Weak::new(),
            usage: OwnerIoUsage::default(),
            backend: None,
            owner: None,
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

/// Cumulative consumption of an owner's original plan. Persist these counters
/// with its fixed-size marker and complete Ready before acknowledging progress.
/// Peer images remain a per-Ready maximum rather than a replenished counter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OwnerIoUsage {
    /// Actual encoded Ready bytes already charged to the original plan.
    pub uncompressed_bytes: u64,
    /// Actual entries across all accepted Ready batches.
    pub log_entries: u64,
    /// Ready batches consumed, including state-only/control batches.
    pub ready_batches: u64,
    /// Positive retained-image growth consumed from the original plan.
    pub manifest_growth_bytes: u64,
}

impl OwnerIoLimits {
    /// Appends another finite sequence of Ready batches to this owner's plan.
    ///
    /// Cumulative limits are added, while `peer_images` remains the maximum
    /// number of peer images in any single Ready. This only combines bounds;
    /// it neither reserves device space nor replenishes an existing owner.
    pub fn checked_add(self, next: Self) -> Result<Self, BudgetError> {
        Ok(Self {
            uncompressed_bytes: self
                .uncompressed_bytes
                .checked_add(next.uncompressed_bytes)
                .ok_or(BudgetError::Invalid("owner encoded byte bound overflow"))?,
            log_entries: self
                .log_entries
                .checked_add(next.log_entries)
                .ok_or(BudgetError::Invalid("owner entry bound overflow"))?,
            peer_images: self.peer_images.max(next.peer_images),
            ready_batches: self
                .ready_batches
                .checked_add(next.ready_batches)
                .ok_or(BudgetError::Invalid("owner Ready bound overflow"))?,
            manifest_growth_bytes: self
                .manifest_growth_bytes
                .checked_add(next.manifest_growth_bytes)
                .ok_or(BudgetError::Invalid("owner metadata bound overflow"))?,
        })
    }

    /// Requotes only unfinished work after recovery; completed/partial writes
    /// are already reflected by fresh filesystem samples. No counter resets.
    pub fn remaining(self, used: OwnerIoUsage) -> Result<Self, BudgetError> {
        Ok(Self {
            uncompressed_bytes: self
                .uncompressed_bytes
                .checked_sub(used.uncompressed_bytes)
                .ok_or(BudgetError::Invalid(
                    "owner encoded byte allowance exceeded",
                ))?,
            log_entries: self
                .log_entries
                .checked_sub(used.log_entries)
                .ok_or(BudgetError::Invalid("owner entry allowance exceeded"))?,
            peer_images: self.peer_images,
            ready_batches: self
                .ready_batches
                .checked_sub(used.ready_batches)
                .ok_or(BudgetError::Invalid("owner Ready allowance exceeded"))?,
            manifest_growth_bytes: self
                .manifest_growth_bytes
                .checked_sub(used.manifest_growth_bytes)
                .ok_or(BudgetError::Invalid("owner metadata allowance exceeded"))?,
        })
    }
}

struct RuntimeState {
    projection: MetadataProjection,
    window_bound: u64,
}

/// One engine's shared local-IO admission domain. Construction and recovery
/// occur before worker publication; this type never infers business/control
/// policy from entries. The Store supplies independent admission headroom.
pub(crate) struct IoRuntime {
    identity: Uuid,
    pub(crate) layout: Arc<LocalIoLayout>,
    pub(crate) budget: Arc<DiskBudget>,
    pub(crate) maintenance: Arc<crate::disk_budget::MaintenanceWindow>,
    state: Mutex<RuntimeState>,
    pub(crate) admission_headroom: u64,
    maximum_encoded_batch: u64,
    owner_generation: Mutex<Option<Uuid>>,
    pending_clear: Mutex<HashMap<Uuid, Arc<PendingReclamationState>>>,
}

impl std::fmt::Debug for IoRuntime {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("IoRuntime")
            .field("identity", &self.identity)
            .field("layout", &self.layout)
            .finish_non_exhaustive()
    }
}

impl IoRuntime {
    pub(crate) fn new(
        layout: Arc<LocalIoLayout>,
        budget: Arc<DiskBudget>,
        projection: MetadataProjection,
        admission_headroom: u64,
        maximum_encoded_batch: u64,
        recovery_window_bound: u64,
    ) -> Result<Arc<Self>, BudgetError> {
        let window_bound = projection.image_bound().max(recovery_window_bound);
        let maintenance =
            budget.reserve_maintenance_window(&[layout.data.charge(window_bound, 1)?], 0)?;
        Ok(Arc::new(Self {
            identity: Uuid::new_v4(),
            layout,
            budget,
            maintenance,
            state: Mutex::new(RuntimeState {
                projection,
                window_bound,
            }),
            admission_headroom,
            maximum_encoded_batch,
            owner_generation: Mutex::new(None),
            pending_clear: Mutex::new(HashMap::new()),
        }))
    }

    pub(crate) fn bind_owner_generation(&self, generation: Uuid) -> Result<(), BudgetError> {
        let mut current = self.owner_generation.lock().unwrap();
        if current.is_some_and(|current| current != generation) {
            return Err(BudgetError::Invalid("owner registry generation changed"));
        }
        *current = Some(generation);
        Ok(())
    }

    pub(crate) fn identity(&self) -> Uuid {
        self.identity
    }

    pub(crate) fn reserve_owner(
        self: &Arc<Self>,
        limits: OwnerIoLimits,
        used: OwnerIoUsage,
    ) -> Result<OwnerIoBundle, BudgetError> {
        let remaining = limits.remaining(used)?;
        let mut bundle = self
            .layout
            .quote_owner(remaining)?
            .reserve(&self.budget, 0)?;
        self.initialize_backend(&mut bundle)?;
        bundle.quote.limits = limits;
        bundle.usage = used;
        bundle.runtime = Arc::downgrade(self);
        Ok(bundle)
    }

    /// Atomically replace a quiescent, unassigned owner window with a larger
    /// complete quote. This is only valid between owners: an active owner must
    /// never replenish its immutable limits. The old device claims remain in
    /// the ledger until the new quote is accepted against a fresh sample.
    pub(crate) fn requote_idle_owner(
        self: &Arc<Self>,
        owner: &mut OwnerIoBundle,
        limits: OwnerIoLimits,
    ) -> Result<(), BudgetError> {
        if owner
            .runtime
            .upgrade()
            .is_none_or(|runtime| runtime.identity != self.identity)
            || owner.owner.is_some()
            || owner.usage != OwnerIoUsage::default()
        {
            return Err(BudgetError::Invalid(
                "only an idle owner IO window can be requoted",
            ));
        }
        let quote = self.layout.quote_owner(limits)?;
        let fence = self.budget.require_fresh_sample();
        self.layout.refresh_space(&self.budget);
        let backend_before = {
            let backend = owner
                .backend
                .as_mut()
                .ok_or(BudgetError::Invalid("idle owner backend plan missing"))?;
            let before = backend.reservation.charges().to_vec();
            owner.reservation.merge(backend.reservation.take_all())?;
            before
        };
        let mut original = owner.reservation.take_all();
        let reservation = match original.rollover(&quote.charges(), &[], &fence) {
            Ok(reservation) => reservation,
            Err(error) => {
                owner.backend.as_mut().unwrap().reservation = original
                    .split(&backend_before)
                    .expect("unchanged idle owner backend partition");
                owner.reservation = original;
                return Err(error);
            }
        };
        let mut replacement = OwnerIoBundle {
            quote,
            reservation,
            runtime: Arc::downgrade(self),
            usage: OwnerIoUsage::default(),
            backend: None,
            owner: None,
        };
        self.initialize_backend(&mut replacement)
            .expect("complete idle owner quote contains its backend plan");
        *owner = replacement;
        Ok(())
    }

    fn initialize_backend(&self, bundle: &mut OwnerIoBundle) -> Result<(), BudgetError> {
        let rotations = bundle.quote.backend_rotations;
        let backend = self.layout.quote(
            OwnerIoLimits {
                uncompressed_bytes: 4096,
                log_entries: 0,
                peer_images: 1,
                ready_batches: rotations + 1,
                manifest_growth_bytes: 0,
            },
            0,
        )?;
        bundle.backend = Some(BackendCredits {
            reservation: bundle.reservation.split(&backend.charges())?,
            rotations,
            last_revision: None,
        });
        Ok(())
    }

    /// Builds only the fixed isolated Store-0 tombstone. Pure atomic rollover
    /// follows the final backend generation/revision check, never caller
    /// ranges.
    pub(crate) fn prepare_reclamation(
        self: &Arc<Self>,
        registry: &OwnerIoRegistry,
        barrier: &ReclamationBarrier,
        owner: &mut OwnerIoBundle,
        marker_present: bool,
    ) -> crate::Result<Option<PendingReclamation>> {
        self.prepare_reclamation_with_sampler(registry, barrier, owner, marker_present, || {
            self.layout.refresh_space(&self.budget);
        })
    }

    fn prepare_reclamation_with_sampler(
        self: &Arc<Self>,
        registry: &OwnerIoRegistry,
        barrier: &ReclamationBarrier,
        owner: &mut OwnerIoBundle,
        marker_present: bool,
        sample: impl FnOnce(),
    ) -> crate::Result<Option<PendingReclamation>> {
        let (generation, owner_id, peer_id) = barrier.identity();
        if *self.owner_generation.lock().unwrap() != Some(generation)
            || owner
                .runtime
                .upgrade()
                .is_none_or(|runtime| runtime.identity != self.identity)
            || owner
                .owner
                .is_some_and(|owner| owner != (owner_id, peer_id))
        {
            return Err(
                BudgetError::Invalid("reclamation belongs to another owner generation").into(),
            );
        }
        if let Some(pending) = self.pending_clear.lock().unwrap().get(&owner_id) {
            return Ok(Some(pending.handle()));
        }
        if !marker_present {
            return Err(crate::Error::Other(
                "durable Store drain marker is missing".to_owned(),
            ));
        }
        if !registry.backing_retired(barrier) {
            return Ok(None);
        }
        let fence = self.budget.require_fresh_sample();
        sample();
        let mut clear = WriteBatch::new();
        clear.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, b"");
        assert_eq!(clear.estimated_size(), 67);
        let (mut limits, files) = self.footprint(&clear)?;
        limits.manifest_growth_bytes = 0;
        let clear_quote = self.layout.quote(limits, 0)?;
        let next_quote = self.layout.quote_owner(owner.quote.limits)?;
        let completion = Arc::new(ClearCompletion::default());
        let prepared = registry.prepare_retirement(barrier, || {
            let mut state = self.state.lock().unwrap();
            state
                .projection
                .project_and_fund(&clear, files, |_, _, growth| {
                    if growth != 0 {
                        return Err(BudgetError::Invalid("owner clear expanded metadata"));
                    }
                    let backend = owner
                        .backend
                        .as_mut()
                        .ok_or(BudgetError::Invalid("owner backend plan missing"))?;
                    let backend_before = backend.reservation.charges().to_vec();
                    // Recombining partitions never changes global P. Only the
                    // following rollover mutates the per-device ledger, atomically.
                    owner.reservation.merge(backend.reservation.take_all())?;
                    let mut original = owner.reservation.take_all();
                    let next = match original.rollover(
                        &next_quote.charges(),
                        &clear_quote.charges(),
                        &fence,
                    ) {
                        Ok(next) => next,
                        Err(error) => {
                            backend.reservation = original
                                .split(&backend_before)
                                .expect("unchanged original owner backend partition");
                            owner.reservation = original;
                            return Err(error);
                        }
                    };
                    let mut next = OwnerIoBundle {
                        quote: next_quote,
                        reservation: next,
                        runtime: Arc::downgrade(self),
                        usage: OwnerIoUsage::default(),
                        backend: None,
                        owner: None,
                    };
                    self.initialize_backend(&mut next)
                        .expect("complete next quote contains its backend plan");
                    Ok((next, original.take_all()))
                })
                .map_err(crate::Error::from)
        })?;
        let Some((next, ticket)) = prepared else {
            return Ok(None);
        };
        clear.io_funding.push(PreparedIo {
            runtime: self.identity,
            encoded_bytes: limits.uncompressed_bytes,
            log_entries: 0,
            peer_images: 1,
            state_shapes: Default::default(),
            ticket,
            clear: Some(completion.clone()),
            owner_marker_len: None,
        });
        owner.owner = Some((owner_id, peer_id));
        let pending = PendingReclamationState::new(
            generation,
            self.identity,
            owner_id,
            next,
            clear,
            completion,
        );
        let result = pending.handle();
        let mut map = self.pending_clear.lock().unwrap();
        map.retain(|_, pending| !pending.finished());
        assert!(map.insert(owner_id, pending).is_none());
        Ok(Some(result))
    }

    /// Extracts one prepaid finite rotation round. It does not reserve new
    /// capacity, reset owner counters, or wait for unrelated Region traffic.
    pub(crate) fn prepare_seal_round(
        &self,
        owner: &mut OwnerIoBundle,
        session: &OwnerIoSession,
    ) -> Result<Vec<SealIo>, BudgetError> {
        if owner
            .runtime
            .upgrade()
            .is_none_or(|runtime| runtime.identity != self.identity)
            || *self.owner_generation.lock().unwrap() != Some(session.engine_generation())
        {
            return Err(BudgetError::Invalid(
                "seal belongs to another engine generation",
            ));
        }
        let identity = (session.owner_id(), session.peer_id());
        if owner.owner.is_some_and(|owner| owner != identity) {
            return Err(BudgetError::Invalid("seal belongs to another drain owner"));
        }
        let rotations = self.layout.barrier_rotations;
        let revision = session.revision();
        let backend = owner
            .backend
            .as_mut()
            .ok_or(BudgetError::Invalid("owner has no backend plan"))?;
        if backend.last_revision == Some(revision) {
            return Err(BudgetError::Invalid("owner revision was already sealed"));
        }
        if backend.rotations < rotations {
            return Err(BudgetError::Invalid("finite seal plan exhausted"));
        }
        let marginal = self.layout.quote(
            OwnerIoLimits {
                uncompressed_bytes: 0,
                log_entries: 0,
                peer_images: 1,
                ready_batches: 1,
                manifest_growth_bytes: 0,
            },
            0,
        )?;
        let wal = std::iter::once(marginal.primary)
            .chain(marginal.secondary)
            .chain(marginal.asynchronous)
            .collect::<Vec<_>>();
        let manifest = [marginal.manifest];
        let charges = (0..rotations)
            .flat_map(|_| wal.iter().chain(&manifest).copied())
            .collect::<Vec<_>>();
        let mut round = backend.reservation.split(&charges)?;
        let mut result = Vec::with_capacity(rotations as usize);
        for _ in 0..rotations {
            let prepared = |ticket| PreparedIo {
                runtime: self.identity,
                encoded_bytes: 0,
                log_entries: 0,
                peer_images: 0,
                state_shapes: Default::default(),
                ticket,
                clear: None,
                owner_marker_len: None,
            };
            let copies = BatchIoStages::sealing(
                prepared(round.split(&wal)?),
                self.layout.secondary.is_some(),
                self.layout.asynchronous.is_some(),
            );
            let mut future = BatchIoStages::recovery(prepared(round.split(&manifest)?), false);
            result.push(SealIo {
                copies,
                future_manifest: future.compaction.take().unwrap(),
            });
        }
        backend.rotations -= rotations;
        backend.last_revision = Some(revision);
        owner.owner = Some(identity);
        Ok(result)
    }

    pub(crate) fn footprint(
        &self,
        wb: &WriteBatch,
    ) -> Result<(OwnerIoLimits, Vec<(u64, u64)>), BudgetError> {
        if wb.estimated_size() as u64 > self.maximum_encoded_batch {
            return Err(BudgetError::Invalid(
                "complete Ready exceeds WAL batch encoding limit",
            ));
        }
        self.layout.footprint(wb)
    }

    /// Internal/bootstrap producers reserve before apply too. This is distinct
    /// from extending an already promised drain owner: owner writes must split
    /// the original bundle through fund_owner instead.
    pub(crate) fn prepare_internal(
        self: &Arc<Self>,
        wb: &mut WriteBatch,
        headroom: u64,
    ) -> Result<(), BudgetError> {
        if wb
            .peers
            .get(&0)
            .and_then(|peer| peer.states.get(DRAIN_OWNER_STATE_KEY))
            .is_some_and(|marker| !marker.is_empty())
        {
            return Err(BudgetError::Invalid(
                "Store drain marker requires an owner IO token",
            ));
        }
        let (limits, _) = self.footprint(wb)?;
        let mut bundle = self
            .layout
            .quote(limits, 0)?
            .reserve(&self.budget, headroom)?;
        bundle.runtime = Arc::downgrade(self);
        self.fund_owner(&mut bundle, wb, None)?;
        Ok(())
    }

    fn fund_owner(
        self: &Arc<Self>,
        owner: &mut OwnerIoBundle,
        wb: &mut WriteBatch,
        token: Option<OwnerIoToken>,
    ) -> Result<OwnerIoUsage, BudgetError> {
        if owner.quote.layout_identity != self.layout.identity
            || owner
                .runtime
                .upgrade()
                .is_none_or(|runtime| runtime.identity != self.identity)
        {
            return Err(BudgetError::Invalid(
                "owner bundle belongs to another engine layout",
            ));
        }
        let token_identity = if let Some(token) = &token {
            let (generation, owner_id, peer_id) = token.identity();
            if *self.owner_generation.lock().unwrap() != Some(generation)
                || owner
                    .owner
                    .is_some_and(|owner| owner != (owner_id, peer_id))
            {
                return Err(BudgetError::Invalid(
                    "write token belongs to another owner generation",
                ));
            }
            Some((owner_id, peer_id))
        } else {
            None
        };
        let owner_marker_len = if token.is_some() {
            let marker = wb
                .peers
                .get(&0)
                .and_then(|peer| peer.states.get(DRAIN_OWNER_STATE_KEY))
                .filter(|marker| !marker.is_empty())
                .ok_or(BudgetError::Invalid(
                    "owner Ready must carry its durable marker",
                ))?;
            Some(marker.len() as u64)
        } else {
            None
        };
        if !wb.io_funding.is_empty() {
            return Err(BudgetError::Invalid("batch already has IO funding"));
        }
        let (actual, files) = self.footprint(wb)?;
        let remaining = owner.quote.limits.remaining(owner.usage)?;
        if actual.uncompressed_bytes > remaining.uncompressed_bytes
            || actual.log_entries > remaining.log_entries
            || actual.peer_images > remaining.peer_images
            || remaining.ready_batches == 0
        {
            return Err(BudgetError::Invalid(
                "complete Ready exceeds prepaid owner plan",
            ));
        }
        let mut stage_limits = actual;
        stage_limits.manifest_growth_bytes = 0;
        let write = self.layout.quote(stage_limits, 0)?;
        let mut state = self.state.lock().unwrap();
        let old_window = state.window_bound;
        let old_charge = self.layout.data.charge(old_window, 1)?;
        let mut next_window = old_window;
        let prepared = state
            .projection
            .project_and_fund(wb, files, |_, next, increase| {
                if increase > remaining.manifest_growth_bytes {
                    return Err(BudgetError::Invalid(
                        "complete Ready exceeds prepaid metadata growth",
                    ));
                }
                next_window = old_window.max(next);
                let desired = self.layout.data.charge(next_window, 1)?;
                let growth = DeviceCharge {
                    device: desired.device,
                    bytes: desired
                        .bytes
                        .checked_sub(old_charge.bytes)
                        .ok_or(BudgetError::Invalid("maintenance window regression"))?,
                };
                let usage = OwnerIoUsage {
                    uncompressed_bytes: owner
                        .usage
                        .uncompressed_bytes
                        .checked_add(actual.uncompressed_bytes)
                        .ok_or(BudgetError::Invalid("owner byte usage overflow"))?,
                    log_entries: owner
                        .usage
                        .log_entries
                        .checked_add(actual.log_entries)
                        .ok_or(BudgetError::Invalid("owner entry usage overflow"))?,
                    ready_batches: owner
                        .usage
                        .ready_batches
                        .checked_add(1)
                        .ok_or(BudgetError::Invalid("owner Ready usage overflow"))?,
                    manifest_growth_bytes: owner
                        .usage
                        .manifest_growth_bytes
                        .checked_add(increase)
                        .ok_or(BudgetError::Invalid("owner metadata usage overflow"))?,
                };
                let mut charges = write.charges();
                charges.push(growth);
                let mut ticket = owner.reservation.split(&charges)?;
                if growth.bytes != 0 {
                    let increment = match ticket.split(&[growth]) {
                        Ok(increment) => increment,
                        Err(error) => {
                            owner.reservation.merge(ticket)?;
                            return Err(error);
                        }
                    };
                    if let Err((error, increment)) = self.maintenance.absorb_reserved(increment) {
                        ticket.merge(increment)?;
                        owner.reservation.merge(ticket)?;
                        return Err(error);
                    }
                }
                Ok((
                    PreparedIo {
                        runtime: self.identity,
                        encoded_bytes: actual.uncompressed_bytes,
                        log_entries: actual.log_entries,
                        peer_images: actual.peer_images,
                        state_shapes: wb
                            .peers
                            .iter()
                            .flat_map(|(&peer_id, peer)| {
                                peer.states.iter().map(move |(key, value)| {
                                    ((peer_id, key.clone()), value.len() as u64)
                                })
                            })
                            .collect::<BTreeMap<_, _>>(),
                        ticket,
                        clear: None,
                        owner_marker_len,
                    },
                    usage,
                ))
            })?;
        state.window_bound = next_window;
        drop(state);
        owner.usage = prepared.1;
        if token_identity.is_some() {
            owner.owner = token_identity;
        }
        wb.io_funding.push(prepared.0);
        if let Some(mut token) = token {
            token.observe_ready(wb);
            wb.attach_owner_io(token);
        }
        Ok(owner.usage)
    }

    pub(crate) fn validate(&self, wb: &WriteBatch) -> Result<(), BudgetError> {
        if wb
            .peers
            .get(&0)
            .and_then(|peer| peer.states.get(DRAIN_OWNER_STATE_KEY))
            .is_some_and(|marker| !marker.is_empty())
            && !wb
                .io_funding
                .iter()
                .any(|funding| funding.owner_marker_len.is_some())
        {
            return Err(BudgetError::Invalid(
                "Store drain marker lost its owner IO token",
            ));
        }
        if wb.io_funding.iter().any(|funding| funding.clear.is_some()) {
            let isolated = wb.io_funding.len() == 1
                && wb.peers.len() == 1
                && wb.peers.get(&0).is_some_and(|peer| {
                    peer.region_id == 0
                        && peer.keyspace_id == 0
                        && peer.truncated_idx == 0
                        && peer.raft_logs.is_empty()
                        && peer.states.len() == 1
                        && peer
                            .states
                            .get(DRAIN_OWNER_STATE_KEY)
                            .is_some_and(|value| value.is_empty())
                });
            if !isolated {
                return Err(BudgetError::Invalid(
                    "owner clear must remain an isolated fixed-shape batch",
                ));
            }
        }
        for funding in &wb.io_funding {
            if let Some(length) = funding.owner_marker_len {
                if wb
                    .peers
                    .get(&0)
                    .and_then(|peer| peer.states.get(DRAIN_OWNER_STATE_KEY))
                    .is_none_or(|marker| marker.len() as u64 != length)
                {
                    return Err(BudgetError::Invalid(
                        "owner marker changed shape after funding",
                    ));
                }
            }
        }
        let (actual, _) = self.footprint(wb)?;
        let mut bytes = 0u64;
        let mut entries = 0u64;
        let mut peers = 0u64;
        for funding in &wb.io_funding {
            if funding.runtime != self.identity {
                return Err(BudgetError::Invalid(
                    "write funding belongs to another engine generation",
                ));
            }
            bytes = bytes
                .checked_add(funding.encoded_bytes)
                .ok_or(BudgetError::Invalid("write coverage overflow"))?;
            entries = entries
                .checked_add(funding.log_entries)
                .ok_or(BudgetError::Invalid("entry coverage overflow"))?;
            peers = peers
                .checked_add(funding.peer_images)
                .ok_or(BudgetError::Invalid("peer coverage overflow"))?;
        }
        for (&peer_id, peer) in &wb.peers {
            for (key, value) in &peer.states {
                if !value.is_empty()
                    && !wb.io_funding.iter().any(|funding| {
                        funding
                            .state_shapes
                            .get(&(peer_id, key.clone()))
                            .is_some_and(|&bound| value.len() as u64 <= bound)
                    })
                {
                    return Err(BudgetError::Invalid("metadata changed after prepayment"));
                }
            }
        }
        if wb.io_funding.is_empty()
            || bytes < actual.uncompressed_bytes
            || entries < actual.log_entries
            || peers < actual.peer_images
        {
            return Err(BudgetError::Invalid(
                "complete Ready was not prepaid before apply",
            ));
        }
        Ok(())
    }
}

impl OwnerIoBundle {
    /// Returns cumulative consumption for a same-batch fixed-length owner
    /// marker update. Restoring this owner must subtract it from original
    /// limits.
    pub fn usage(&self) -> OwnerIoUsage {
        self.usage
    }

    /// Funds the complete actual Ready, including its owner marker, from the
    /// original all-device bundle. No new business reservation is made here.
    pub fn fund_write(
        &mut self,
        wb: &mut WriteBatch,
        token: OwnerIoToken,
    ) -> Result<OwnerIoUsage, BudgetError> {
        let runtime = self
            .runtime
            .upgrade()
            .ok_or(BudgetError::Invalid("owner IO runtime is not active"))?;
        runtime.fund_owner(self, wb, Some(token))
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
        layout.quote_owner(small).unwrap_err();
        small = limits();
        small.ready_batches = 0;
        let seal = layout.quote_owner(small).unwrap();
        assert_eq!(seal.limits.ready_batches, 0);
        assert!(seal.primary.bytes > 0 && seal.manifest.bytes > 0);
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
        budget
            .available_bytes(data.metadata().unwrap().dev())
            .unwrap();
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
        LocalIoLayout::open(&data, Some(&alias), None, 1 << 20, 0).unwrap_err();
        LocalIoLayout::open(&data, None, Some(&alias), 1 << 20, 0).unwrap_err();
    }
    fn runtime() -> Arc<IoRuntime> {
        let layout = Arc::new(independent_layout());
        let budget = layout.new_budget(100).unwrap();
        assert!(budget.finish_sample(
            budget.begin_sample(),
            &[Some(1 << 34), Some(1 << 34), Some(1 << 34)]
        ));
        let projection = MetadataProjection::from_snapshot(std::iter::empty::<(
            u64,
            Vec<(bytes::Bytes, u64)>,
            u64,
        )>())
        .unwrap();
        IoRuntime::new(layout, budget, projection, 0, 255 << 20, 0).unwrap()
    }

    fn state_batch() -> WriteBatch {
        let mut wb = WriteBatch::new();
        wb.set_state(7, 7, 0, b"metadata", &[5; 128]);
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[0; 128]);
        wb
    }

    #[test]
    fn test_owner_funds_actual_batch_and_allows_only_equal_marker_shape() {
        let runtime = runtime();
        let mut bundle = runtime
            .reserve_owner(limits(), OwnerIoUsage::default())
            .unwrap();
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let session = registry.register(Uuid::new_v4(), 7).unwrap();
        let mut wb = state_batch();
        let usage = bundle
            .fund_write(&mut wb, session.begin_write().unwrap())
            .unwrap();
        assert_eq!(usage.ready_batches, 1);
        assert_eq!(usage.uncompressed_bytes, wb.estimated_size() as u64);
        runtime.validate(&wb).unwrap();
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[9; 128]);
        runtime.validate(&wb).unwrap();
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[9; 127]);
        runtime.validate(&wb).unwrap_err();
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[9; 128]);
        runtime.validate(&wb).unwrap();
        // A different retained key cannot hide under the same byte/count sum.
        wb.peers.get_mut(&7).unwrap().meta.remove_state(b"metadata");
        wb.set_state(7, 7, 0, b"new-meta", &[5; 128]);
        runtime.validate(&wb).unwrap_err();
        assert_eq!(bundle.usage(), usage);
    }

    #[test]
    fn test_metadata_failure_preserves_projection_owner_usage_and_original_ticket() {
        let runtime = runtime();
        let mut original = limits();
        original.manifest_growth_bytes = 0;
        let mut bundle = runtime
            .reserve_owner(original, OwnerIoUsage::default())
            .unwrap();
        let before = bundle.remaining_charges().to_vec();
        let image = runtime.state.lock().unwrap().projection.image_bound();
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let session = registry.register(Uuid::new_v4(), 7).unwrap();
        let mut wb = state_batch();
        bundle
            .fund_write(&mut wb, session.begin_write().unwrap())
            .unwrap_err();
        assert_eq!(bundle.remaining_charges(), before.as_slice());
        assert_eq!(bundle.usage(), OwnerIoUsage::default());
        assert_eq!(
            runtime.state.lock().unwrap().projection.image_bound(),
            image
        );
        assert!(wb.io_funding.is_empty());
        assert!(session.capture_barrier().is_some());
    }

    #[test]
    fn test_recovered_owner_uses_original_cumulative_ready_allowance() {
        let runtime = runtime();
        let mut original = limits();
        original.ready_batches = 1;
        let used = OwnerIoUsage {
            uncompressed_bytes: 100,
            log_entries: 1,
            ready_batches: 1,
            manifest_growth_bytes: 100,
        };
        let mut bundle = runtime.reserve_owner(original, used).unwrap();
        assert_eq!(bundle.usage(), used);
        assert_eq!(bundle.limits().ready_batches, 1);
        assert_eq!(
            original.remaining(used).unwrap().peer_images,
            original.peer_images
        );
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let session = registry.register(Uuid::new_v4(), 7).unwrap();
        bundle
            .fund_write(&mut state_batch(), session.begin_write().unwrap())
            .unwrap_err();
        assert_eq!(bundle.usage(), used);
    }

    #[test]
    fn test_wrong_engine_generation_cannot_reuse_prepaid_batch() {
        let first = runtime();
        let second = runtime();
        let mut wb = state_batch();
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, b"");
        first.prepare_internal(&mut wb, 0).unwrap();
        first.validate(&wb).unwrap();
        second.validate(&wb).unwrap_err();
        // Prepaying twice must not replenish the original owner's allowance.
        first.prepare_internal(&mut wb, 0).unwrap_err();
    }

    #[test]
    fn test_merging_prepaid_batches_preserves_every_state_shape() {
        let runtime = runtime();
        let mut first = state_batch();
        first.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, b"");
        let mut second = WriteBatch::new();
        second.set_state(8, 8, 0, b"split-child", &[6; 256]);
        runtime.prepare_internal(&mut first, 0).unwrap();
        runtime.prepare_internal(&mut second, 0).unwrap();
        first.merge_write_batch(second);
        runtime.validate(&first).unwrap();
        assert_eq!(first.io_funding.len(), 2);
    }

    #[test]
    fn test_bootstrap_copy_bound_includes_reused_slot_full_length() {
        let data = tempfile::tempdir().unwrap();
        let primary = tempfile::tempdir().unwrap();
        let secondary = tempfile::tempdir().unwrap();
        let layout = LocalIoLayout::open(
            data.path(),
            Some(primary.path()),
            Some(secondary.path()),
            1 << 20,
            1,
        )
        .unwrap();
        File::create(data.path().join("0.wal"))
            .unwrap()
            .set_len(8 << 20)
            .unwrap();
        let charges = layout.bootstrap_charges(4, true).unwrap();
        assert!(
            charges
                .iter()
                .filter(|charge| charge.bytes >= 16 << 20)
                .count()
                >= 3
        );
    }

    #[test]
    fn test_budgeted_engine_rejects_before_apply_when_headroom_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::Config::new(1 << 20);
        let engine = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: u64::MAX,
            },
        )
        .unwrap();
        let mut wb = WriteBatch::new();
        wb.set_state(7, 7, 0, b"metadata", b"data");
        engine.write(wb).unwrap_err();
        assert!(engine.get_state(7, b"metadata").is_none());
        engine.stop_worker(true);
    }

    #[test]
    fn test_owner_limits_append_finite_ready_sequences() {
        let first = OwnerIoLimits {
            uncompressed_bytes: 10,
            log_entries: 2,
            peer_images: 4,
            ready_batches: 3,
            manifest_growth_bytes: 5,
        };
        let second = OwnerIoLimits {
            uncompressed_bytes: 20,
            log_entries: 7,
            peer_images: 2,
            ready_batches: 11,
            manifest_growth_bytes: 13,
        };
        let combined = first.checked_add(second).unwrap();
        assert_eq!(combined.uncompressed_bytes, 30);
        assert_eq!(combined.log_entries, 9);
        assert_eq!(combined.peer_images, 4);
        assert_eq!(combined.ready_batches, 14);
        assert_eq!(combined.manifest_growth_bytes, 18);

        for overflowing in [
            OwnerIoLimits {
                uncompressed_bytes: u64::MAX,
                ..first
            },
            OwnerIoLimits {
                log_entries: u64::MAX,
                ..first
            },
            OwnerIoLimits {
                ready_batches: u64::MAX,
                ..first
            },
            OwnerIoLimits {
                manifest_growth_bytes: u64::MAX,
                ..first
            },
        ] {
            overflowing.checked_add(first).unwrap_err();
        }
    }

    #[test]
    fn test_engine_reports_exact_owner_io_footprint_without_reserving() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::Config::new(1 << 20);
        let engine = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let mut wb = WriteBatch::new();
        wb.set_state(7, 7, 0, b"metadata", &[5; 128]);
        wb.append_raft_log(7, 7, 0, &crate::test_util::make_log_data(10, 128));
        let footprint = engine.owner_io_footprint(&wb).unwrap();
        assert_eq!(footprint.uncompressed_bytes, wb.estimated_size() as u64);
        assert_eq!(footprint.log_entries, 1);
        assert_eq!(footprint.peer_images, 1);
        assert_eq!(footprint.ready_batches, 1);
        assert!(footprint.manifest_growth_bytes > 128);

        // A quote is read-only. The same batch can still be admitted normally.
        engine.prepare_io(&mut wb).unwrap();
        engine.write(wb).unwrap();
        engine.stop_worker(true);

        let disabled_dir = tempfile::tempdir().unwrap();
        let disabled = crate::RfEngine::open(disabled_dir.path(), &cfg, None, None).unwrap();
        disabled.owner_io_footprint(&WriteBatch::new()).unwrap_err();
        disabled.stop_worker(true);
    }

    #[test]
    fn test_budgeted_restart_preserves_historical_metadata_peak() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = crate::config::Config::new(4096);
        cfg.epoch_rotate_len = 8;
        cfg.delay_compaction_epoches = 1;
        cfg.disable_compaction = true;
        {
            let engine = crate::RfEngine::open(dir.path(), &cfg, None, None).unwrap();
            let mut large = WriteBatch::new();
            large.set_state(7, 7, 0, b"historical", &vec![5; 1 << 20]);
            engine.write(large).unwrap();
            let mut deleted = WriteBatch::new();
            deleted.set_state(7, 7, 0, b"historical", b"");
            engine.write(deleted).unwrap();
        }
        cfg.disable_compaction = false;
        let engine = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let runtime = engine.io_runtime.as_ref().unwrap();
        let state = runtime.state.lock().unwrap();
        assert!(state.window_bound >= 1 << 20);
        assert!(state.projection.image_bound() < 1 << 20);
        drop(state);
        assert!(engine.get_state(7, b"historical").is_none());
        engine.stop_worker(true);
    }
    #[test]
    fn test_exact_owner_plan_funds_every_tiny_ready_independent_rounding() {
        let runtime = runtime();
        let batch_bytes = state_batch().estimated_size() as u64;
        let original = OwnerIoLimits {
            uncompressed_bytes: batch_bytes * 128,
            log_entries: 0,
            peer_images: 2,
            ready_batches: 128,
            manifest_growth_bytes: 4096,
        };
        let mut bundle = runtime
            .reserve_owner(original, OwnerIoUsage::default())
            .unwrap();
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let session = registry.register(Uuid::new_v4(), 7).unwrap();
        let mut batches = Vec::new();
        for _ in 0..128 {
            let mut wb = state_batch();
            bundle
                .fund_write(&mut wb, session.begin_write().unwrap())
                .unwrap();
            batches.push(wb);
        }
        assert_eq!(
            bundle.usage().uncompressed_bytes,
            original.uncompressed_bytes
        );
        assert_eq!(bundle.usage().ready_batches, original.ready_batches);
        bundle
            .fund_write(&mut state_batch(), session.begin_write().unwrap())
            .unwrap_err();
    }
    #[test]
    fn test_finite_seal_plan_preserves_final_round_after_last_ready() {
        let runtime = runtime();
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let session = registry.register(Uuid::new_v4(), 7).unwrap();
        let mut original = limits();
        original.ready_batches = 1;
        let mut bundle = runtime
            .reserve_owner(original, OwnerIoUsage::default())
            .unwrap();
        assert_eq!(
            runtime
                .prepare_seal_round(&mut bundle, &session)
                .unwrap()
                .len(),
            1
        );
        let mut control = state_batch();
        bundle
            .fund_write(&mut control, session.begin_write().unwrap())
            .unwrap();
        assert_eq!(bundle.usage().ready_batches, 1);
        assert_eq!(
            runtime
                .prepare_seal_round(&mut bundle, &session)
                .unwrap()
                .len(),
            1
        );
        runtime
            .prepare_seal_round(&mut bundle, &session)
            .unwrap_err();
        bundle
            .fund_write(&mut state_batch(), session.begin_write().unwrap())
            .unwrap_err();
        let remaining = original.remaining(bundle.usage()).unwrap();
        assert_eq!(remaining.ready_batches, 0);
        // Recovery keeps the used Ready count, but still needs one physical
        // seal of the recovered baseline, paid from fresh actual free space.
        let mut recovered = runtime.reserve_owner(original, bundle.usage()).unwrap();
        assert_eq!(
            runtime
                .prepare_seal_round(&mut recovered, &session)
                .unwrap()
                .len(),
            1
        );
        runtime
            .prepare_seal_round(&mut recovered, &session)
            .unwrap_err();
        recovered
            .fund_write(&mut state_batch(), session.begin_write().unwrap())
            .unwrap_err();
    }

    #[test]
    fn test_owner_token_from_previous_engine_cannot_fund_or_seal() {
        let runtime = runtime();
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let foreign_registry = crate::reclamation::OwnerIoRegistry::new();
        let foreign = foreign_registry.register(Uuid::new_v4(), 7).unwrap();
        let mut bundle = runtime
            .reserve_owner(limits(), OwnerIoUsage::default())
            .unwrap();
        let before = bundle.remaining_charges().to_vec();
        bundle
            .fund_write(&mut state_batch(), foreign.begin_write().unwrap())
            .unwrap_err();
        runtime
            .prepare_seal_round(&mut bundle, &foreign)
            .unwrap_err();
        assert_eq!(bundle.remaining_charges(), before.as_slice());
        assert_eq!(bundle.usage(), OwnerIoUsage::default());
    }

    #[test]
    fn test_idle_owner_seal_waits_both_wal_copies_async_and_delayed_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let primary = tempfile::tempdir().unwrap();
        let secondary = tempfile::tempdir().unwrap();
        let mut cfg = crate::config::Config::new(64 << 20);
        cfg.wal_sync_dir = primary.path().to_str().unwrap().to_owned();
        cfg.wal_secondary_dir = secondary.path().to_str().unwrap().to_owned();
        cfg.epoch_rotate_len = 8;
        cfg.delay_compaction_epoches = 1;
        let engine = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let session = engine.register_owner_io(Uuid::new_v4(), 7).unwrap();
        let mut original = limits();
        original.ready_batches = 2;
        let mut owner = engine
            .reserve_owner_io(original, OwnerIoUsage::default())
            .unwrap();
        let mut first = state_batch();
        let mut live_control = crate::test_util::make_log_data(10, 128);
        live_control.set_context(vec![0x20].into());
        first.append_raft_log(7, 7, 0, &live_control);
        owner
            .fund_write(&mut first, session.begin_write().unwrap())
            .unwrap();
        engine.write(first).unwrap();
        let target = engine
            .current_epoch_id
            .load(std::sync::atomic::Ordering::SeqCst);
        let sealed = engine.seal_owner_io(&mut owner, &session).unwrap();
        futures::executor::block_on(sealed).unwrap().unwrap();
        assert!(
            engine
                .compacted_epoch
                .load(std::sync::atomic::Ordering::SeqCst)
                >= target
        );
        let retired = session.capture_barrier().unwrap();
        assert!(engine.owner_io.backing_retired(&retired));
        assert!(
            !engine
                .peers
                .peer_rlog_files
                .load()
                .get(&7)
                .unwrap()
                .is_empty(),
            "a persisted live control tail remains baseline occupancy, not reclaimed bytes"
        );
        assert!(
            engine.try_reclamation_proof(&retired).is_none(),
            "clear/rollover is not wired yet"
        );
        // A new control-only Ready dirties the new epoch, yet its original
        // quota includes another seal without any unrelated business write.
        let mut control = state_batch();
        control.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[8; 128]);
        owner
            .fund_write(&mut control, session.begin_write().unwrap())
            .unwrap();
        engine.write(control).unwrap();
        let sealed = engine.seal_owner_io(&mut owner, &session).unwrap();
        futures::executor::block_on(sealed).unwrap().unwrap();
        assert_eq!(owner.usage().ready_batches, 2);
        assert!(session.capture_barrier().is_some());
        owner
            .fund_write(&mut state_batch(), session.begin_write().unwrap())
            .unwrap_err();
        engine.stop_worker(true);
    }

    #[test]
    fn test_three_copy_log_store_profile_requires_full_finite_plan_on_occupied_disk() {
        let mut layout = independent_layout();
        // Model Linux 4K filesystems and three distinct paths on one device.
        layout.primary.device = 1;
        layout.secondary.as_mut().unwrap().device = 1;
        layout.devices.truncate(1);
        let profile = OwnerIoLimits {
            uncompressed_bytes: (256 + 128) << 20,
            log_entries: 1024,
            peer_images: 2,
            ready_batches: 1024,
            manifest_growth_bytes: 16 << 20,
        };
        let quote = layout.quote_owner(profile).unwrap();
        let required = quote
            .charges()
            .iter()
            .map(|charge| charge.bytes)
            .sum::<u64>();
        let retained = 16 << 20;
        let floor = 64 << 20;
        let budget = layout.new_budget(floor).unwrap();
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(5 << 30)]));
        let window = budget
            .reserve_maintenance_window(&[layout.data.charge(retained, 1).unwrap()], 0)
            .unwrap();
        let empty_quote = layout
            .quote_owner(profile)
            .unwrap()
            .reserve(&budget, 0)
            .unwrap();
        drop(empty_quote);
        assert!(
            required > 1 << 30,
            "one GiB is not enough for this finite three-copy plan"
        );
        let occupied_free = required + retained + floor - 1;
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(occupied_free)]));
        layout
            .quote_owner(profile)
            .unwrap()
            .reserve(&budget, 0)
            .unwrap_err();
        let exact_free = required + layout.data.charge(retained, 1).unwrap().bytes + floor;
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(exact_free)]));
        let funded = layout
            .quote_owner(profile)
            .unwrap()
            .reserve(&budget, 0)
            .unwrap();
        eprintln!(
            "three-copy 4K profile: plan={} retained_escrow={} floor={} total_required_free={} bytes",
            required,
            layout.data.charge(retained, 1).unwrap().bytes,
            floor,
            exact_free
        );
        drop(funded);
        drop(window);
    }
    fn restored_runtime() -> (
        Arc<IoRuntime>,
        crate::reclamation::OwnerIoRegistry,
        OwnerIoSession,
    ) {
        let layout = Arc::new(independent_layout());
        let budget = layout.new_budget(100).unwrap();
        assert!(budget.finish_sample(
            budget.begin_sample(),
            &[Some(1 << 34), Some(1 << 34), Some(1 << 34)]
        ));
        let projection = MetadataProjection::from_snapshot([(
            0,
            vec![(bytes::Bytes::copy_from_slice(DRAIN_OWNER_STATE_KEY), 128)],
            0,
        )])
        .unwrap();
        let runtime = IoRuntime::new(layout, budget, projection, 0, 255 << 20, 0).unwrap();
        let registry = crate::reclamation::OwnerIoRegistry::new();
        runtime
            .bind_owner_generation(registry.generation())
            .unwrap();
        let session = registry.register_at(Uuid::new_v4(), 7, 1).unwrap();
        session.initialize_marker(Some(bytes::Bytes::from(vec![3; 128])));
        registry.observe_manifest(
            1,
            true,
            Default::default(),
            Some(bytes::Bytes::from(vec![3; 128])),
        );
        (runtime, registry, session)
    }

    #[test]
    fn test_failed_clear_rollover_keeps_original_usage_projection_and_both_partitions() {
        let (runtime, registry, session) = restored_runtime();
        let mut owner = runtime
            .reserve_owner(limits(), OwnerIoUsage::default())
            .unwrap();
        let business = owner.reservation.charges().to_vec();
        let backend = owner
            .backend
            .as_ref()
            .unwrap()
            .reservation
            .charges()
            .to_vec();
        let image = runtime.state.lock().unwrap().projection.image_bound();
        let barrier = session.capture_barrier().unwrap();
        runtime
            .prepare_reclamation_with_sampler(&registry, &barrier, &mut owner, true, || {
                assert!(runtime.budget.finish_sample(
                    runtime.budget.begin_sample(),
                    &[Some(100), Some(100), Some(100)]
                ));
            })
            .unwrap_err();
        assert_eq!(owner.reservation.charges(), business.as_slice());
        assert_eq!(
            owner.backend.as_ref().unwrap().reservation.charges(),
            backend.as_slice()
        );
        assert_eq!(owner.usage(), OwnerIoUsage::default());
        assert_eq!(
            runtime.state.lock().unwrap().projection.image_bound(),
            image
        );
        assert!(runtime.pending_clear.lock().unwrap().is_empty());
        drop(session.begin_write().unwrap()); // Failure did not seal the owner.
    }

    #[test]
    fn test_pending_clear_rolls_at_low_space_and_drop_keeps_next_claim() {
        let (runtime, registry, session) = restored_runtime();
        let original = limits();
        let mut owner = runtime
            .reserve_owner(original, OwnerIoUsage::default())
            .unwrap();
        let next = runtime.layout.quote_owner(original).unwrap();
        let mut clear = WriteBatch::new();
        clear.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, b"");
        let (mut cost, _) = runtime.footprint(&clear).unwrap();
        cost.manifest_growth_bytes = 0;
        let clear_cost = runtime.layout.quote(cost, 0).unwrap();
        let image = runtime.state.lock().unwrap().window_bound;
        let mut free = [100u64; 3];
        for charge in next
            .charges()
            .into_iter()
            .chain(clear_cost.charges())
            .chain([runtime.layout.data.charge(image, 1).unwrap()])
        {
            free[(charge.device - 1) as usize] += charge.bytes;
        }
        let observe = || {
            assert!(
                runtime
                    .budget
                    .finish_sample(runtime.budget.begin_sample(), &free.map(Some))
            );
        };
        observe();
        runtime
            .layout
            .quote_owner(original)
            .unwrap()
            .reserve(&runtime.budget, 0)
            .unwrap_err();
        let barrier = session.capture_barrier().unwrap();
        let pending = runtime
            .prepare_reclamation_with_sampler(&registry, &barrier, &mut owner, true, observe)
            .unwrap()
            .unwrap();
        session.begin_write().unwrap_err();
        assert!(!pending.is_durable());
        let pending = pending.finish().unwrap_err();
        drop(pending);
        assert_eq!(runtime.budget.available_bytes(1).unwrap(), 100);
        assert_eq!(runtime.pending_clear.lock().unwrap().len(), 1);
        let pending = runtime.pending_clear.lock().unwrap()[&session.owner_id()].handle();
        assert!(!pending.is_durable());
        assert!(!pending.is_failed());
        // A handle can neither expose the clear for a different incarnation,
        // nor claim the next plan before the isolated clear has synced.
        match pending.take_clear(Uuid::new_v4(), runtime.identity()) {
            Err(_) => {}
            Ok(_) => panic!("foreign clear callback was accepted"),
        }
        assert!(!runtime.pending_clear.lock().unwrap()[&session.owner_id()].finished());
    }

    #[test]
    fn test_isolated_clear_syncs_all_copies_without_more_business() {
        let dir = tempfile::tempdir().unwrap();
        let primary = tempfile::tempdir().unwrap();
        let secondary = tempfile::tempdir().unwrap();
        let mut cfg = crate::config::Config::new(64 << 20);
        cfg.wal_sync_dir = primary.path().to_str().unwrap().to_owned();
        cfg.wal_secondary_dir = secondary.path().to_str().unwrap().to_owned();
        let engine = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let session = engine.register_owner_io(Uuid::new_v4(), 7).unwrap();
        let mut owner = engine
            .reserve_owner_io(limits(), OwnerIoUsage::default())
            .unwrap();
        let mut wb = state_batch();
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[0; 128]);
        owner
            .fund_write(&mut wb, session.begin_write().unwrap())
            .unwrap();
        // Same-size counter backfill must become the expected durable image,
        // rather than the placeholder observed by the funding operation.
        wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[3; 128]);
        engine.write(wb).unwrap();
        futures::executor::block_on(engine.seal_owner_io(&mut owner, &session).unwrap())
            .unwrap()
            .unwrap();
        let barrier = session.capture_barrier().unwrap();
        let pending = engine
            .prepare_owner_reclamation(&barrier, &mut owner)
            .unwrap()
            .unwrap();
        assert!(!pending.is_durable());
        assert!(engine.get_state(0, DRAIN_OWNER_STATE_KEY).is_some());
        drop(pending); // The runtime still owns the full private next claim.
        let pending = engine
            .prepare_owner_reclamation(&barrier, &mut owner)
            .unwrap()
            .unwrap();
        engine.persist_owner_clear(&pending).unwrap();
        assert!(crate::test_util::try_wait(|| pending.is_durable(), 5));
        assert!(engine.get_state(0, DRAIN_OWNER_STATE_KEY).is_none());
        session.begin_write().unwrap_err();
        let duplicate = engine
            .prepare_owner_reclamation(&barrier, &mut owner)
            .unwrap()
            .unwrap();
        let mut next = pending.finish().unwrap();
        duplicate.finish().unwrap_err();
        assert_eq!(next.usage(), OwnerIoUsage::default());
        assert_eq!(next.limits().ready_batches, limits().ready_batches);
        let later = engine.register_owner_io(Uuid::new_v4(), 8).unwrap();
        let mut later_batch = WriteBatch::new();
        later_batch.set_state(8, 8, 0, b"metadata", &[5; 128]);
        later_batch.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[4; 128]);
        owner
            .fund_write(&mut later_batch, later.begin_write().unwrap())
            .unwrap_err();
        next.fund_write(&mut later_batch, later.begin_write().unwrap())
            .unwrap();
        engine.write(later_batch).unwrap();
        engine.stop_worker(true);
    }

    #[test]
    fn test_restart_before_clear_keeps_marker_and_rejects_old_clear_callback() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::Config::new(64 << 20);
        let identity = Uuid::new_v4();
        let pending;
        {
            let engine = crate::RfEngine::open_with_io_budget(
                dir.path(),
                &cfg,
                None,
                None,
                crate::IoAdmissionConfig {
                    minimum_free: 0,
                    admission_headroom: 0,
                },
            )
            .unwrap();
            let session = engine.register_owner_io(identity, 7).unwrap();
            let mut owner = engine
                .reserve_owner_io(limits(), OwnerIoUsage::default())
                .unwrap();
            let mut wb = state_batch();
            wb.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[3; 128]);
            owner
                .fund_write(&mut wb, session.begin_write().unwrap())
                .unwrap();
            engine.write(wb).unwrap();
            futures::executor::block_on(engine.seal_owner_io(&mut owner, &session).unwrap())
                .unwrap()
                .unwrap();
            pending = engine
                .prepare_owner_reclamation(&session.capture_barrier().unwrap(), &mut owner)
                .unwrap()
                .unwrap();
            engine.stop_worker(true);
        }
        let reopened = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        assert_eq!(
            reopened
                .get_state(0, DRAIN_OWNER_STATE_KEY)
                .unwrap()
                .as_ref(),
            &[3; 128]
        );
        reopened.persist_owner_clear(&pending).unwrap_err();
        assert!(!pending.is_durable());
        let recovered = reopened.register_owner_io(identity, 7).unwrap();
        assert!(recovered.capture_barrier().is_some());
        reopened.stop_worker(true);
    }
    #[test]
    fn test_applied_only_marker_cannot_authorize_public_reclamation() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::Config::new(64 << 20);
        let engine = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let session = engine.register_owner_io(Uuid::new_v4(), 7).unwrap();
        let mut owner = engine
            .reserve_owner_io(limits(), OwnerIoUsage::default())
            .unwrap();
        let mut applied = state_batch();
        owner
            .fund_write(&mut applied, session.begin_write().unwrap())
            .unwrap();
        engine.apply(&applied); // Deliberately not persisted to any WAL.
        let (_, owners, funding) = applied.into_io_parts();
        // Simulate an erroneous early IO callback: the independent durable
        // MANIFEST-marker fence must still prevent public owner reclamation.
        for token in owners {
            token.complete();
        }
        drop(funding);
        futures::executor::block_on(engine.seal_owner_io(&mut owner, &session).unwrap())
            .unwrap()
            .unwrap();
        assert!(engine.get_state(0, DRAIN_OWNER_STATE_KEY).is_some());
        let barrier = session.capture_barrier().unwrap();
        assert!(engine.owner_io.backing_retired(&barrier));
        assert!(
            engine
                .prepare_owner_reclamation(&barrier, &mut owner)
                .unwrap()
                .is_none(),
            "an in-memory marker is not a durable owner record"
        );
        drop(session.begin_write().unwrap());
        engine.stop_worker(true);
    }

    #[test]
    fn test_modified_or_failed_clear_stays_private_and_cannot_release_next_plan() {
        let (runtime, registry, session) = restored_runtime();
        let mut owner = runtime
            .reserve_owner(limits(), OwnerIoUsage::default())
            .unwrap();
        let barrier = session.capture_barrier().unwrap();
        let pending = runtime
            .prepare_reclamation_with_sampler(&registry, &barrier, &mut owner, true, || {
                assert!(runtime.budget.finish_sample(
                    runtime.budget.begin_sample(),
                    &[Some(1 << 34), Some(1 << 34), Some(1 << 34)]
                ));
            })
            .unwrap()
            .unwrap();
        let mut clear = pending
            .take_clear(registry.generation(), runtime.identity())
            .unwrap()
            .unwrap();
        runtime.validate(&clear).unwrap();
        clear
            .peers
            .get_mut(&0)
            .unwrap()
            .meta
            .remove_state(DRAIN_OWNER_STATE_KEY);
        clear.set_state(0, 0, 0, b"\x0ewitness-drain-v2", b"");
        assert_eq!(clear.estimated_size(), 67);
        runtime.validate(&clear).unwrap_err();
        clear.set_state(0, 0, 0, b"other-key", b"");
        runtime.validate(&clear).unwrap_err();
        pending.fail();
        assert!(pending.is_failed());
        let pending = pending.finish().unwrap_err();
        drop(pending);
        assert!(!runtime.pending_clear.lock().unwrap()[&session.owner_id()].finished());
    }

    #[test]
    fn test_drop_after_durable_clear_releases_plan_and_restart_has_no_owner_marker() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::Config::new(64 << 20);
        {
            let engine = crate::RfEngine::open_with_io_budget(
                dir.path(),
                &cfg,
                None,
                None,
                crate::IoAdmissionConfig {
                    minimum_free: 0,
                    admission_headroom: 0,
                },
            )
            .unwrap();
            let session = engine.register_owner_io(Uuid::new_v4(), 7).unwrap();
            let mut owner = engine
                .reserve_owner_io(limits(), OwnerIoUsage::default())
                .unwrap();
            let mut wb = state_batch();
            owner
                .fund_write(&mut wb, session.begin_write().unwrap())
                .unwrap();
            engine.write(wb).unwrap();
            futures::executor::block_on(engine.seal_owner_io(&mut owner, &session).unwrap())
                .unwrap()
                .unwrap();
            let pending = engine
                .prepare_owner_reclamation(&session.capture_barrier().unwrap(), &mut owner)
                .unwrap()
                .unwrap();
            engine.persist_owner_clear(&pending).unwrap();
            assert!(crate::test_util::try_wait(|| pending.is_durable(), 5));
            let runtime = engine.io_runtime.as_ref().unwrap();
            let retained = runtime.pending_clear.lock().unwrap()[&session.owner_id()].clone();
            drop(pending);
            assert!(retained.finished());
            engine.stop_worker(true);
        }
        let reopened = crate::RfEngine::open_with_io_budget(
            dir.path(),
            &cfg,
            None,
            None,
            crate::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        assert!(reopened.get_state(0, DRAIN_OWNER_STATE_KEY).is_none());
        let fake = reopened.register_owner_io(Uuid::new_v4(), 7).unwrap();
        let mut owner = reopened
            .reserve_owner_io(limits(), OwnerIoUsage::default())
            .unwrap();
        reopened
            .prepare_owner_reclamation(&fake.capture_barrier().unwrap(), &mut owner)
            .unwrap_err();
        reopened.stop_worker(true);
    }
    #[test]
    fn test_header_only_seal_replays_following_normal_writes_after_restart() {
        for double in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let primary = tempfile::tempdir().unwrap();
            let secondary = tempfile::tempdir().unwrap();
            let mut cfg = crate::config::Config::new(64 << 20);
            if double {
                cfg.wal_sync_dir = primary.path().to_str().unwrap().to_owned();
                cfg.wal_secondary_dir = secondary.path().to_str().unwrap().to_owned();
            }
            {
                let engine = crate::RfEngine::open_with_io_budget(
                    dir.path(),
                    &cfg,
                    None,
                    None,
                    crate::IoAdmissionConfig {
                        minimum_free: 0,
                        admission_headroom: 0,
                    },
                )
                .unwrap();
                if double {
                    for slot in 0..cfg.epoch_rotate_len {
                        assert!(secondary.path().join(format!("{}.wal", slot)).exists());
                    }
                }
                let session = engine.register_owner_io(Uuid::new_v4(), 7).unwrap();
                let mut owner = engine
                    .reserve_owner_io(limits(), OwnerIoUsage::default())
                    .unwrap();
                let mut owned = state_batch();
                owner
                    .fund_write(&mut owned, session.begin_write().unwrap())
                    .unwrap();
                engine.write(owned).unwrap();
                futures::executor::block_on(engine.seal_owner_io(&mut owner, &session).unwrap())
                    .unwrap()
                    .unwrap();
                let mut after = WriteBatch::new();
                after.set_state(9, 9, 0, b"after-seal", b"must-survive");
                engine.write(after).unwrap();
                engine.stop_worker(true);
            }
            let reopened = crate::RfEngine::open_with_io_budget(
                dir.path(),
                &cfg,
                None,
                None,
                crate::IoAdmissionConfig {
                    minimum_free: 0,
                    admission_headroom: 0,
                },
            )
            .unwrap();
            assert_eq!(
                reopened.get_state(9, b"after-seal").unwrap().as_ref(),
                b"must-survive"
            );
            reopened.stop_worker(true);
        }
    }
}
