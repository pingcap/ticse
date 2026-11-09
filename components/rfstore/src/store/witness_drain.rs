// Copyright 2026 PingCAP, Inc.

//! Store-wide ownership of a pre-reserved witness recovery window. Choosing an
//! owner and holding its complete IO bundle are one atomic decision. Logical
//! checkpoint progress never releases this owner without backend reclamation.

use std::sync::{Mutex, MutexGuard};

use bytes::{Buf, BufMut};
use kvproto::{
    metapb::{Region, RegionEpoch},
    raft_serverpb::PeerState,
};
use protobuf::Message;
use raft_proto::eraftpb::Entry;
use rfengine::{
    DRAIN_OWNER_STATE_KEY, LogicalWriteSet, OwnerIoBundle, OwnerIoLimits, OwnerIoSession,
    OwnerIoUsage, PendingReclamation, RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX, RfEngine,
    TRUNCATE_ALL_INDEX, WITNESS_DFS_GC_FENCE_KEY, WriteBatch,
};
use uuid::Uuid;

use super::{
    peer_storage::load_last_peer_state,
    witness_admission::{WitnessReadyEffects, WitnessReadyProjection},
    witness_pressure::{is_business_entry, is_witness_recovery_noop},
};
use crate::{Error, Result};

// Store-owned metadata deliberately survives peer removal, like namespace
// capability fences. Its lifecycle is separate from region tombstone cleanup.
const ACTIVE_RECORD_VERSION: u64 = 4;
const TOMBSTONED_RECORD_VERSION: u64 = 5;
// Recovery-only episodes carry no Full flush or business allowance. Keep the
// same marker size, but reject interpretation by older drain-only readers.
const RECOVERY_ACTIVE_RECORD_VERSION: u64 = 6;
const RECOVERY_TOMBSTONED_RECORD_VERSION: u64 = 7;
// Version, UUID and 31 fixed-width words. Versions 2/3 deliberately fail
// closed: their physical quote did not reserve recovery-election IO and their
// shorter marker cannot be expanded safely after disk pressure begins.
const RECORD_BYTES: usize = 32 * 8 + 16;

/// Add the fixed Store owner marker to every finite Ready/state batch in a
/// complete plan. The marker shares each batch with Region work, so its bytes
/// and peer image are an overlay rather than another Ready sequence. Its key
/// and value keep one fixed shape; only the first write can grow MANIFEST.
pub(crate) fn include_drain_owner_marker_io(
    raft: &RfEngine,
    plan: OwnerIoLimits,
    maximum_peer_images_with_marker: u64,
) -> Result<OwnerIoLimits> {
    include_owner_marker_io(raft, plan, maximum_peer_images_with_marker, true)
}

/// Add repeated fixed-width marker bytes to a sub-plan after the triggering
/// Ready has already created the Store key. The sub-plan therefore needs no
/// second MANIFEST-growth allowance for that marker.
pub(crate) fn include_existing_drain_owner_marker_io(
    raft: &RfEngine,
    plan: OwnerIoLimits,
    maximum_peer_images_with_marker: u64,
) -> Result<OwnerIoLimits> {
    include_owner_marker_io(raft, plan, maximum_peer_images_with_marker, false)
}

fn include_owner_marker_io(
    raft: &RfEngine,
    plan: OwnerIoLimits,
    maximum_peer_images_with_marker: u64,
    include_manifest_growth: bool,
) -> Result<OwnerIoLimits> {
    if plan.ready_batches == 0 || plan.peer_images == 0 {
        return Err(tikv_util::box_err!("empty witness owner IO plan"));
    }
    let maximum_marker_peer_images = plan
        .peer_images
        .checked_add(1)
        .ok_or_else(|| Error::Other(tikv_util::box_err!("owner marker peers overflow")))?;
    if !(plan.peer_images..=maximum_marker_peer_images).contains(&maximum_peer_images_with_marker) {
        return Err(tikv_util::box_err!(
            "invalid witness owner marker peer overlay"
        ));
    }
    let mut marker = WriteBatch::new();
    marker.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[0; RECORD_BYTES]);
    let marker = raft.owner_io_footprint(&marker)?;
    debug_assert_eq!(marker.log_entries, 0);
    debug_assert_eq!(marker.peer_images, 1);
    debug_assert_eq!(marker.ready_batches, 1);
    Ok(OwnerIoLimits {
        uncompressed_bytes: marker
            .uncompressed_bytes
            .checked_mul(plan.ready_batches)
            .and_then(|bytes| plan.uncompressed_bytes.checked_add(bytes))
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner marker bytes overflow")))?,
        log_entries: plan.log_entries,
        peer_images: maximum_peer_images_with_marker,
        ready_batches: plan.ready_batches,
        manifest_growth_bytes: if include_manifest_growth {
            plan.manifest_growth_bytes
                .checked_add(marker.manifest_growth_bytes)
                .ok_or_else(|| {
                    Error::Other(tikv_util::box_err!("owner marker metadata overflow"))
                })?
        } else {
            plan.manifest_growth_bytes
        },
    })
}

/// Durable owner lifecycle. The version word carries this state without
/// changing the funded marker's fixed on-disk size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainOwnerState {
    /// The owner still has a live witness peer and may publish funded IO.
    Active,
    /// The peer was removed, but its Store-wide physical claim remains held.
    Tombstoned,
}

/// A funded owner task may carry the sticky DFS fence or an identity-bound
/// outgoing snapshot root alongside its owner marker. No other Store image is
/// part of the finite owner IO plan.
pub(crate) fn valid_owner_store_state(batch: &WriteBatch, expect_marker: bool) -> bool {
    let mut valid = true;
    let mut marker_seen = false;
    let mut fence_seen = false;
    let mut root_seen = false;
    batch.iterate_peer_states_bytes(0, |key, value| {
        if key.as_ref() == DRAIN_OWNER_STATE_KEY {
            marker_seen = true;
            valid &= expect_marker && !value.is_empty();
        } else if key.as_ref() == WITNESS_DFS_GC_FENCE_KEY {
            fence_seen = true;
            valid &= value.as_ref() == [1];
        } else if key.first() == Some(&RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX) && key.len() == 17 {
            root_seen = true;
            if !value.is_empty() {
                let mut roots = kvenginepb::ChangeSets::default();
                valid &= roots.merge_from_bytes(value).is_ok()
                    && roots.get_unknown_fields().iter().next().is_none();
            }
        } else if super::file_refs::valid_recovery_snapshot_budget(key, value) {
            root_seen = true;
        } else {
            valid = false;
        }
    });
    batch.read_peer_logs(0, |logs| valid &= logs.is_empty());
    let has_store_image = marker_seen || fence_seen || root_seen;
    valid
        && marker_seen == expect_marker
        && batch.get_truncated_idx(0) == has_store_image.then_some(0)
        && batch.get_region_peer_map().get(&0).copied() == has_store_image.then_some(0)
}

/// Fixed limits of one drain episode. A term change cannot renew either limit.
#[derive(Clone, Copy, Debug)]
pub struct DrainLimits {
    /// Payload allowance for this episode, never renewed by terms or restart.
    pub business_bytes: u64,
    /// Complete finite all-copy plan, produced from the admitted metadata and
    /// control plan. A raw byte sum or per-Region pressure hint is
    /// insufficient.
    pub io: OwnerIoLimits,
    /// Protected subset of `io` used only by W election, F repair and typed
    /// leadership transfer. Full flush/control work cannot consume it.
    pub recovery_io: OwnerIoLimits,
    /// Number of future SwitchMemTable/flush entries covered by the immutable
    /// Full drain evidence. The triggering exact Ready is accounted
    /// separately and does not consume this counter.
    pub full_control_entries: u64,
}

/// Log/checkpoint state before the first entry borrows the recovery window.
#[derive(Clone, Copy, Debug)]
pub struct DrainStart {
    pub data_persisted_index: u64,
    pub truncated_index: u64,
    pub last_index: u64,
}

/// Stable owner identity and bounded debt, persisted with its accepted logs.
#[derive(Clone, Debug)]
pub struct DrainOwnerRecord {
    id: Uuid,
    state: DrainOwnerState,
    region_id: u64,
    peer_id: u64,
    term: u64,
    epoch: RegionEpoch,
    limits: DrainLimits,
    business_used: u64,
    io_used: OwnerIoUsage,
    recovery_io_used: OwnerIoUsage,
    full_control_entries_used: u64,
    required_data_index: u64,
    accepted_through: u64,
    initial_data_index: u64,
    initial_truncated_index: u64,
}

impl DrainOwnerRecord {
    /// Read the durable snapshot-generation owner for storage preflight.
    /// The online Ready projector also receives the selected in-memory UUID,
    /// so even a first, not-yet-persisted owner cannot pin without a charge.
    pub(crate) fn durable_snapshot_owner(raft: &RfEngine, region_id: u64) -> Result<Option<Uuid>> {
        let Some(value) = raft.get_state(0, DRAIN_OWNER_STATE_KEY) else {
            return Ok(None);
        };
        let record = Self::decode(&value)?;
        if record.region_id != region_id || record.state != DrainOwnerState::Active {
            return Err(tikv_util::box_err!(
                "another or terminal owner blocks recovery snapshot"
            ));
        }
        Ok(Some(record.id))
    }

    /// Describe a candidate; `StoreDrainOwner::try_select` is the only
    /// operation that chooses it and acquires the corresponding complete
    /// physical bundle.
    pub fn candidate(
        region: &Region,
        peer_id: u64,
        term: u64,
        start: DrainStart,
        limits: DrainLimits,
    ) -> Result<Self> {
        if limits.business_bytes == 0 || limits.full_control_entries == 0 {
            return Err(tikv_util::box_err!("empty Full witness drain allowance"));
        }
        Self::candidate_with_limits(region, peer_id, term, start, limits)
    }

    /// Describe a local election/repair episode with no future Full flush or
    /// business input. Its entire finite quote is protected recovery IO. This
    /// remains unselected until `StoreDrainOwner::try_select` atomically
    /// acquires the complete physical bundle, including an idle prepaid one.
    pub fn recovery_candidate(
        region: &Region,
        peer_id: u64,
        term: u64,
        start: DrainStart,
        io: OwnerIoLimits,
    ) -> Result<Self> {
        Self::candidate_with_limits(
            region,
            peer_id,
            term,
            start,
            DrainLimits {
                business_bytes: 0,
                full_control_entries: 0,
                io,
                recovery_io: io,
            },
        )
    }

    fn candidate_with_limits(
        region: &Region,
        peer_id: u64,
        term: u64,
        start: DrainStart,
        limits: DrainLimits,
    ) -> Result<Self> {
        validate_partitioned_io(limits, OwnerIoUsage::default(), OwnerIoUsage::default())?;
        if term == 0
            || region.get_id() == 0
            || limits.io.ready_batches == 0
            || limits.io.log_entries == 0
            || limits.io.peer_images < 2
            || limits.io.uncompressed_bytes < limits.business_bytes
            || limits.io.manifest_growth_bytes == 0
            || !region
                .get_peers()
                .iter()
                .any(|peer| peer.get_id() == peer_id && peer.get_is_witness())
            || start.truncated_index > start.data_persisted_index
            || start.data_persisted_index > start.last_index
        {
            return Err(tikv_util::box_err!("invalid witness drain candidate"));
        }
        Ok(Self {
            id: Uuid::new_v4(),
            state: DrainOwnerState::Active,
            region_id: region.get_id(),
            peer_id,
            term,
            epoch: region.get_region_epoch().clone(),
            limits,
            business_used: 0,
            io_used: OwnerIoUsage::default(),
            recovery_io_used: OwnerIoUsage::default(),
            full_control_entries_used: 0,
            // Logs after the durable DFS checkpoint remain as the retained
            // suffix. They are fenced independently by `accepted_through` and
            // must not turn control entries (notably the ChangeSet proving
            // this checkpoint) into an impossible newer data boundary. Only
            // business entries accepted after owner selection advance it.
            required_data_index: start.data_persisted_index,
            accepted_through: start.last_index,
            initial_data_index: start.data_persisted_index,
            initial_truncated_index: start.truncated_index,
        })
    }

    /// Identity of this one drain episode, stable across restart.
    pub fn id(&self) -> Uuid {
        self.id
    }
    /// Durable terminal state, independent of the existence of a live peer.
    pub fn state(&self) -> DrainOwnerState {
        self.state
    }
    /// Region that exclusively owns the Store recovery window.
    pub fn region_id(&self) -> u64 {
        self.region_id
    }
    /// Witness peer covered by the original physical bundle.
    pub fn peer_id(&self) -> u64 {
        self.peer_id
    }
    /// Latest Region epoch covered by a funded Ready.
    pub fn epoch(&self) -> &RegionEpoch {
        &self.epoch
    }
    /// Immutable original business and all-copy IO limits.
    pub fn limits(&self) -> DrainLimits {
        self.limits
    }
    /// A local recovery episode cannot admit future business or Full flush
    /// entries. The zero allowances are persisted with a distinct format.
    pub fn is_recovery_only(&self) -> bool {
        self.limits.business_bytes == 0 && self.limits.full_control_entries == 0
    }
    /// Persisted cumulative business payload, including overwritten debt.
    pub fn business_used(&self) -> u64 {
        self.business_used
    }
    /// Checkpoint needed to cover the surviving accepted business prefix.
    pub fn required_data_index(&self) -> u64 {
        self.required_data_index
    }

    /// Highest log index already accepted into a funded owner Ready.
    pub(crate) fn accepted_through(&self) -> u64 {
        self.accepted_through
    }

    /// Future Full flush/control entries still covered by the immutable plan.
    pub(crate) fn remaining_full_control_entries(&self) -> u64 {
        self.limits
            .full_control_entries
            .checked_sub(self.full_control_entries_used)
            .expect("validated witness control usage")
    }

    /// Recovery log entries still covered by the protected sub-plan.
    pub(crate) fn remaining_recovery_log_entries(&self) -> u64 {
        self.limits
            .recovery_io
            .log_entries
            .checked_sub(self.recovery_io_used.log_entries)
            .expect("validated witness recovery usage")
    }

    /// Whether this owner has funded election/recovery work after its
    /// triggering Ready, including no-op slots sharing a metadata/root batch.
    /// Ordinary Full flush work cannot set this.
    pub(crate) fn recovery_started(&self) -> bool {
        self.recovery_io_used != OwnerIoUsage::default()
    }

    /// Remaining all-copy work after a restart. Completed and uncertain IO is
    /// accounted by fresh physical samples; original limits never replenish.
    pub fn remaining_io(&self) -> Result<OwnerIoLimits> {
        self.limits
            .io
            .remaining(self.io_used)
            .map_err(|error| Error::Other(Box::new(error)))
    }

    /// Same-batch persisted consumption of the original complete IO plan.
    pub fn io_used(&self) -> OwnerIoUsage {
        self.io_used
    }

    fn encode(&self) -> Vec<u8> {
        let mut value = Vec::with_capacity(RECORD_BYTES);
        value.put_u64_le(match (self.is_recovery_only(), self.state) {
            (false, DrainOwnerState::Active) => ACTIVE_RECORD_VERSION,
            (false, DrainOwnerState::Tombstoned) => TOMBSTONED_RECORD_VERSION,
            (true, DrainOwnerState::Active) => RECOVERY_ACTIVE_RECORD_VERSION,
            (true, DrainOwnerState::Tombstoned) => RECOVERY_TOMBSTONED_RECORD_VERSION,
        });
        value.extend_from_slice(self.id.as_bytes());
        for word in [
            self.region_id,
            self.peer_id,
            self.term,
            self.epoch.get_version(),
            self.epoch.get_conf_ver(),
            self.limits.business_bytes,
            self.business_used,
            self.required_data_index,
            self.accepted_through,
            self.initial_data_index,
            self.initial_truncated_index,
            self.limits.io.uncompressed_bytes,
            self.limits.io.log_entries,
            self.limits.io.peer_images,
            self.limits.io.ready_batches,
            self.limits.io.manifest_growth_bytes,
            self.limits.recovery_io.uncompressed_bytes,
            self.limits.recovery_io.log_entries,
            self.limits.recovery_io.peer_images,
            self.limits.recovery_io.ready_batches,
            self.limits.recovery_io.manifest_growth_bytes,
            self.io_used.uncompressed_bytes,
            self.io_used.log_entries,
            self.io_used.ready_batches,
            self.io_used.manifest_growth_bytes,
            self.recovery_io_used.uncompressed_bytes,
            self.recovery_io_used.log_entries,
            self.recovery_io_used.ready_batches,
            self.recovery_io_used.manifest_growth_bytes,
            self.limits.full_control_entries,
            self.full_control_entries_used,
        ] {
            value.put_u64_le(word);
        }
        debug_assert_eq!(value.len(), RECORD_BYTES);
        value
    }

    fn decode(mut value: &[u8]) -> Result<Self> {
        if value.len() != RECORD_BYTES {
            return Err(tikv_util::box_err!("invalid witness drain record format"));
        }
        let (state, recovery_only) = match value.get_u64_le() {
            ACTIVE_RECORD_VERSION => (DrainOwnerState::Active, false),
            TOMBSTONED_RECORD_VERSION => (DrainOwnerState::Tombstoned, false),
            RECOVERY_ACTIVE_RECORD_VERSION => (DrainOwnerState::Active, true),
            RECOVERY_TOMBSTONED_RECORD_VERSION => (DrainOwnerState::Tombstoned, true),
            _ => return Err(tikv_util::box_err!("invalid witness drain record format")),
        };
        let id = Uuid::from_slice(&value[..16])
            .map_err(|_| Error::Other(tikv_util::box_err!("invalid witness drain identity")))?;
        value.advance(16);
        let region_id = value.get_u64_le();
        let peer_id = value.get_u64_le();
        let term = value.get_u64_le();
        let mut epoch = RegionEpoch::default();
        epoch.set_version(value.get_u64_le());
        epoch.set_conf_ver(value.get_u64_le());
        let business_limit = value.get_u64_le();
        let business_used = value.get_u64_le();
        let required_data_index = value.get_u64_le();
        let accepted_through = value.get_u64_le();
        let initial_data_index = value.get_u64_le();
        let initial_truncated_index = value.get_u64_le();
        let io = OwnerIoLimits {
            uncompressed_bytes: value.get_u64_le(),
            log_entries: value.get_u64_le(),
            peer_images: value.get_u64_le(),
            ready_batches: value.get_u64_le(),
            manifest_growth_bytes: value.get_u64_le(),
        };
        let recovery_io = OwnerIoLimits {
            uncompressed_bytes: value.get_u64_le(),
            log_entries: value.get_u64_le(),
            peer_images: value.get_u64_le(),
            ready_batches: value.get_u64_le(),
            manifest_growth_bytes: value.get_u64_le(),
        };
        let io_used = OwnerIoUsage {
            uncompressed_bytes: value.get_u64_le(),
            log_entries: value.get_u64_le(),
            ready_batches: value.get_u64_le(),
            manifest_growth_bytes: value.get_u64_le(),
        };
        let recovery_io_used = OwnerIoUsage {
            uncompressed_bytes: value.get_u64_le(),
            log_entries: value.get_u64_le(),
            ready_batches: value.get_u64_le(),
            manifest_growth_bytes: value.get_u64_le(),
        };
        let full_control_entries = value.get_u64_le();
        let full_control_entries_used = value.get_u64_le();
        let limits = DrainLimits {
            business_bytes: business_limit,
            io,
            recovery_io,
            full_control_entries,
        };
        validate_partitioned_io(limits, io_used, recovery_io_used)?;
        if id.is_nil()
            || region_id == 0
            || peer_id == 0
            || term == 0
            || (business_limit == 0) != recovery_only
            || (full_control_entries == 0) != recovery_only
            || io.ready_batches == 0
            || io.log_entries == 0
            || io.peer_images < 2
            || io.uncompressed_bytes < business_limit
            || io.manifest_growth_bytes == 0
            || business_used > business_limit
            || full_control_entries_used > full_control_entries
            || required_data_index > accepted_through
            || initial_truncated_index > initial_data_index
        {
            return Err(tikv_util::box_err!(
                "invalid witness drain record invariants"
            ));
        }
        Ok(Self {
            id,
            state,
            region_id,
            peer_id,
            term,
            epoch,
            limits,
            business_used,
            io_used,
            recovery_io_used,
            full_control_entries_used,
            required_data_index,
            accepted_through,
            initial_data_index,
            initial_truncated_index,
        })
    }
}

struct CurrentOwner {
    record: DrainOwnerRecord,
    bundle: Option<OwnerIoBundle>,
    // Ordinary Raft persistence only. It never proves async-copy completion,
    // physical retirement or permission to roll the owner to another Region.
    durable: bool,
    publishing: bool,
    last_ready: u64,
    last_write: u64,
    // A completed physical checkpoint for this exact write revision can be
    // reused for retirement. Any later funded write requires another round.
    checkpoint_sealed_write: Option<u64>,
    // A checkpoint-only handoff must reopen the existing recovery window if
    // the backend cannot atomically fund and clear a complete next window.
    checkpoint_handoff: bool,
    // A blocked, validated ancestor election may need this recovery-only
    // slot. The request is volatile; retransmission reconstructs it on restart.
    parent_recovery: Option<u64>,
    // Committed control index this peer cannot interpret. A quarantined owner
    // seals the window it already holds without claiming that the Region made
    // progress, then retires through the ordinary physical clear.
    quarantined: Option<u64>,
    session: Option<OwnerIoSession>,
    phase: DrainPhase,
    clearing: Option<PendingReclamation>,
    operation: Option<Uuid>,
}

/// Result of an atomic owner choice. Existing debt is never displaced by a
/// second Region, a larger proposed limit, a new term, or a new configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainSelection {
    Selected(Uuid),
    Existing(Uuid),
    Busy,
}

/// Owner operation phase. Every non-Active phase rejects new owner Ready IO
/// without waiting on the filesystem operation or changing its fixed plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainPhase {
    Selecting,
    Restoring,
    Active,
    Tombstoned,
    /// Reclaim a durable checkpoint while retaining the recovery window.
    CheckpointSealing,
    Sealing,
    Sealed,
    Clearing,
    Failed,
}

/// Owner state shared by every peer on one Store. Selection, complete backend
/// reservation, and owner identity are serialized. This controller is not an
/// admission gate by itself: before-step queue/flush-debt planning must provide
/// and retain the complete finite plan before production activation.
pub struct StoreDrainOwner {
    generation: Uuid,
    owner: Mutex<Option<CurrentOwner>>,
    // A completed clear transfers the next full claim here before releasing
    // owner identity. Never drop it and re-reserve through a capacity gap.
    idle_bundle: Mutex<Option<OwnerIoBundle>>,
    #[cfg(test)]
    before_io: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl StoreDrainOwner {
    /// Whether a complete, already prepaid window is waiting for its next
    /// owner. Local control must select that window before spending it.
    pub(crate) fn has_idle_bundle(&self) -> bool {
        self.idle_bundle.lock().unwrap().is_some()
    }

    /// Restore ownership before any Region can borrow a recovery window. The
    /// disk bundle remains unfunded until all current physical devices have
    /// reliable samples and `restore_bundle` succeeds.
    pub fn load(raft: &RfEngine) -> Result<Self> {
        let owner = match raft.get_state(0, DRAIN_OWNER_STATE_KEY) {
            Some(value) => {
                let record = DrainOwnerRecord::decode(&value)?;
                if record.state == DrainOwnerState::Tombstoned
                    && !durable_owner_tombstone(raft, &record)
                {
                    return Err(tikv_util::box_err!(
                        "terminal witness owner is missing its durable peer tombstone"
                    ));
                }
                Some(CurrentOwner {
                    phase: if record.state == DrainOwnerState::Tombstoned {
                        DrainPhase::Tombstoned
                    } else {
                        DrainPhase::Active
                    },
                    record,
                    bundle: None,
                    durable: true,
                    publishing: true,
                    last_ready: 0,
                    last_write: 0,
                    checkpoint_sealed_write: None,
                    checkpoint_handoff: false,
                    parent_recovery: None,
                    quarantined: None,
                    session: None,
                    clearing: None,
                    operation: None,
                })
            }
            None => None,
        };
        Ok(Self {
            generation: Uuid::new_v4(),
            owner: Mutex::new(owner),
            idle_bundle: Mutex::new(None),
            #[cfg(test)]
            before_io: Mutex::new(None),
        })
    }

    /// Reserve the entire owner bundle once. Other Regions cannot select an
    /// owner while this choice, reservation, or first Ready is pending.
    pub fn try_select(
        &self,
        mut candidate: DrainOwnerRecord,
        raft: &RfEngine,
    ) -> Result<DrainSelection> {
        validate_partitioned_io(
            candidate.limits,
            candidate.io_used,
            candidate.recovery_io_used,
        )?;
        if candidate.full_control_entries_used > candidate.limits.full_control_entries {
            return Err(tikv_util::box_err!("invalid witness Full control usage"));
        }
        let mut owner = self.owner.lock().unwrap();
        if let Some(current) = owner.as_ref() {
            return Ok(
                if current.phase == DrainPhase::Active
                    && current.record.region_id == candidate.region_id
                    && current.record.peer_id == candidate.peer_id
                {
                    DrainSelection::Existing(current.record.id)
                } else {
                    DrainSelection::Busy
                },
            );
        }
        let mut idle = self.idle_bundle.lock().unwrap();
        if let Some(previous) = idle.as_ref() {
            candidate.limits.io = covering_plan(previous.limits(), candidate.limits.io);
        }
        let mut held = idle.take();
        drop(idle);
        let id = candidate.id;
        let nonce = Uuid::new_v4();
        *owner = Some(CurrentOwner {
            record: candidate.clone(),
            bundle: None,
            durable: false,
            publishing: false,
            last_ready: 0,
            last_write: 0,
            checkpoint_sealed_write: None,
            checkpoint_handoff: false,
            parent_recovery: None,
            quarantined: None,
            session: None,
            phase: DrainPhase::Selecting,
            clearing: None,
            operation: Some(nonce),
        });
        let operation = OwnerOperation {
            generation: self.generation,
            owner: id,
            nonce,
            phase: DrainPhase::Selecting,
        };
        drop(owner);
        #[cfg(test)]
        self.before_io();
        // The placeholder owns the slot while statfs/writer locks run. Other
        // Regions can inspect the phase and fail promptly without waiting on IO.
        let selected = (|| -> Result<_> {
            let session = raft.register_owner_io(id, candidate.peer_id)?;
            let bundle = match held.as_mut() {
                Some(bundle) => {
                    if !plan_covers(bundle.limits(), candidate.limits.io) {
                        raft.requote_idle_owner_io(bundle, candidate.limits.io)?;
                    }
                    held.take().unwrap()
                }
                None => raft.reserve_owner_io(candidate.limits.io, candidate.io_used)?,
            };
            Ok((bundle, session))
        })();
        let mut owner = self.owner.lock().unwrap();
        let current = self.matching_operation(&mut owner, operation);
        match selected {
            Ok((bundle, session)) => {
                current.bundle = Some(bundle);
                current.session = Some(session);
                current.phase = DrainPhase::Active;
                current.operation = None;
                Ok(DrainSelection::Selected(id))
            }
            Err(error) => {
                // No owner Ready could run in Selecting. Return only this
                // never-published claim, retaining an earlier idle window.
                if let Some(bundle) = held {
                    *self.idle_bundle.lock().unwrap() = Some(bundle);
                }
                *owner = None;
                Err(error)
            }
        }
    }

    /// Cancel only a selection that never funded or published owner IO. This
    /// is used when the peer fence changes while asynchronous reservation is
    /// in flight. The complete bundle remains reserved as the Store's idle
    /// next window, so another Region cannot race through a capacity gap.
    pub fn cancel_unpublished(&self, id: Uuid) -> Result<bool> {
        let mut owner = self.owner.lock().unwrap();
        let Some(current) = owner.as_ref() else {
            return Ok(false);
        };
        if current.record.id != id {
            return Ok(false);
        }
        if current.phase != DrainPhase::Active
            || current.operation.is_some()
            || current.durable
            || current.publishing
            || current.last_ready != 0
            || current.last_write != 0
            || current.clearing.is_some()
            || current.bundle.is_none()
        {
            return Err(tikv_util::box_err!(
                "published witness owner cannot be cancelled"
            ));
        }
        let mut idle = self.idle_bundle.lock().unwrap();
        if idle.is_some() {
            return Err(tikv_util::box_err!(
                "unpublished witness owner has conflicting idle bundle"
            ));
        }
        let mut selected = owner.take().unwrap();
        *idle = Some(selected.bundle.take().unwrap());
        Ok(true)
    }

    /// Re-fund only unfinished persisted work. Sampling and writer locks run
    /// outside the owner mutex; the Restoring phase blocks new owner IO.
    pub fn restore_bundle(&self, id: Uuid, raft: &RfEngine) -> Result<()> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if !matches!(current.phase, DrainPhase::Active | DrainPhase::Tombstoned) {
            return Err(tikv_util::box_err!("witness owner is retiring"));
        }
        let phase = current.phase;
        if current.bundle.is_some() {
            return Ok(());
        }
        let original = current.record.limits.io;
        let used = current.record.io_used;
        let peer_id = current.record.peer_id;
        let operation = self.claim_operation(current, DrainPhase::Restoring);
        drop(guard);
        #[cfg(test)]
        self.before_io();
        let restored = (|| -> Result<_> {
            let session = raft.register_owner_io(id, peer_id)?;
            Ok((raft.reserve_owner_io(original, used)?, session))
        })();
        let mut guard = self.owner.lock().unwrap();
        let current = self.matching_operation(&mut guard, operation);
        current.operation = None;
        current.phase = phase;
        let (bundle, session) = restored?;
        current.bundle = Some(bundle);
        current.session = Some(session);
        Ok(())
    }

    /// Fund a previously admitted real Ready and persist its progress in the
    /// same batch. This is not a late admission decision: its whole finite IO
    /// plan must already have been reserved before stepping the message.
    /// Metadata-only receipt/prepare messages are not proof of append success.
    pub fn prepare_ready(
        &self,
        id: Uuid,
        ready: DrainReady<'_>,
        batch: &mut WriteBatch,
    ) -> Result<DrainWriteToken> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Active {
            return Err(tikv_util::box_err!("witness owner is retiring"));
        }
        if current.bundle.is_none() {
            return Err(tikv_util::box_err!("unfunded witness drain owner"));
        }
        if ready.number == 0
            || ready.number <= current.last_ready
            || ready.term < current.record.term
            || ready.epoch.get_version() < current.record.epoch.get_version()
            || ready.epoch.get_conf_ver() < current.record.epoch.get_conf_ver()
        {
            return Err(tikv_util::box_err!("stale witness drain Ready"));
        }
        let triggering_ready = current.record.io_used.ready_batches == 0;
        if current.record.is_recovery_only()
            && ready
                .entries
                .iter()
                .any(|entry| !is_witness_recovery_noop(entry))
        {
            return Err(tikv_util::box_err!(
                "local witness recovery cannot append business or Full control"
            ));
        }
        let mut record = current.record.clone();
        if ready.entries.iter().any(|entry| entry.index == 0)
            || ready
                .entries
                .windows(2)
                .any(|pair| pair[0].index.checked_add(1) != Some(pair[1].index))
        {
            return Err(tikv_util::box_err!("non-contiguous witness drain Ready"));
        }
        if let Some(first) = ready.entries.first() {
            // Raft may overwrite an uncommitted old-term tail. The discarded
            // payload still consumes physical debt until backend reclamation,
            // but does not demand a checkpoint beyond the surviving log.
            if first.index <= record.accepted_through {
                record.required_data_index = record
                    .required_data_index
                    .min(first.index.saturating_sub(1));
            }
            for entry in ready.entries {
                if is_business_entry(entry) {
                    record.business_used = record
                        .business_used
                        .checked_add(entry.data.len() as u64)
                        .ok_or_else(|| {
                            Error::Other(tikv_util::box_err!("witness drain byte overflow"))
                        })?;
                    record.required_data_index = record.required_data_index.max(entry.index);
                }
            }
            record.accepted_through = ready.entries.last().unwrap().index;
        }
        if !triggering_ready {
            let additional = ready
                .entries
                .iter()
                .filter(|entry| !entry.data.is_empty())
                .try_fold(0u64, |count, _| count.checked_add(1))
                .ok_or_else(|| {
                    Error::Other(tikv_util::box_err!(
                        "witness Full control entry count overflow"
                    ))
                })?;
            record.full_control_entries_used = record
                .full_control_entries_used
                .checked_add(additional)
                .ok_or_else(|| {
                    Error::Other(tikv_util::box_err!("witness Full control usage overflow"))
                })?;
        }
        if record.business_used > record.limits.business_bytes {
            return Err(tikv_util::box_err!(
                "witness drain business window exhausted"
            ));
        }
        if record.full_control_entries_used > record.limits.full_control_entries {
            return Err(tikv_util::box_err!(
                "witness Full control entry window exhausted"
            ));
        }
        record.term = ready.term;
        record.epoch = ready.epoch.clone();
        // The first Ready is the exact triggering batch already priced outside
        // both future partitions, even when a Heartbeat makes it state-only.
        let mut token = self.fund_write(
            current,
            record,
            batch,
            ready.recovery_control && !triggering_ready,
            if triggering_ready {
                0
            } else {
                ready
                    .entries
                    .iter()
                    .filter(|entry| is_witness_recovery_noop(entry))
                    .count() as u64
            },
        )?;
        token.ready_number = Some(ready.number);
        current.last_ready = ready.number;
        Ok(token)
    }

    /// Fund the exact multi-peer writes and ordered effects constructed by the
    /// private Ready projector. A raw caller cannot use `prepare_ready` to
    /// authorize split/merge peers or topology effects.
    pub(crate) fn prepare_projected_ready(
        &self,
        id: Uuid,
        ready: DrainReady<'_>,
        projection: WitnessReadyProjection,
    ) -> Result<FundedWitnessReady> {
        if projection.number() != ready.number {
            return Err(tikv_util::box_err!(
                "witness Ready projection identity changed"
            ));
        }
        let projected_epoch = projection.epoch().clone();
        let (mut batch, effects) = projection.into_parts();
        let mut token = self.prepare_ready(
            id,
            DrainReady {
                number: ready.number,
                term: ready.term,
                epoch: &projected_epoch,
                entries: ready.entries,
                recovery_control: ready.recovery_control,
            },
            &mut batch,
        )?;
        token.projected_ready = true;
        token.expected_effects = effects.clone();
        Ok(FundedWitnessReady {
            batch,
            effects,
            token,
        })
    }

    /// Validate the independent online pass before publication. A mismatch is
    /// a broken pre-step isolation invariant, so the owner is poisoned rather
    /// than left active for a caller to retry with mutated live state.
    pub(crate) fn validate_projected_ready(
        &self,
        funded: &FundedWitnessReady,
        actual_batch: &mut WriteBatch,
        actual_effects: &WitnessReadyEffects,
    ) -> Result<()> {
        let result = funded.matches_actual(actual_batch, actual_effects);
        if result.is_err() && funded.token.generation == self.generation {
            let mut guard = self.owner.lock().unwrap();
            if let Some(current) = guard
                .as_mut()
                .filter(|current| current.record.id == funded.token.owner)
            {
                current.phase = DrainPhase::Failed;
            }
        }
        result
    }

    /// Validate a post-trigger Ready whose projection contains no physical
    /// work. It stays outside the finite owner IO counters, while a projection
    /// mismatch still poisons the owner exactly like a funded Ready mismatch.
    pub(crate) fn validate_empty_projected_ready(
        &self,
        id: Uuid,
        projection: &WitnessReadyProjection,
        actual_batch: &WriteBatch,
        actual_effects: &WitnessReadyEffects,
    ) -> Result<()> {
        let result = if projection.has_persistent_work() {
            Err(Error::Other(tikv_util::box_err!(
                "witness empty Ready projection contains persistent work"
            )))
        } else {
            projection.validate_actual(actual_batch, actual_effects)
        };
        if result.is_err() {
            let mut guard = self.owner.lock().unwrap();
            if let Some(current) = guard.as_mut().filter(|current| current.record.id == id) {
                current.phase = DrainPhase::Failed;
            }
        }
        result
    }

    /// Fund an isolated state-only write for the current owner. The caller
    /// must construct the prospective batch before changing PeerStorage or
    /// publishing it to the IO worker. This covers control cursor and GC
    /// writes that have no Raft Ready number.
    pub fn prepare_state_write(&self, id: Uuid, batch: &mut WriteBatch) -> Result<DrainWriteToken> {
        self.prepare_state_write_for(id, batch, false)
    }

    /// Persist the terminal owner state atomically with the peer tombstone and
    /// all-log truncation. The fixed-size Store marker retains the entire
    /// physical claim across peer removal and restart; it never releases IO.
    pub fn prepare_tombstone_write(
        &self,
        id: Uuid,
        batch: &mut WriteBatch,
    ) -> Result<DrainWriteToken> {
        self.prepare_state_write_for(id, batch, true)
    }

    fn prepare_state_write_for(
        &self,
        id: Uuid,
        batch: &mut WriteBatch,
        tombstone: bool,
    ) -> Result<DrainWriteToken> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Active || current.bundle.is_none() {
            return Err(tikv_util::box_err!("witness owner is not funded or active"));
        }
        let peers = batch.get_region_peer_map();
        if batch.is_empty()
            || !valid_owner_store_state(batch, false)
            || peers.len() != batch.len()
            || peers.get(&current.record.region_id) != Some(&current.record.peer_id)
            || peers.into_iter().any(|(region_id, peer_id)| {
                (region_id, peer_id) != (0, 0)
                    && (region_id, peer_id) != (current.record.region_id, current.record.peer_id)
            })
        {
            return Err(tikv_util::box_err!(
                "witness owner state write contains unrelated peer or Store state"
            ));
        }
        let mut has_logs = false;
        batch.read_peer_logs(current.record.peer_id, |logs| has_logs = !logs.is_empty());
        if has_logs {
            return Err(tikv_util::box_err!(
                "witness owner state write cannot append Raft logs"
            ));
        }
        if !tombstone
            && (batch.get_truncated_idx(current.record.peer_id) == Some(TRUNCATE_ALL_INDEX)
                || batch
                    .get_latest_peer_state(current.record.peer_id)
                    .is_some_and(|state| state.get_state() == PeerState::Tombstone))
        {
            return Err(tikv_util::box_err!(
                "witness owner peer tombstone requires terminal owner state"
            ));
        }
        if tombstone
            && (batch.get_truncated_idx(current.record.peer_id) != Some(TRUNCATE_ALL_INDEX)
                || batch
                    .get_latest_peer_state(current.record.peer_id)
                    .is_none_or(|state| {
                        state.get_state() != PeerState::Tombstone
                            || state.get_region().get_id() != current.record.region_id
                    }))
        {
            return Err(tikv_util::box_err!(
                "witness owner terminal write requires peer tombstone and all-log truncation"
            ));
        }
        let mut record = current.record.clone();
        if tombstone {
            record.state = DrainOwnerState::Tombstoned;
        }
        let token = self.fund_write(current, record, batch, false, 0)?;
        if tombstone {
            current.phase = DrainPhase::Tombstoned;
        }
        Ok(token)
    }

    fn fund_write(
        &self,
        current: &mut CurrentOwner,
        mut record: DrainOwnerRecord,
        batch: &mut WriteBatch,
        recovery_control: bool,
        recovery_log_entries: u64,
    ) -> Result<DrainWriteToken> {
        // Root and Full-metadata payloads have their own finite non-recovery
        // quote. A Ready can carry them beside election no-ops: charge its
        // frame/bytes there, but keep the actual no-op log slots protected.
        // Charging the entire root rewrite to the small election partition
        // would exhaust it even while its snapshot reservation remained idle.
        let mut mixed_payload = false;
        batch.iterate_peers(|peer, _, _| {
            for key in [
                rfengine::KV_ENGINE_META_KEY,
                rfengine::KV_ENGINE_META_DIFF_KEY,
                rfengine::KV_ENGINE_META_SNAP_DIFF_KEY,
            ] {
                mixed_payload |= batch.get_state(peer, key).is_some();
            }
        });
        batch.iterate_peer_states_bytes(0, |key, _| {
            mixed_payload |=
                key.first() == Some(&RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX) && key.len() == 17;
        });
        let recovery_control = (recovery_control && !mixed_payload) || record.is_recovery_only();
        let number = current
            .last_write
            .checked_add(1)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("witness owner write overflow")))?;
        let session = current.session.as_ref().ok_or_else(|| {
            Error::Other(tikv_util::box_err!(
                "witness owner IO session is not restored"
            ))
        })?;
        // Include a fixed-size marker before funding. The returned usage only
        // changes its fixed-width words; actual WB shape remains unchanged.
        batch.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &record.encode());
        let io_used = match current
            .bundle
            .as_mut()
            .unwrap()
            .fund_write(batch, session.begin_write()?)
        {
            Ok(usage) => usage,
            Err(error) => {
                // The promised plan was invalid or IO became uncertain. Never
                // renew it or continue as if the failed Ready cost nothing.
                current.phase = DrainPhase::Failed;
                return Err(Error::Other(Box::new(error)));
            }
        };
        let delta = usage_delta(io_used, current.record.io_used)?;
        if recovery_control {
            if batch.get_region_peer_map().len() as u64 > record.limits.recovery_io.peer_images {
                current.phase = DrainPhase::Failed;
                return Err(tikv_util::box_err!(
                    "witness recovery Ready exceeds protected peer-image bound"
                ));
            }
            record.recovery_io_used = usage_add(record.recovery_io_used, delta)?;
        } else if recovery_log_entries != 0 {
            if recovery_log_entries > delta.log_entries {
                current.phase = DrainPhase::Failed;
                return Err(tikv_util::box_err!(
                    "recovery no-op count exceeds physical log delta"
                ));
            }
            record.recovery_io_used = usage_add(
                record.recovery_io_used,
                OwnerIoUsage {
                    log_entries: recovery_log_entries,
                    ..Default::default()
                },
            )?;
        }
        record.io_used = io_used;
        if let Err(error) =
            validate_partitioned_io(record.limits, record.io_used, record.recovery_io_used)
        {
            current.phase = DrainPhase::Failed;
            return Err(error);
        }
        batch.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &record.encode());
        current.record = record;
        current.last_write = number;
        current.durable = false;
        current.publishing = true;
        Ok(DrainWriteToken {
            generation: self.generation,
            owner: current.record.id,
            region_id: current.record.region_id,
            peer_id: current.record.peer_id,
            number,
            ready_number: None,
            projected_ready: false,
            expected_writes: batch.logical_writes(),
            expected_effects: WitnessReadyEffects::default(),
        })
    }

    /// Observe the ordinary Ready persistence callback. Stale owners cannot
    /// acknowledge a different episode, and callbacks never release disk debt.
    pub fn on_persisted(&self, token: DrainWriteToken) {
        if token.generation != self.generation {
            return;
        }
        let mut guard = self.owner.lock().unwrap();
        if let Some(current) = guard
            .as_mut()
            .filter(|current| current.record.id == token.owner)
        {
            if current.publishing && token.number == current.last_write {
                current.durable = true;
            }
        }
    }

    /// Inspect the current fixed limits and cumulative counters without
    /// releasing it.
    pub fn record(&self) -> Option<DrainOwnerRecord> {
        self.owner
            .lock()
            .unwrap()
            .as_ref()
            .map(|current| current.record.clone())
    }

    /// This is only the logical half of release eligibility. It deliberately
    /// leaves the owner and its bundle in place. Backend reclamation/reuse and
    /// fresh per-device capacity must be verified separately before clearing.
    pub fn logical_reclaim_ready(&self, id: Uuid, progress: DrainReclaimProgress) -> bool {
        self.owner.lock().unwrap().as_ref().is_some_and(|current| {
            current.record.id == id && logical_reclaim_ready(current, progress)
        })
    }

    /// Request a recovery-only handoff to a distinct ancestor Region. The
    /// caller validates local parent lineage and either the election envelope
    /// or the ancestor's live temporary-leader tick.
    pub(crate) fn request_parent_recovery(&self, id: Uuid, parent: u64) -> bool {
        let mut guard = self.owner.lock().unwrap();
        let Some(current) = guard.as_mut().filter(|current| {
            current.record.id == id
                && current.phase == DrainPhase::Active
                && current.record.is_recovery_only()
                && parent != 0
                && parent != current.record.region_id
                && current
                    .parent_recovery
                    .is_none_or(|previous| previous == parent)
        }) else {
            return false;
        };
        current.parent_recovery = Some(parent);
        true
    }

    /// Return the ancestor awaiting this exact recovery-only window.
    pub(crate) fn parent_recovery(&self, id: Uuid) -> Option<u64> {
        self.owner
            .lock()
            .unwrap()
            .as_ref()
            .filter(|current| current.record.id == id)
            .and_then(|current| current.parent_recovery)
    }

    /// Freeze a dependent recovery episode so its ancestor can repair Full
    /// first. No new business or Full control was admitted, and retirement
    /// preserves every log/root/dependency. Thus the durable control cursor
    /// must cover commit, not an uncommitted election tail. `committed` must
    /// include both Raft's current commit and the queued storage HardState.
    /// Physical seal, fresh complete funding and all-copy clear remain
    /// required; failed rollover reopens the original budget without
    /// resetting credit.
    pub(crate) fn freeze_for_parent_recovery(
        &self,
        id: Uuid,
        progress: DrainReclaimProgress,
        committed: u64,
    ) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if !recovery_handoff_ready(current, progress, committed)
            || current.parent_recovery.is_none()
            || !progress.has_parent
        {
            return Ok(false);
        }
        assert!(current.operation.is_none());
        current.checkpoint_handoff = true;
        current.phase = DrainPhase::Sealing;
        Ok(true)
    }

    /// Yield a recovery-only window while following Full, retaining every log
    /// and reference. An uncommitted election tail cannot require control
    /// apply: Full may need to overwrite it before it can commit. The
    /// caller fences leadership and supplies the maximum live/queued commit
    /// before freezing. Physical seal, complete rollover and all-copy clear
    /// are still mandatory.
    pub(crate) fn freeze_for_recovery_handoff(
        &self,
        id: Uuid,
        progress: DrainReclaimProgress,
        committed: u64,
    ) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if !recovery_handoff_ready(current, progress, committed) {
            return Ok(false);
        }
        assert!(current.operation.is_none());
        current.checkpoint_handoff = true;
        current.phase = DrainPhase::Sealing;
        Ok(true)
    }

    /// Inspect whether this owner admits IO, seals a checkpoint or retires.
    pub fn phase(&self, id: Uuid) -> Option<DrainPhase> {
        self.owner
            .lock()
            .unwrap()
            .as_ref()
            .filter(|current| current.record.id == id)
            .map(|current| current.phase)
    }

    /// Whether this exact peer must defer local Raft mutations while its
    /// owner is frozen. Other peers and an unowned Store are unaffected.
    pub fn is_peer_frozen(&self, region_id: u64, peer_id: u64) -> bool {
        self.owner.lock().unwrap().as_ref().is_some_and(|current| {
            current.record.region_id == region_id
                && current.record.peer_id == peer_id
                && current.phase != DrainPhase::Active
        })
    }

    /// Freeze owner Ready IO after the caller has closed the Store metadata
    /// admission frontier. This is the handoff from the Raft worker to the IO
    /// worker: once it succeeds, no later Ready can enter the retired window.
    /// Reuse an already completed checkpoint seal only while no later write
    /// has invalidated its revision.
    pub fn freeze_for_seal(&self, id: Uuid, progress: DrainReclaimProgress) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Active || !logical_reclaim_ready(current, progress) {
            return Ok(false);
        }
        assert!(current.operation.is_none());
        current.checkpoint_handoff = false;
        current.phase = DrainPhase::Sealing;
        Ok(true)
    }

    /// Seal a window whose owner is blocked at a committed control index this
    /// binary cannot interpret.
    ///
    /// Ordinary retirement requires the durable control cursor to cover
    /// `accepted_through`; a witness blocked inside that prefix can never
    /// satisfy it, so this entry point seals the same prepaid window without
    /// claiming progress. It never refunds credit, never lowers a fence and
    /// never skips the physical seal/clear: the IO worker still performs the
    /// ordinary `Sealing -> Sealed -> Clearing` transition before another
    /// Region may select the window.
    pub fn freeze_for_quarantine(
        &self,
        id: Uuid,
        control_applied_index: u64,
        blocked_index: u64,
    ) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Active
            || current.operation.is_some()
            || blocked_index == 0
            || blocked_index <= control_applied_index
            || blocked_index > current.record.accepted_through()
        {
            return Ok(false);
        }
        current.checkpoint_handoff = false;
        current.quarantined = Some(blocked_index);
        current.phase = DrainPhase::Sealing;
        Ok(true)
    }

    /// Attempt a Store-owner handoff after physically sealing this exact
    /// checkpoint, even if percentage-based pressure remains critical. The IO
    /// worker must still prove physical retirement, atomically fund the entire
    /// next window and durably clear every copy before releasing ownership.
    /// If it cannot, reopen this original window with all recovery credit.
    pub fn freeze_for_checkpoint_handoff(
        &self,
        id: Uuid,
        progress: DrainReclaimProgress,
    ) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if !logical_reclaim_ready(current, progress)
            || current.checkpoint_sealed_write != Some(current.last_write)
        {
            return Ok(false);
        }
        assert!(current.operation.is_none());
        current.checkpoint_handoff = true;
        current.phase = DrainPhase::Sealing;
        Ok(true)
    }

    /// Retryable checkpoint handoff could not start a physical clear. Preserve
    /// the same durable marker, counters and protected recovery partition, and
    /// allow local elections again. A started clear or ordinary retirement
    /// cannot use this path.
    pub fn reopen_checkpoint_handoff(&self, id: Uuid) -> bool {
        let mut guard = self.owner.lock().unwrap();
        let Some(current) = guard.as_mut().filter(|current| {
            current.record.id == id
                && current.phase == DrainPhase::Sealed
                && current.checkpoint_handoff
                && current.operation.is_none()
        }) else {
            return false;
        };
        assert!(current.clearing.is_none());
        current.checkpoint_handoff = false;
        current.phase = DrainPhase::Active;
        true
    }

    /// Freeze the complete Store admission frontier for physical checkpoint
    /// reclamation without clearing ownership or its protected recovery IO.
    /// This does not require resource relief: reclamation must be able to
    /// cause that relief even when no further writes or elections occur.
    /// Each write revision may consume at most one prepaid seal round.
    pub fn freeze_for_checkpoint_seal(
        &self,
        id: Uuid,
        progress: DrainReclaimProgress,
    ) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if !logical_reclaim_ready(current, progress)
            || current.checkpoint_sealed_write == Some(current.last_write)
        {
            return Ok(false);
        }
        assert!(current.operation.is_none());
        current.phase = DrainPhase::CheckpointSealing;
        Ok(true)
    }

    /// Start finite backend seal rotations for an owner whose Raft worker has
    /// already frozen Store admission. Call only on the joined IO worker and
    /// poll the returned completion asynchronously. Logical progress alone
    /// cannot clear the owner.
    pub fn begin_frozen_seal(&self, id: Uuid, raft: &RfEngine) -> Result<Option<DrainSeal>> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if !matches!(
            current.phase,
            DrainPhase::CheckpointSealing | DrainPhase::Sealing
        ) || current.operation.is_some()
        {
            return Ok(None);
        }
        if current.phase == DrainPhase::Sealing
            && current.checkpoint_sealed_write == Some(current.last_write)
        {
            // Publish retirement readiness only at the FIFO IO handoff.
            // Earlier publication could let idle reclamation clear the owner
            // before this task arrives, making that task refer to a lost owner.
            current.phase = DrainPhase::Sealed;
            return Ok(None);
        }
        self.seal_owner(guard, id, raft).map(Some)
    }

    /// Freeze owner Ready IO and start finite backend seal rotations. This
    /// combined helper is retained for callers that already serialize their
    /// complete admission frontier in the current thread. Reusing a completed
    /// checkpoint sets `Sealed` without issuing another callback.
    pub fn begin_seal(
        &self,
        id: Uuid,
        progress: DrainReclaimProgress,
        raft: &RfEngine,
    ) -> Result<Option<DrainSeal>> {
        if !self.freeze_for_seal(id, progress)? {
            return Ok(None);
        }
        self.begin_frozen_seal(id, raft)
    }

    /// Seal a durably removed peer without requiring its former peer FSM.
    /// The terminal batch is already closed to further owner writes. Unlike
    /// active-owner sealing, no live admission frontier needs to be frozen.
    pub fn begin_tombstone_seal(&self, id: Uuid, raft: &RfEngine) -> Result<Option<DrainSeal>> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Tombstoned
            || !current.durable
            || raft.has_dependents(current.record.region_id)
        {
            return Ok(None);
        }
        if !durable_owner_tombstone(raft, &current.record) {
            return Err(tikv_util::box_err!(
                "terminal witness owner lost its durable peer tombstone"
            ));
        }
        self.seal_owner(guard, id, raft).map(Some)
    }

    fn seal_owner(
        &self,
        mut guard: MutexGuard<'_, Option<CurrentOwner>>,
        id: Uuid,
        raft: &RfEngine,
    ) -> Result<DrainSeal> {
        let current = matching_owner(&mut guard, id)?;
        let mut bundle = current.bundle.take().ok_or_else(|| {
            Error::Other(tikv_util::box_err!("unfunded witness owner cannot seal"))
        })?;
        let session = current.session.take().unwrap();
        let phase = if current.phase == DrainPhase::CheckpointSealing {
            DrainPhase::CheckpointSealing
        } else {
            DrainPhase::Sealing
        };
        let write = current.last_write;
        let operation = self.claim_operation(current, phase);
        drop(guard);
        #[cfg(test)]
        self.before_io();
        let result = raft.seal_owner_io(&mut bundle, &session);
        let mut guard = self.owner.lock().unwrap();
        let current = self.matching_operation(&mut guard, operation);
        current.bundle = Some(bundle);
        current.session = Some(session);
        current.operation = None;
        match result {
            Ok(completion) => Ok(DrainSeal {
                token: DrainSealToken {
                    generation: self.generation,
                    owner: id,
                    write,
                    phase,
                },
                completion,
            }),
            Err(error) => {
                current.phase = DrainPhase::Failed;
                Err(error.into())
            }
        }
    }

    /// Complete only this incarnation's seal. Errors retain the owner and all
    /// debt; an old callback cannot release a recovered or different owner.
    pub fn on_sealed(&self, token: DrainSealToken, result: rfengine::Result<()>) -> Result<bool> {
        if token.generation != self.generation {
            return Ok(false);
        }
        let mut guard = self.owner.lock().unwrap();
        let Some(current) = guard.as_mut().filter(|current| {
            current.record.id == token.owner
                && current.phase == token.phase
                && current.last_write == token.write
                && matches!(
                    current.phase,
                    DrainPhase::CheckpointSealing | DrainPhase::Sealing
                )
                && current.operation.is_none()
        }) else {
            return Ok(false);
        };
        match result {
            Ok(()) => {
                current.checkpoint_sealed_write = Some(token.write);
                current.phase = if token.phase == DrainPhase::CheckpointSealing {
                    DrainPhase::Active
                } else {
                    DrainPhase::Sealed
                };
                Ok(true)
            }
            Err(error) => {
                current.phase = DrainPhase::Failed;
                Err(error.into())
            }
        }
    }

    /// Start only the RF engine's isolated clear after its private physical
    /// retirement proof and full next-window rollover. A first-copy response
    /// cannot release this owner; poll `finish_reclamation` afterward.
    pub fn begin_reclamation(&self, id: Uuid, raft: &RfEngine) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Sealed || current.operation.is_some() {
            return Ok(false);
        }
        let Some(barrier) = current.session.as_ref().unwrap().capture_barrier() else {
            return Ok(false);
        };
        let session = current.session.take().unwrap();
        let mut bundle = current.bundle.take().unwrap();
        let operation = self.claim_operation(current, DrainPhase::Sealed);
        drop(guard);
        #[cfg(test)]
        self.before_io();
        let prepared = raft.prepare_owner_reclamation(&barrier, &mut bundle);
        let mut guard = self.owner.lock().unwrap();
        let current = self.matching_operation(&mut guard, operation);
        current.bundle = Some(bundle);
        current.session = Some(session);
        current.operation = None;
        let Some(pending) = prepared? else {
            return Ok(false);
        };
        let operation = self.claim_operation(current, DrainPhase::Clearing);
        drop(guard);
        #[cfg(test)]
        self.before_io();
        let persisted = raft.persist_owner_clear(&pending);
        let mut guard = self.owner.lock().unwrap();
        let current = self.matching_operation(&mut guard, operation);
        current.clearing = Some(pending);
        current.operation = None;
        if let Err(error) = persisted {
            current.phase = DrainPhase::Failed;
            return Err(error.into());
        }
        Ok(true)
    }

    fn claim_operation(&self, current: &mut CurrentOwner, phase: DrainPhase) -> OwnerOperation {
        assert!(current.operation.is_none());
        let nonce = Uuid::new_v4();
        current.operation = Some(nonce);
        current.phase = phase;
        OwnerOperation {
            generation: self.generation,
            owner: current.record.id,
            nonce,
            phase,
        }
    }

    fn matching_operation<'a>(
        &self,
        guard: &'a mut Option<CurrentOwner>,
        operation: OwnerOperation,
    ) -> &'a mut CurrentOwner {
        assert_eq!(operation.generation, self.generation);
        let current =
            matching_owner(guard, operation.owner).expect("in-flight owner cannot be released");
        assert_eq!(current.operation, Some(operation.nonce));
        assert_eq!(current.phase, operation.phase);
        current
    }

    #[cfg(test)]
    fn before_io(&self) {
        let hook = self.before_io.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// End ownership only after every configured clear WAL copy is durable.
    /// Keep the returned complete next plan inside this Store's admission
    /// domain, with no refund/re-reserve gap between Regions.
    pub fn finish_reclamation(&self, id: Uuid) -> Result<bool> {
        let mut guard = self.owner.lock().unwrap();
        let current = matching_owner(&mut guard, id)?;
        if current.phase != DrainPhase::Clearing || current.operation.is_some() {
            return Ok(false);
        }
        let pending = current.clearing.as_ref().unwrap();
        if pending.is_failed() {
            current.phase = DrainPhase::Failed;
            return Err(tikv_util::box_err!("witness owner clear requires recovery"));
        }
        if !pending.is_durable() {
            return Ok(false);
        }
        let pending = current.clearing.take().unwrap();
        match pending.finish() {
            Ok(next) => {
                let mut idle = self.idle_bundle.lock().unwrap();
                assert!(idle.is_none());
                *idle = Some(next);
                *guard = None;
                Ok(true)
            }
            Err(pending) => {
                current.clearing = Some(pending);
                Ok(false)
            }
        }
    }
}

// Private operation identity, never a permission to clear or refund. Only this
// lease can reinstall a bundle/session removed while the owner slot is frozen.
struct OwnerOperation {
    generation: Uuid,
    owner: Uuid,
    nonce: Uuid,
    phase: DrainPhase,
}

/// Completion of backend seal IO, dispatched without blocking the Store queue.
pub struct DrainSeal {
    /// Callback identity; never substitute a newly constructed owner token.
    pub token: DrainSealToken,
    /// All-copy/ordered-MANIFEST barrier supplied by the RF engine.
    pub completion: tokio::sync::oneshot::Receiver<rfengine::Result<()>>,
}

/// Incarnation fence for exactly one quiescing owner.
#[derive(Debug)]
pub struct DrainSealToken {
    generation: Uuid,
    owner: Uuid,
    write: u64,
    phase: DrainPhase,
}

/// Acknowledgement identity issued only while preparing the real owner batch.
/// A pre-restart callback cannot acknowledge a recovered owner, even if both
/// processes used the same persisted owner UUID and publication number.
#[must_use]
#[derive(Debug)]
pub struct DrainWriteToken {
    generation: Uuid,
    owner: Uuid,
    region_id: u64,
    peer_id: u64,
    number: u64,
    ready_number: Option<u64>,
    projected_ready: bool,
    expected_writes: LogicalWriteSet,
    expected_effects: WitnessReadyEffects,
}

impl DrainWriteToken {
    pub(crate) fn peer(&self) -> (u64, u64) {
        (self.region_id, self.peer_id)
    }

    pub(crate) fn validates_task(
        &self,
        batch: &WriteBatch,
        readies: &[super::PersistReady],
        dfs_file_adoptions: &[kvenginepb::ChangeSet],
        add_dependents: &[(u64, u64)],
        remove_dependents: &[(u64, u64)],
    ) -> bool {
        self.expected_writes.matches(batch)
            && self.expected_effects.dfs_file_adoptions == dfs_file_adoptions
            && self.expected_effects.add_dependents == add_dependents
            && self.expected_effects.remove_dependents == remove_dependents
            && match self.ready_number {
                Some(number) => {
                    readies.len() == 1
                        && readies[0].ready_number == number
                        && (readies[0].region_id, readies[0].peer_id) == self.peer()
                }
                None => readies.is_empty(),
            }
    }

    pub(crate) fn authorizes_projected_ready(&self) -> bool {
        self.projected_ready
    }
}

/// A funded projection kept private until the independent online pass produces
/// exactly the same writes and ordered effects.
pub(crate) struct FundedWitnessReady {
    batch: WriteBatch,
    effects: WitnessReadyEffects,
    token: DrainWriteToken,
}

impl FundedWitnessReady {
    /// Compare the actual online pass with the projection. The owner marker is
    /// copied only into this disposable actual batch so logical equality also
    /// binds the final fixed-width owner state written by funding.
    fn matches_actual(
        &self,
        actual_batch: &mut WriteBatch,
        actual_effects: &WitnessReadyEffects,
    ) -> Result<()> {
        let marker = self
            .batch
            .get_state(0, DRAIN_OWNER_STATE_KEY)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("funded Ready has no owner marker")))?;
        actual_batch.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, marker);
        if !self.batch.same_writes(actual_batch) || self.effects != *actual_effects {
            return Err(tikv_util::box_err!(
                "actual witness Ready differs from funded projection"
            ));
        }
        Ok(())
    }

    pub(crate) fn into_parts(self) -> (WriteBatch, WitnessReadyEffects, DrainWriteToken) {
        (self.batch, self.effects, self.token)
    }
}

/// Actual new entries returned by raft-rs in one Ready, before they are moved
/// into the peer's rfengine batch.
pub struct DrainReady<'a> {
    pub number: u64,
    pub term: u64,
    pub epoch: &'a RegionEpoch,
    pub entries: &'a [Entry],
    /// True only for W election/F repair/typed-transfer Ready work. This
    /// consumes the protected recovery sub-plan rather than Full control IO.
    pub recovery_control: bool,
}

/// Caller-observed logical fences; this type is not a backend reclaim proof.
#[derive(Clone, Copy)]
pub struct DrainReclaimProgress {
    pub data_persisted_index: u64,
    pub control_applied_index: u64,
    pub truncated_index: u64,
    pub has_parent: bool,
    pub has_dependents: bool,
}

fn logical_reclaim_ready(current: &CurrentOwner, progress: DrainReclaimProgress) -> bool {
    current.phase == DrainPhase::Active
        && current.durable
        && progress.data_persisted_index >= current.record.required_data_index
        && progress.control_applied_index >= current.record.accepted_through
        && (current.record.is_recovery_only()
            || (progress.truncated_index >= current.record.required_data_index
                && !progress.has_parent
                && !progress.has_dependents))
}

// Recovery handoff retains the complete suffix, including uncommitted debt.
// Full drain still uses logical_reclaim_ready's stronger accepted-prefix fence.
fn recovery_handoff_ready(
    current: &CurrentOwner,
    progress: DrainReclaimProgress,
    committed: u64,
) -> bool {
    current.phase == DrainPhase::Active
        && current.durable
        && current.record.is_recovery_only()
        && progress.data_persisted_index >= current.record.required_data_index
        && progress.control_applied_index >= committed
        && committed <= current.record.accepted_through
}

fn durable_owner_tombstone(raft: &RfEngine, record: &DrainOwnerRecord) -> bool {
    let stats = raft.get_peer_stats(record.peer_id);
    stats.region_id == record.region_id
        && stats.truncated_idx == TRUNCATE_ALL_INDEX
        && load_last_peer_state(raft, record.peer_id).is_some_and(|state| {
            state.get_state() == PeerState::Tombstone
                && state.get_region().get_id() == record.region_id
        })
}

fn plan_covers(held: OwnerIoLimits, required: OwnerIoLimits) -> bool {
    held.uncompressed_bytes >= required.uncompressed_bytes
        && held.log_entries >= required.log_entries
        && held.peer_images >= required.peer_images
        && held.ready_batches >= required.ready_batches
        && held.manifest_growth_bytes >= required.manifest_growth_bytes
}

fn covering_plan(current: OwnerIoLimits, required: OwnerIoLimits) -> OwnerIoLimits {
    OwnerIoLimits {
        uncompressed_bytes: current.uncompressed_bytes.max(required.uncompressed_bytes),
        log_entries: current.log_entries.max(required.log_entries),
        peer_images: current.peer_images.max(required.peer_images),
        ready_batches: current.ready_batches.max(required.ready_batches),
        manifest_growth_bytes: current
            .manifest_growth_bytes
            .max(required.manifest_growth_bytes),
    }
}

fn validate_partitioned_io(
    limits: DrainLimits,
    io_used: OwnerIoUsage,
    recovery_io_used: OwnerIoUsage,
) -> Result<()> {
    let recovery_only = limits.business_bytes == 0 && limits.full_control_entries == 0;
    if (limits.business_bytes == 0) != (limits.full_control_entries == 0) {
        return Err(tikv_util::box_err!("partial witness drain allowance"));
    }
    if !plan_covers(limits.io, limits.recovery_io)
        || limits.recovery_io.uncompressed_bytes == 0
        || limits.recovery_io.log_entries == 0
        || limits.recovery_io.peer_images < 2
        || limits.recovery_io.ready_batches == 0
        || limits.recovery_io.manifest_growth_bytes == 0
    {
        return Err(tikv_util::box_err!("invalid witness recovery IO partition"));
    }
    limits
        .io
        .remaining(io_used)
        .map_err(|error| Error::Other(Box::new(error)))?;
    limits
        .recovery_io
        .remaining(recovery_io_used)
        .map_err(|error| Error::Other(Box::new(error)))?;
    let non_recovery_limits = limits
        .io
        .remaining(limits_as_usage(limits.recovery_io))
        .map_err(|error| Error::Other(Box::new(error)))?;
    let non_recovery_used = usage_delta(io_used, recovery_io_used)?;
    non_recovery_limits
        .remaining(non_recovery_used)
        .map_err(|error| Error::Other(Box::new(error)))?;
    if recovery_only && non_recovery_used != OwnerIoUsage::default() {
        return Err(tikv_util::box_err!("local recovery used unprotected IO"));
    }
    if !recovery_only
        && (non_recovery_limits.log_entries == 0 || non_recovery_limits.ready_batches == 0)
    {
        return Err(tikv_util::box_err!(
            "empty witness non-recovery IO partition"
        ));
    }
    Ok(())
}

fn limits_as_usage(limits: OwnerIoLimits) -> OwnerIoUsage {
    OwnerIoUsage {
        uncompressed_bytes: limits.uncompressed_bytes,
        log_entries: limits.log_entries,
        ready_batches: limits.ready_batches,
        manifest_growth_bytes: limits.manifest_growth_bytes,
    }
}

fn usage_delta(total: OwnerIoUsage, part: OwnerIoUsage) -> Result<OwnerIoUsage> {
    Ok(OwnerIoUsage {
        uncompressed_bytes: total
            .uncompressed_bytes
            .checked_sub(part.uncompressed_bytes)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner byte partition underflow")))?,
        log_entries: total
            .log_entries
            .checked_sub(part.log_entries)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner log partition underflow")))?,
        ready_batches: total
            .ready_batches
            .checked_sub(part.ready_batches)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner Ready partition underflow")))?,
        manifest_growth_bytes: total
            .manifest_growth_bytes
            .checked_sub(part.manifest_growth_bytes)
            .ok_or_else(|| {
                Error::Other(tikv_util::box_err!("owner metadata partition underflow"))
            })?,
    })
}

fn usage_add(current: OwnerIoUsage, delta: OwnerIoUsage) -> Result<OwnerIoUsage> {
    Ok(OwnerIoUsage {
        uncompressed_bytes: current
            .uncompressed_bytes
            .checked_add(delta.uncompressed_bytes)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner byte usage overflow")))?,
        log_entries: current
            .log_entries
            .checked_add(delta.log_entries)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner log usage overflow")))?,
        ready_batches: current
            .ready_batches
            .checked_add(delta.ready_batches)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner Ready usage overflow")))?,
        manifest_growth_bytes: current
            .manifest_growth_bytes
            .checked_add(delta.manifest_growth_bytes)
            .ok_or_else(|| Error::Other(tikv_util::box_err!("owner metadata usage overflow")))?,
    })
}

fn matching_owner(current: &mut Option<CurrentOwner>, id: Uuid) -> Result<&mut CurrentOwner> {
    current
        .as_mut()
        .filter(|current| current.record.id == id)
        .ok_or_else(|| Error::Other(tikv_util::box_err!("stale witness drain owner")))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use rfengine::{IoAdmissionConfig, RfEngineConfig};
    use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

    use super::*;

    fn engine() -> (tempfile::TempDir, RfEngine) {
        set_properties(Some(GroupProperties::default()));
        let directory = tempfile::tempdir().unwrap();
        let engine = RfEngine::open_with_io_budget(
            directory.path(),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        // Keep the directory binding before the engine binding at every call
        // site. Locals are dropped in reverse order, so the worker is joined
        // before TempDir removes files that an asynchronous compaction may
        // still need to sync.
        (directory, engine)
    }

    fn candidate(region_id: u64, term: u64) -> DrainOwnerRecord {
        let mut region = crate::store::initial_region(1, region_id, region_id);
        region.mut_peers()[0].set_is_witness(true);
        DrainOwnerRecord::candidate(
            &region,
            region_id,
            term,
            DrainStart {
                data_persisted_index: 5,
                truncated_index: 5,
                last_index: 5,
            },
            DrainLimits {
                business_bytes: 1024,
                io: OwnerIoLimits {
                    uncompressed_bytes: 1 << 20,
                    log_entries: 64,
                    peer_images: 2,
                    ready_batches: 16,
                    manifest_growth_bytes: 1 << 20,
                },
                recovery_io: OwnerIoLimits {
                    uncompressed_bytes: 1 << 17,
                    log_entries: 16,
                    peer_images: 2,
                    ready_batches: 4,
                    manifest_growth_bytes: 1 << 17,
                },
                full_control_entries: 8,
            },
        )
        .unwrap()
    }

    fn recovery_candidate(region_id: u64, term: u64) -> DrainOwnerRecord {
        let mut region = crate::store::initial_region(1, region_id, region_id);
        region.mut_peers()[0].set_is_witness(true);
        DrainOwnerRecord::recovery_candidate(
            &region,
            region_id,
            term,
            DrainStart {
                data_persisted_index: 5,
                truncated_index: 3,
                last_index: 5,
            },
            candidate(region_id, term).limits.recovery_io,
        )
        .unwrap()
    }

    #[test]
    fn test_local_recovery_record_rejects_drain_format_and_unprotected_usage() {
        let record = recovery_candidate(1, 6);
        assert!(record.is_recovery_only());
        assert_eq!(record.encode().len(), RECORD_BYTES);
        let restored = DrainOwnerRecord::decode(&record.encode()).unwrap();
        assert_eq!(restored.encode(), record.encode());
        assert_eq!(restored.limits.business_bytes, 0);
        assert_eq!(restored.remaining_full_control_entries(), 0);

        for (mut source, wrong_version) in [
            (record.clone(), ACTIVE_RECORD_VERSION),
            (candidate(1, 6), RECOVERY_ACTIVE_RECORD_VERSION),
        ] {
            let mut encoded = source.encode();
            encoded[..8].copy_from_slice(&wrong_version.to_le_bytes());
            DrainOwnerRecord::decode(&encoded).unwrap_err();
            source.state = DrainOwnerState::Tombstoned;
            let restored = DrainOwnerRecord::decode(&source.encode()).unwrap();
            assert_eq!(restored.state(), DrainOwnerState::Tombstoned);
            assert_eq!(restored.is_recovery_only(), source.is_recovery_only());
        }
        let mut invalid = record;
        // Even surplus inherited from a larger idle Full quote cannot turn
        // local control into an unprotected producer after restart.
        invalid.limits.io.ready_batches += 1;
        invalid.io_used.ready_batches = 1;
        DrainOwnerRecord::decode(&invalid.encode()).unwrap_err();
        invalid.io_used = OwnerIoUsage::default();
        invalid.limits.full_control_entries = 1;
        DrainOwnerRecord::decode(&invalid.encode()).unwrap_err();
    }

    #[test]
    fn test_recovery_handoff_keeps_uncommitted_tail_without_relaxing_full_drain() {
        for recovery_only in [false, true] {
            let (_directory, engine) = engine();
            let owner = StoreDrainOwner::load(&engine).unwrap();
            let record = if recovery_only {
                recovery_candidate(2, 6)
            } else {
                candidate(2, 6)
            };
            let id = record.id();
            owner.try_select(record, &engine).unwrap();
            let region = crate::store::initial_region(1, 2, 2);
            let entry = Entry {
                index: 6,
                term: 7,
                ..Default::default()
            };
            let mut batch = WriteBatch::new();
            batch.append_raft_log(2, 2, 0, &entry);
            let token = owner
                .prepare_ready(
                    id,
                    DrainReady {
                        number: 1,
                        term: 7,
                        epoch: region.get_region_epoch(),
                        entries: &[entry],
                        recovery_control: true,
                    },
                    &mut batch,
                )
                .unwrap();
            let progress = DrainReclaimProgress {
                data_persisted_index: 5,
                control_applied_index: 5,
                truncated_index: 3,
                has_parent: false,
                has_dependents: false,
            };
            assert!(!owner.freeze_for_recovery_handoff(id, progress, 5).unwrap());
            engine.write(batch).unwrap();
            owner.on_persisted(token);
            let before = owner.record().unwrap().encode();
            for (unsafe_progress, committed) in [
                (
                    DrainReclaimProgress {
                        data_persisted_index: 4,
                        ..progress
                    },
                    5,
                ),
                (
                    DrainReclaimProgress {
                        control_applied_index: 4,
                        ..progress
                    },
                    5,
                ),
                (progress, 6),
                (
                    DrainReclaimProgress {
                        control_applied_index: 7,
                        ..progress
                    },
                    7,
                ),
            ] {
                assert!(
                    !owner
                        .freeze_for_recovery_handoff(id, unsafe_progress, committed)
                        .unwrap()
                );
            }
            assert_eq!(
                owner.freeze_for_recovery_handoff(id, progress, 5).unwrap(),
                recovery_only
            );
            assert_eq!(owner.record().unwrap().encode(), before);
            assert_eq!(engine.get_raft_entry(2, 6).unwrap().get_term(), 7);
            assert_eq!(
                owner.phase(id),
                Some(if recovery_only {
                    DrainPhase::Sealing
                } else {
                    DrainPhase::Active
                })
            );
            mark_shutdown();
        }
    }

    #[test]
    fn test_parent_recovery_handoff_preserves_uncommitted_tail_and_restart_budget() {
        let (directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let full = candidate(2, 6);
        let full_id = full.id();
        owner.try_select(full, &engine).unwrap();
        assert!(!owner.request_parent_recovery(full_id, 1));
        assert!(owner.cancel_unpublished(full_id).unwrap());

        let selected = recovery_candidate(2, 6);
        let id = selected.id();
        owner.try_select(selected, &engine).unwrap();
        let progress = DrainReclaimProgress {
            data_persisted_index: 5,
            control_applied_index: 5,
            truncated_index: 3,
            has_parent: true,
            has_dependents: true,
        };
        assert!(!owner.freeze_for_parent_recovery(id, progress, 5).unwrap());
        assert!(!owner.request_parent_recovery(Uuid::new_v4(), 1));
        assert!(!owner.request_parent_recovery(id, 0));
        assert!(!owner.request_parent_recovery(id, 2));
        assert!(owner.request_parent_recovery(id, 1));
        assert!(!owner.request_parent_recovery(id, 3));

        // An election may persist a no-op that cannot commit until the
        // ancestor repairs Full. Keep it; handoff requires only committed apply.
        let mut entry = Entry::default();
        entry.set_index(6);
        entry.set_term(7);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(2, 2, 0, &entry);
        batch.set_state(
            2,
            2,
            0,
            &[rfengine::RAFT_STATE_KEY_BYTE],
            &crate::store::RaftState {
                term: 7,
                commit: 5,
                last_index: 6,
                last_preprocessed_index: 5,
                ..Default::default()
            }
            .marshal(),
        );
        batch.set_state(
            2,
            2,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &crate::store::RaftApplyState::new(5, 6).marshal(),
        );
        let region = crate::store::initial_region(1, 2, 2);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[entry],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        assert!(!owner.freeze_for_parent_recovery(id, progress, 5).unwrap());
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        let before = owner.record().unwrap().encode();
        assert!(!owner.logical_reclaim_ready(id, progress));
        for unsafe_progress in [
            DrainReclaimProgress {
                has_parent: false,
                ..progress
            },
            DrainReclaimProgress {
                data_persisted_index: 4,
                ..progress
            },
            DrainReclaimProgress {
                control_applied_index: 4,
                ..progress
            },
        ] {
            assert!(
                !owner
                    .freeze_for_parent_recovery(id, unsafe_progress, 5)
                    .unwrap()
            );
        }
        assert!(!owner.freeze_for_parent_recovery(id, progress, 6).unwrap());
        assert!(
            !owner
                .freeze_for_parent_recovery(
                    id,
                    DrainReclaimProgress {
                        control_applied_index: 7,
                        ..progress
                    },
                    7
                )
                .unwrap()
        );
        assert!(owner.freeze_for_parent_recovery(id, progress, 5).unwrap());
        assert_eq!(owner.record().unwrap().encode(), before);
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealing));
        assert!(!owner.reopen_checkpoint_handoff(id));

        // Failed physical rollover reopens this same finite window. Logical
        // handoff must not refund election IO or delete the retained suffix.
        let seal = owner.begin_frozen_seal(id, &engine).unwrap().unwrap();
        let result = futures::executor::block_on(seal.completion).unwrap();
        assert!(owner.on_sealed(seal.token, result).unwrap());
        assert!(owner.reopen_checkpoint_handoff(id));
        assert_eq!(owner.record().unwrap().encode(), before);
        drop(owner);
        drop(engine);

        let engine = RfEngine::open_with_io_budget(
            directory.path(),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        assert_eq!(owner.record().unwrap().encode(), before);
        assert_eq!(owner.parent_recovery(id), None);
        owner.restore_bundle(id, &engine).unwrap();
        assert!(!owner.freeze_for_parent_recovery(id, progress, 5).unwrap());
        assert!(owner.request_parent_recovery(id, 1));
        assert!(owner.freeze_for_parent_recovery(id, progress, 5).unwrap());
        assert_eq!(owner.record().unwrap().encode(), before);
        assert_eq!(engine.get_raft_entry(2, 6).unwrap().get_term(), 7);
        mark_shutdown();
    }

    #[test]
    fn test_mixed_root_and_metadata_readies_preserve_election_io_partition() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let mut record = candidate(1, 6);
        record.limits.io.uncompressed_bytes = 8 << 20;
        record.limits.io.manifest_growth_bytes = 8 << 20;
        let id = record.id();
        owner.try_select(record, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        let mut initial = WriteBatch::new();
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: false,
                },
                &mut initial,
            )
            .unwrap();
        engine.write(initial).unwrap();
        owner.on_persisted(token);

        let mut metadata = kvengine::new_change_set(1, 1);
        metadata.mut_snapshot().set_data_sequence(5);
        metadata.set_property_key("quote-padding".to_owned());
        metadata.set_property_value(vec![b'x'; 1024 * 1024]);
        let mut roots = kvenginepb::ChangeSets::default();
        roots.mut_change_sets().push(metadata.clone());
        let mut key = vec![RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX];
        key.extend_from_slice(&1u64.to_be_bytes());
        key.extend_from_slice(&2u64.to_be_bytes());
        let mut noop = Entry::default();
        noop.set_index(6);
        noop.set_term(7);
        let mut batch = WriteBatch::new();
        batch.set_state(0, 0, 0, &key, &roots.write_to_bytes().unwrap());
        batch.append_raft_log(1, 1, 0, &noop);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 2,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[noop],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);

        // A committed Full metadata update can share another Ready with a
        // no-op. Its large payload must use its Full component, not consume
        // the small byte allowance reserved for later election hard states.
        let mut noop = Entry::default();
        noop.set_index(7);
        noop.set_term(7);
        let mut control = Entry::default();
        control.set_index(8);
        control.set_term(7);
        control.set_data(vec![1; 32].into());
        control.set_context(crate::store::ProposalContext::CONTROL.to_vec().into());
        let mut batch = WriteBatch::new();
        batch.set_state(
            1,
            1,
            0,
            rfengine::KV_ENGINE_META_KEY,
            &metadata.write_to_bytes().unwrap(),
        );
        for entry in [&noop, &control] {
            batch.append_raft_log(1, 1, 0, entry);
        }
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 3,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[noop, control.clone()],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        control.set_index(9);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &control);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 4,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[control],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        let record = owner.record().unwrap();
        assert_eq!(record.recovery_io_used.log_entries, 2);
        assert_eq!(record.recovery_io_used.uncompressed_bytes, 0);
        assert_eq!(record.recovery_io_used.ready_batches, 0);
        assert_eq!(
            record.io_used.log_entries - record.recovery_io_used.log_entries,
            2
        );
        assert!(record.recovery_started());
        let mut vote = WriteBatch::new();
        vote.set_state(1, 1, 0, b"election-hard-state", &[0; 64]);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 5,
                    term: 8,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut vote,
            )
            .unwrap();
        engine.write(vote).unwrap();
        owner.on_persisted(token);
        let restored = StoreDrainOwner::load(&engine).unwrap().record().unwrap();
        assert_eq!(restored.recovery_io_used.log_entries, 2);
        assert_eq!(restored.recovery_io_used.ready_batches, 1);
        mark_shutdown();
    }

    #[test]
    fn test_local_recovery_borrows_idle_plan_without_full_flush_or_business() {
        let (directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let original = candidate(2, 6);
        let original_id = original.id();
        owner.try_select(original, &engine).unwrap();
        assert!(owner.cancel_unpublished(original_id).unwrap());
        assert!(owner.idle_bundle.lock().unwrap().is_some());

        let candidate = recovery_candidate(1, 6);
        let id = candidate.id();
        let recovery_limits = candidate.limits.recovery_io;
        assert_eq!(
            owner.try_select(candidate, &engine).unwrap(),
            DrainSelection::Selected(id)
        );
        assert!(owner.idle_bundle.lock().unwrap().is_none());
        let record = owner.record().unwrap();
        assert!(record.is_recovery_only());
        assert!(record.limits.io.uncompressed_bytes > recovery_limits.uncompressed_bytes);
        assert_eq!(
            record.limits.recovery_io.ready_batches,
            recovery_limits.ready_batches
        );
        let region = crate::store::initial_region(1, 1, 1);

        for context in [vec![], crate::store::ProposalContext::CONTROL.to_vec()] {
            let mut entry = Entry::default();
            entry.set_index(6);
            entry.set_term(6);
            entry.set_data(vec![1; 32].into());
            entry.set_context(context.into());
            let mut batch = WriteBatch::new();
            batch.append_raft_log(1, 1, 0, &entry);
            let before = batch.estimated_size();
            owner
                .prepare_ready(
                    id,
                    DrainReady {
                        number: 1,
                        term: 6,
                        epoch: region.get_region_epoch(),
                        entries: &[entry],
                        recovery_control: false,
                    },
                    &mut batch,
                )
                .unwrap_err();
            assert_eq!(batch.estimated_size(), before);
            assert_eq!(owner.record().unwrap().io_used(), OwnerIoUsage::default());
            assert_eq!(owner.phase(id), Some(DrainPhase::Active));
        }

        let mut batch = WriteBatch::new();
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        let mut batch = WriteBatch::new();
        batch.set_state(
            1,
            1,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &crate::store::RaftApplyState::new(5, 6).marshal(),
        );
        let token = owner.prepare_state_write(id, &mut batch).unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        let before = owner.record().unwrap();
        assert_eq!(before.io_used, before.recovery_io_used);
        assert_eq!(before.io_used.ready_batches, 2);
        assert!(before.recovery_started());
        drop(owner);
        drop(engine);

        let engine = RfEngine::open_with_io_budget(
            directory.path(),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let restored = owner.record().unwrap();
        assert_eq!(restored.id(), id);
        assert!(restored.is_recovery_only());
        assert_eq!(restored.io_used, before.io_used);
        assert_eq!(restored.recovery_io_used, before.recovery_io_used);
        owner.restore_bundle(id, &engine).unwrap();
        for number in 1..=recovery_limits.ready_batches - 2 {
            let mut batch = WriteBatch::new();
            let token = owner
                .prepare_ready(
                    id,
                    DrainReady {
                        number,
                        term: 7,
                        epoch: region.get_region_epoch(),
                        entries: &[],
                        recovery_control: false,
                    },
                    &mut batch,
                )
                .unwrap();
            engine.write(batch).unwrap();
            owner.on_persisted(token);
        }
        let mut denied = WriteBatch::new();
        owner
            .prepare_ready(
                id,
                DrainReady {
                    number: recovery_limits.ready_batches,
                    term: 8,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: false,
                },
                &mut denied,
            )
            .unwrap_err();
        assert_eq!(owner.phase(id), Some(DrainPhase::Failed));
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_separates_initial_data_and_control_frontiers() {
        let (_directory, engine) = engine();
        let mut region = crate::store::initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let record = DrainOwnerRecord::candidate(
            &region,
            1,
            6,
            DrainStart {
                data_persisted_index: 5,
                truncated_index: 5,
                last_index: 8,
            },
            DrainLimits {
                business_bytes: 1024,
                io: OwnerIoLimits {
                    uncompressed_bytes: 1 << 20,
                    log_entries: 64,
                    peer_images: 2,
                    ready_batches: 16,
                    manifest_growth_bytes: 1 << 20,
                },
                recovery_io: OwnerIoLimits {
                    uncompressed_bytes: 1 << 17,
                    log_entries: 16,
                    peer_images: 2,
                    ready_batches: 4,
                    manifest_growth_bytes: 1 << 17,
                },
                full_control_entries: 8,
            },
        )
        .unwrap();
        assert_eq!(record.required_data_index(), 5);
        assert_eq!(record.accepted_through(), 8);

        let id = record.id();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        owner.try_select(record, &engine).unwrap();
        let mut business = Entry::default();
        business.set_index(9);
        business.set_term(6);
        business.set_data(vec![1; 16].into());
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &business);
        let _token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[business],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        let record = owner.record().unwrap();
        assert_eq!(record.required_data_index(), 9);
        assert_eq!(record.accepted_through(), 9);
        mark_shutdown();
    }

    #[test]
    fn test_owner_marker_overlays_every_batch_but_grows_manifest_once() {
        let (_directory, engine) = engine();
        let plan = OwnerIoLimits {
            uncompressed_bytes: 100,
            log_entries: 3,
            peer_images: 2,
            ready_batches: 4,
            manifest_growth_bytes: 200,
        };
        let mut marker = WriteBatch::new();
        marker.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &[0; RECORD_BYTES]);
        let marker = engine.owner_io_footprint(&marker).unwrap();
        let quoted = include_drain_owner_marker_io(&engine, plan, 3).unwrap();
        assert_eq!(
            quoted.uncompressed_bytes,
            plan.uncompressed_bytes + marker.uncompressed_bytes * plan.ready_batches
        );
        assert_eq!(quoted.log_entries, plan.log_entries);
        assert_eq!(quoted.peer_images, 3);
        assert_eq!(quoted.ready_batches, plan.ready_batches);
        assert_eq!(
            quoted.manifest_growth_bytes,
            plan.manifest_growth_bytes + marker.manifest_growth_bytes
        );

        include_drain_owner_marker_io(
            &engine,
            OwnerIoLimits {
                ready_batches: u64::MAX,
                ..plan
            },
            3,
        )
        .unwrap_err();
        include_drain_owner_marker_io(&engine, plan, plan.peer_images - 1).unwrap_err();
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_selects_one_backend_bundle_across_regions() {
        let (_directory, engine) = engine();
        let owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
        let barrier = Arc::new(Barrier::new(8));
        let mut workers = vec![];
        for region in 1..=8 {
            let (owner, engine, barrier) = (owner.clone(), engine.clone(), barrier.clone());
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                owner.try_select(candidate(region, 6), &engine).unwrap()
            }));
        }
        let results: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, DrainSelection::Selected(_)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, DrainSelection::Busy))
                .count(),
            7
        );
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_cancels_only_unpublished_selection_and_reuses_bundle() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let first = candidate(1, 6);
        let first_id = first.id();
        assert_eq!(
            owner.try_select(first, &engine).unwrap(),
            DrainSelection::Selected(first_id)
        );
        assert!(owner.cancel_unpublished(first_id).unwrap());
        assert!(owner.record().is_none());
        assert!(!owner.cancel_unpublished(first_id).unwrap());

        let second = candidate(2, 7);
        let second_id = second.id();
        assert_eq!(
            owner.try_select(second, &engine).unwrap(),
            DrainSelection::Selected(second_id)
        );
        assert_eq!(owner.record().unwrap().id(), second_id);
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_cannot_cancel_after_first_write_is_funded() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let candidate = candidate(1, 6);
        let id = candidate.id();
        owner.try_select(candidate, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        let mut entry = Entry::default();
        entry.set_index(6);
        entry.set_term(6);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &entry);
        let _token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[entry],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();

        owner.cancel_unpublished(id).unwrap_err();
        assert_eq!(owner.record().unwrap().id(), id);
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_reload_preserves_actual_io_usage_and_owner_identity() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let initial = candidate(1, 6);
        let id = initial.id();
        owner.try_select(initial, &engine).unwrap();
        let mut entry = Entry::default();
        entry.set_index(6);
        entry.set_term(6);
        entry.set_data(vec![1; 16].into());
        let region = crate::store::initial_region(1, 1, 1);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &entry);
        let old_ack = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[entry],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        let used = owner.record().unwrap().io_used();
        assert_eq!(used.ready_batches, 1);
        assert_eq!(used.log_entries, 1);
        assert_eq!(used.uncompressed_bytes, batch.estimated_size() as u64);
        assert_eq!(owner.record().unwrap().business_used(), 16);
        engine.write(batch).unwrap();
        drop(owner);
        let recovered = StoreDrainOwner::load(&engine).unwrap();
        assert_eq!(recovered.record().unwrap().io_used(), used);
        assert_eq!(recovered.record().unwrap().business_used(), 16);
        assert_eq!(
            recovered.try_select(candidate(1, 7), &engine).unwrap(),
            DrainSelection::Existing(id)
        );
        recovered.restore_bundle(id, &engine).unwrap();
        let mut batch = WriteBatch::new();
        let current_ack = recovered
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        let progress = || DrainReclaimProgress {
            data_persisted_index: 6,
            control_applied_index: 6,
            truncated_index: 6,
            has_parent: false,
            has_dependents: false,
        };
        recovered.on_persisted(old_ack);
        assert!(!recovered.logical_reclaim_ready(id, progress()));
        recovered.on_persisted(DrainWriteToken {
            generation: recovered.generation,
            owner: Uuid::nil(),
            region_id: 1,
            peer_id: 1,
            number: 1,
            ready_number: None,
            projected_ready: false,
            expected_writes: WriteBatch::new().logical_writes(),
            expected_effects: WitnessReadyEffects::default(),
        });
        assert!(!recovered.logical_reclaim_ready(id, progress()));
        recovered.on_persisted(current_ack);
        assert!(recovered.logical_reclaim_ready(id, progress()));
        assert_eq!(recovered.record().unwrap().id(), id);
        assert_eq!(recovered.record().unwrap().io_used().ready_batches, 2);
        assert_eq!(
            recovered.try_select(candidate(2, 8), &engine).unwrap(),
            DrainSelection::Busy
        );
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_control_readies_consume_the_original_finite_plan() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let mut initial = candidate(1, 6);
        initial.limits.io.ready_batches = 2;
        initial.limits.recovery_io.ready_batches = 1;
        let id = initial.id();
        owner.try_select(initial, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        let mut noop = Entry::default();
        noop.set_index(6);
        noop.set_term(6);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &noop);
        let ack = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[noop],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(ack);
        let triggering = owner.record().unwrap();
        assert_eq!(triggering.business_used(), 0);
        assert_eq!(triggering.io_used().log_entries, 1);
        assert_eq!(triggering.io_used().ready_batches, 1);
        let mut batch = WriteBatch::new();
        let ack = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 2,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(ack);
        let before = owner.record().unwrap();
        assert_eq!(before.io_used().ready_batches, 2);
        let mut batch = WriteBatch::new();
        let error = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 3,
                    term: 8,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut batch,
            )
            .expect_err("new term cannot renew the finite Ready plan");
        assert!(error.to_string().contains("prepaid owner plan"));
        assert_eq!(owner.record().unwrap().encode(), before.encode());
        assert_eq!(owner.phase(id), Some(DrainPhase::Failed));
        assert!(!owner.logical_reclaim_ready(
            id,
            DrainReclaimProgress {
                data_persisted_index: 6,
                control_applied_index: 6,
                truncated_index: 6,
                has_parent: false,
                has_dependents: false,
            }
        ));
        assert_eq!(
            owner.try_select(candidate(2, 8), &engine).unwrap(),
            DrainSelection::Busy
        );
        mark_shutdown();
    }

    #[test]
    fn test_full_control_cannot_consume_protected_recovery_io() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let mut initial = candidate(1, 6);
        initial.limits.io.log_entries = 3;
        initial.limits.io.ready_batches = 3;
        initial.limits.recovery_io.log_entries = 1;
        initial.limits.recovery_io.ready_batches = 1;
        let id = initial.id();
        owner.try_select(initial, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);

        let mut triggering = Entry::default();
        triggering.set_index(6);
        triggering.set_term(6);
        triggering.set_data(vec![1; 16].into());
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &triggering);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[triggering],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);

        let mut control = Entry::default();
        control.set_index(7);
        control.set_term(6);
        control.set_data(vec![2; 16].into());
        control.set_context(crate::store::ProposalContext::CONTROL.to_vec().into());
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &control);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 2,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[control],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        assert_eq!(owner.record().unwrap().remaining_recovery_log_entries(), 1);

        let mut recovery_noop = Entry::default();
        recovery_noop.set_index(8);
        recovery_noop.set_term(7);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &recovery_noop);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 3,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[recovery_noop],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        let record = owner.record().unwrap();
        assert_eq!(record.io_used().log_entries, 3);
        assert_eq!(record.io_used().ready_batches, 3);
        assert_eq!(record.remaining_recovery_log_entries(), 0);
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_state_write_keeps_reclaim_fenced_until_persisted() {
        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let selected = candidate(1, 6);
        let id = selected.id();
        owner.try_select(selected, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        let mut entry = Entry::default();
        entry.set_index(6);
        entry.set_term(6);
        entry.set_data(vec![1; 16].into());
        let mut ready_batch = WriteBatch::new();
        ready_batch.append_raft_log(1, 1, 0, &entry);
        let ready_token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[entry],
                    recovery_control: false,
                },
                &mut ready_batch,
            )
            .unwrap();
        engine.write(ready_batch).unwrap();
        owner.on_persisted(ready_token);
        let progress = DrainReclaimProgress {
            data_persisted_index: 6,
            control_applied_index: 6,
            truncated_index: 6,
            has_parent: false,
            has_dependents: false,
        };
        assert!(owner.logical_reclaim_ready(id, progress));

        let mut mixed = WriteBatch::new();
        mixed.set_state(1, 1, 0, b"control-cursor", b"6");
        mixed.set_state(2, 2, 0, b"other-peer", b"unfunded");
        owner.prepare_state_write(id, &mut mixed).unwrap_err();
        assert_eq!(owner.record().unwrap().io_used().ready_batches, 1);

        let mut state_batch = WriteBatch::new();
        state_batch.set_state(1, 1, 0, b"control-cursor", b"6");
        let mut root_key = vec![RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX];
        root_key.extend_from_slice(&1u64.to_be_bytes());
        root_key.extend_from_slice(&2u64.to_be_bytes());
        let mut roots = kvenginepb::ChangeSets::default();
        roots.mut_change_sets().push(kvenginepb::ChangeSet {
            shard_id: 1,
            ..Default::default()
        });
        state_batch.set_state(0, 0, 0, &root_key, &roots.write_to_bytes().unwrap());
        let state_token = owner.prepare_state_write(id, &mut state_batch).unwrap();
        assert!(valid_owner_store_state(&state_batch, true));
        assert_eq!(owner.record().unwrap().io_used().ready_batches, 2);
        assert!(!owner.logical_reclaim_ready(id, progress));
        engine.write(state_batch).unwrap();
        owner.on_persisted(DrainWriteToken {
            generation: owner.generation,
            owner: id,
            region_id: 1,
            peer_id: 1,
            number: 1,
            ready_number: None,
            projected_ready: false,
            expected_writes: WriteBatch::new().logical_writes(),
            expected_effects: WitnessReadyEffects::default(),
        });
        assert!(!owner.logical_reclaim_ready(id, progress));
        owner.on_persisted(state_token);
        assert!(owner.logical_reclaim_ready(id, progress));
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_quiesces_until_opaque_clear_and_keeps_the_next_window() {
        use std::time::{Duration, Instant};

        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let initial = candidate(1, 6);
        let id = initial.id();
        owner.try_select(initial, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        // A state-only first Ready establishes the durable owner marker. No
        // user data or Raft log is manufactured by this controller fixture.
        let mut batch = WriteBatch::new();
        let ack = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(ack);
        let progress = DrainReclaimProgress {
            data_persisted_index: 5,
            control_applied_index: 5,
            truncated_index: 5,
            has_parent: false,
            has_dependents: false,
        };
        assert!(owner.logical_reclaim_ready(id, progress));
        assert!(!owner.begin_reclamation(id, &engine).unwrap());
        assert!(owner.record().is_some());
        let seal = owner.begin_seal(id, progress, &engine).unwrap().unwrap();
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealing));
        let mut rejected = WriteBatch::new();
        owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 2,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut rejected,
            )
            .expect_err("quiescing owner must reject new Ready IO");
        assert!(rejected.is_empty());
        let old_token = DrainSealToken {
            generation: Uuid::new_v4(),
            owner: id,
            write: 1,
            phase: DrainPhase::Sealing,
        };
        assert!(!owner.on_sealed(old_token, Ok(())).unwrap());
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealing));
        let DrainSeal {
            token,
            mut completion,
        } = seal;
        let deadline = Instant::now() + Duration::from_secs(10);
        let result = loop {
            match completion.try_recv() {
                Ok(result) => break result,
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                    assert!(Instant::now() < deadline, "backend seal did not finish");
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("backend seal callback lost: {:?}", error),
            }
        };
        assert!(owner.on_sealed(token, result).unwrap());
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealed));
        while !owner.begin_reclamation(id, &engine).unwrap() {
            assert!(
                Instant::now() < deadline,
                "physical retirement proof did not arrive"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(owner.phase(id), Some(DrainPhase::Clearing));
        while !owner.finish_reclamation(id).unwrap() {
            assert!(Instant::now() < deadline, "all-copy clear did not finish");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(owner.record().is_none());
        assert!(engine.get_state(0, DRAIN_OWNER_STATE_KEY).is_none());
        assert!(owner.idle_bundle.lock().unwrap().is_some());
        // A failed atomic requote cannot steal or discard the already-held
        // next physical window.
        let mut impossible = candidate(2, 6);
        impossible.limits.io.uncompressed_bytes = u64::MAX;
        owner.try_select(impossible, &engine).unwrap_err();
        assert!(owner.record().is_none());
        assert!(owner.idle_bundle.lock().unwrap().is_some());

        // A later Region may need a larger finite plan. Grow only the missing
        // dimensions against a fresh sample without an unreserved gap.
        let mut larger = candidate(2, 6);
        larger.limits.io.uncompressed_bytes *= 2;
        let larger_id = larger.id();
        let required_bytes = larger.limits.io.uncompressed_bytes;
        assert_eq!(
            owner.try_select(larger, &engine).unwrap(),
            DrainSelection::Selected(larger_id)
        );
        assert!(owner.record().unwrap().limits.io.uncompressed_bytes >= required_bytes);
        assert!(owner.cancel_unpublished(larger_id).unwrap());
        assert!(owner.record().is_none());
        assert!(owner.idle_bundle.lock().unwrap().is_some());

        // A fitting Region reuses the grown window without re-reserving.
        let next = candidate(2, 6);
        let next_id = next.id();
        assert_eq!(
            owner.try_select(next, &engine).unwrap(),
            DrainSelection::Selected(next_id)
        );
        assert!(owner.idle_bundle.lock().unwrap().is_none());
        assert_eq!(owner.record().unwrap().io_used(), OwnerIoUsage::default());
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_io_lease_keeps_other_regions_responsive() {
        use std::{sync::mpsc, time::Duration};

        let (_directory, engine) = engine();
        let owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
        let initial = candidate(1, 6);
        let id = initial.id();
        owner.try_select(initial, &engine).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        let mut batch = WriteBatch::new();
        let ack = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(ack);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        *owner.before_io.lock().unwrap() = Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }));
        let (io_owner, io_engine) = (owner.clone(), engine.clone());
        let io_thread = std::thread::spawn(move || {
            set_properties(Some(GroupProperties::default()));
            io_owner.begin_seal(
                id,
                DrainReclaimProgress {
                    data_persisted_index: 5,
                    control_applied_index: 5,
                    truncated_index: 5,
                    has_parent: false,
                    has_dependents: false,
                },
                &io_engine,
            )
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let (observed_tx, observed_rx) = mpsc::channel();
        let (observer, observer_engine) = (owner.clone(), engine.clone());
        let check_thread = std::thread::spawn(move || {
            let phase = observer.phase(id);
            let selection = observer
                .try_select(candidate(2, 6), &observer_engine)
                .unwrap();
            let mut rejected = WriteBatch::new();
            let region = crate::store::initial_region(1, 1, 1);
            let error = observer
                .prepare_ready(
                    id,
                    DrainReady {
                        number: 2,
                        term: 7,
                        epoch: region.get_region_epoch(),
                        entries: &[],
                        recovery_control: true,
                    },
                    &mut rejected,
                )
                .unwrap_err();
            observed_tx
                .send((phase, selection, error.to_string(), rejected.is_empty()))
                .unwrap();
        });
        let observed = observed_rx.recv_timeout(Duration::from_secs(1));
        // Always release the test-local IO latch before asserting, so a mutex
        // regression fails without leaving a blocked writer/observer behind.
        resume_tx.send(()).unwrap();
        let seal = io_thread.join().unwrap().unwrap().unwrap();
        check_thread.join().unwrap();
        let (phase, selection, error, empty) = observed.expect("owner mutex blocked behind IO");
        assert_eq!(phase, Some(DrainPhase::Sealing));
        assert_eq!(selection, DrainSelection::Busy);
        assert!(error.contains("retiring"));
        assert!(empty);
        // Dropping a callback never clears the owner or returns its claim.
        drop(seal);
        assert!(owner.record().is_some());
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealing));
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_cannot_select_without_the_backend_runtime() {
        set_properties(Some(GroupProperties::default()));
        let directory = tempfile::tempdir().unwrap();
        let engine =
            RfEngine::open(directory.path(), &RfEngineConfig::default(), None, None).unwrap();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        owner.try_select(candidate(1, 6), &engine).unwrap_err();
        assert!(owner.record().is_none());
        mark_shutdown();
    }

    #[test]
    fn test_store_drain_record_rejects_corruption_and_counter_renewal() {
        let mut record = candidate(1, 6);
        record.io_used = OwnerIoUsage {
            uncompressed_bytes: 512,
            log_entries: 3,
            ready_batches: 2,
            manifest_growth_bytes: 64,
        };
        let decoded = DrainOwnerRecord::decode(&record.encode()).unwrap();
        assert_eq!(decoded.encode(), record.encode());
        assert_eq!(decoded.io_used(), record.io_used());
        assert_eq!(decoded.remaining_io().unwrap().ready_batches, 14);
        assert_eq!(decoded.state(), DrainOwnerState::Active);
        record.state = DrainOwnerState::Tombstoned;
        let terminal = DrainOwnerRecord::decode(&record.encode()).unwrap();
        assert_eq!(terminal.state(), DrainOwnerState::Tombstoned);
        assert_eq!(terminal.encode().len(), RECORD_BYTES);
        let mut encoded = record.encode();
        encoded[0] = 99;
        DrainOwnerRecord::decode(&encoded).unwrap_err();
        DrainOwnerRecord::decode(&record.encode()[..RECORD_BYTES - 1]).unwrap_err();
        record.io_used.ready_batches = 17;
        DrainOwnerRecord::decode(&record.encode()).unwrap_err();
    }

    #[test]
    fn test_terminal_owner_requires_peer_tombstone_and_all_log_truncation() {
        use crate::store::peer_storage::write_peer_state;

        let (_directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let record = candidate(1, 6);
        let id = record.id();
        owner.try_select(record, &engine).unwrap();
        let mut region = crate::store::initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);

        let mut batch = WriteBatch::new();
        batch.truncate_raft_log(1, 1, 0, TRUNCATE_ALL_INDEX);
        owner.prepare_state_write(id, &mut batch).unwrap_err();
        owner.prepare_tombstone_write(id, &mut batch).unwrap_err();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));

        let mut batch = WriteBatch::new();
        write_peer_state(&mut batch, 1, &region, PeerState::Tombstone, None);
        owner.prepare_state_write(id, &mut batch).unwrap_err();
        owner.prepare_tombstone_write(id, &mut batch).unwrap_err();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));

        let mut batch = WriteBatch::new();
        batch.truncate_raft_log(1, 1, 0, TRUNCATE_ALL_INDEX);
        write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
        owner.prepare_tombstone_write(id, &mut batch).unwrap_err();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));
        mark_shutdown();
    }

    #[test]
    fn test_terminal_owner_survives_crash_before_and_after_tombstone_persistence() {
        use crate::store::peer_storage::write_peer_state;

        let (directory, engine) = engine();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        let record = candidate(1, 6);
        let id = record.id();
        owner.try_select(record, &engine).unwrap();
        let mut region = crate::store::initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let mut first = WriteBatch::new();
        write_peer_state(&mut first, 1, &region, PeerState::Normal, None);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 6,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut first,
            )
            .unwrap();
        engine.write(first).unwrap();
        owner.on_persisted(token);

        // A crash before the atomic terminal batch persists leaves the v4
        // active marker and the original peer state unchanged.
        let mut terminal = WriteBatch::new();
        terminal.truncate_raft_log(1, 1, 0, TRUNCATE_ALL_INDEX);
        write_peer_state(&mut terminal, 1, &region, PeerState::Tombstone, None);
        let _lost_callback = owner.prepare_tombstone_write(id, &mut terminal).unwrap();
        assert_eq!(owner.phase(id), Some(DrainPhase::Tombstoned));
        drop(terminal);
        drop(owner);
        drop(engine);
        let engine = RfEngine::open_with_io_budget(
            directory.path(),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        assert_eq!(owner.record().unwrap().state(), DrainOwnerState::Active);
        assert_eq!(
            load_last_peer_state(&engine, 1).unwrap().get_state(),
            PeerState::Normal
        );
        owner.restore_bundle(id, &engine).unwrap();

        // A crash after the terminal batch persists loses its callback, but
        // restart still observes the paired tombstone and retains the claim.
        let mut terminal = WriteBatch::new();
        terminal.truncate_raft_log(1, 1, 0, TRUNCATE_ALL_INDEX);
        write_peer_state(&mut terminal, 1, &region, PeerState::Tombstone, None);
        let _lost_callback = owner.prepare_tombstone_write(id, &mut terminal).unwrap();
        engine.write(terminal).unwrap();
        drop(owner);
        drop(engine);
        let engine = RfEngine::open_with_io_budget(
            directory.path(),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let owner = StoreDrainOwner::load(&engine).unwrap();
        assert_eq!(owner.record().unwrap().state(), DrainOwnerState::Tombstoned);
        assert_eq!(
            load_last_peer_state(&engine, 1).unwrap().get_state(),
            PeerState::Tombstone
        );
        assert_eq!(owner.phase(id), Some(DrainPhase::Tombstoned));
        assert_eq!(
            owner.try_select(candidate(2, 7), &engine).unwrap(),
            DrainSelection::Busy
        );
        owner.restore_bundle(id, &engine).unwrap();
        assert_eq!(owner.phase(id), Some(DrainPhase::Tombstoned));
        owner
            .prepare_state_write(id, &mut WriteBatch::new())
            .unwrap_err();
        mark_shutdown();
    }

    #[test]
    fn test_terminal_owner_recovery_rejects_unpaired_marker() {
        set_properties(Some(GroupProperties::default()));
        let directory = tempfile::tempdir().unwrap();
        let engine =
            RfEngine::open(directory.path(), &RfEngineConfig::default(), None, None).unwrap();
        let mut record = candidate(1, 6);
        record.state = DrainOwnerState::Tombstoned;
        let mut batch = WriteBatch::new();
        batch.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, &record.encode());
        engine.write(batch).unwrap();
        assert!(StoreDrainOwner::load(&engine).is_err());
        mark_shutdown();
    }

    #[test]
    fn test_owner_store_state_accepts_only_exact_dfs_fence_and_marker() {
        let mut batch = WriteBatch::new();
        batch.set_state(1, 1, 0, b"owner-cursor", b"cursor");
        assert!(valid_owner_store_state(&batch, false));
        assert!(!valid_owner_store_state(&batch, true));

        batch.set_state(0, 0, 0, WITNESS_DFS_GC_FENCE_KEY, &[1]);
        assert!(valid_owner_store_state(&batch, false));
        batch.set_state(0, 0, 0, DRAIN_OWNER_STATE_KEY, b"owner");
        assert!(valid_owner_store_state(&batch, true));
        assert!(!valid_owner_store_state(&batch, false));

        batch.set_state(0, 0, 0, WITNESS_DFS_GC_FENCE_KEY, &[2]);
        assert!(!valid_owner_store_state(&batch, true));
        batch.set_state(0, 0, 0, WITNESS_DFS_GC_FENCE_KEY, &[1]);
        batch.set_state(0, 0, 0, b"unplanned-root-state", b"value");
        assert!(!valid_owner_store_state(&batch, true));
    }
}
