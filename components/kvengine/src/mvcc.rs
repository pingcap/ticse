// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use byteorder::{BigEndian, ByteOrder, LittleEndian};
use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;
use tikv_util::codec::number::NumberEncoder;

pub const WRITE_CF: usize = 0;
pub const LOCK_CF: usize = 1;
pub const EXTRA_CF: usize = 2;
pub const TXN_STATUS_CF: usize = 3;

pub const TXN_STATUS_FORMAT_KEY: &str = "_txn_status_format";
/// Reader capability advertised by Stores and remote compactors before v1
/// transaction-status writes may be activated.
pub const TXN_STATUS_FORMAT_CAPABILITY_V1: u32 = 1;
/// Replicated command value requesting activation of transaction-status format
/// v1.
pub const TXN_STATUS_ACTIVATION_V1: &[u8] = &[TXN_STATUS_FORMAT_V1];
const TXN_STATUS_FORMAT_V1: u8 = 1;
const TXN_STATUS_FORMAT_DRAINED_V1: u8 = 2;
const TXN_STATUS_FORMAT_ACTIVE_PROPERTY_SIZE: usize = 1 + std::mem::size_of::<u64>();
const TXN_STATUS_FORMAT_DRAINED_PROPERTY_SIZE: usize =
    TXN_STATUS_FORMAT_ACTIVE_PROPERTY_SIZE + std::mem::size_of::<u64>();

pub const USER_META_FORMAT_V1: u8 = 1;

const TXN_STATUS_VALUE_MAGIC: &[u8; 4] = b"TXST";
const TXN_STATUS_VALUE_FORMAT_V1: u8 = 1;
const TXN_STATUS_VALUE_HEADER_SIZE: usize = TXN_STATUS_VALUE_MAGIC.len() + 1 + 4;
const TXN_STATUS_EVENT_SIZE: usize = 1 + 8 + 8;

const TXN_STATUS_ROLLBACK: u8 = 0;
const TXN_STATUS_COMMIT: u8 = 1;

// format(1) + start_ts(8) + commit_ts(8)
pub const USER_META_SIZE: usize = 1 + std::mem::size_of::<UserMeta>();

/// Physical format used when applying transaction-status events.
///
/// The format comes from replicated shard state and its activation boundary.
/// Callers must not select it from process-local configuration because every
/// replica must apply one Raft log entry to the same column family and layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnStatusWriteFormat {
    /// Existing `raw_key || descending_start_ts` records in `EXTRA_CF`.
    LegacyExtraCf,
    /// Prefix-safe records keyed by the complete logical key in
    /// `TXN_STATUS_CF` and versioned by Raft `SnapVersion`.
    TxnStatusCf,
}

/// Replicated transaction-status format state for one shard.
///
/// The persisted activation boundary is a `SnapVersion`, not just a boolean.
/// Shard metadata may be durably preprocessed ahead of state-machine apply;
/// retaining the boundary lets replayed entries at or before activation keep
/// using the legacy layout while later entries deterministically use CF3.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnStatusFormatState {
    Legacy,
    Active {
        activation_version: u64,
    },
    Drained {
        activation_version: u64,
        drained_version: u64,
    },
}

impl TxnStatusFormatState {
    /// Decodes the canonical persisted shard property.
    ///
    /// Missing means legacy. The one-byte [`TXN_STATUS_ACTIVATION_V1`] value is
    /// a Raft command, not persisted state; canonical state also carries
    /// the activation `SnapVersion` as big-endian u64.
    pub fn from_property(value: Option<&[u8]>) -> Result<Self, TxnStatusFormatError> {
        match value {
            None => Ok(Self::Legacy),
            Some(value)
                if value.len() == TXN_STATUS_FORMAT_ACTIVE_PROPERTY_SIZE
                    && value[0] == TXN_STATUS_FORMAT_V1 =>
            {
                let activation_version = BigEndian::read_u64(&value[1..]);
                if activation_version == 0 {
                    return Err(TxnStatusFormatError::ZeroActivationVersion);
                }
                Ok(Self::Active { activation_version })
            }
            Some(value)
                if value.len() == TXN_STATUS_FORMAT_DRAINED_PROPERTY_SIZE
                    && value[0] == TXN_STATUS_FORMAT_DRAINED_V1 =>
            {
                let activation_version = BigEndian::read_u64(&value[1..9]);
                let drained_version = BigEndian::read_u64(&value[9..]);
                if activation_version == 0 {
                    return Err(TxnStatusFormatError::ZeroActivationVersion);
                }
                if drained_version <= activation_version {
                    return Err(TxnStatusFormatError::InvalidDrainBoundary {
                        activation: activation_version,
                        drained: drained_version,
                    });
                }
                Ok(Self::Drained {
                    activation_version,
                    drained_version,
                })
            }
            Some(value) => Err(TxnStatusFormatError::InvalidPropertyValue(value.to_vec())),
        }
    }

    pub fn validate_activation_request(value: &[u8]) -> Result<(), TxnStatusFormatError> {
        if value == TXN_STATUS_ACTIVATION_V1 {
            Ok(())
        } else {
            Err(TxnStatusFormatError::InvalidActivationRequest(
                value.to_vec(),
            ))
        }
    }

    pub fn activate_at(self, activation_version: u64) -> Result<Self, TxnStatusFormatError> {
        if activation_version == 0 {
            return Err(TxnStatusFormatError::ZeroActivationVersion);
        }
        Ok(match self {
            Self::Legacy => Self::Active { activation_version },
            active @ (Self::Active { .. } | Self::Drained { .. }) => active,
        })
    }

    pub fn activation_version(self) -> Option<u64> {
        match self {
            Self::Legacy => None,
            Self::Active { activation_version }
            | Self::Drained {
                activation_version, ..
            } => Some(activation_version),
        }
    }

    /// Records a replicated proof that legacy `EXTRA_CF` status records were
    /// removed by a major compaction built for the same activation boundary.
    pub fn drain_at(
        self,
        expected_activation_version: u64,
        drained_version: u64,
    ) -> Result<Self, TxnStatusFormatError> {
        let activation_version = self
            .activation_version()
            .ok_or(TxnStatusFormatError::DrainBeforeActivation)?;
        if activation_version != expected_activation_version {
            return Err(TxnStatusFormatError::DrainActivationMismatch {
                current: activation_version,
                proof: expected_activation_version,
            });
        }
        if drained_version <= activation_version {
            return Err(TxnStatusFormatError::InvalidDrainBoundary {
                activation: activation_version,
                drained: drained_version,
            });
        }
        match self {
            Self::Active { .. } => Ok(Self::Drained {
                activation_version,
                drained_version,
            }),
            Self::Drained {
                drained_version: current,
                ..
            } if current == drained_version => Ok(self),
            Self::Drained {
                drained_version: current,
                ..
            } => Err(TxnStatusFormatError::DrainBoundaryChange {
                current,
                next: drained_version,
            }),
            Self::Legacy => unreachable!(),
        }
    }

    pub fn write_format_at(self, snap_version: u64) -> TxnStatusWriteFormat {
        match self {
            Self::Legacy => TxnStatusWriteFormat::LegacyExtraCf,
            Self::Active { activation_version } if snap_version <= activation_version => {
                TxnStatusWriteFormat::LegacyExtraCf
            }
            Self::Drained {
                activation_version, ..
            } if snap_version <= activation_version => TxnStatusWriteFormat::LegacyExtraCf,
            Self::Active { .. } | Self::Drained { .. } => TxnStatusWriteFormat::TxnStatusCf,
        }
    }

    /// Whether a newly proposed split must remain blocked because legacy
    /// `EXTRA_CF` records may exist outside the logical-key range they belong
    /// to.
    ///
    /// Activation only stops later writes from using `raw_key || timestamp`.
    /// It does not prove that older memtable or SST records have been migrated.
    /// Legacy shards still write the prefix-unsafe format, while active shards
    /// can retain records written before activation. Only a persisted drained
    /// proof releases this runtime gate.
    pub fn requires_legacy_drain_before_split(self) -> bool {
        !matches!(self, Self::Drained { .. })
    }

    /// Returns the format state that existed when a split was applied.
    ///
    /// Metadata preprocessing can persist activation or drain state ahead of
    /// state-machine replay. A historical split must not copy that future
    /// state into children that never applied the corresponding command.
    /// Splits after activation but at or before drain remain unsafe because
    /// prefix-unsafe legacy records can still cross their logical range.
    pub fn state_for_split_at(self, split_version: u64) -> Option<Self> {
        match self {
            Self::Legacy => Some(Self::Legacy),
            Self::Active { activation_version } => {
                (split_version <= activation_version).then_some(Self::Legacy)
            }
            Self::Drained {
                activation_version,
                drained_version,
            } => {
                if split_version <= activation_version {
                    Some(Self::Legacy)
                } else if split_version <= drained_version {
                    None
                } else {
                    Some(self)
                }
            }
        }
    }

    /// Version-aware split gate for replay when metadata is ahead of apply.
    pub fn requires_legacy_drain_before_split_at(self, split_version: u64) -> bool {
        self.state_for_split_at(split_version).is_none()
    }

    /// Validates the format state captured in a committed split payload.
    ///
    /// The current shard property can be ahead of state-machine apply. In
    /// particular, a later merge or restore can reopen a drained shard and
    /// replace its current state with `Active`. The split payload is the
    /// durable record of the state that preprocessing validated at the split
    /// entry, so replay must use that proof instead of trying to reconstruct
    /// history from the current property.
    pub fn accepts_split_proof(self, proof: Self, split_version: u64) -> bool {
        if proof.state_for_split_at(split_version) != Some(proof) {
            return false;
        }

        match (self.activation_version(), proof.activation_version()) {
            (None, None) => true,
            (Some(current), None) => split_version <= current,
            (Some(current), Some(proof)) => current == proof,
            (None, Some(_)) => false,
        }
    }

    pub fn encode(self) -> Option<Vec<u8>> {
        match self {
            Self::Legacy => None,
            Self::Active { activation_version } => {
                let mut value = vec![0; TXN_STATUS_FORMAT_ACTIVE_PROPERTY_SIZE];
                value[0] = TXN_STATUS_FORMAT_V1;
                BigEndian::write_u64(&mut value[1..], activation_version);
                Some(value)
            }
            Self::Drained {
                activation_version,
                drained_version,
            } => {
                let mut value = vec![0; TXN_STATUS_FORMAT_DRAINED_PROPERTY_SIZE];
                value[0] = TXN_STATUS_FORMAT_DRAINED_V1;
                BigEndian::write_u64(&mut value[1..9], activation_version);
                BigEndian::write_u64(&mut value[9..], drained_version);
                Some(value)
            }
        }
    }

    pub fn validate_transition(self, next: Self) -> Result<(), TxnStatusFormatError> {
        match (self, next) {
            (Self::Legacy, _) => Ok(()),
            (Self::Active { .. } | Self::Drained { .. }, Self::Legacy) => {
                Err(TxnStatusFormatError::Downgrade)
            }
            (current, next) if current.activation_version() != next.activation_version() => {
                Err(TxnStatusFormatError::ActivationBoundaryChange {
                    current: current.activation_version().unwrap(),
                    next: next.activation_version().unwrap(),
                })
            }
            (Self::Active { .. }, Self::Active { .. } | Self::Drained { .. }) => Ok(()),
            (Self::Drained { .. }, Self::Active { .. }) => Ok(()),
            (
                Self::Drained {
                    drained_version: current,
                    ..
                },
                Self::Drained {
                    drained_version: next,
                    ..
                },
            ) if current == next => Ok(()),
            (
                Self::Drained {
                    drained_version: current,
                    ..
                },
                Self::Drained {
                    drained_version: next,
                    ..
                },
            ) => Err(TxnStatusFormatError::DrainBoundaryChange { current, next }),
        }
    }

    /// Resolves format state when a merge or restore imports another history.
    ///
    /// An active target keeps its original replay boundary. A legacy target
    /// that imports active data starts CF3 writes only after the lifecycle
    /// entry, because earlier target entries were still encoded as legacy.
    pub fn resolve_incoming_at(
        self,
        incoming: Self,
        lifecycle_version: u64,
    ) -> Result<Self, TxnStatusFormatError> {
        match (self, incoming) {
            (Self::Legacy, Self::Legacy) => Ok(Self::Legacy),
            (Self::Legacy, Self::Active { .. } | Self::Drained { .. }) => {
                self.activate_at(lifecycle_version)
            }
            (active @ Self::Active { .. }, _) => Ok(active),
            (drained @ Self::Drained { .. }, Self::Drained { .. }) => Ok(drained),
            (
                Self::Drained {
                    activation_version, ..
                },
                Self::Legacy | Self::Active { .. },
            ) => Ok(Self::Active { activation_version }),
        }
    }

    /// Combines source histories for a later restore operation.
    ///
    /// The caller must rebase a source-only activation to the target restore or
    /// merge boundary before the resulting shard becomes writable.
    pub fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::Legacy, Self::Legacy) => Self::Legacy,
            (Self::Legacy, state) | (state, Self::Legacy) => Self::Active {
                activation_version: state.activation_version().unwrap(),
            },
            (
                Self::Active {
                    activation_version: left,
                },
                state,
            ) => Self::Active {
                activation_version: left.min(state.activation_version().unwrap()),
            },
            (
                state,
                Self::Active {
                    activation_version: right,
                },
            ) => Self::Active {
                activation_version: state.activation_version().unwrap().min(right),
            },
            (
                Self::Drained {
                    activation_version: left_activation,
                    drained_version: left_drained,
                },
                Self::Drained {
                    activation_version: right_activation,
                    drained_version: right_drained,
                },
            ) => Self::Drained {
                activation_version: left_activation.min(right_activation),
                drained_version: left_drained.max(right_drained),
            },
        }
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum TxnStatusFormatError {
    #[error("invalid transaction-status format property value {0:?}")]
    InvalidPropertyValue(Vec<u8>),
    #[error("invalid transaction-status activation request {0:?}")]
    InvalidActivationRequest(Vec<u8>),
    #[error("transaction-status activation version must be non-zero")]
    ZeroActivationVersion,
    #[error("transaction-status format cannot be downgraded after activation")]
    Downgrade,
    #[error("split children carry inconsistent transaction-status format states")]
    InconsistentSplitState,
    #[error("split child carries duplicate transaction-status format properties")]
    DuplicateSplitState,
    #[error("split child property keys and values have different lengths")]
    InvalidSplitProperties,
    #[error("transaction-status activation boundary cannot change from {current} to {next}")]
    ActivationBoundaryChange { current: u64, next: u64 },
    #[error("transaction-status legacy drain cannot be recorded before activation")]
    DrainBeforeActivation,
    #[error(
        "transaction-status drain proof activation {proof} does not match current activation {current}"
    )]
    DrainActivationMismatch { current: u64, proof: u64 },
    #[error(
        "transaction-status drain version {drained} must be greater than activation {activation}"
    )]
    InvalidDrainBoundary { activation: u64, drained: u64 },
    #[error("transaction-status drain boundary cannot change from {current} to {next}")]
    DrainBoundaryChange { current: u64, next: u64 },
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug)]
pub struct UserMeta {
    pub start_ts: u64,
    pub commit_ts: u64,
}

impl UserMeta {
    pub fn from_slice(buf: &[u8]) -> Self {
        assert_eq!(buf[0], USER_META_FORMAT_V1);
        Self {
            start_ts: LittleEndian::read_u64(&buf[1..]),
            commit_ts: LittleEndian::read_u64(&buf[9..]),
        }
    }

    pub fn new(start_ts: u64, commit_ts: u64) -> Self {
        Self {
            start_ts,
            commit_ts,
        }
    }

    pub fn to_array(&self) -> [u8; USER_META_SIZE] {
        let mut array = [0u8; USER_META_SIZE];
        array[0] = USER_META_FORMAT_V1;
        LittleEndian::write_u64(&mut array[1..], self.start_ts);
        LittleEndian::write_u64(&mut array[9..], self.commit_ts);
        array
    }

    pub fn is_rollback(&self) -> bool {
        self.commit_ts == 0
    }

    pub fn is_commit(&self) -> bool {
        self.commit_ts > 0
    }
}

/// One transaction-status event for a complete logical key.
///
/// Status timestamps are encoded in the value of `TXN_STATUS_CF`, never as a
/// physical-key suffix. This preserves logical key ordering for arbitrary API
/// v2 keys, including keys where one is a prefix of another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnStatusEvent {
    Rollback { start_ts: u64 },
    Commit { start_ts: u64, commit_ts: u64 },
}

impl TxnStatusEvent {
    pub fn rollback(start_ts: u64) -> Self {
        Self::Rollback { start_ts }
    }

    pub fn commit(start_ts: u64, commit_ts: u64) -> Self {
        Self::Commit {
            start_ts,
            commit_ts,
        }
    }

    pub fn start_ts(self) -> u64 {
        match self {
            Self::Rollback { start_ts } | Self::Commit { start_ts, .. } => start_ts,
        }
    }

    pub fn commit_ts(self) -> u64 {
        match self {
            Self::Rollback { .. } => 0,
            Self::Commit { commit_ts, .. } => commit_ts,
        }
    }

    fn kind(self) -> u8 {
        match self {
            Self::Rollback { .. } => TXN_STATUS_ROLLBACK,
            Self::Commit { .. } => TXN_STATUS_COMMIT,
        }
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum TxnStatusCodecError {
    #[error("transaction-status value contains no events")]
    Empty,
    #[error("transaction-status event has zero start_ts")]
    ZeroStartTs,
    #[error("transaction-status commit for start_ts {start_ts} has zero commit_ts")]
    ZeroCommitTs { start_ts: u64 },
    #[error("transaction-status commit_ts {commit_ts} is not after start_ts {start_ts}")]
    CommitTsNotAfterStartTs { start_ts: u64, commit_ts: u64 },
    #[error("transaction-status rollback for start_ts {start_ts} has commit_ts {commit_ts}")]
    RollbackHasCommitTs { start_ts: u64, commit_ts: u64 },
    #[error("conflicting transaction-status events for start_ts {start_ts}")]
    ConflictingEvents { start_ts: u64 },
    #[error("too many transaction-status events: {0}")]
    TooManyEvents(usize),
    #[error("invalid transaction-status value magic")]
    InvalidMagic,
    #[error("unsupported transaction-status value version {0}")]
    UnsupportedVersion(u8),
    #[error("invalid transaction-status value length: expected {expected}, got {actual}")]
    InvalidLength { expected: usize, actual: usize },
    #[error("invalid transaction-status event kind {0}")]
    InvalidEventKind(u8),
    #[error("transaction-status value is not canonically ordered")]
    NonCanonical,
}

/// Canonical status history written as one `TXN_STATUS_CF` value for one Raft
/// apply batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnStatusValue {
    events: Vec<TxnStatusEvent>,
}

impl TxnStatusValue {
    pub fn new(mut events: Vec<TxnStatusEvent>) -> Result<Self, TxnStatusCodecError> {
        if events.is_empty() {
            return Err(TxnStatusCodecError::Empty);
        }
        if events.len() > u32::MAX as usize {
            return Err(TxnStatusCodecError::TooManyEvents(events.len()));
        }
        for event in &events {
            if event.start_ts() == 0 {
                return Err(TxnStatusCodecError::ZeroStartTs);
            }
            if matches!(event, TxnStatusEvent::Commit { commit_ts: 0, .. }) {
                return Err(TxnStatusCodecError::ZeroCommitTs {
                    start_ts: event.start_ts(),
                });
            }
            if matches!(
                event,
                TxnStatusEvent::Commit {
                    start_ts,
                    commit_ts,
                } if commit_ts <= start_ts
            ) {
                return Err(TxnStatusCodecError::CommitTsNotAfterStartTs {
                    start_ts: event.start_ts(),
                    commit_ts: event.commit_ts(),
                });
            }
        }

        events.sort_unstable_by(|left, right| {
            right
                .start_ts()
                .cmp(&left.start_ts())
                .then_with(|| left.kind().cmp(&right.kind()))
                .then_with(|| left.commit_ts().cmp(&right.commit_ts()))
        });
        events.dedup();
        if let Some(events) = events
            .windows(2)
            .find(|events| events[0].start_ts() == events[1].start_ts())
        {
            return Err(TxnStatusCodecError::ConflictingEvents {
                start_ts: events[0].start_ts(),
            });
        }
        Ok(Self { events })
    }

    pub fn events(&self) -> &[TxnStatusEvent] {
        &self.events
    }

    pub fn into_events(self) -> Vec<TxnStatusEvent> {
        self.events
    }

    pub fn encode(&self) -> Bytes {
        let mut value = BytesMut::with_capacity(
            TXN_STATUS_VALUE_HEADER_SIZE + self.events.len() * TXN_STATUS_EVENT_SIZE,
        );
        value.extend_from_slice(TXN_STATUS_VALUE_MAGIC);
        value.put_u8(TXN_STATUS_VALUE_FORMAT_V1);
        value.put_u32(self.events.len() as u32);
        for event in &self.events {
            value.put_u8(event.kind());
            value.put_u64(event.start_ts());
            value.put_u64(event.commit_ts());
        }
        value.freeze()
    }

    pub fn decode(value: &[u8]) -> Result<Self, TxnStatusCodecError> {
        if value.len() < TXN_STATUS_VALUE_HEADER_SIZE {
            return Err(TxnStatusCodecError::InvalidLength {
                expected: TXN_STATUS_VALUE_HEADER_SIZE,
                actual: value.len(),
            });
        }
        if &value[..TXN_STATUS_VALUE_MAGIC.len()] != TXN_STATUS_VALUE_MAGIC {
            return Err(TxnStatusCodecError::InvalidMagic);
        }
        let version = value[TXN_STATUS_VALUE_MAGIC.len()];
        if version != TXN_STATUS_VALUE_FORMAT_V1 {
            return Err(TxnStatusCodecError::UnsupportedVersion(version));
        }
        let count_offset = TXN_STATUS_VALUE_MAGIC.len() + 1;
        let count = BigEndian::read_u32(&value[count_offset..]) as usize;
        let expected_len = count
            .checked_mul(TXN_STATUS_EVENT_SIZE)
            .and_then(|events_len| TXN_STATUS_VALUE_HEADER_SIZE.checked_add(events_len))
            .ok_or(TxnStatusCodecError::TooManyEvents(count))?;
        if value.len() != expected_len {
            return Err(TxnStatusCodecError::InvalidLength {
                expected: expected_len,
                actual: value.len(),
            });
        }

        let mut events = Vec::with_capacity(count);
        let mut offset = TXN_STATUS_VALUE_HEADER_SIZE;
        for _ in 0..count {
            let kind = value[offset];
            let start_ts = BigEndian::read_u64(&value[offset + 1..]);
            let commit_ts = BigEndian::read_u64(&value[offset + 9..]);
            let event = match kind {
                TXN_STATUS_ROLLBACK if commit_ts == 0 => TxnStatusEvent::rollback(start_ts),
                TXN_STATUS_ROLLBACK => {
                    return Err(TxnStatusCodecError::RollbackHasCommitTs {
                        start_ts,
                        commit_ts,
                    });
                }
                TXN_STATUS_COMMIT => TxnStatusEvent::commit(start_ts, commit_ts),
                other => return Err(TxnStatusCodecError::InvalidEventKind(other)),
            };
            events.push(event);
            offset += TXN_STATUS_EVENT_SIZE;
        }

        let canonical = Self::new(events.clone())?;
        if canonical.events != events {
            return Err(TxnStatusCodecError::NonCanonical);
        }
        Ok(canonical)
    }
}

/// Encode EXTRA_CF key using the default write-path encoding.
///
/// Uses TiKV's descending timestamp suffix (`!start_ts` as big-endian), but
/// keeps the logical key raw. Unlike a complete TiKV MVCC key, this encoding
/// is not order-preserving when one raw key is a prefix of another. Read path
/// remains backward-compatible with the legacy `reverse_bits` format.
pub fn encode_extra_txn_status_key(key: &[u8], start_ts: u64) -> Bytes {
    encode_extra_txn_status_key_desc(key, start_ts)
}

/// Encode EXTRA_CF key using the legacy (pre-#3484) format.
///
/// The suffix is `start_ts.reverse_bits()` stored as big-endian u64.
pub fn encode_extra_txn_status_key_revbits(key: &[u8], start_ts: u64) -> Bytes {
    let mut buf = BytesMut::with_capacity(key.len() + 8);
    buf.extend_from_slice(key);
    buf.put_u64(start_ts.reverse_bits());
    buf.freeze()
}

/// Encode EXTRA_CF key using TiKV's descending timestamp suffix.
///
/// The suffix is `<BigEndian>::(!start_ts)` (see `encode_u64_desc`).
///
/// NOTE: This function must be used in write path only after every TiKV server
/// in the cluster has been upgraded to a version that can decode both legacy
/// and new EXTRA_CF encodings.
pub fn encode_extra_txn_status_key_desc(key: &[u8], start_ts: u64) -> Bytes {
    let mut buf = vec![];
    buf.extend_from_slice(key);
    buf.encode_u64_desc(start_ts).unwrap();
    buf.into()
}

#[cfg(test)]
mod tests {

    use tikv_util::{codec::number::decode_u64_desc, time::Instant};

    use super::*;

    #[test]
    fn test_extra_txn_status_key_encoding() {
        let raw_key = b"test_tidb_123";

        let ts = Instant::now();
        let encoded_key = encode_extra_txn_status_key_desc(raw_key, ts.second() as u64);
        let len = encoded_key.len();
        let mut decoded_key = &encoded_key[(len - 8)..];
        let decoded_ts = decode_u64_desc(&mut decoded_key).unwrap();
        assert_eq!(decoded_ts, ts.second() as u64);
    }

    #[test]
    fn test_extra_txn_status_encoding_is_not_order_preserving_for_prefix_keys() {
        let shorter = b"_sys_user_a";
        let longer = b"_sys_user_admin";

        assert!(shorter.as_slice() < longer.as_slice());

        let shorter_physical = encode_extra_txn_status_key_desc(shorter, 0);
        let longer_physical = encode_extra_txn_status_key_desc(longer, 0);

        // The next byte of `longer` is `d`, while the timestamp suffix of
        // `shorter` starts with 0xff. Appending a fixed-width timestamp can
        // therefore reverse the logical order of prefix-related raw keys.
        assert!(shorter_physical > longer_physical);
    }

    #[test]
    fn test_txn_status_format_property_is_strict_and_monotonic() {
        let active = TxnStatusFormatState::Legacy.activate_at(42).unwrap();
        let drained = active.drain_at(42, 100).unwrap();
        let encoded = active.encode().unwrap();
        let drained_encoded = drained.encode().unwrap();
        assert_eq!(
            TxnStatusFormatState::from_property(None),
            Ok(TxnStatusFormatState::Legacy)
        );
        assert_eq!(
            TxnStatusFormatState::from_property(Some(&encoded)),
            Ok(active)
        );
        assert_eq!(
            TxnStatusFormatState::from_property(Some(&drained_encoded)),
            Ok(drained)
        );
        assert_eq!(
            TxnStatusFormatState::from_property(Some(&[0])),
            Err(TxnStatusFormatError::InvalidPropertyValue(vec![0]))
        );
        assert_eq!(
            TxnStatusFormatState::from_property(Some(TXN_STATUS_ACTIVATION_V1)),
            Err(TxnStatusFormatError::InvalidPropertyValue(vec![1]))
        );
        assert_eq!(
            TxnStatusFormatState::from_property(Some(&[2])),
            Err(TxnStatusFormatError::InvalidPropertyValue(vec![2]))
        );
        assert_eq!(
            active.validate_transition(TxnStatusFormatState::Legacy),
            Err(TxnStatusFormatError::Downgrade)
        );
        assert_eq!(
            active.write_format_at(42),
            TxnStatusWriteFormat::LegacyExtraCf
        );
        assert_eq!(
            active.write_format_at(43),
            TxnStatusWriteFormat::TxnStatusCf
        );
        assert_eq!(
            active.activate_at(100).unwrap(),
            active,
            "duplicate activation must preserve the original replay boundary"
        );
        assert_eq!(drained.activate_at(200).unwrap(), drained);
        assert_eq!(
            active.drain_at(41, 100),
            Err(TxnStatusFormatError::DrainActivationMismatch {
                current: 42,
                proof: 41,
            })
        );
        assert_eq!(
            active.drain_at(42, 42),
            Err(TxnStatusFormatError::InvalidDrainBoundary {
                activation: 42,
                drained: 42,
            })
        );
        assert_eq!(
            TxnStatusFormatState::Legacy
                .resolve_incoming_at(active, 100)
                .unwrap(),
            TxnStatusFormatState::Active {
                activation_version: 100,
            }
        );
        assert_eq!(active.resolve_incoming_at(active, 100).unwrap(), active);
        assert!(TxnStatusFormatState::Legacy.requires_legacy_drain_before_split());
        assert!(active.requires_legacy_drain_before_split());
        assert_eq!(
            active.state_for_split_at(42),
            Some(TxnStatusFormatState::Legacy)
        );
        assert_eq!(active.state_for_split_at(43), None);
        assert!(!active.requires_legacy_drain_before_split_at(42));
        assert!(active.requires_legacy_drain_before_split_at(43));
        assert!(!drained.requires_legacy_drain_before_split());
        assert_eq!(
            drained.state_for_split_at(42),
            Some(TxnStatusFormatState::Legacy)
        );
        assert_eq!(drained.state_for_split_at(43), None);
        assert_eq!(drained.state_for_split_at(100), None);
        assert_eq!(drained.state_for_split_at(101), Some(drained));
        assert!(!drained.requires_legacy_drain_before_split_at(42));
        assert!(drained.requires_legacy_drain_before_split_at(43));
        assert!(drained.requires_legacy_drain_before_split_at(100));
        assert!(!drained.requires_legacy_drain_before_split_at(101));
        assert_eq!(
            drained.resolve_incoming_at(TxnStatusFormatState::Legacy, 200),
            Ok(active)
        );
        assert_eq!(drained.resolve_incoming_at(drained, 200), Ok(drained));
    }

    #[test]
    fn test_txn_status_value_round_trip_is_canonical() {
        let value = TxnStatusValue::new(vec![
            TxnStatusEvent::rollback(20),
            TxnStatusEvent::commit(30, 40),
            TxnStatusEvent::rollback(20),
        ])
        .unwrap();
        assert_eq!(
            value.events(),
            &[TxnStatusEvent::commit(30, 40), TxnStatusEvent::rollback(20),]
        );
        assert_eq!(TxnStatusValue::decode(&value.encode()).unwrap(), value);
    }

    #[test]
    fn test_txn_status_value_v1_golden_encoding() {
        let encoded = TxnStatusValue::new(vec![TxnStatusEvent::commit(1, 2)])
            .unwrap()
            .encode();
        assert_eq!(
            encoded.as_ref(),
            &[
                b'T',
                b'X',
                b'S',
                b'T', // magic
                1,    // format version
                0,
                0,
                0,
                1,                 // event count
                TXN_STATUS_COMMIT, // event kind
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                1, // start_ts
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                2, // commit_ts
            ]
        );
    }

    #[test]
    fn test_txn_status_value_rejects_conflicting_same_transaction() {
        assert_eq!(
            TxnStatusValue::new(vec![
                TxnStatusEvent::rollback(20),
                TxnStatusEvent::commit(20, 30),
            ]),
            Err(TxnStatusCodecError::ConflictingEvents { start_ts: 20 })
        );
        assert_eq!(
            TxnStatusValue::new(vec![
                TxnStatusEvent::commit(20, 30),
                TxnStatusEvent::commit(20, 40),
            ]),
            Err(TxnStatusCodecError::ConflictingEvents { start_ts: 20 })
        );
    }

    #[test]
    fn test_txn_status_value_rejects_non_increasing_commit_ts() {
        assert_eq!(
            TxnStatusValue::new(vec![TxnStatusEvent::commit(20, 20)]),
            Err(TxnStatusCodecError::CommitTsNotAfterStartTs {
                start_ts: 20,
                commit_ts: 20,
            })
        );
        assert_eq!(
            TxnStatusValue::new(vec![TxnStatusEvent::commit(20, 10)]),
            Err(TxnStatusCodecError::CommitTsNotAfterStartTs {
                start_ts: 20,
                commit_ts: 10,
            })
        );
    }

    #[test]
    fn test_txn_status_value_rejects_non_canonical_encoding() {
        let mut encoded = TxnStatusValue::new(vec![
            TxnStatusEvent::commit(30, 40),
            TxnStatusEvent::rollback(20),
        ])
        .unwrap()
        .encode()
        .to_vec();
        let first = encoded[TXN_STATUS_VALUE_HEADER_SIZE..][..TXN_STATUS_EVENT_SIZE].to_vec();
        let second = encoded[TXN_STATUS_VALUE_HEADER_SIZE + TXN_STATUS_EVENT_SIZE..].to_vec();
        encoded[TXN_STATUS_VALUE_HEADER_SIZE..TXN_STATUS_VALUE_HEADER_SIZE + TXN_STATUS_EVENT_SIZE]
            .copy_from_slice(&second);
        encoded[TXN_STATUS_VALUE_HEADER_SIZE + TXN_STATUS_EVENT_SIZE..].copy_from_slice(&first);

        assert_eq!(
            TxnStatusValue::decode(&encoded),
            Err(TxnStatusCodecError::NonCanonical)
        );
    }

    #[test]
    fn test_txn_status_value_rejects_malformed_header() {
        assert_eq!(
            TxnStatusValue::decode(b"TXST"),
            Err(TxnStatusCodecError::InvalidLength {
                expected: TXN_STATUS_VALUE_HEADER_SIZE,
                actual: 4,
            })
        );

        let mut unsupported = TxnStatusValue::new(vec![TxnStatusEvent::rollback(1)])
            .unwrap()
            .encode()
            .to_vec();
        unsupported[TXN_STATUS_VALUE_MAGIC.len()] = 2;
        assert_eq!(
            TxnStatusValue::decode(&unsupported),
            Err(TxnStatusCodecError::UnsupportedVersion(2))
        );
    }
}
