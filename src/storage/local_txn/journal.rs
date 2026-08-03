// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::{TryFrom, TryInto},
    hash::{Hash, Hasher},
    mem,
};

use collections::{HashMap, HashSet};
use fxhash::FxHasher;
use kvproto::kvrpcpb::PrewriteRequestPessimisticAction;
use rfstore::store::table_group::CapacityDelta;
use smallvec::SmallVec;
use txn_types::{Key, Mutation, Value};

use super::{
    Error, LimitKind, PessimisticLockIntent, PessimisticLockValidation, Result, Savepoint,
    TransactionMode,
};
use crate::storage::config::LocalTransactionConfig;

enum JournalMutationKind {
    Put(Value),
    Insert(Value),
    Delete,
    Lock,
}

/// The value visible from this transaction's buffered mutations.
pub(super) enum JournalLookup<'a> {
    /// The key has no value-changing mutation in this transaction.
    Unmodified,
    /// The transaction has buffered this value for the key.
    Value(&'a Value),
    /// The transaction has buffered a deletion for the key.
    Deleted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PessimisticLockIntentClass {
    LockOnly,
    Insert,
    CurrentValue,
}

impl PessimisticLockIntentClass {
    fn from_intent(intent: &PessimisticLockIntent) -> Self {
        if intent.should_not_exist {
            Self::Insert
        } else if intent.need_value {
            Self::CurrentValue
        } else {
            Self::LockOnly
        }
    }
}

impl JournalMutationKind {
    fn value_bytes(&self) -> u64 {
        match self {
            Self::Put(value) | Self::Insert(value) => usize_to_u64(value.len()),
            Self::Delete | Self::Lock => 0,
        }
    }

    fn into_mutation(self, key: Key) -> Mutation {
        match self {
            Self::Put(value) => Mutation::make_put(key, value),
            Self::Insert(value) => Mutation::make_insert(key, value),
            Self::Delete => Mutation::make_delete(key),
            Self::Lock => Mutation::make_lock(key),
        }
    }
}

struct JournalEntry {
    key: Key,
    kind: JournalMutationKind,
}

impl JournalEntry {
    fn retained_bytes(&self) -> u64 {
        usize_to_u64(self.key.len()).saturating_add(self.kind.value_bytes())
    }
}

#[derive(Clone, Copy)]
struct SavepointRecord {
    id: Savepoint,
    entry_len: usize,
    undo_len: usize,
}

struct UndoRecord {
    entry_index: usize,
    previous_kind: JournalMutationKind,
}

#[derive(Clone, Copy)]
struct JournalLimits {
    max_mutations: usize,
    max_mutation_bytes: u64,
    max_key_bytes: u64,
    max_value_bytes: u64,
    max_savepoints: usize,
    capacity_overhead_per_mutation: u64,
    projection_interval_millis: u64,
    recovery_bytes_per_second: u64,
}

impl JournalLimits {
    fn new(config: &LocalTransactionConfig, recovery_bytes_per_second: u64) -> Self {
        Self {
            max_mutations: config.max_mutations,
            max_mutation_bytes: config.max_mutation_bytes.0,
            max_key_bytes: config.max_key_size.0,
            max_value_bytes: config.max_value_size.0,
            max_savepoints: config.max_savepoints,
            capacity_overhead_per_mutation: config.capacity_bytes_per_mutation.0,
            projection_interval_millis: config.capacity_projection_interval.as_millis(),
            recovery_bytes_per_second,
        }
    }
}

/// Single-owner final-mutation journal with deterministic insertion order.
pub(super) struct MutationJournal {
    entries: Vec<JournalEntry>,
    index: HashMap<u64, SmallVec<[usize; 1]>>,
    savepoints: Vec<SavepointRecord>,
    undo: Vec<UndoRecord>,
    changed_since_savepoint: HashSet<usize>,
    next_savepoint: u64,
    retained_bytes: u64,
    undo_bytes: u64,
    limits: JournalLimits,
}

/// Exact unique intent set used by pessimistic commit and cleanup.
pub(super) struct PessimisticLockObligations {
    entries: Vec<PessimisticLockObligation>,
    index: HashMap<u64, SmallVec<[usize; 1]>>,
    retained_bytes: u64,
    max_keys: usize,
    max_bytes: u64,
}

struct PessimisticLockObligation {
    key: Key,
    intent_class: PessimisticLockIntentClass,
}

impl PessimisticLockObligations {
    pub(super) fn new(config: &LocalTransactionConfig) -> Self {
        Self {
            entries: Vec::new(),
            index: HashMap::default(),
            retained_bytes: 0,
            max_keys: config.max_mutations,
            max_bytes: config.max_mutation_bytes.0,
        }
    }

    /// Returns only intents not already covered by an identical obligation.
    /// Conflicts and bounds fail before scheduler submission or state changes.
    pub(super) fn prepare_new_intents(
        &self,
        intents: &[PessimisticLockIntent],
        journal: &MutationJournal,
    ) -> Result<Vec<PessimisticLockIntent>> {
        let mut new_intents: Vec<PessimisticLockIntent> = Vec::with_capacity(intents.len());
        let mut new_index: HashMap<u64, SmallVec<[usize; 1]>> = HashMap::default();
        let mut new_bytes = 0_u64;
        for intent in intents {
            let hash = key_hash(&intent.key);
            let intent_class = PessimisticLockIntentClass::from_intent(intent);
            if let Some(existing) = self.find_hashed(hash, &intent.key) {
                let reads_buffered_insert = existing.intent_class
                    == PessimisticLockIntentClass::Insert
                    && intent_class == PessimisticLockIntentClass::CurrentValue
                    && matches!(journal.lookup(&intent.key), JournalLookup::Value(_));
                if existing.intent_class != intent_class && !reads_buffered_insert {
                    return Err(Error::InvalidPessimisticLock {
                        reason: PessimisticLockValidation::ConflictingIntent,
                    });
                }
                continue;
            }
            if let Some(existing_index) = new_index.get(&hash).and_then(|indices| {
                indices
                    .iter()
                    .copied()
                    .find(|index| new_intents[*index].key == intent.key)
            }) {
                if PessimisticLockIntentClass::from_intent(&new_intents[existing_index])
                    != intent_class
                {
                    return Err(Error::InvalidPessimisticLock {
                        reason: PessimisticLockValidation::ConflictingIntent,
                    });
                }
                continue;
            }
            new_bytes = new_bytes.saturating_add(usize_to_u64(intent.key.len()));
            let new_intent_index = new_intents.len();
            new_intents.push(intent.clone());
            new_index.entry(hash).or_default().push(new_intent_index);
        }

        let total_keys = self.entries.len().saturating_add(new_intents.len());
        if total_keys > self.max_keys {
            return Err(limit_error(
                LimitKind::PessimisticLockCount,
                total_keys,
                self.max_keys,
            ));
        }
        let total_bytes = self.retained_bytes.saturating_add(new_bytes);
        if total_bytes > self.max_bytes {
            return Err(limit_error(
                LimitKind::PessimisticLockBytes,
                total_bytes,
                self.max_bytes,
            ));
        }
        Ok(new_intents)
    }

    pub(super) fn record(&mut self, intents: Vec<PessimisticLockIntent>) {
        for intent in intents {
            let hash = key_hash(&intent.key);
            debug_assert!(self.find_hashed(hash, &intent.key).is_none());
            let index = self.entries.len();
            let intent_class = PessimisticLockIntentClass::from_intent(&intent);
            self.retained_bytes = self
                .retained_bytes
                .saturating_add(usize_to_u64(intent.key.len()));
            self.entries.push(PessimisticLockObligation {
                key: intent.key,
                intent_class,
            });
            self.index.entry(hash).or_default().push(index);
        }
        debug_assert!(self.entries.len() <= self.max_keys);
        debug_assert!(self.retained_bytes <= self.max_bytes);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn keys(&self) -> Vec<Key> {
        self.entries.iter().map(|entry| entry.key.clone()).collect()
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.index.clear();
        self.retained_bytes = 0;
    }

    fn is_compatible(&self, key: &Key, mutation: &JournalMutationKind) -> bool {
        self.find_hashed(key_hash(key), key)
            .is_some_and(|obligation| match obligation.intent_class {
                PessimisticLockIntentClass::Insert => {
                    matches!(
                        mutation,
                        JournalMutationKind::Insert(_) | JournalMutationKind::Delete
                    )
                }
                PessimisticLockIntentClass::CurrentValue => {
                    matches!(
                        mutation,
                        JournalMutationKind::Put(_) | JournalMutationKind::Delete
                    )
                }
                PessimisticLockIntentClass::LockOnly => false,
            })
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    fn find_hashed(&self, hash: u64, key: &Key) -> Option<&PessimisticLockObligation> {
        self.index.get(&hash).and_then(|indices| {
            indices
                .iter()
                .map(|index| &self.entries[*index])
                .find(|entry| entry.key == *key)
        })
    }
}

impl MutationJournal {
    pub(super) fn new(config: &LocalTransactionConfig, recovery_bytes_per_second: u64) -> Self {
        Self {
            entries: Vec::new(),
            index: HashMap::default(),
            savepoints: Vec::new(),
            undo: Vec::new(),
            changed_since_savepoint: HashSet::default(),
            next_savepoint: 1,
            retained_bytes: 0,
            undo_bytes: 0,
            limits: JournalLimits::new(config, recovery_bytes_per_second),
        }
    }

    pub(super) fn put(&mut self, key: Key, value: Value) -> Result<()> {
        self.replace(key, JournalMutationKind::Put(value))
    }

    pub(super) fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        self.replace(key, JournalMutationKind::Insert(value))
    }

    pub(super) fn delete(&mut self, key: Key) -> Result<()> {
        self.replace(key, JournalMutationKind::Delete)
    }

    pub(super) fn lock(&mut self, key: Key) -> Result<()> {
        self.replace(key, JournalMutationKind::Lock)
    }

    pub(super) fn savepoint(&mut self) -> Result<Savepoint> {
        if self.savepoints.len() >= self.limits.max_savepoints {
            return Err(limit_error(
                LimitKind::Savepoints,
                self.savepoints.len().saturating_add(1),
                self.limits.max_savepoints,
            ));
        }
        let id = Savepoint(self.next_savepoint);
        self.next_savepoint = self
            .next_savepoint
            .checked_add(1)
            .ok_or_else(|| limit_error(LimitKind::Savepoints, u64::MAX, u64::MAX))?;
        self.savepoints.push(SavepointRecord {
            id,
            entry_len: self.entries.len(),
            undo_len: self.undo.len(),
        });
        self.changed_since_savepoint.clear();
        Ok(id)
    }

    pub(super) fn rollback_to_savepoint(&mut self, savepoint: Savepoint) -> Result<()> {
        let savepoint_index = self
            .savepoints
            .iter()
            .position(|record| record.id == savepoint)
            .ok_or(Error::InvalidSavepoint)?;
        let retained_len = self.savepoints[savepoint_index].entry_len;
        let retained_undo_len = self.savepoints[savepoint_index].undo_len;
        for undo in self.undo.drain(retained_undo_len..).rev() {
            let entry = &mut self.entries[undo.entry_index];
            self.retained_bytes = self
                .retained_bytes
                .saturating_sub(entry.kind.value_bytes())
                .saturating_add(undo.previous_kind.value_bytes());
            self.undo_bytes = self
                .undo_bytes
                .saturating_sub(undo.previous_kind.value_bytes());
            entry.kind = undo.previous_kind;
        }
        let entries = &mut self.entries;
        let index = &mut self.index;
        let retained_bytes = &mut self.retained_bytes;
        for entry in entries.drain(retained_len..) {
            *retained_bytes = retained_bytes.saturating_sub(entry.retained_bytes());
            let hash = key_hash(&entry.key);
            let remove_bucket = if let Some(indices) = index.get_mut(&hash) {
                indices.retain(|entry_index| *entry_index < retained_len);
                indices.is_empty()
            } else {
                false
            };
            if remove_bucket {
                index.remove(&hash);
            }
        }
        self.savepoints.truncate(savepoint_index + 1);
        self.changed_since_savepoint.clear();
        Ok(())
    }

    pub(super) fn capacity_delta(&self) -> CapacityDelta {
        project_capacity(
            self.retained_bytes,
            usize_to_u64(self.entries.len()),
            self.limits.capacity_overhead_per_mutation,
            self.limits.projection_interval_millis,
            self.limits.recovery_bytes_per_second,
        )
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the transaction-local value change for `key`, if any.
    pub(super) fn lookup(&self, key: &Key) -> JournalLookup<'_> {
        let Some(entry_index) = self.find_entry(key_hash(key), key) else {
            return JournalLookup::Unmodified;
        };
        match &self.entries[entry_index].kind {
            JournalMutationKind::Put(value) | JournalMutationKind::Insert(value) => {
                JournalLookup::Value(value)
            }
            JournalMutationKind::Delete => JournalLookup::Deleted,
            JournalMutationKind::Lock => JournalLookup::Unmodified,
        }
    }

    pub(super) fn obligations_match(&self, locks: &PessimisticLockObligations) -> bool {
        self.entries.len() == locks.entries.len()
            && self
                .entries
                .iter()
                .all(|entry| locks.is_compatible(&entry.key, &entry.kind))
    }

    /// Consumes the mutable journal and produces exact existing command inputs.
    pub(super) fn freeze(self, mode: TransactionMode) -> FrozenJournal {
        let capacity_delta = self.capacity_delta();
        let mutations = self
            .entries
            .into_iter()
            .map(|entry| entry.kind.into_mutation(entry.key));
        let mutations = match mode {
            TransactionMode::Optimistic => FrozenMutations::Optimistic(mutations.collect()),
            TransactionMode::Pessimistic => FrozenMutations::Pessimistic(
                mutations
                    .map(|mutation| {
                        (
                            mutation,
                            PrewriteRequestPessimisticAction::DoPessimisticCheck,
                        )
                    })
                    .collect(),
            ),
        };
        FrozenJournal {
            mutations,
            capacity_delta,
        }
    }

    fn replace(&mut self, key: Key, kind: JournalMutationKind) -> Result<()> {
        let key_bytes = usize_to_u64(key.len());
        if key_bytes == 0 || key_bytes > self.limits.max_key_bytes {
            return Err(limit_error(
                LimitKind::KeyBytes,
                key_bytes,
                self.limits.max_key_bytes,
            ));
        }
        let value_bytes = kind.value_bytes();
        if value_bytes > self.limits.max_value_bytes {
            return Err(limit_error(
                LimitKind::ValueBytes,
                value_bytes,
                self.limits.max_value_bytes,
            ));
        }
        let new_entry_bytes = key_bytes.saturating_add(value_bytes);
        let hash = key_hash(&key);
        if let Some(entry_index) = self.find_entry(hash, &key) {
            let old_entry_bytes = self.entries[entry_index].retained_bytes();
            let retain_undo = self
                .savepoints
                .last()
                .is_some_and(|savepoint| entry_index < savepoint.entry_len)
                && !self.changed_since_savepoint.contains(&entry_index);
            let additional_undo_bytes = if retain_undo {
                self.entries[entry_index].kind.value_bytes()
            } else {
                0
            };
            let retained_bytes = self
                .retained_bytes
                .saturating_sub(old_entry_bytes)
                .saturating_add(new_entry_bytes);
            self.check_retained_bytes(
                retained_bytes
                    .saturating_add(self.undo_bytes)
                    .saturating_add(additional_undo_bytes),
            )?;
            if retain_undo {
                let previous_kind = mem::replace(&mut self.entries[entry_index].kind, kind);
                self.undo.push(UndoRecord {
                    entry_index,
                    previous_kind,
                });
                self.undo_bytes = self.undo_bytes.saturating_add(additional_undo_bytes);
                self.changed_since_savepoint.insert(entry_index);
            } else {
                self.entries[entry_index].kind = kind;
            }
            self.retained_bytes = retained_bytes;
            return Ok(());
        }

        if self.entries.len() >= self.limits.max_mutations {
            return Err(limit_error(
                LimitKind::MutationCount,
                self.entries.len().saturating_add(1),
                self.limits.max_mutations,
            ));
        }
        let retained_bytes = self.retained_bytes.saturating_add(new_entry_bytes);
        self.check_retained_bytes(retained_bytes.saturating_add(self.undo_bytes))?;

        let entry_index = self.entries.len();
        self.entries.push(JournalEntry { key, kind });
        self.index.entry(hash).or_default().push(entry_index);
        self.retained_bytes = retained_bytes;
        Ok(())
    }

    fn find_entry(&self, hash: u64, key: &Key) -> Option<usize> {
        self.index.get(&hash).and_then(|indices| {
            indices
                .iter()
                .copied()
                .find(|entry_index| self.entries[*entry_index].key == *key)
        })
    }

    fn check_retained_bytes(&self, retained_bytes: u64) -> Result<()> {
        if retained_bytes > self.limits.max_mutation_bytes {
            return Err(limit_error(
                LimitKind::MutationBytes,
                retained_bytes,
                self.limits.max_mutation_bytes,
            ));
        }
        Ok(())
    }
}

pub(super) struct FrozenJournal {
    pub(super) mutations: FrozenMutations,
    pub(super) capacity_delta: CapacityDelta,
}

pub(super) enum FrozenMutations {
    Optimistic(Vec<Mutation>),
    Pessimistic(Vec<(Mutation, PrewriteRequestPessimisticAction)>),
}

impl FrozenMutations {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Optimistic(mutations) => mutations.len(),
            Self::Pessimistic(mutations) => mutations.len(),
        }
    }

    pub(super) fn first_key(&self) -> Option<&Key> {
        match self {
            Self::Optimistic(mutations) => mutations.first().map(Mutation::key),
            Self::Pessimistic(mutations) => mutations.first().map(|(mutation, _)| mutation.key()),
        }
    }

    pub(super) fn keys(&self) -> Vec<Key> {
        match self {
            Self::Optimistic(mutations) => mutations
                .iter()
                .map(|mutation| mutation.key().clone())
                .collect(),
            Self::Pessimistic(mutations) => mutations
                .iter()
                .map(|(mutation, _)| mutation.key().clone())
                .collect(),
        }
    }
}

pub(super) fn project_pessimistic_lock_capacity(
    keys: &[Key],
    config: &LocalTransactionConfig,
    recovery_bytes_per_second: u64,
) -> CapacityDelta {
    let retained_bytes = keys.iter().fold(0_u64, |bytes, key| {
        bytes.saturating_add(usize_to_u64(key.len()))
    });
    project_capacity(
        retained_bytes,
        usize_to_u64(keys.len()),
        config.capacity_bytes_per_mutation.0,
        config.capacity_projection_interval.as_millis(),
        recovery_bytes_per_second,
    )
}

fn project_capacity(
    retained_bytes: u64,
    mutation_count: u64,
    overhead_per_mutation: u64,
    interval_millis: u64,
    recovery_bytes_per_second: u64,
) -> CapacityDelta {
    let projected_bytes =
        retained_bytes.saturating_add(mutation_count.saturating_mul(overhead_per_mutation));
    CapacityDelta {
        data_bytes: projected_bytes,
        write_bytes_per_second: rate_per_second(projected_bytes, interval_millis),
        requests_per_second: rate_per_second(mutation_count, interval_millis),
        raft_log_bytes: projected_bytes,
        snapshot_bytes: projected_bytes,
        recovery_seconds: saturating_ceil_div(projected_bytes, recovery_bytes_per_second),
    }
}

fn rate_per_second(value: u64, interval_millis: u64) -> u64 {
    saturating_ceil_div(value.saturating_mul(1_000), interval_millis)
}

fn saturating_ceil_div(value: u64, divisor: u64) -> u64 {
    if divisor == 0 {
        return u64::MAX;
    }
    value / divisor + u64::from(!value.is_multiple_of(divisor))
}

fn key_hash(key: &Key) -> u64 {
    let mut hasher = FxHasher::default();
    key.as_encoded().hash(&mut hasher);
    hasher.finish()
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn limit_error(limit: LimitKind, actual: impl TryInto<u64>, maximum: impl TryInto<u64>) -> Error {
    Error::LimitExceeded {
        limit,
        actual: actual.try_into().unwrap_or(u64::MAX),
        maximum: maximum.try_into().unwrap_or(u64::MAX),
    }
}

#[cfg(test)]
mod tests {
    use kvproto::kvrpcpb::PrewriteRequestPessimisticAction;
    use tikv_util::config::{ReadableDuration, ReadableSize};
    use txn_types::MutationType;

    use super::*;

    fn config() -> LocalTransactionConfig {
        LocalTransactionConfig {
            enabled: true,
            max_mutations: 4,
            max_mutation_bytes: ReadableSize(128),
            max_key_size: ReadableSize(32),
            max_value_size: ReadableSize(64),
            max_savepoints: 3,
            capacity_projection_interval: ReadableDuration::millis(250),
            capacity_bytes_per_mutation: ReadableSize(10),
            ..LocalTransactionConfig::default()
        }
    }

    fn key(raw: &[u8]) -> Key {
        Key::from_raw(raw)
    }

    fn raw_key(mutation: &Mutation) -> Vec<u8> {
        mutation.key().to_raw().unwrap()
    }

    fn lock_only(raw: &[u8]) -> PessimisticLockIntent {
        PessimisticLockIntent::lock_only(key(raw))
    }

    fn insert_intent(raw: &[u8]) -> PessimisticLockIntent {
        PessimisticLockIntent::new(key(raw), true, false).unwrap()
    }

    fn current_value_intent(raw: &[u8]) -> PessimisticLockIntent {
        PessimisticLockIntent::new(key(raw), false, true).unwrap()
    }

    #[test]
    fn journal_is_insertion_ordered_and_keeps_only_final_payloads() {
        let mut journal = MutationJournal::new(&config(), 100);
        journal.insert(key(b"b"), b"old".to_vec()).unwrap();
        journal.put(key(b"a"), b"value".to_vec()).unwrap();
        journal.put(key(b"b"), b"new".to_vec()).unwrap();
        journal.delete(key(b"a")).unwrap();
        journal.lock(key(b"c")).unwrap();
        journal.insert(key(b"d"), b"created".to_vec()).unwrap();

        assert_eq!(journal.entries.len(), 4);
        assert_eq!(
            journal.retained_bytes,
            usize_to_u64(
                key(b"a").len() + key(b"b").len() + key(b"c").len() + key(b"d").len() + 3 + 7
            )
        );
        let frozen = journal.freeze(TransactionMode::Optimistic);
        let FrozenMutations::Optimistic(mutations) = frozen.mutations else {
            unreachable!()
        };
        assert_eq!(mutations.len(), 4);
        assert_eq!(raw_key(&mutations[0]), b"b");
        assert_eq!(mutations[0].mutation_type(), MutationType::Put);
        assert_eq!(raw_key(&mutations[1]), b"a");
        assert_eq!(mutations[1].mutation_type(), MutationType::Delete);
        assert_eq!(raw_key(&mutations[2]), b"c");
        assert_eq!(mutations[2].mutation_type(), MutationType::Lock);
        assert_eq!(raw_key(&mutations[3]), b"d");
        assert_eq!(mutations[3].mutation_type(), MutationType::Insert);
    }

    #[test]
    fn journal_rejects_each_bound_without_partial_mutation() {
        let mut limits = config();
        limits.max_mutations = 1;
        limits.max_mutation_bytes = ReadableSize(12);
        limits.max_key_size = ReadableSize(16);
        limits.max_value_size = ReadableSize(8);
        let mut journal = MutationJournal::new(&limits, 100);

        assert!(matches!(
            journal.insert(key(b"a"), vec![0; 9]),
            Err(Error::LimitExceeded {
                limit: LimitKind::ValueBytes,
                ..
            })
        ));
        assert!(journal.entries.is_empty());

        journal.put(key(b"a"), b"v".to_vec()).unwrap();
        let retained_bytes = journal.retained_bytes;
        assert!(matches!(
            journal.put(key(b"b"), b"v".to_vec()),
            Err(Error::LimitExceeded {
                limit: LimitKind::MutationCount,
                ..
            })
        ));
        assert_eq!(journal.entries.len(), 1);
        assert_eq!(journal.retained_bytes, retained_bytes);

        assert!(matches!(
            journal.insert(key(b"a"), vec![0; 8]),
            Err(Error::LimitExceeded {
                limit: LimitKind::MutationBytes,
                ..
            })
        ));
        assert_eq!(journal.retained_bytes, retained_bytes);

        assert!(matches!(
            journal.delete(Key::from_encoded(vec![0; 17])),
            Err(Error::LimitExceeded {
                limit: LimitKind::KeyBytes,
                ..
            })
        ));
        assert_eq!(journal.entries.len(), 1);
    }

    #[test]
    fn savepoint_rollback_truncates_later_entries_and_savepoints() {
        let mut journal = MutationJournal::new(&config(), 100);
        journal.put(key(b"a"), b"one".to_vec()).unwrap();
        let first = journal.savepoint().unwrap();
        journal.put(key(b"b"), b"two".to_vec()).unwrap();
        let second = journal.savepoint().unwrap();
        journal.put(key(b"c"), b"three".to_vec()).unwrap();
        journal.put(key(b"c"), b"final".to_vec()).unwrap();
        assert_eq!(journal.undo.len(), 0);

        journal.rollback_to_savepoint(first).unwrap();
        assert_eq!(journal.entries.len(), 1);
        assert_eq!(journal.savepoints.len(), 1);
        assert!(matches!(
            journal.rollback_to_savepoint(second),
            Err(Error::InvalidSavepoint)
        ));
        journal.put(key(b"b"), b"new".to_vec()).unwrap();
        let third = journal.savepoint().unwrap();
        assert!(third > second);
    }

    #[test]
    fn savepoint_rollback_restores_values_overwritten_after_each_boundary() {
        let mut journal = MutationJournal::new(&config(), 100);
        journal.put(key(b"a"), b"original".to_vec()).unwrap();
        let first = journal.savepoint().unwrap();
        journal.insert(key(b"a"), b"middle".to_vec()).unwrap();
        journal.insert(key(b"a"), b"middle-final".to_vec()).unwrap();
        let second = journal.savepoint().unwrap();
        journal.delete(key(b"a")).unwrap();

        journal.rollback_to_savepoint(second).unwrap();
        let JournalMutationKind::Insert(value) = &journal.entries[0].kind else {
            unreachable!()
        };
        assert_eq!(value, b"middle-final");

        journal.rollback_to_savepoint(first).unwrap();
        let JournalMutationKind::Put(value) = &journal.entries[0].kind else {
            unreachable!()
        };
        assert_eq!(value, b"original");
        assert_eq!(journal.undo_bytes, 0);
        assert!(journal.undo.is_empty());
    }

    #[test]
    fn savepoint_undo_retention_is_bounded_before_mutation() {
        let mut limits = config();
        let encoded_key_bytes = usize_to_u64(key(b"a").len());
        limits.max_mutation_bytes = ReadableSize(encoded_key_bytes + 4);
        let mut journal = MutationJournal::new(&limits, 100);
        journal.put(key(b"a"), b"old!".to_vec()).unwrap();
        journal.savepoint().unwrap();

        assert!(matches!(
            journal.put(key(b"a"), b"new!".to_vec()),
            Err(Error::LimitExceeded {
                limit: LimitKind::MutationBytes,
                ..
            })
        ));
        let JournalMutationKind::Put(value) = &journal.entries[0].kind else {
            unreachable!()
        };
        assert_eq!(value, b"old!");
        assert_eq!(journal.undo_bytes, 0);
        assert!(journal.undo.is_empty());
    }

    #[test]
    fn savepoint_count_is_bounded_and_ids_never_reuse() {
        let mut limits = config();
        limits.max_savepoints = 1;
        let mut journal = MutationJournal::new(&limits, 100);
        let first = journal.savepoint().unwrap();
        assert!(matches!(
            journal.savepoint(),
            Err(Error::LimitExceeded {
                limit: LimitKind::Savepoints,
                ..
            })
        ));
        journal.rollback_to_savepoint(first).unwrap();
        let _ = journal.savepoint().unwrap_err();
    }

    #[test]
    fn capacity_projection_is_complete_conservative_and_saturating() {
        let mut journal = MutationJournal::new(&config(), 100);
        journal.put(key(b"a"), b"value".to_vec()).unwrap();
        journal.insert(key(b"b"), b"new".to_vec()).unwrap();
        journal.delete(key(b"c")).unwrap();
        let projected_bytes = journal.retained_bytes + 30;
        assert_eq!(
            journal.capacity_delta(),
            CapacityDelta {
                data_bytes: projected_bytes,
                write_bytes_per_second: projected_bytes * 4,
                requests_per_second: 12,
                raft_log_bytes: projected_bytes,
                snapshot_bytes: projected_bytes,
                recovery_seconds: projected_bytes.div_ceil(100),
            }
        );

        assert_eq!(
            project_capacity(u64::MAX, u64::MAX, u64::MAX, 0, 0),
            CapacityDelta {
                data_bytes: u64::MAX,
                write_bytes_per_second: u64::MAX,
                requests_per_second: u64::MAX,
                raft_log_bytes: u64::MAX,
                snapshot_bytes: u64::MAX,
                recovery_seconds: u64::MAX,
            }
        );
    }

    #[test]
    fn freeze_builds_existing_pessimistic_command_shape() {
        let mut journal = MutationJournal::new(&config(), 100);
        journal.put(key(b"a"), b"value".to_vec()).unwrap();
        journal.insert(key(b"b"), b"created".to_vec()).unwrap();
        journal.lock(key(b"c")).unwrap();
        let expected_capacity = journal.capacity_delta();

        let frozen = journal.freeze(TransactionMode::Pessimistic);
        assert_eq!(frozen.capacity_delta, expected_capacity);
        let FrozenMutations::Pessimistic(mutations) = frozen.mutations else {
            unreachable!()
        };
        assert_eq!(mutations.len(), 3);
        assert!(mutations.iter().all(|(_, action)| {
            *action == PrewriteRequestPessimisticAction::DoPessimisticCheck
        }));
        assert_eq!(mutations[0].0.mutation_type(), MutationType::Put);
        assert_eq!(mutations[1].0.mutation_type(), MutationType::Insert);
        assert_eq!(mutations[2].0.mutation_type(), MutationType::Lock);
    }

    #[test]
    fn pessimistic_cleanup_obligations_are_unique_and_bounded() {
        let mut limits = config();
        limits.max_mutations = 2;
        limits.max_mutation_bytes = ReadableSize(32);
        let mut obligations = PessimisticLockObligations::new(&limits);
        let journal = MutationJournal::new(&limits, 100);

        let prepared = obligations
            .prepare_new_intents(
                &[lock_only(b"a"), lock_only(b"a"), insert_intent(b"b")],
                &journal,
            )
            .unwrap();
        assert_eq!(prepared.len(), 2);
        obligations.record(prepared);
        assert_eq!(obligations.len(), 2);
        assert!(
            obligations
                .prepare_new_intents(&[lock_only(b"a"), insert_intent(b"b")], &journal)
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            obligations.prepare_new_intents(&[current_value_intent(b"a")], &journal),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ConflictingIntent,
            })
        ));
        assert!(matches!(
            obligations.prepare_new_intents(&[lock_only(b"c")], &journal),
            Err(Error::LimitExceeded {
                limit: LimitKind::PessimisticLockCount,
                ..
            })
        ));
        let capacity = project_pessimistic_lock_capacity(&[key(b"a")], &limits, 100);
        assert!(capacity.data_bytes > usize_to_u64(key(b"a").len()));
        assert_eq!(capacity.requests_per_second, 4);
    }

    #[test]
    fn pessimistic_obligations_require_exact_compatible_final_mutations() {
        let limits = config();

        let mut insert_obligation = PessimisticLockObligations::new(&limits);
        insert_obligation.record(vec![insert_intent(b"insert")]);
        let mut insert_journal = MutationJournal::new(&limits, 100);
        insert_journal
            .insert(key(b"insert"), b"value".to_vec())
            .unwrap();
        assert!(insert_journal.obligations_match(&insert_obligation));
        insert_journal
            .put(key(b"insert"), b"replacement".to_vec())
            .unwrap();
        assert!(!insert_journal.obligations_match(&insert_obligation));

        let mut current_obligation = PessimisticLockObligations::new(&limits);
        current_obligation.record(vec![current_value_intent(b"current")]);
        let mut current_journal = MutationJournal::new(&limits, 100);
        current_journal
            .insert(key(b"current"), b"invalid".to_vec())
            .unwrap();
        assert!(!current_journal.obligations_match(&current_obligation));
        current_journal
            .put(key(b"current"), b"updated".to_vec())
            .unwrap();
        assert!(current_journal.obligations_match(&current_obligation));
        current_journal.delete(key(b"current")).unwrap();
        assert!(current_journal.obligations_match(&current_obligation));
        current_journal.lock(key(b"current")).unwrap();
        assert!(!current_journal.obligations_match(&current_obligation));

        let mut lock_only_obligation = PessimisticLockObligations::new(&limits);
        lock_only_obligation.record(vec![lock_only(b"lock-only")]);
        let mut lock_only_journal = MutationJournal::new(&limits, 100);
        lock_only_journal
            .put(key(b"lock-only"), b"value".to_vec())
            .unwrap();
        assert!(!lock_only_journal.obligations_match(&lock_only_obligation));

        let mut unlocked_journal = MutationJournal::new(&limits, 100);
        unlocked_journal
            .put(key(b"unlocked"), b"value".to_vec())
            .unwrap();
        assert!(!unlocked_journal.obligations_match(&current_obligation));
    }

    #[test]
    fn savepoint_rollback_keeps_complete_lock_obligations() {
        let limits = config();
        let mut obligations = PessimisticLockObligations::new(&limits);
        obligations.record(vec![current_value_intent(b"before")]);
        let mut journal = MutationJournal::new(&limits, 100);
        journal.put(key(b"before"), b"updated".to_vec()).unwrap();
        let savepoint = journal.savepoint().unwrap();

        obligations.record(vec![insert_intent(b"after")]);
        journal.insert(key(b"after"), b"inserted".to_vec()).unwrap();
        assert!(journal.obligations_match(&obligations));

        journal.rollback_to_savepoint(savepoint).unwrap();
        assert_eq!(obligations.len(), 2);
        assert!(!journal.obligations_match(&obligations));
    }
}
