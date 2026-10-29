// Copyright 2026 PingCAP, Inc.

//! Store-owner IO identity and backend-only reclamation proofs.
//!
//! Logical Raft truncation and a free-space sample are not reclamation proof.
//! Only the engine can certify that every accepted owner write has passed all
//! local writers and that its old WAL/rlog backing is durably reclaimable.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
};

use bytes::Bytes;
use tikv_util::debug;
use uuid::Uuid;

use crate::{Error, Result, WriteBatch, budgeted_io::ClearCompletion, io_budget::OwnerIoBundle};

/// Store-0 durable owner record. Only an isolated tombstone for this key may
/// use the prepared clear protocol; ordinary metadata batches cannot coalesce.
pub const DRAIN_OWNER_STATE_KEY: &[u8] = b"\x0ewitness-drain-v1";

#[derive(Debug, Default)]
struct SessionState {
    revision: u64,
    pending: u64,
    sealed: bool,
    unobserved_io: bool,
    maximum_epoch: Option<u32>,
    affected_peers: HashSet<u64>,
    expected_marker: Option<Bytes>,
}

#[derive(Debug)]
struct Session {
    engine_generation: Uuid,
    identity: Uuid,
    owner: Uuid,
    peer_id: u64,
    state: Mutex<SessionState>,
}

/// An engine-issued identity for one durable Store drain owner. Reopening the
/// engine creates a new generation, so old callbacks and proofs cannot release
/// the recovered owner. Keep this beside, rather than inside, its disk bundle.
#[derive(Debug)]
pub struct OwnerIoSession {
    inner: Arc<Session>,
}

/// One owner's not-yet-completed write. Attach it to the complete Ready batch,
/// including the Store owner marker. Its revision invalidates earlier barriers.
#[must_use = "attach this token to the owner's complete WriteBatch"]
#[derive(Debug)]
pub struct OwnerIoToken {
    session: Arc<Session>,
    attached: bool,
    marker_expected: bool,
}

/// A snapshot of an owner's actual IO generation. It deliberately accepts no
/// caller-provided index or WAL epoch that could narrow the release condition.
#[derive(Debug)]
pub struct ReclamationBarrier {
    session: Arc<Session>,
    revision: u64,
}

/// A single-use backend certificate. Callers cannot construct or clone it.
/// Consuming it seals that precise owner generation against additional IO.
#[derive(Debug)]
pub struct ReclamationProof {
    engine_generation: Uuid,
    session_identity: Uuid,
    revision: u64,
}

/// Opaque completion of the isolated owner clear. The runtime retains its
/// private next-plan claim even if this handle is dropped before durability.
/// Only all configured synchronous and asynchronous WAL copies can unlock it.
pub struct PendingReclamation {
    state: Arc<PendingReclamationState>,
}

pub(crate) struct PendingReclamationState {
    engine_generation: Uuid,
    runtime: Uuid,
    owner: Uuid,
    next: Mutex<Option<OwnerIoBundle>>,
    clear: Mutex<Option<WriteBatch>>,
    completion: Arc<ClearCompletion>,
}

impl std::fmt::Debug for PendingReclamation {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("PendingReclamation")
            .field("owner", &self.state.owner)
            .field("durable", &self.is_durable())
            .field("failed", &self.is_failed())
            .finish()
    }
}

impl PendingReclamationState {
    pub(crate) fn new(
        generation: Uuid,
        runtime: Uuid,
        owner: Uuid,
        next: OwnerIoBundle,
        clear: WriteBatch,
        completion: Arc<ClearCompletion>,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine_generation: generation,
            runtime,
            owner,
            next: Mutex::new(Some(next)),
            clear: Mutex::new(Some(clear)),
            completion,
        })
    }

    pub(crate) fn handle(self: &Arc<Self>) -> PendingReclamation {
        PendingReclamation {
            state: self.clone(),
        }
    }
    pub(crate) fn finished(&self) -> bool {
        self.next.lock().unwrap().is_none()
    }
}

impl PendingReclamation {
    /// Identity of the durable owner whose isolated clear is in progress.
    pub fn owner_id(&self) -> Uuid {
        self.state.owner
    }
    /// True only after all configured clear WAL copies have successfully
    /// synced.
    pub fn is_durable(&self) -> bool {
        self.state.completion.is_durable()
    }
    /// An uncertain or skipped clear copy requires recovery; it cannot release
    /// the private next-plan claim through this handle.
    pub fn is_failed(&self) -> bool {
        self.state.completion.is_failed()
    }
    /// Transfers the complete next physical plan only after durable clear.
    /// A stale/duplicate handle cannot return the plan twice.
    pub fn finish(self) -> std::result::Result<OwnerIoBundle, Self> {
        let next = if self.is_durable() {
            self.state.next.lock().unwrap().take()
        } else {
            None
        };
        match next {
            Some(next) => Ok(next),
            None => Err(self),
        }
    }
    pub(crate) fn take_clear(&self, generation: Uuid, runtime: Uuid) -> Result<Option<WriteBatch>> {
        if self.state.engine_generation != generation || self.state.runtime != runtime {
            return Err(Error::Other(
                "clear callback belongs to another engine generation".to_owned(),
            ));
        }
        Ok(self.state.clear.lock().unwrap().take())
    }
    pub(crate) fn fail(&self) {
        self.state.completion.fail();
    }
}

impl Drop for PendingReclamation {
    fn drop(&mut self) {
        if self.is_durable() {
            drop(self.state.next.lock().unwrap().take());
        }
        // Before durability the engine's private map retains the full claim.
    }
}

/// Facts published only after a durable MANIFEST and physical GC retries.
/// Retained live tails are not counted as reclaimed; statfs prices them later.
#[derive(Debug, Default)]
struct RetirementState {
    durable_epoch: u32,
    scan_complete: bool,
    pending_peers: HashSet<u64>,
    marker: Option<Bytes>,
}

#[derive(Debug)]
pub(crate) struct OwnerIoRegistry {
    generation: Uuid,
    sessions: Mutex<HashMap<Uuid, Weak<Session>>>,
    retirement: Mutex<RetirementState>,
}

impl OwnerIoRegistry {
    pub(crate) fn new() -> Self {
        Self {
            generation: Uuid::new_v4(),
            sessions: Mutex::new(HashMap::new()),
            retirement: Mutex::new(RetirementState::default()),
        }
    }

    pub(crate) fn generation(&self) -> Uuid {
        self.generation
    }

    pub(crate) fn owns(&self, session: &OwnerIoSession) -> bool {
        session.inner.engine_generation == self.generation
    }

    pub(crate) fn register(&self, owner: Uuid, peer_id: u64) -> Result<OwnerIoSession> {
        if peer_id == 0 || owner.is_nil() {
            return Err(Error::Other("invalid drain owner IO identity".to_owned()));
        }
        let mut sessions = self.sessions.lock().unwrap();
        sessions.retain(|_, session| session.strong_count() != 0);
        if let Some(inner) = sessions.get(&owner).and_then(Weak::upgrade) {
            if inner.peer_id != peer_id {
                return Err(Error::Other(
                    "drain owner already belongs to another peer".to_owned(),
                ));
            }
            return Ok(OwnerIoSession { inner });
        }
        let inner = Arc::new(Session {
            engine_generation: self.generation,
            identity: Uuid::new_v4(),
            owner,
            peer_id,
            state: Mutex::new(SessionState::default()),
        });
        sessions.insert(owner, Arc::downgrade(&inner));
        Ok(OwnerIoSession { inner })
    }

    pub(crate) fn register_at(
        &self,
        owner: Uuid,
        peer_id: u64,
        epoch: u32,
    ) -> Result<OwnerIoSession> {
        let session = self.register(owner, peer_id)?;
        let mut state = session.inner.state.lock().unwrap();
        // Capture the existing backing at selection/restart as well as future
        // appends. Re-registration never narrows an established generation.
        state.maximum_epoch.get_or_insert(epoch);
        state.affected_peers.insert(peer_id);
        drop(state);
        Ok(session)
    }

    pub(crate) fn observe_manifest(
        &self,
        epoch: u32,
        scan_complete: bool,
        pending_peers: HashSet<u64>,
        marker: Option<Bytes>,
    ) {
        let mut state = self.retirement.lock().unwrap();
        assert!(epoch >= state.durable_epoch);
        *state = RetirementState {
            durable_epoch: epoch,
            scan_complete,
            pending_peers,
            marker,
        };
    }

    /// Physical precondition only. Capacity rollover and durable clear are
    /// separate mandatory steps before a public owner-release proof exists.
    pub(crate) fn backing_retired(&self, barrier: &ReclamationBarrier) -> bool {
        if barrier.session.engine_generation != self.generation {
            return false;
        }
        let state = barrier.session.state.lock().unwrap();
        if state.revision != barrier.revision
            || state.pending != 0
            || state.sealed
            || state.unobserved_io
        {
            return false;
        }
        let Some(maximum_epoch) = state.maximum_epoch else {
            return false;
        };
        let retirement = self.retirement.lock().unwrap();
        retirement.scan_complete
            && retirement.durable_epoch >= maximum_epoch
            && state.affected_peers.is_disjoint(&retirement.pending_peers)
    }

    /// Runs only pure ledger/projector accounting under the final revision
    /// check. Success seals this owner before the caller can publish a clear.
    pub(crate) fn prepare_retirement<T>(
        &self,
        barrier: &ReclamationBarrier,
        prepare: impl FnOnce() -> Result<T>,
    ) -> Result<Option<T>> {
        if barrier.session.engine_generation != self.generation {
            debug!(
                "witness owner retirement waits for current engine generation";
                "owner_id" => %barrier.session.owner,
                "peer_id" => barrier.session.peer_id,
            );
            return Ok(None);
        }
        let mut state = barrier.session.state.lock().unwrap();
        if state.revision != barrier.revision
            || state.pending != 0
            || state.sealed
            || state.unobserved_io
        {
            debug!(
                "witness owner retirement waits for a quiescent session";
                "owner_id" => %barrier.session.owner,
                "peer_id" => barrier.session.peer_id,
                "barrier_revision" => barrier.revision,
                "session_revision" => state.revision,
                "pending" => state.pending,
                "sealed" => state.sealed,
                "unobserved_io" => state.unobserved_io,
            );
            return Ok(None);
        }
        let Some(epoch) = state.maximum_epoch else {
            debug!(
                "witness owner retirement waits for an observed WAL epoch";
                "owner_id" => %barrier.session.owner,
                "peer_id" => barrier.session.peer_id,
            );
            return Ok(None);
        };
        let retirement = self.retirement.lock().unwrap();
        if !retirement.scan_complete
            || retirement.durable_epoch < epoch
            || !state.affected_peers.is_disjoint(&retirement.pending_peers)
        {
            debug!(
                "witness owner retirement waits for physical backing";
                "owner_id" => %barrier.session.owner,
                "peer_id" => barrier.session.peer_id,
                "maximum_epoch" => epoch,
                "durable_epoch" => retirement.durable_epoch,
                "scan_complete" => retirement.scan_complete,
                "affected_peers" => ?state.affected_peers,
                "pending_peers" => ?retirement.pending_peers,
            );
            return Ok(None);
        }
        // In-memory apply can run ahead of WAL persistence. The complete
        // expected marker image must exist in the durable MANIFEST, not merely
        // in RfEngine::get_state, before this transition can seal ownership.
        if state.expected_marker.is_none() || state.expected_marker != retirement.marker {
            debug!(
                "witness owner retirement waits for its durable marker image";
                "owner_id" => %barrier.session.owner,
                "peer_id" => barrier.session.peer_id,
                "expected_marker_bytes" => state.expected_marker.as_ref().map_or(0, Bytes::len),
                "durable_marker_bytes" => retirement.marker.as_ref().map_or(0, Bytes::len),
            );
            return Ok(None);
        }
        let result = prepare()?;
        state.sealed = true;
        Ok(Some(result))
    }

    pub(crate) fn try_proof(&self, barrier: &ReclamationBarrier) -> Option<ReclamationProof> {
        if barrier.session.engine_generation != self.generation {
            return None;
        }
        let state = barrier.session.state.lock().unwrap();
        if state.revision != barrier.revision
            || state.pending != 0
            || state.sealed
            || state.unobserved_io
        {
            return None;
        }
        // Lifecycle readiness alone is not a capacity claim or a durable owner
        // clear. The prepared clear/rollover API will consume these facts.
        None
    }
}

impl ReclamationBarrier {
    pub(crate) fn identity(&self) -> (Uuid, Uuid, u64) {
        (
            self.session.engine_generation,
            self.session.owner,
            self.session.peer_id,
        )
    }
}

impl OwnerIoSession {
    pub(crate) fn initialize_marker(&self, marker: Option<Bytes>) {
        let mut state = self.inner.state.lock().unwrap();
        if state.expected_marker.is_none() {
            state.expected_marker = marker;
        }
    }

    pub(crate) fn revision(&self) -> u64 {
        self.inner.state.lock().unwrap().revision
    }

    pub(crate) fn engine_generation(&self) -> Uuid {
        self.inner.engine_generation
    }

    /// Returns the durable Store owner's identity.
    pub fn owner_id(&self) -> Uuid {
        self.inner.owner
    }

    /// Returns the peer whose accepted writes belong to this owner.
    pub fn peer_id(&self) -> u64 {
        self.inner.peer_id
    }

    /// Registers additional owner IO before it is admitted to an IO queue.
    /// After proof consumption, a new owner session is required.
    pub fn begin_write(&self) -> Result<OwnerIoToken> {
        let mut state = self.inner.state.lock().unwrap();
        if state.sealed {
            return Err(Error::Other("drain owner IO session is sealed".to_owned()));
        }
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::Other("drain owner IO revision overflow".to_owned()))?;
        let pending = state
            .pending
            .checked_add(1)
            .ok_or_else(|| Error::Other("drain owner pending IO overflow".to_owned()))?;
        state.revision = revision;
        state.pending = pending;
        Ok(OwnerIoToken {
            session: self.inner.clone(),
            attached: false,
            marker_expected: false,
        })
    }

    /// Captures the latest generation only after its outstanding IO is settled.
    /// Later admitted IO invalidates both this barrier and any resulting proof.
    pub fn capture_barrier(&self) -> Option<ReclamationBarrier> {
        let state = self.inner.state.lock().unwrap();
        if state.pending != 0 || state.sealed || state.unobserved_io {
            return None;
        }
        Some(ReclamationBarrier {
            session: self.inner.clone(),
            revision: state.revision,
        })
    }

    /// Atomically checks and seals the current session. The Store must still
    /// persist its owner-clear marker with control credit before releasing the
    /// original bundle; this certificate alone does not clear durable
    /// ownership.
    pub fn consume_proof(&self, proof: ReclamationProof) -> bool {
        let mut state = self.inner.state.lock().unwrap();
        if proof.engine_generation != self.inner.engine_generation
            || proof.session_identity != self.inner.identity
            || proof.revision != state.revision
            || state.pending != 0
            || state.sealed
            || state.unobserved_io
        {
            return false;
        }
        state.sealed = true;
        true
    }
}

impl OwnerIoToken {
    pub(crate) fn identity(&self) -> (Uuid, Uuid, u64) {
        (
            self.session.engine_generation,
            self.session.owner,
            self.session.peer_id,
        )
    }

    pub(crate) fn attach(&mut self) {
        self.attached = true;
    }

    pub(crate) fn observe_ready(&mut self, wb: &crate::WriteBatch) {
        let mut state = self.session.state.lock().unwrap();
        self.marker_expected = wb
            .peers
            .get(&0)
            .and_then(|peer| peer.states.get(DRAIN_OWNER_STATE_KEY))
            .is_some_and(|marker| !marker.is_empty());
        state
            .affected_peers
            .extend(wb.peers.keys().copied().filter(|peer| *peer != 0));
    }

    pub(crate) fn observe_epoch(&self, epoch: u32, marker: Option<&Bytes>) {
        let mut state = self.session.state.lock().unwrap();
        state.maximum_epoch = Some(state.maximum_epoch.map_or(epoch, |old| old.max(epoch)));
        if self.marker_expected {
            if let Some(marker) = marker.filter(|marker| !marker.is_empty()) {
                // fund_write sees a fixed-size placeholder; persistence sees
                // the final same-length usage counters in the actual WB.
                state.expected_marker = Some(marker.clone());
            } else {
                state.unobserved_io = true;
            }
        }
    }

    pub(crate) fn complete(mut self) {
        // Only the backend's complete multi-path/maintenance obligation may
        // settle an attached token. This does not certify old backing GC.
        self.attached = false;
    }
}

impl Drop for OwnerIoToken {
    fn drop(&mut self) {
        let mut state = self.session.state.lock().unwrap();
        state.pending -= 1;
        // The IO pipeline must explicitly settle every physical copy before it
        // can issue a certificate. Silently dropping an attached token cannot
        // be confused with cancelling an unaccepted network message.
        state.unobserved_io |= self.attached;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backend_proof(barrier: &ReclamationBarrier) -> ReclamationProof {
        ReclamationProof {
            engine_generation: barrier.session.engine_generation,
            session_identity: barrier.session.identity,
            revision: barrier.revision,
        }
    }

    #[test]
    fn test_owner_io_rejects_stale_proof_after_additional_write() {
        let engine = OwnerIoRegistry::new();
        let owner = engine.register(Uuid::new_v4(), 7).unwrap();
        let previous = owner.capture_barrier().unwrap();
        let token = owner.begin_write().unwrap();
        assert!(owner.capture_barrier().is_none());
        drop(token); // Cancel before the complete Ready batch owns it.
        assert!(!owner.consume_proof(backend_proof(&previous)));
        let current = owner.capture_barrier().unwrap();
        assert!(
            engine.try_proof(&current).is_none(),
            "unwired IO cannot certify reclamation"
        );
        assert!(owner.consume_proof(backend_proof(&current)));
        owner.begin_write().unwrap_err();
    }

    #[test]
    fn test_restarted_engine_cannot_consume_previous_owner_proof() {
        let first = OwnerIoRegistry::new();
        let id = Uuid::new_v4();
        let old = first.register(id, 7).unwrap();
        let barrier = old.capture_barrier().unwrap();
        let restarted = OwnerIoRegistry::new();
        let recovered = restarted.register(id, 7).unwrap();
        assert!(restarted.try_proof(&barrier).is_none());
        assert!(!recovered.consume_proof(backend_proof(&barrier)));
        first.register(id, 8).unwrap_err();
    }

    #[test]
    fn test_attached_token_drop_does_not_claim_io_completion() {
        let engine = OwnerIoRegistry::new();
        let owner = engine.register(Uuid::new_v4(), 7).unwrap();
        let mut token = owner.begin_write().unwrap();
        token.attach();
        drop(token);
        assert!(owner.capture_barrier().is_none());
    }
    #[test]
    fn test_physical_retirement_covers_preexisting_epochs_and_scopes_failed_gc() {
        let engine = OwnerIoRegistry::new();
        let owner = engine.register_at(Uuid::new_v4(), 7, 10).unwrap();
        let barrier = owner.capture_barrier().unwrap();
        assert!(!engine.backing_retired(&barrier));
        engine.observe_manifest(9, true, HashSet::new(), None);
        assert!(!engine.backing_retired(&barrier));
        engine.observe_manifest(10, false, HashSet::new(), None);
        assert!(!engine.backing_retired(&barrier));
        engine.observe_manifest(10, true, [8].iter().copied().collect(), None);
        assert!(
            engine.backing_retired(&barrier),
            "another peer's failed unlink cannot freeze the namespace"
        );
        engine.observe_manifest(10, true, [7].iter().copied().collect(), None);
        assert!(!engine.backing_retired(&barrier));
        engine.observe_manifest(10, true, HashSet::new(), None);
        assert!(engine.backing_retired(&barrier));
        // Lifecycle alone is not a prepaid clear/next-owner capacity proof.
        assert!(engine.try_proof(&barrier).is_none());
    }

    #[test]
    fn test_new_owner_io_preserves_old_physical_epoch_after_tail_overwrite() {
        let engine = OwnerIoRegistry::new();
        let owner = engine.register_at(Uuid::new_v4(), 7, 5).unwrap();
        engine.observe_manifest(5, true, HashSet::new(), None);
        let old = owner.capture_barrier().unwrap();
        assert!(engine.backing_retired(&old));
        let mut io = owner.begin_write().unwrap();
        io.attach();
        io.observe_epoch(6, None);
        io.observe_epoch(4, None); // Lower logical tail cannot erase old physical debt.
        io.complete();
        assert!(!engine.backing_retired(&old));
        let latest = owner.capture_barrier().unwrap();
        assert!(!engine.backing_retired(&latest));
        engine.observe_manifest(6, true, HashSet::new(), None);
        assert!(engine.backing_retired(&latest));
    }

    #[test]
    fn test_owner_split_child_backing_and_restart_keep_independent_fences() {
        let engine = OwnerIoRegistry::new();
        let identity = Uuid::new_v4();
        let owner = engine.register_at(identity, 7, 3).unwrap();
        let mut io = owner.begin_write().unwrap();
        let mut wb = crate::WriteBatch::new();
        wb.set_state(8, 8, 0, b"child", b"metadata");
        io.observe_ready(&wb);
        io.observe_epoch(4, None);
        io.attach();
        io.complete();
        let barrier = owner.capture_barrier().unwrap();
        engine.observe_manifest(4, true, [8].iter().copied().collect(), None);
        assert!(!engine.backing_retired(&barrier));
        engine.observe_manifest(4, true, HashSet::new(), None);
        assert!(engine.backing_retired(&barrier));
        let restarted = OwnerIoRegistry::new();
        let recovered = restarted.register_at(identity, 7, 4).unwrap();
        restarted.observe_manifest(4, true, HashSet::new(), None);
        assert!(!restarted.backing_retired(&barrier));
        assert!(restarted.backing_retired(&recovered.capture_barrier().unwrap()));
    }
}
