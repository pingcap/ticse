// Copyright 2026 PingCAP, Inc.

//! Store-owner IO identity and backend-only reclamation proofs.
//!
//! Logical Raft truncation and a free-space sample are not reclamation proof.
//! Only the engine can certify that every accepted owner write has passed all
//! local writers and that its old WAL/rlog backing is durably reclaimable.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use uuid::Uuid;

use crate::{Error, Result};

#[derive(Debug, Default)]
struct SessionState {
    revision: u64,
    pending: u64,
    sealed: bool,
    unobserved_io: bool,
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

#[derive(Debug)]
pub(crate) struct OwnerIoRegistry {
    generation: Uuid,
    sessions: Mutex<HashMap<Uuid, Weak<Session>>>,
}

impl OwnerIoRegistry {
    pub(crate) fn new() -> Self {
        Self {
            generation: Uuid::new_v4(),
            sessions: Mutex::new(HashMap::new()),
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
        // Fail closed until the complete sync, secondary, async, compaction and
        // MANIFEST pipeline supplies backend lifecycle facts for this session.
        // Metadata-map disappearance and caller-provided ranges cannot fill in
        // that missing evidence.
        None
    }
}

impl OwnerIoSession {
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
}
