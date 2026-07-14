// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    convert::TryInto,
    sync::{Arc, Mutex},
};

use fail::fail_point;
use protobuf::Message as _;
use raft_proto::eraftpb::WitnessHardState;
use security::SecurityConfig;
use tikv_util::warn;

use crate::errors::{Error, Result};

/// Opaque storage version token for CAS operations.
///
/// For `EtcdWitnessStorage` this wraps the etcd `mod_revision`.
/// For `InMemoryWitnessStorage` this wraps an internal counter.
#[derive(Clone, Debug)]
pub struct StorageVersion(Vec<u8>);

impl StorageVersion {
    /// Initial version for first-time creation (key doesn't exist yet).
    pub fn initial() -> Self {
        Self(Vec::new())
    }
}

/// Result of asynchronous witness message processing.
///
/// Produced by a spawned task and sent back to the raft worker via
/// `RaftRouter` for injection into the local raft state machine.
/// See `Peer::on_witness_result` for how each variant is applied.
pub enum WitnessTaskResult {
    /// A vote response to inject via `RawNode::step()`.
    VoteResponse(raft_proto::eraftpb::Message),
    /// CAS succeeded for witness append — call `confirm_witness_append()`.
    AppendConfirmed(u64),
    /// CAS failed (mismatch or error) for witness append — call
    /// `reject_witness_append()`.
    AppendRejected(u64),
}

impl std::fmt::Debug for WitnessTaskResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WitnessTaskResult::VoteResponse(msg) => f
                .debug_struct("WitnessTaskResult::VoteResponse")
                .field("msg_type", &msg.msg_type)
                .field("from", &msg.from)
                .field("to", &msg.to)
                .field("term", &msg.term)
                .field("reject", &msg.reject)
                .finish(),
            WitnessTaskResult::AppendConfirmed(id) => f
                .debug_tuple("WitnessTaskResult::AppendConfirmed")
                .field(id)
                .finish(),
            WitnessTaskResult::AppendRejected(id) => f
                .debug_tuple("WitnessTaskResult::AppendRejected")
                .field(id)
                .finish(),
        }
    }
}

/// Region-scoped witness storage with CAS semantics.
///
/// Witness state for each region is stored at a unique key.
/// CAS operations use the storage backend's native version
/// (e.g., etcd `mod_revision`) to prevent concurrent overwrites.
pub trait WitnessStorage: Send + Sync {
    /// Loads witness state + version token for a region.
    /// Returns `None` if no state exists yet (first contact).
    fn load(&self, region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>>;

    /// CAS write: only succeeds if current version matches `expected`.
    /// Returns `true` if written, `false` if version mismatch.
    fn cas_save(
        &self,
        region_id: u64,
        state: &WitnessHardState,
        expected: &StorageVersion,
    ) -> Result<bool>;

    /// Unconditional delete (for cleanup on RemoveNode / Region destroy).
    fn delete(&self, region_id: u64) -> Result<()>;

    /// Returns a handle to a tokio runtime for asynchronous execution.
    ///
    /// When `Some`, witness message processing is offloaded to this runtime
    /// via `spawn_blocking`, so the raft worker thread is not blocked by
    /// storage I/O. When `None`, processing runs synchronously on the
    /// caller's thread (used by `InMemoryWitnessStorage` in tests).
    fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        None
    }
}

// ---------------------------------------------------------------------------
// InMemoryWitnessStorage — for unit tests
// ---------------------------------------------------------------------------

/// In-memory witness storage backed by a `HashMap`.
///
/// Intended for unit tests where an external dependency (etcd) is unavailable.
/// The version token is the little-endian encoding of an internal `u64`
/// counter that increments on every successful CAS write.
pub struct InMemoryWitnessStorage {
    data: Mutex<HashMap<u64, (Vec<u8>, u64)>>,
}

impl Default for InMemoryWitnessStorage {
    fn default() -> Self {
        Self {
            data: Mutex::new(HashMap::new()),
        }
    }
}

impl InMemoryWitnessStorage {
    /// Creates an empty in-memory witness storage.
    pub fn new() -> Self {
        Self::default()
    }
}

impl WitnessStorage for InMemoryWitnessStorage {
    fn load(&self, region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>> {
        let data = self.data.lock().unwrap();
        match data.get(&region_id) {
            Some((bytes, version)) => {
                let hs = protobuf::parse_from_bytes::<WitnessHardState>(bytes)?;
                Ok(Some((hs, StorageVersion(version.to_le_bytes().to_vec()))))
            }
            None => Ok(None),
        }
    }

    fn cas_save(
        &self,
        region_id: u64,
        state: &WitnessHardState,
        expected: &StorageVersion,
    ) -> Result<bool> {
        let expected_rev = u64::from_le_bytes(expected.0.as_slice().try_into().unwrap_or([0u8; 8]));
        let mut data = self.data.lock().unwrap();
        match data.get(&region_id) {
            Some((_, current_rev)) if *current_rev != expected_rev => return Ok(false),
            None if !expected.0.is_empty() => return Ok(false),
            _ => {}
        }
        let bytes = state.write_to_bytes()?;
        let new_rev = expected_rev + 1;
        data.insert(region_id, (bytes, new_rev));
        Ok(true)
    }

    fn delete(&self, region_id: u64) -> Result<()> {
        self.data.lock().unwrap().remove(&region_id);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// EtcdWitnessStorage — production implementation
// ---------------------------------------------------------------------------

/// etcd-backed witness storage with CAS via `mod_revision`.
///
/// Each region's witness state is stored at key
/// `/cse/witness/{region_id}/state`. CAS uses etcd transactions
/// comparing `mod_revision` to prevent lost updates.
///
/// The etcd client is `Clone`-able (all internal state is `Arc`-based).
/// Each operation clones the client, allowing concurrent requests for
/// different regions without blocking each other. A semaphore limits
/// the maximum number of in-flight etcd requests to avoid overwhelming
/// the etcd cluster during a burst.
pub struct EtcdWitnessStorage {
    client: etcd_client::Client,
    rt: tokio::runtime::Runtime,
    concurrency_limiter: Arc<tokio::sync::Semaphore>,
}

/// Maximum number of concurrent in-flight etcd requests for witness
/// storage operations. During a store/AZ failure, every affected region
/// may generate ~2–3 etcd operations (load + CAS), so this bound
/// provides back-pressure without serialising unrelated regions.
const WITNESS_ETCD_MAX_CONCURRENCY: usize = 128;

impl EtcdWitnessStorage {
    /// Creates a new etcd witness storage from an existing client.
    pub fn new(client: etcd_client::Client, rt: tokio::runtime::Runtime) -> Self {
        Self {
            client,
            rt,
            concurrency_limiter: Arc::new(tokio::sync::Semaphore::new(
                WITNESS_ETCD_MAX_CONCURRENCY,
            )),
        }
    }

    /// Builds the etcd key for a region's witness state.
    fn key(region_id: u64) -> String {
        format!("/cse/witness/{}/state", region_id)
    }

    /// Acquires a concurrency permit, blocking the calling thread until one
    /// is available. Must be called before any etcd operation.
    fn acquire_permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        self.rt
            .block_on(self.concurrency_limiter.clone().acquire_owned())
            .map_err(|e| Error::Other(Box::new(e)))
    }
}

/// Creates an etcd-backed witness storage by connecting to the given PD
/// endpoints.
///
/// Returns `None` (with a warning log) if the etcd connection fails, so that
/// clusters not using 2F1A witness mode can still start without etcd access.
pub fn create_etcd_witness_storage(
    endpoints: &[String],
    security_config: &SecurityConfig,
) -> Option<Arc<dyn WitnessStorage>> {
    let opts = if security_config.ca_path.is_empty() {
        etcd_client::ConnectOptions::new()
    } else {
        match security_config.load_certs() {
            Ok((ca, cert, key)) => etcd_client::ConnectOptions::new().with_openssl_tls(
                etcd_client::OpenSslClientConfig::default()
                    .ca_cert_pem(&ca)
                    .client_cert_pem_and_key(&cert, &key),
            ),
            Err(e) => {
                warn!("failed to load TLS certs for witness storage; witness mode disabled"; "err" => ?e);
                return None;
            }
        }
    };
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            warn!("failed to create tokio runtime for witness storage; witness mode disabled"; "err" => ?e);
            return None;
        }
    };
    match rt.block_on(etcd_client::Client::connect(endpoints, Some(opts))) {
        Ok(client) => Some(Arc::new(EtcdWitnessStorage::new(client, rt))),
        Err(e) => {
            warn!("failed to connect to etcd for witness storage; witness mode disabled"; "err" => ?e);
            None
        }
    }
}

impl WitnessStorage for EtcdWitnessStorage {
    fn load(&self, region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>> {
        let key = Self::key(region_id);
        let _permit = self.acquire_permit()?;
        let mut client = self.client.clone();
        let resp = self
            .rt
            .block_on(client.get(key.clone(), None))
            .map_err(|e| Error::Other(Box::new(e)))?;
        match resp.kvs().first() {
            Some(kv) => {
                let hs = protobuf::parse_from_bytes::<WitnessHardState>(kv.value())?;
                let version = StorageVersion(kv.mod_revision().to_le_bytes().to_vec());
                Ok(Some((hs, version)))
            }
            None => Ok(None),
        }
    }

    fn cas_save(
        &self,
        region_id: u64,
        state: &WitnessHardState,
        expected: &StorageVersion,
    ) -> Result<bool> {
        let key = Self::key(region_id);
        let value = state.write_to_bytes()?;
        let expected_rev = i64::from_le_bytes(expected.0.as_slice().try_into().unwrap_or([0u8; 8]));
        let txn = etcd_client::Txn::new()
            .when(vec![etcd_client::Compare::mod_revision(
                key.clone(),
                etcd_client::CompareOp::Equal,
                expected_rev,
            )])
            .and_then(vec![etcd_client::TxnOp::put(key, value, None)])
            .or_else(vec![]);
        let _permit = self.acquire_permit()?;
        let mut client = self.client.clone();
        let resp = self
            .rt
            .block_on(client.txn(txn))
            .map_err(|e| Error::Other(Box::new(e)))?;
        Ok(resp.succeeded())
    }

    fn delete(&self, region_id: u64) -> Result<()> {
        fail_point!("witness_delete_err", |_| {
            Err(Error::Other(Box::new(std::io::Error::other(
                "witness_delete_err failpoint",
            ))))
        });
        let key = Self::key(region_id);
        let _permit = self.acquire_permit()?;
        let mut client = self.client.clone();
        self.rt
            .block_on(client.delete(key, None))
            .map_err(|e| Error::Other(Box::new(e)))?;
        Ok(())
    }

    fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        Some(self.rt.handle().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_in_memory_load_nonexistent() {
        let storage = InMemoryWitnessStorage::new();
        let result = storage.load(42).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_in_memory_cas_success() {
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let hs = WitnessHardState::default();

        // First write: expected version is initial (empty).
        let ok = storage
            .cas_save(region_id, &hs, &StorageVersion::initial())
            .unwrap();
        assert!(ok);

        // Verify it was stored.
        let loaded = storage.load(region_id).unwrap();
        assert!(loaded.is_some());
        let (_, version) = loaded.unwrap();
        // version should now be 1 (counter incremented).
        let rev = u64::from_le_bytes(version.0.as_slice().try_into().unwrap());
        assert_eq!(rev, 1);
    }

    #[test]
    fn test_in_memory_cas_failure() {
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let hs = WitnessHardState::default();

        // First write succeeds.
        assert!(
            storage
                .cas_save(region_id, &hs, &StorageVersion::initial())
                .unwrap()
        );

        // Second write with stale version should fail.
        let ok = storage
            .cas_save(region_id, &hs, &StorageVersion::initial())
            .unwrap();
        assert!(!ok);
    }

    #[test]
    fn test_in_memory_delete() {
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let hs = WitnessHardState::default();

        storage
            .cas_save(region_id, &hs, &StorageVersion::initial())
            .unwrap();
        assert!(storage.load(region_id).unwrap().is_some());

        storage.delete(region_id).unwrap();
        assert!(storage.load(region_id).unwrap().is_none());
    }

    // -----------------------------------------------------------------------
    // Witness::process + InMemoryWitnessStorage integration tests
    //
    // These tests cover the logic exercised by `Peer::handle_witness_messages`
    // (in peer.rs) at the level of the building blocks: `Witness::process`
    // decides the response variant, and the caller (handle_witness_messages)
    // decides whether to CAS-save and which message type to inject. We
    // replicate that caller logic here to verify end-to-end correctness of
    // each response path without constructing a full `Peer`.
    // -----------------------------------------------------------------------

    use raft::Witness;
    use raft_proto::eraftpb::{MessageType, WitnessMessage};

    /// Outcome of the witness-message handling logic, mirroring what
    /// `handle_witness_messages` does after `Witness::process`.
    #[derive(Debug)]
    enum HandleOutcome {
        /// State was persisted via CAS.
        Persisted,
        /// CAS was attempted but failed (version mismatch) on a Persist path.
        CasMismatch,
        /// A vote response should be injected with the given type + reject
        /// flag.
        VoteResponse { pre_vote: bool, reject: bool },
        /// A granted real vote was discarded because CAS failed (no response).
        Discarded,
        /// Nothing happened (stale/irrelevant message).
        Ignored,
    }

    /// Simulates the relevant subset of `handle_witness_messages` for one
    /// message, using the same decision logic (CAS save for Persist and for
    /// real granted votes; response type based on pre-vote flag).
    fn handle_one(
        storage: &InMemoryWitnessStorage,
        region_id: u64,
        witness: &mut Witness,
        version: &StorageVersion,
        msg: &WitnessMessage,
    ) -> HandleOutcome {
        let is_pre_vote = msg.msg_type == MessageType::MsgRequestPreVote;
        match witness.process(msg) {
            Some(raft::WitnessResponse::Persist(hs)) => {
                match storage.cas_save(region_id, &hs, version) {
                    Ok(true) => HandleOutcome::Persisted,
                    Ok(false) => HandleOutcome::CasMismatch,
                    Err(_) => HandleOutcome::Ignored,
                }
            }
            Some(raft::WitnessResponse::VoteGrant(grant)) => {
                if grant && !is_pre_vote {
                    let hs = witness.to_hard_state();
                    match storage.cas_save(region_id, &hs, version) {
                        Ok(true) => {}
                        _ => {
                            // On CAS failure the vote is discarded (continue).
                            return HandleOutcome::Discarded;
                        }
                    }
                }
                HandleOutcome::VoteResponse {
                    pre_vote: is_pre_vote,
                    reject: !grant,
                }
            }
            Some(raft::WitnessResponse::StaleTerm(_)) => {
                // Witness has a higher term — mirror production (reject).
                HandleOutcome::VoteResponse {
                    pre_vote: is_pre_vote,
                    reject: true,
                }
            }
            None => HandleOutcome::Ignored,
        }
    }

    #[test]
    fn test_witness_persist_path_saves_state() {
        // MsgHeartbeat with higher term → Persist response → CAS save succeeds.
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let mut witness = Witness::new(3);

        let mut msg = WitnessMessage::default();
        msg.from = 1;
        msg.to = 3;
        msg.term = 2;
        msg.msg_type = MessageType::MsgHeartbeat;

        let outcome = handle_one(
            &storage,
            region_id,
            &mut witness,
            &StorageVersion::initial(),
            &msg,
        );
        assert!(matches!(outcome, HandleOutcome::Persisted));
        // Verify state was actually persisted.
        assert!(storage.load(region_id).unwrap().is_some());
    }

    #[test]
    fn test_witness_real_vote_grant_persists_and_responds() {
        // MsgRequestVote that is grantable → CAS save happens and a real
        // vote-response (MsgRequestVoteResponse, not rejected) is produced.
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let mut witness = Witness::new(3);
        // Witness has matching log so candidate is up-to-date.
        witness.last_log_term = 1;
        witness.last_log_subterm = 0;
        witness.replication_set = vec![1].into_iter().collect();

        let mut msg = WitnessMessage::default();
        msg.from = 1;
        msg.to = 3;
        msg.term = 1;
        msg.last_log_term = 1;
        msg.last_log_subterm = 0;
        msg.last_log_index = 0;
        msg.msg_type = MessageType::MsgRequestVote;
        msg.vote_ids = vec![1];
        msg.vote_vals = vec![true];

        let outcome = handle_one(
            &storage,
            region_id,
            &mut witness,
            &StorageVersion::initial(),
            &msg,
        );
        match outcome {
            HandleOutcome::VoteResponse { pre_vote, reject } => {
                assert!(!pre_vote, "real vote should not be pre-vote");
                assert!(!reject, "grantable vote should not be rejected");
            }
            other => panic!("expected VoteResponse, got {:?}", other),
        }
        // Real granted vote must persist state.
        assert!(storage.load(region_id).unwrap().is_some());
    }

    #[test]
    fn test_witness_prevote_grant_no_persist() {
        // MsgRequestPreVote that is grantable → NO CAS save, and a pre-vote
        // response (MsgRequestPreVoteResponse) is produced.
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let mut witness = Witness::new(3);
        witness.last_log_term = 1;
        witness.last_log_subterm = 0;
        witness.replication_set = vec![1].into_iter().collect();

        let mut msg = WitnessMessage::default();
        msg.from = 1;
        msg.to = 3;
        msg.term = 1;
        msg.last_log_term = 1;
        msg.last_log_subterm = 0;
        msg.msg_type = MessageType::MsgRequestPreVote;
        msg.vote_ids = vec![1];
        msg.vote_vals = vec![true];

        let outcome = handle_one(
            &storage,
            region_id,
            &mut witness,
            &StorageVersion::initial(),
            &msg,
        );
        match outcome {
            HandleOutcome::VoteResponse { pre_vote, reject } => {
                assert!(pre_vote, "pre-vote response expected");
                assert!(!reject, "grantable pre-vote should not be rejected");
            }
            other => panic!("expected VoteResponse, got {:?}", other),
        }
        // Pre-vote must NOT persist state.
        assert!(storage.load(region_id).unwrap().is_none());
    }

    #[test]
    fn test_witness_vote_reject_no_persist() {
        // A vote request that is not grantable → rejection, no CAS save.
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        let mut witness = Witness::new(3);
        // Candidate's log is behind the witness's → not up-to-date → reject.
        witness.last_log_term = 5;

        let mut msg = WitnessMessage::default();
        msg.from = 1;
        msg.to = 3;
        msg.term = 1;
        msg.last_log_term = 1; // lower than witness's → not up-to-date
        msg.last_log_subterm = 0;
        msg.msg_type = MessageType::MsgRequestVote;

        let outcome = handle_one(
            &storage,
            region_id,
            &mut witness,
            &StorageVersion::initial(),
            &msg,
        );
        match outcome {
            HandleOutcome::VoteResponse { pre_vote, reject } => {
                assert!(!pre_vote);
                assert!(reject, "non-grantable vote should be rejected");
            }
            other => panic!("expected VoteResponse, got {:?}", other),
        }
        assert!(storage.load(region_id).unwrap().is_none());
    }

    #[test]
    fn test_witness_vote_grant_cas_mismatch_discards_vote() {
        // When a real granted vote hits a CAS failure, the caller logic in
        // handle_witness_messages discards the vote. Verify that a stale
        // version token produces a CAS mismatch outcome.
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;
        // Pre-populate so the stored version is non-initial.
        storage
            .cas_save(
                region_id,
                &WitnessHardState::default(),
                &StorageVersion::initial(),
            )
            .unwrap();

        let mut witness = Witness::new(3);
        witness.last_log_term = 1;
        witness.last_log_subterm = 0;
        witness.replication_set = vec![1].into_iter().collect();

        let mut msg = WitnessMessage::default();
        msg.from = 1;
        msg.to = 3;
        msg.term = 1;
        msg.last_log_term = 1;
        msg.last_log_subterm = 0;
        msg.msg_type = MessageType::MsgRequestVote;
        msg.vote_ids = vec![1];
        msg.vote_vals = vec![true];

        // Use the initial (stale) version → CAS will mismatch.
        let outcome = handle_one(
            &storage,
            region_id,
            &mut witness,
            &StorageVersion::initial(),
            &msg,
        );
        // On CAS mismatch the granted real vote is discarded — no response.
        assert!(matches!(outcome, HandleOutcome::Discarded));
        // Confirm the CAS actually failed: reload and verify vote is still 0
        // (the witness set witness.vote = 1, but it was not persisted).
        let (hs, _) = storage.load(region_id).unwrap().unwrap();
        assert_eq!(hs.get_state().get_vote(), 0);
    }

    #[test]
    fn test_in_memory_cas_concurrent_race() {
        // Two threads race to CAS the same region with the same expected
        // version; exactly one should succeed.
        let storage = Arc::new(InMemoryWitnessStorage::new());
        let region_id = 1;
        let hs = WitnessHardState::default();
        let expected = StorageVersion::initial();

        let barrier = Arc::new(std::sync::Barrier::new(2));

        let storage1 = storage.clone();
        let storage2 = storage.clone();
        let barrier1 = barrier.clone();
        let barrier2 = barrier.clone();
        let hs1 = hs.clone();
        let hs2 = hs.clone();
        let expected1 = expected.clone();
        let expected2 = expected.clone();

        let h1 = std::thread::spawn(move || {
            barrier1.wait();
            storage1.cas_save(region_id, &hs1, &expected1).unwrap()
        });
        let h2 = std::thread::spawn(move || {
            barrier2.wait();
            storage2.cas_save(region_id, &hs2, &expected2).unwrap()
        });

        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        assert!(
            r1 ^ r2,
            "exactly one CAS must succeed, got {} and {}",
            r1,
            r2
        );
    }

    #[test]
    fn test_in_memory_load_returns_correct_content() {
        // Verify that load returns a WitnessHardState whose fields exactly
        // match what was written (not just existence).
        let storage = InMemoryWitnessStorage::new();
        let region_id = 1;

        let mut hs = WitnessHardState::default();
        let mut inner = raft_proto::eraftpb::HardState::default();
        inner.term = 5;
        inner.vote = 2;
        inner.commit = 10;
        hs.set_state(inner);
        hs.last_log_index = 7;
        hs.last_log_term = 3;
        hs.last_log_subterm = 1;
        hs.lead = 4;
        hs.replication_set = vec![1, 2, 3];

        storage
            .cas_save(region_id, &hs, &StorageVersion::initial())
            .unwrap();
        let (loaded, _) = storage.load(region_id).unwrap().unwrap();

        assert_eq!(loaded.get_state().get_term(), 5);
        assert_eq!(loaded.get_state().get_vote(), 2);
        assert_eq!(loaded.get_state().get_commit(), 10);
        assert_eq!(loaded.last_log_index, 7);
        assert_eq!(loaded.last_log_term, 3);
        assert_eq!(loaded.last_log_subterm, 1);
        assert_eq!(loaded.lead, 4);
        assert_eq!(loaded.replication_set, vec![1, 2, 3]);
    }

    #[test]
    fn test_in_memory_multiple_regions_isolated() {
        // Witness state for different region_ids must be fully isolated.
        let storage = InMemoryWitnessStorage::new();

        // Write region 1 with initial version.
        let ok1 = storage
            .cas_save(1, &WitnessHardState::default(), &StorageVersion::initial())
            .unwrap();
        assert!(ok1);

        // Region 2 should still see no state.
        assert!(storage.load(2).unwrap().is_none());

        // A CAS for region 2 with initial version should succeed independently.
        let ok2 = storage
            .cas_save(2, &WitnessHardState::default(), &StorageVersion::initial())
            .unwrap();
        assert!(ok2);

        // Region 1's version (counter = 1) must not interfere with region 2
        // (also counter = 1, but tracked separately).
        let (_, v1) = storage.load(1).unwrap().unwrap();
        let (_, v2) = storage.load(2).unwrap().unwrap();
        let rev1 = u64::from_le_bytes(v1.0.as_slice().try_into().unwrap());
        let rev2 = u64::from_le_bytes(v2.0.as_slice().try_into().unwrap());
        assert_eq!(rev1, 1);
        assert_eq!(rev2, 1);

        // Deleting region 1 must not affect region 2.
        storage.delete(1).unwrap();
        assert!(storage.load(1).unwrap().is_none());
        assert!(storage.load(2).unwrap().is_some());
    }
}
