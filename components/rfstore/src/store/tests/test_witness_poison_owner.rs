// Copyright 2026 PingCAP, Inc.

//! A committed, unknown control command must not strand the Store's finite
//! owner window and unrelated Regions forever.
//!
//! The fixture seeds a retained log image, not a message authorized by today's
//! selector: an admin command this binary decodes but cannot interpret
//! (`UpdateGcPeer`) is committed behind C. The
//! real owner controller reserves its physical bundle and persists its marker
//! through the ordinary owner-state/IO path. No poison flag, cursor repair,
//! owner cancellation, quota refund, or synthetic seal completion is used.
//!
//! The current Ready projector rejects the unknown enum, then its caller
//! panics. Catching that panic below is evidence collection, NOT a supported
//! recovery mechanism. The independent nonpanic regression must also pass
//! before the two progress regressions can establish Region-local isolation.
//! Delivering an already-durable Persisted callback and obtaining new physical
//! IO are deliberately separate assertions. These tests do not implement or
//! prove a future sealed/quarantined-owner protocol or an all-copy clear.

use std::panic::{AssertUnwindSafe, catch_unwind};

use kvproto::{
    metapb::Region,
    raft_cmdpb::{AdminCmdType, AdminRequest, RaftCmdRequest},
    raft_serverpb::RaftMessage,
};
use protobuf::Message;
use raft_proto::eraftpb::{Entry, MessageType};
use rfengine::{OwnerIoLimits, RfEngine};
use tempfile::TempDir;
use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;
use crate::store::{
    tests::{MockTransport, expect_no_panic, new_test_engines_with_io_budget, new_test_raft_ctx},
    witness_drain::{DrainLimits, DrainOwnerRecord, DrainReclaimProgress, DrainStart},
};

const OWNER_REGION: u64 = 1;
const OWNER_PEER: u64 = 1;
const FOREIGN_REGION: u64 = 2;
const FOREIGN_PEER: u64 = 21;
const CONTROL: u64 = RAFT_INIT_LOG_INDEX;
const POISON: u64 = CONTROL + 1;
const ACCEPTED: u64 = POISON + 1;
const TERM: u64 = RAFT_INIT_LOG_TERM + 1;

#[derive(Clone, Copy)]
enum OwnerKind {
    Drain,
    Recovery,
}

fn witness_region(region_id: u64, peer_id: u64) -> Region {
    let mut region = initial_region(1, region_id, peer_id);
    region.mut_peers()[0].set_is_witness(true);
    region
        .mut_peers()
        .push(tikv_util::store::new_peer(2, peer_id + 1));
    region
        .mut_peers()
        .push(tikv_util::store::new_peer(3, peer_id + 2));
    region
}

fn noop(index: u64) -> Entry {
    Entry {
        index,
        term: TERM,
        ..Default::default()
    }
}

fn unknown_control(region: &Region) -> Entry {
    // `UpdateGcPeer` is decoded by this build but has neither epoch semantics nor
    // an apply arm, so it is a genuine control command whose behaviour this
    // binary does not know. Wire values outside the enum are rejected by the
    // decoder before they can reach a handler, so they cannot model this case.
    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::UpdateGcPeer);
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(region.get_id());
    request
        .mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    request.set_admin_request(admin);
    let mut entry = noop(POISON);
    entry.set_context(
        (ProposalContext::PRE_PROCESS | ProposalContext::CONTROL)
            .to_vec()
            .into(),
    );
    entry.set_data(request.write_to_bytes().unwrap().into());
    entry
}

fn io_limits(limits: OwnerIoLimits) -> [u64; 5] {
    [
        limits.uncompressed_bytes,
        limits.log_entries,
        limits.peer_images,
        limits.ready_batches,
        limits.manifest_growth_bytes,
    ]
}

struct Fixture {
    worker: RaftWorker,
    io_worker: IoWorker,
    owner: Arc<StoreDrainOwner>,
    source: PeerStates,
    foreign: PeerStates,
    unknown: Entry,
    // Engines, peers, and the apply pool must be dropped before their files.
    _directory: TempDir,
}

impl Fixture {
    fn new(committed: u64) -> Self {
        set_properties(Some(GroupProperties::default()));
        let source_region = witness_region(OWNER_REGION, OWNER_PEER);
        let foreign_region = witness_region(FOREIGN_REGION, FOREIGN_PEER);
        let (engines, directory) = new_test_engines_with_io_budget(&source_region);
        engines.kv.remove_shard(OWNER_REGION);
        prepare_bootstrap_cluster(&engines, &foreign_region, FOREIGN_PEER).unwrap();
        engines.kv.remove_shard(FOREIGN_REGION);

        // Model a retained/restart/future-reader incompatibility. This does not
        // claim that the current network selector admits an unknown command.
        let unknown = unknown_control(&source_region);
        let mut batch = WriteBatch::new();
        for (region, peer) in [(OWNER_REGION, OWNER_PEER), (FOREIGN_REGION, FOREIGN_PEER)] {
            batch.set_state(
                peer,
                region,
                0,
                rfengine::WITNESS_APPLY_STATE_KEY,
                &RaftApplyState::new(CONTROL, RAFT_INIT_LOG_TERM).marshal(),
            );
        }
        batch.append_raft_log(OWNER_PEER, OWNER_REGION, 0, &unknown);
        batch.append_raft_log(OWNER_PEER, OWNER_REGION, 0, &noop(ACCEPTED));
        let metadata = load_engine_meta(&engines.raft, 1, OWNER_PEER).unwrap();
        write_raft_state(
            &mut batch,
            OWNER_PEER,
            &metadata,
            &RaftState {
                term: TERM,
                vote: 0,
                commit: committed,
                last_index: ACCEPTED,
                last_preprocessed_index: CONTROL,
            },
        );
        engines.raft.write(batch).unwrap();

        let cfg = Config {
            store_capability: StoreCapability::LogOnly,
            ..Default::default()
        };
        let mut ctx = new_test_raft_ctx(engines.clone(), None);
        ctx.cfg = cfg.clone();
        ctx.global.cfg = Arc::new(tikv_util::config::VersionTrack::new(cfg.clone()));
        ctx.global.store.set_id(1);
        let make_peer = |region: &Region| {
            let fsm = PeerFsm::create(
                1,
                &cfg,
                engines.clone(),
                region,
                ctx.global.read_scheduler.clone(),
            )
            .unwrap();
            PeerStates::new(Applier::new_from_peer(&fsm), fsm)
        };
        let source = make_peer(&source_region);
        let foreign = make_peer(&foreign_region);
        let owner = Arc::new(StoreDrainOwner::load(&engines.raft).unwrap());
        ctx.global.witness_drain_owner = Some(owner.clone());
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        ctx.global.router = router.clone();
        let store_fsm = StoreFsm::new(store_receiver, &cfg);
        let startup = StartupBatchState::new(&cfg, []);
        let mut store_ctx =
            StoreContext::new(ctx, Arc::new(Mutex::new(StoreMeta::new(0))), startup);
        store_ctx.insert_peer(OWNER_REGION, source.clone());
        store_ctx.insert_peer(FOREIGN_REGION, foreign.clone());
        let (io_worker, io_sender) = IoWorker::new(
            engines.raft.clone(),
            Some(owner.clone()),
            Arc::new(kvengine::dfs::InMemFs::new()),
            router.clone(),
            Box::new(MockTransport::new()),
            1 << 20,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
        );

        // Unlike the scheduling-only worker fixture, a real foreign Ready may
        // enqueue a role-change ApplyMsg. Initialize TLS even for that case.
        // Mutex supplies Sync without claiming that RaftRouter itself is Sync.
        let apply_router = Mutex::new(router.clone());
        let apply_engine = engines.kv.clone();
        let properties = tikv_util::thread_group::current_properties();
        let apply_pool =
            tikv_util::yatp_pool::YatpPoolBuilder::new(tikv_util::yatp_pool::DefaultTicker)
                .name_prefix("test-poison-owner")
                .thread_count(1, 1, 1)
                .after_start(move || {
                    set_properties(properties.clone());
                    let context = ApplyContext::new(
                        apply_engine.clone(),
                        Some(apply_router.lock().unwrap().clone()),
                        None,
                        None,
                    );
                    APPLY_CTX_STATE.with_borrow_mut(|state| {
                        state.write(context);
                    });
                })
                .before_stop(|| {
                    APPLY_CTX_STATE.with_borrow_mut(|state| {
                        // SAFETY: after_start initializes this worker's TLS once.
                        unsafe { state.assume_init_drop() };
                    });
                })
                .build_future_pool();
        let worker = RaftWorker::new(
            store_ctx,
            peer_receiver,
            router,
            io_sender,
            store_fsm,
            CpuUtilCollector::new("test-poison-owner".to_owned()).get_cpu_util_ref(),
            apply_pool,
        );
        Self {
            worker,
            io_worker,
            owner,
            source,
            foreign,
            unknown,
            _directory: directory,
        }
    }

    fn raft(&self) -> &RfEngine {
        &self.worker.ctx.global.engines.raft
    }

    /// Drives the real reclaimer until the quarantined owner is physically
    /// sealed and cleared. The production loop lives in `IoWorker::run`, which
    /// starts the seal on `SealWitnessOwner` and then polls completion; tests
    /// that call the worker synchronously must advance the same state machine.
    fn complete_quarantine(&mut self) {
        let owner = self.owner.clone();
        let engine = self.worker.ctx.global.engines.raft.clone();
        for _ in 0..400 {
            let Some(record) = owner.record() else {
                break;
            };
            let phase = owner.phase(record.id());
            if phase == Some(DrainPhase::Sealing) && self.io_worker.witness_reclaimer.seal.is_none()
            {
                self.io_worker
                    .witness_reclaimer
                    .start_active_seal(record.id(), &owner, &engine)
                    .unwrap();
            }
            if self
                .io_worker
                .witness_reclaimer
                .poll(&owner, &engine)
                .is_err()
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Gives the foreign witness peer a fresh healthy resource sample. The
    /// production read worker delivers this; without it every foreign input is
    /// classified as a local-recovery admission instead of ordinary progress.
    fn sample_foreign_normal_resources(&mut self) {
        let mut fsm = self.foreign.peer_fsm.lock().unwrap();
        let pressure = fsm
            .peer
            .witness_pressure
            .get_or_insert_with(Default::default);
        let (sample_id, received_bytes) = pressure
            .start_sample(Duration::ZERO)
            .expect("foreign pressure sample must start");
        pressure.complete_sample(
            sample_id,
            received_bytes,
            crate::store::witness_pressure::WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage::default()),
                available: Some(16 << 30),
                used_percent: Some(1),
            },
        );
    }

    fn persist_pending(&mut self) {
        persist_states(&mut self.worker.ctx, &self.worker.io_sender);
        let engine = self.worker.ctx.global.engines.raft.clone();
        while let Ok(task) = self.io_worker.receiver.try_recv() {
            match task {
                Some(IoWorkerTask::IoTask(task)) => self.io_worker.handle_tasks(vec![task]),
                // The production loop starts the seal and acknowledges ordered
                // barriers; a synchronous fixture must do the same instead of
                // dropping control messages.
                Some(IoWorkerTask::SealWitnessOwner { owner_id }) => {
                    let owner = self.owner.clone();
                    self.io_worker
                        .witness_reclaimer
                        .start_active_seal(owner_id, &owner, &engine)
                        .unwrap();
                }
                Some(IoWorkerTask::Barrier { completion }) => {
                    let _ = completion.try_send(());
                }
                _ => {}
            }
        }
    }

    fn hold_owner(&mut self, kind: OwnerKind) -> DrainOwnerRecord {
        let region = self.source.peer_fsm.lock().unwrap().peer.region().clone();
        let start = DrainStart {
            data_persisted_index: CONTROL,
            truncated_index: CONTROL,
            last_index: ACCEPTED,
        };
        // Match the real finite-owner harness, including protected recovery IO.
        // No production visibility or physical-admission checks are bypassed.
        let limits = DrainLimits {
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
        };
        let candidate = match kind {
            OwnerKind::Drain => {
                DrainOwnerRecord::candidate(&region, OWNER_PEER, TERM, start, limits)
            }
            OwnerKind::Recovery => {
                DrainOwnerRecord::recovery_candidate(&region, OWNER_PEER, TERM, start, limits.io)
            }
        }
        .unwrap();
        let id = candidate.id();
        assert_eq!(
            self.owner.try_select(candidate, self.raft()).unwrap(),
            DrainSelection::Selected(id)
        );
        let mut batch = WriteBatch::new();
        batch.set_state(
            OWNER_PEER,
            OWNER_REGION,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &load_witness_apply_state(self.raft(), OWNER_PEER)
                .unwrap()
                .unwrap()
                .marshal(),
        );
        let token = self.owner.prepare_state_write(id, &mut batch).unwrap();
        self.worker.ctx.publish_owner_state(batch, token);
        self.persist_pending();
        let record = self.owner.record().unwrap();
        assert!(record.io_used().ready_batches > 0);
        assert_eq!(self.owner.phase(id), Some(DrainPhase::Active));
        self.assert_owner_evidence(&record);
        record
    }

    fn progress(&self) -> (DrainReclaimProgress, u64) {
        let source = self.source.peer_fsm.lock().unwrap();
        let storage = source.peer.get_store();
        (
            DrainReclaimProgress {
                data_persisted_index: storage.recovery_metadata_index().unwrap(),
                control_applied_index: load_witness_apply_state(self.raft(), OWNER_PEER)
                    .unwrap()
                    .unwrap()
                    .get_applied_index(),
                truncated_index: storage.truncated_index(),
                has_parent: storage.parent_id().is_some(),
                has_dependents: self.raft().has_dependents(OWNER_REGION),
            },
            source
                .peer
                .raft_group
                .raft
                .raft_log
                .committed
                .max(storage.raft_state.commit),
        )
    }

    fn assert_owner_evidence(&self, before: &DrainOwnerRecord) {
        // Loading the persisted marker is not a simulated engine restart or a
        // replacement of the live controller. It must retain debt and identity.
        let durable = StoreDrainOwner::load(self.raft())
            .unwrap()
            .record()
            .unwrap();
        let current = self.owner.record().unwrap();
        for record in [current, durable] {
            assert_eq!(record.id(), before.id());
            assert_eq!(record.accepted_through(), before.accepted_through());
            assert_eq!(record.required_data_index(), before.required_data_index());
            assert_eq!(io_limits(record.limits().io), io_limits(before.limits().io));
            assert_eq!(
                io_limits(record.limits().recovery_io),
                io_limits(before.limits().recovery_io)
            );
            assert_eq!(
                record.limits().business_bytes,
                before.limits().business_bytes
            );
            assert_eq!(
                record.limits().full_control_entries,
                before.limits().full_control_entries
            );
            assert!(record.business_used() >= before.business_used());
            assert!(record.io_used().uncompressed_bytes >= before.io_used().uncompressed_bytes);
            assert!(record.io_used().log_entries >= before.io_used().log_entries);
            assert!(record.io_used().ready_batches >= before.io_used().ready_batches);
            assert!(
                record.io_used().manifest_growth_bytes >= before.io_used().manifest_growth_bytes
            );
            assert!(
                record.remaining_recovery_log_entries() <= before.remaining_recovery_log_entries()
            );
            assert!(
                record.remaining_full_control_entries() <= before.remaining_full_control_entries()
            );
        }
        assert_eq!(
            self.raft().get_raft_entry(OWNER_PEER, POISON).unwrap(),
            self.unknown
        );
        assert_eq!(
            self.raft().get_raft_entry(OWNER_PEER, ACCEPTED).unwrap(),
            noop(ACCEPTED)
        );
        assert_eq!(self.progress().0.control_applied_index, CONTROL);
        assert_eq!(self.progress().0.truncated_index, CONTROL);
    }

    fn attempt_unknown_ready(&mut self) -> std::thread::Result<()> {
        // Keep the FSM lock outside catch_unwind, so inspection does not depend
        // on recovering a poisoned peer mutex. Never clear the admission mutex
        // poisoned by today's projection panic, or retry this consumed Ready.
        let mut source = self.source.peer_fsm.lock().unwrap();
        assert!(source.peer.raft_group.has_ready());
        let ctx = &mut self.worker.ctx;
        catch_unwind(AssertUnwindSafe(|| {
            source.peer.handle_raft_ready(ctx, None);
        }))
    }

    fn foreign_append(&self, index: u64) -> RaftMessage {
        let foreign = self.foreign.peer_fsm.lock().unwrap();
        let mut message = RaftMessage::default();
        message.set_region_id(FOREIGN_REGION);
        message.set_region_epoch(foreign.peer.region().get_region_epoch().clone());
        message.set_to_peer(foreign.peer.peer.clone());
        message.set_from_peer(foreign.peer.region().get_peers()[1].clone());
        let raft = message.mut_message();
        raft.set_msg_type(MessageType::MsgAppend);
        raft.set_from(FOREIGN_PEER + 1);
        raft.set_to(FOREIGN_PEER);
        raft.set_term(TERM);
        raft.set_index(index - 1);
        raft.set_log_term(if index == CONTROL + 1 {
            RAFT_INIT_LOG_TERM
        } else {
            TERM
        });
        // Keep B's apply frontier fixed: this is real stateful append/persist
        // work, not a new committed apply task hidden in the assertion.
        raft.set_commit(CONTROL);
        raft.mut_entries().push(noop(index));
        message
    }

    fn dispatch_foreign(&mut self, message: Box<PeerMsg>) {
        assert!(self.worker.ctx.apply_msgs.msgs.is_empty());
        self.worker.process_received_inboxes(
            vec![PeerInbox {
                peer: self.foreign.clone(),
                msgs: vec![message],
            }],
            &mut [],
        );
    }

    fn take_foreign_persisted(&mut self) -> Box<PeerMsg> {
        let (region, message) = self
            .worker
            .receiver
            .recv_timeout(Duration::from_secs(3))
            .unwrap();
        assert_eq!(region, FOREIGN_REGION);
        assert!(matches!(&*message, PeerMsg::Persisted(ready) if ready.peer_id == FOREIGN_PEER));
        message
    }

    fn foreign_persisted_index(&self) -> u64 {
        self.foreign
            .peer_fsm
            .lock()
            .unwrap()
            .peer
            .raft_group
            .raft
            .raft_log
            .persisted
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        mark_shutdown();
    }
}

#[test]
fn test_unknown_committed_control_ready_does_not_panic_with_durable_owner() {
    let mut fixture = Fixture::new(ACCEPTED);
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let outcome = fixture.attempt_unknown_ready();
    fixture.assert_owner_evidence(&record);
    expect_no_panic(
        outcome,
        "unknown committed control must produce a Region-local failure, not panic with its Store owner held",
    );
}

#[test]
fn test_unknown_committed_control_keeps_owner_fences_and_credit() {
    for kind in [OwnerKind::Drain, OwnerKind::Recovery] {
        let mut fixture = Fixture::new(ACCEPTED);
        let record = fixture.hold_owner(kind);
        // Exercise the real fallible projector without poisoning its admission
        // mutex. The separate nonpanic regression covers its online caller.
        {
            let mut source = fixture.source.peer_fsm.lock().unwrap();
            let ready = source.peer.raft_group.ready();
            assert_eq!(ready.committed_entries().first().unwrap(), &fixture.unknown);
            let admission = fixture.worker.ctx.global.witness_metadata_admission.clone();
            let frontier = admission.capture(|_| {});
            assert!(
                witness_admission::project_witness_ready(
                    &mut source.peer,
                    fixture.raft(),
                    &fixture.worker.ctx.cfg,
                    &fixture.worker.ctx.global.destroying,
                    &frontier,
                    &ready,
                    Some(record.id()),
                )
                .is_err()
            );
        }
        let (progress, committed) = fixture.progress();
        assert_eq!(committed, ACCEPTED);
        assert!(progress.control_applied_index < POISON && POISON <= committed);
        assert!(!fixture.owner.logical_reclaim_ready(record.id(), progress));
        assert!(
            !fixture
                .owner
                .freeze_for_seal(record.id(), progress)
                .unwrap()
        );
        assert!(
            !fixture
                .owner
                .freeze_for_checkpoint_seal(record.id(), progress)
                .unwrap()
        );
        assert!(
            !fixture
                .owner
                .freeze_for_recovery_handoff(record.id(), progress, committed)
                .unwrap()
        );
        assert!(
            !fixture
                .owner
                .begin_reclamation(record.id(), fixture.raft())
                .unwrap()
        );
        assert!(!fixture.owner.finish_reclamation(record.id()).unwrap());
        fixture
            .owner
            .cancel_unpublished(record.id())
            .expect_err("a funded owner record must not be cancellable");
        let foreign = fixture.foreign.peer_fsm.lock().unwrap();
        let next = DrainOwnerRecord::recovery_candidate(
            foreign.peer.region(),
            FOREIGN_PEER,
            foreign.peer.term(),
            DrainStart {
                data_persisted_index: CONTROL,
                truncated_index: CONTROL,
                last_index: CONTROL,
            },
            record.limits().io,
        )
        .unwrap();
        assert_eq!(
            fixture.owner.try_select(next, fixture.raft()).unwrap(),
            DrainSelection::Busy
        );
        fixture.assert_owner_evidence(&record);
        assert_eq!(fixture.owner.record().unwrap().io_used(), record.io_used());
    }
}

#[test]
fn test_uncommitted_unknown_tail_allows_only_sealed_recovery_handoff() {
    let mut fixture = Fixture::new(CONTROL);
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let (progress, committed) = fixture.progress();
    assert_eq!(progress.control_applied_index, committed);
    assert!(committed < POISON && POISON <= record.accepted_through());
    assert!(!fixture.owner.logical_reclaim_ready(record.id(), progress));
    assert!(
        fixture
            .owner
            .freeze_for_recovery_handoff(record.id(), progress, committed)
            .unwrap()
    );
    assert_eq!(fixture.owner.phase(record.id()), Some(DrainPhase::Sealing));
    // Logical eligibility is not a physical seal/retirement/all-copy clear.
    assert!(
        !fixture
            .owner
            .begin_reclamation(record.id(), fixture.raft())
            .unwrap()
    );
    assert!(!fixture.owner.finish_reclamation(record.id()).unwrap());
    fixture.assert_owner_evidence(&record);
    assert_eq!(fixture.owner.record().unwrap().io_used(), record.io_used());
}

#[test]
fn test_quarantined_owner_is_rederived_after_restart() {
    let mut fixture = Fixture::new(ACCEPTED);
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let _outcome = fixture.attempt_unknown_ready();
    fixture.assert_owner_evidence(&record);
    assert_eq!(fixture.owner.phase(record.id()), Some(DrainPhase::Sealing));

    // A restart loses the in-memory phase but must not lose the debt. The
    // peer re-detects the same committed index from its retained log, so the
    // quarantine has to be re-derivable from the durable marker alone.
    let reloaded = StoreDrainOwner::load(fixture.raft()).unwrap();
    let durable = reloaded.record().expect("durable owner survives restart");
    assert_eq!(durable.id(), record.id());
    assert_eq!(durable.accepted_through(), record.accepted_through());
    assert_eq!(durable.io_used(), record.io_used());
    assert_eq!(reloaded.phase(durable.id()), Some(DrainPhase::Active));
    assert!(
        !reloaded.logical_reclaim_ready(durable.id(), fixture.progress().0),
        "a blocked Region still cannot satisfy the progress fence"
    );
    assert!(
        reloaded
            .freeze_for_quarantine(durable.id(), CONTROL, POISON)
            .unwrap(),
        "restart must re-enter quarantine for the same blocked index"
    );
    assert_eq!(reloaded.phase(durable.id()), Some(DrainPhase::Sealing));
    assert!(
        reloaded.record().is_some(),
        "quarantine must not clear the owner"
    );
}

#[test]
fn test_failed_quarantine_seal_keeps_the_owner_held() {
    let mut fixture = Fixture::new(ACCEPTED);
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let _outcome = fixture.attempt_unknown_ready();
    assert_eq!(fixture.owner.phase(record.id()), Some(DrainPhase::Sealing));

    // Injecting a seal failure must leave the window held: no clear, no refund,
    // and another Region still cannot select it.
    let seal = fixture
        .owner
        .begin_frozen_seal(record.id(), fixture.raft())
        .unwrap()
        .expect("quarantined owner must start a physical seal");
    fixture
        .owner
        .on_sealed(
            seal.token,
            Err(rfengine::Error::Other("injected seal failure".into())),
        )
        .expect_err("a failed seal must be reported");
    assert_eq!(fixture.owner.phase(record.id()), Some(DrainPhase::Failed));
    assert!(
        fixture.owner.record().is_some(),
        "failed seal must keep the owner"
    );
    assert_eq!(
        fixture
            .owner
            .logical_reclaim_ready(record.id(), fixture.progress().0),
        false
    );
}

#[test]
fn test_blocked_region_releases_the_worker_admission_slot() {
    let mut fixture = Fixture::new(ACCEPTED);
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let _outcome = fixture.attempt_unknown_ready();
    fixture.assert_owner_evidence(&record);
    let region = fixture.source.peer_fsm.lock().unwrap().peer.region_id;
    let peer_id = fixture.source.peer_fsm.lock().unwrap().peer.peer_id();
    let fence = WitnessPreStepFence {
        region_id: region,
        peer_id,
        term: 6,
        version: 1,
        conf_ver: 1,
    };
    let _ = fixture.worker.witness_pre_step.begin(fence);
    assert!(fixture.worker.witness_pre_step.is_blocked());
    assert_eq!(
        fixture.worker.witness_pre_step.pending_region(),
        Some(region)
    );

    // The blocked Region can never turn this admission into a usable owner,
    // and the slot is Store-wide. It must be released instead of parking every
    // other Region's persistent input until the timeout fires.
    fixture.worker.poll_witness_pre_step_completion();
    assert!(
        !fixture.worker.witness_pre_step.is_blocked(),
        "a blocked Region must not keep the worker admission slot"
    );
}

#[test]
fn test_foreign_ready_persists_and_acknowledges_without_owner() {
    let mut fixture = Fixture::new(ACCEPTED);
    let message = fixture.foreign_append(CONTROL + 1);
    fixture.dispatch_foreign(Box::new(PeerMsg::RaftMessage(message)));
    fixture.persist_pending();
    assert_eq!(
        fixture
            .raft()
            .get_raft_entry(FOREIGN_PEER, CONTROL + 1)
            .unwrap(),
        noop(CONTROL + 1)
    );
    assert_eq!(fixture.foreign_persisted_index(), CONTROL);
    let callback = fixture.take_foreign_persisted();
    fixture.dispatch_foreign(callback);
    assert_eq!(fixture.foreign_persisted_index(), CONTROL + 1);
    assert!(fixture.owner.record().is_none());
}

#[test]
fn test_unknown_committed_owner_does_not_starve_foreign_persisted_callback() {
    let mut fixture = Fixture::new(ACCEPTED);
    // B's real IO finishes before A owns the Store. Do not manufacture a Ready
    // number or deliver the callback by calling on_persist_ready directly.
    let message = fixture.foreign_append(CONTROL + 1);
    fixture.dispatch_foreign(Box::new(PeerMsg::RaftMessage(message)));
    fixture.persist_pending();
    let callback = fixture.take_foreign_persisted();
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let _outcome = fixture.attempt_unknown_ready();
    fixture.assert_owner_evidence(&record);
    let owner_usage = record.io_used();
    assert_eq!(
        fixture.owner.phase(record.id()),
        Some(DrainPhase::Sealing),
        "the blocked peer must start a quarantine seal"
    );
    fixture.complete_quarantine();
    assert_eq!(
        fixture.owner.phase(record.id()),
        None,
        "a quarantined owner must seal and clear its own window"
    );
    let mut callback = Some(callback);
    for _ in 0..8 {
        if fixture.foreign_persisted_index() == CONTROL + 1 {
            break;
        }
        fixture.sample_foreign_normal_resources();
        if let Some(callback) = callback.take() {
            fixture.dispatch_foreign(callback);
        } else {
            fixture.worker.process_received_inboxes(vec![], &mut []);
        }
        fixture.worker.poll_witness_pre_step_completion();
        fixture.persist_pending();
    }
    assert_eq!(
        fixture
            .raft()
            .get_raft_entry(FOREIGN_PEER, CONTROL + 1)
            .unwrap(),
        noop(CONTROL + 1)
    );
    assert_eq!(
        fixture.foreign_persisted_index(),
        CONTROL + 1,
        "B's parked persisted callback must run once A's window is sealed and cleared"
    );
}

#[test]
fn test_unknown_committed_owner_does_not_starve_foreign_new_persistence() {
    let mut fixture = Fixture::new(ACCEPTED);
    let record = fixture.hold_owner(OwnerKind::Recovery);
    let _outcome = fixture.attempt_unknown_ready();
    fixture.assert_owner_evidence(&record);
    let owner_usage = record.io_used();
    fixture.complete_quarantine();
    assert!(
        fixture.owner.record().is_none(),
        "a quarantined owner must seal and clear its own window"
    );
    // The dispatcher may drop retryable network input while the owner is busy.
    // Retransmit with the resource evidence a live witness would have, then
    // drain the actual persistence path.
    for _ in 0..8 {
        if fixture
            .raft()
            .get_raft_entry(FOREIGN_PEER, CONTROL + 1)
            .is_some()
        {
            break;
        }
        fixture.sample_foreign_normal_resources();
        let message = fixture.foreign_append(CONTROL + 1);
        fixture.dispatch_foreign(Box::new(PeerMsg::RaftMessage(message)));
        fixture.worker.poll_witness_pre_step_completion();
        fixture.persist_pending();
    }
    assert_eq!(
        fixture.raft().get_raft_entry(FOREIGN_PEER, CONTROL + 1),
        Some(noop(CONTROL + 1)),
        "another Region must obtain separately funded IO once A's window is sealed and cleared"
    );
}
