// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Store-owned admission for heterogeneous Full/LogOnly deployments.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use kvproto::{
    metapb,
    raft_serverpb::{PeerState, RegionLocalState, StoreIdent},
};
use protobuf::Message;
use rfengine::{REGION_META_KEY_BYTE, RfEngine, STORE_CAPABILITY_KEY, STORE_IDENT_KEY, WriteBatch};
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, worker::Scheduler};

use super::worker::PdTask;
use crate::Result;

/// Reserved transport label, generated from the local immutable configuration.
/// Placement labels must never be used as the local admission authority.
pub const STORE_CAPABILITY_LABEL: &str = "cse-store-capability";

/// Wire and immutable-object reader protocol implemented by this binary.
/// A positive declaration is sticky for the Store identity on the PD side.
/// Version 3 additionally requires finite, physically prepaid drain owners.
pub const LOG_ONLY_PROTOCOL_VERSION: u32 = 3;

/// Peer capabilities a Store can host. Explicit modes are persistent and cannot
/// be changed for the same Store identity, including when it has no peers.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum StoreCapability {
    /// Preserve existing deployments that can host either peer capability.
    #[default]
    Legacy,
    /// Host only peers that maintain user data, including Full learners.
    Full,
    /// Host only LogOnly peers, including initializing LogOnly learners.
    LogOnly,
}

impl StoreCapability {
    /// Parses the immutable declaration advertised by another Store. Missing
    /// declarations remain legacy; malformed or future versions fail closed.
    pub fn from_store(store: &metapb::Store) -> Result<Self> {
        let mut capability = None;
        for label in store.get_labels() {
            if !label.get_key().eq_ignore_ascii_case(STORE_CAPABILITY_LABEL) {
                continue;
            }
            if capability.is_some() {
                return Err(box_err!("duplicate store capability declaration"));
            }
            capability = Some(match label.get_value() {
                "full-v1" => Self::Full,
                "log-only-v1" => Self::LogOnly,
                value => return Err(box_err!("unsupported store capability {:?}", value)),
            });
        }
        Ok(capability.unwrap_or(Self::Legacy))
    }

    fn encoding(self) -> [u8; 2] {
        [
            3,
            match self {
                Self::Legacy => 0,
                Self::Full => 1,
                Self::LogOnly => 2,
            },
        ]
    }

    /// Checks a peer before creating, loading, or installing its state.
    pub fn check_peer(self, peer: &metapb::Peer) -> Result<()> {
        if self == Self::Legacy || (self == Self::LogOnly) == peer.get_is_witness() {
            return Ok(());
        }
        Err(box_err!(
            "store capability {:?} rejects {} peer {} on store {}",
            self,
            if peer.get_is_witness() {
                "LogOnly"
            } else {
                "Full"
            },
            peer.get_id(),
            peer.get_store_id()
        ))
    }

    /// Validates durable mode and every active local peer before KV recovery.
    /// Blacklisting cannot hide an incompatible peer from this check.
    pub fn validate_engine(self, raft: &RfEngine) -> Result<()> {
        if let Some(value) = raft.get_state(0, STORE_CAPABILITY_KEY) {
            let encoding = self.encoding();
            // Upgrade the original fixed-role format in place, without ever
            // permitting a role change. Format 3 additionally fences writers
            // that do not preserve owner-lifetime snapshot generation counts.
            if value.as_ref() != encoding
                && value.as_ref() != [1, encoding[1]]
                && value.as_ref() != [2, encoding[1]]
            {
                return Err(box_err!(
                    "store capability {:?} conflicts with persistent mode {:?}",
                    self,
                    value
                ));
            }
        }
        if self != Self::Legacy
            && raft.get_state(0, rfengine::DRAIN_OWNER_STATE_KEY).is_some()
            && raft
                .get_state(0, STORE_CAPABILITY_KEY)
                .is_none_or(|value| value.as_ref() != self.encoding())
        {
            // Older quotes have neither lifetime counters nor their retained
            // state allowance. Preserve that claim instead of granting it a
            // fresh pin window during an in-place format upgrade.
            return Err(box_err!(
                "retire the existing witness owner before upgrading snapshot budget format"
            ));
        }
        if self == Self::Legacy {
            return Ok(());
        }
        let store_id = match raft.get_state(0, STORE_IDENT_KEY) {
            Some(value) => {
                let mut ident = StoreIdent::default();
                ident.merge_from_bytes(&value)?;
                ident.get_store_id()
            }
            None if raft.is_empty() => return Ok(()),
            None => return Err(box_err!("store capability validation requires StoreIdent")),
        };
        for (_, peer_id) in raft.get_region_peer_map() {
            let mut result = Ok(());
            raft.iterate_peer_states(peer_id, true, |key, value| {
                if key[0] != REGION_META_KEY_BYTE {
                    return true;
                }
                result = (|| {
                    let mut state = RegionLocalState::default();
                    state.merge_from_bytes(value)?;
                    if state.get_state() == PeerState::Tombstone {
                        return Ok(());
                    }
                    let peer = state
                        .get_region()
                        .get_peers()
                        .iter()
                        .find(|p| p.get_id() == peer_id && p.get_store_id() == store_id)
                        .ok_or_else(|| {
                            crate::Error::Other(box_err!(
                                "persistent peer {} is missing from local Region",
                                peer_id
                            ))
                        })?;
                    self.check_peer(peer)
                })();
                false
            });
            result?;
        }
        Ok(())
    }

    /// Persists or upgrades an explicit mode before registration or Raft
    /// starts. Legacy stores remain byte-compatible until an explicit mode
    /// is enabled.
    pub fn persist(self, raft: &RfEngine) -> Result<()> {
        self.validate_engine(raft)?;
        if self != Self::Legacy
            && raft
                .get_state(0, STORE_CAPABILITY_KEY)
                .is_none_or(|value| value.as_ref() != self.encoding())
        {
            let mut wb = WriteBatch::new();
            wb.set_state(0, 0, 0, STORE_CAPABILITY_KEY, &self.encoding());
            raft.write(wb)?;
        }
        Ok(())
    }

    /// Publishes the immutable role and the implemented wire/reader protocol.
    /// A user label cannot override the locally configured capability.
    pub fn advertise(self, store: &mut metapb::Store) -> Result<()> {
        store.set_log_only_protocol_version(LOG_ONLY_PROTOCOL_VERSION);
        let expected = match self {
            Self::Legacy => None,
            Self::Full => Some("full-v1"),
            Self::LogOnly => Some("log-only-v1"),
        };
        let mut found = false;
        for label in store.get_labels() {
            if label.get_key().eq_ignore_ascii_case(STORE_CAPABILITY_LABEL) {
                if found || expected != Some(label.get_value()) {
                    return Err(box_err!(
                        "reserved {} label conflicts with store capability {:?}",
                        STORE_CAPABILITY_LABEL,
                        self
                    ));
                }
                found = true;
            }
        }
        if let Some(value) = expected {
            if !found {
                let mut label = metapb::StoreLabel::default();
                label.set_key(STORE_CAPABILITY_LABEL.to_owned());
                label.set_value(value.to_owned());
                store.mut_labels().push(label);
            }
        }
        Ok(())
    }
}

struct ControllerProbe {
    request_id: u64,
    expires_at: Instant,
    ready: bool,
}

/// Deduplicates asynchronous admission lookups. Immutable Store declarations
/// are cached, while control-plane permits expire and are consumed once.
/// Existing-group election, replication and recovery never use these checks.
#[derive(Default)]
pub struct StoreCapabilityCache {
    stores: Mutex<HashMap<u64, Option<StoreCapability>>>,
    protocols: Mutex<HashMap<u64, Option<u32>>>,
    controller_probes: Mutex<HashMap<(u64, u64, u64), ControllerProbe>>,
    next_probe_id: AtomicU64,
}

impl StoreCapabilityCache {
    /// Rejects unknown targets until PD has supplied an explicit declaration.
    /// The Raft thread only enqueues work; PD outages cannot block its event
    /// loop.
    pub fn check_peer(
        self: &Arc<Self>,
        peer: &metapb::Peer,
        scheduler: &Scheduler<PdTask>,
    ) -> Result<()> {
        let store_id = peer.get_store_id();
        let mut stores = self.stores.lock().unwrap();
        match stores.get(&store_id) {
            Some(Some(capability)) => return capability.check_peer(peer),
            Some(None) => {}
            None => {
                stores.insert(store_id, None);
                if let Err(error) = scheduler.schedule(PdTask::QueryStoreCapability {
                    store_id,
                    cache: self.clone(),
                }) {
                    stores.remove(&store_id);
                    return Err(box_err!("cannot query store capability: {:?}", error));
                }
            }
        }
        Err(box_err!(
            "store {} capability is not ready; retry membership change",
            store_id
        ))
    }

    /// Gates every member that can read a LogOnly group's snapshots or DFS
    /// objects, including existing Full peers and data learners. This check is
    /// used only for new membership work, never for election or recovery.
    pub fn check_protocol(
        self: &Arc<Self>,
        peer: &metapb::Peer,
        scheduler: &Scheduler<PdTask>,
    ) -> Result<()> {
        let store_id = peer.get_store_id();
        let mut protocols = self.protocols.lock().unwrap();
        match protocols.get(&store_id) {
            Some(Some(version)) if *version >= LOG_ONLY_PROTOCOL_VERSION => return Ok(()),
            Some(None) => {}
            _ => {
                protocols.insert(store_id, None);
                if let Err(error) = scheduler.schedule(PdTask::QueryStoreCapability {
                    store_id,
                    cache: self.clone(),
                }) {
                    protocols.remove(&store_id);
                    return Err(box_err!("cannot query LogOnly protocol: {:?}", error));
                }
            }
        }
        Err(box_err!(
            "store {} must declare LogOnly reader protocol {}; retry membership change",
            store_id,
            LOG_ONLY_PROTOCOL_VERSION
        ))
    }

    /// Retains only a supported reader declaration. PD prevents a Store
    /// identity from downgrading it even after the last witness is gone.
    pub fn finish_protocol_query(&self, store_id: u64, version: u32) {
        let mut protocols = self.protocols.lock().unwrap();
        if version >= LOG_ONLY_PROTOCOL_VERSION {
            protocols.insert(store_id, Some(version));
        } else {
            protocols.remove(&store_id);
        }
    }

    /// Consumes a fresh, single-use control-plane permit for this Region epoch.
    /// Controller capability is not monotonic across HA or primary changes, so
    /// it must never share the permanent Store-reader cache.
    pub fn check_controller(
        self: &Arc<Self>,
        region: &metapb::Region,
        scheduler: &Scheduler<PdTask>,
    ) -> Result<()> {
        let epoch = region.get_region_epoch();
        let key = (region.get_id(), epoch.get_conf_ver(), epoch.get_version());
        let now = Instant::now();
        let mut probes = self.controller_probes.lock().unwrap();
        if let Some(probe) = probes.get(&key) {
            if probe.expires_at > now {
                if probe.ready {
                    probes.remove(&key);
                    return Ok(());
                }
                return Err(box_err!(
                    "LogOnly controller probe pending; retry membership change"
                ));
            }
        }
        // Bound abandoned probes without retaining per-Region lifecycle state.
        probes.retain(|_, probe| probe.expires_at > now);
        let request_id = self.next_probe_id.fetch_add(1, Ordering::Relaxed);
        probes.insert(
            key,
            ControllerProbe {
                request_id,
                expires_at: now + Duration::from_secs(30),
                ready: false,
            },
        );
        if let Err(error) = scheduler.schedule(PdTask::QueryLogOnlyController {
            region_id: region.get_id(),
            epoch: epoch.clone(),
            request_id,
            cache: self.clone(),
        }) {
            probes.remove(&key);
            return Err(box_err!(
                "cannot query LogOnly controller protocol: {:?}",
                error
            ));
        }
        Err(box_err!(
            "fresh LogOnly controller capability required; retry membership change"
        ))
    }

    /// Completes exactly one epoch-bound query. A delayed response cannot make
    /// a newer query ready. Successful permits expire and are consumed once.
    pub fn finish_controller_query(
        &self,
        region_id: u64,
        epoch: &metapb::RegionEpoch,
        request_id: u64,
        version: u32,
    ) {
        let key = (region_id, epoch.get_conf_ver(), epoch.get_version());
        let mut probes = self.controller_probes.lock().unwrap();
        let Some(probe) = probes.get_mut(&key) else {
            return;
        };
        if probe.request_id != request_id {
            return;
        }
        if version < LOG_ONLY_PROTOCOL_VERSION || probe.expires_at <= Instant::now() {
            probes.remove(&key);
        } else {
            probe.ready = true;
            probe.expires_at = Instant::now() + Duration::from_secs(5);
        }
    }

    /// Completes one lookup. Failed lookups and mutable legacy declarations are
    /// not retained, so a later membership request can retry after PD recovers.
    pub fn finish_query(&self, store_id: u64, capability: Option<StoreCapability>) {
        let mut stores = self.stores.lock().unwrap();
        match capability {
            Some(StoreCapability::Full | StoreCapability::LogOnly) => {
                stores.insert(store_id, capability);
            }
            _ => {
                stores.remove(&store_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_log_store_admits_only_witness_capability() {
        let mut peer = metapb::Peer::default();
        for role in [metapb::PeerRole::Voter, metapb::PeerRole::Learner] {
            peer.set_role(role);
            assert!(StoreCapability::LogOnly.check_peer(&peer).is_err());
            StoreCapability::Full.check_peer(&peer).unwrap();
            peer.set_is_witness(true);
            StoreCapability::LogOnly.check_peer(&peer).unwrap();
            assert!(StoreCapability::Full.check_peer(&peer).is_err());
            StoreCapability::Legacy.check_peer(&peer).unwrap();
            peer.set_is_witness(false);
        }
    }

    #[test]
    fn test_store_capability_label_cannot_override_local_mode() {
        let mut store = metapb::Store::default();
        StoreCapability::LogOnly.advertise(&mut store).unwrap();
        StoreCapability::LogOnly.advertise(&mut store).unwrap();
        assert_eq!(store.get_labels().len(), 1);
        assert_eq!(store.get_labels()[0].get_value(), "log-only-v1");
        assert!(StoreCapability::Legacy.advertise(&mut store).is_err());
        assert!(StoreCapability::Full.advertise(&mut store).is_err());
    }
    #[test]
    fn test_remote_capability_admission_requires_immutable_declaration() {
        let cache = Arc::new(StoreCapabilityCache::default());
        let worker = tikv_util::worker::LazyWorker::<PdTask>::new("capability-test");
        let mut peer = metapb::Peer::default();
        peer.set_store_id(42);
        assert!(cache.check_peer(&peer, &worker.scheduler()).is_err());
        assert!(cache.check_peer(&peer, &worker.scheduler()).is_err());
        assert_eq!(cache.stores.lock().unwrap().len(), 1);
        cache.finish_query(42, Some(StoreCapability::LogOnly));
        assert!(cache.check_peer(&peer, &worker.scheduler()).is_err());
        peer.set_is_witness(true);
        cache.check_peer(&peer, &worker.scheduler()).unwrap();
        cache.finish_query(42, None);
        assert!(!cache.stores.lock().unwrap().contains_key(&42));
        cache.finish_query(42, Some(StoreCapability::Legacy));
        assert!(!cache.stores.lock().unwrap().contains_key(&42));

        let mut store = metapb::Store::default();
        assert_eq!(
            StoreCapability::from_store(&store).unwrap(),
            StoreCapability::Legacy
        );
        StoreCapability::LogOnly.advertise(&mut store).unwrap();
        assert_eq!(
            StoreCapability::from_store(&store).unwrap(),
            StoreCapability::LogOnly
        );
        let duplicate = store.get_labels()[0].clone();
        store.mut_labels().push(duplicate);
        assert!(
            StoreCapability::from_store(&store)
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );
    }

    #[test]
    fn test_protocol_gate_rejects_pre_owner_voters_and_learners() {
        let cache = Arc::new(StoreCapabilityCache::default());
        let worker = tikv_util::worker::LazyWorker::<PdTask>::new("protocol-test");
        let mut peer = metapb::Peer::default();
        peer.set_store_id(42);
        for role in [metapb::PeerRole::Voter, metapb::PeerRole::Learner] {
            peer.set_role(role);
            for store_version in 0..LOG_ONLY_PROTOCOL_VERSION {
                cache.finish_protocol_query(42, store_version);
                assert!(cache.check_protocol(&peer, &worker.scheduler()).is_err());
            }
            cache.finish_protocol_query(42, LOG_ONLY_PROTOCOL_VERSION);
            cache.check_protocol(&peer, &worker.scheduler()).unwrap();
        }
        // A failed refresh must never manufacture compatibility.
        cache.finish_protocol_query(42, 0);
        assert!(cache.check_protocol(&peer, &worker.scheduler()).is_err());
        let mut store = metapb::Store::default();
        StoreCapability::Legacy.advertise(&mut store).unwrap();
        assert_eq!(
            store.get_log_only_protocol_version(),
            LOG_ONLY_PROTOCOL_VERSION
        );
        assert!(store.get_labels().is_empty());
    }

    #[test]
    fn test_controller_permit_is_fresh_epoch_bound_and_single_use() {
        let cache = Arc::new(StoreCapabilityCache::default());
        let worker = tikv_util::worker::LazyWorker::<PdTask>::new("controller-test");
        let mut region = metapb::Region::default();
        region.set_id(7);
        region.mut_region_epoch().set_conf_ver(2);
        region.mut_region_epoch().set_version(3);
        let key = (7, 2, 3);
        assert!(
            cache
                .check_controller(&region, &worker.scheduler())
                .is_err()
        );
        let first = cache.controller_probes.lock().unwrap()[&key].request_id;
        let mut request_id = first;
        for version in 0..LOG_ONLY_PROTOCOL_VERSION {
            cache.finish_controller_query(7, region.get_region_epoch(), request_id, version);
            assert!(
                cache
                    .check_controller(&region, &worker.scheduler())
                    .is_err()
            );
            request_id = cache.controller_probes.lock().unwrap()[&key].request_id;
        }
        let second = cache.controller_probes.lock().unwrap()[&key].request_id;
        cache.finish_controller_query(
            7,
            region.get_region_epoch(),
            first,
            LOG_ONLY_PROTOCOL_VERSION,
        );
        assert!(!cache.controller_probes.lock().unwrap()[&key].ready);
        cache.finish_controller_query(
            7,
            region.get_region_epoch(),
            second,
            LOG_ONLY_PROTOCOL_VERSION,
        );
        let mut changed = region.clone();
        changed.mut_region_epoch().set_version(4);
        assert!(
            cache
                .check_controller(&changed, &worker.scheduler())
                .is_err()
        );
        cache
            .check_controller(&region, &worker.scheduler())
            .unwrap();
        assert!(
            cache
                .check_controller(&region, &worker.scheduler())
                .is_err()
        );
        let third = cache.controller_probes.lock().unwrap()[&key].request_id;
        cache.finish_controller_query(
            7,
            region.get_region_epoch(),
            third,
            LOG_ONLY_PROTOCOL_VERSION,
        );
        cache
            .controller_probes
            .lock()
            .unwrap()
            .get_mut(&key)
            .unwrap()
            .expires_at = Instant::now();
        assert!(
            cache
                .check_controller(&region, &worker.scheduler())
                .is_err()
        );
    }

    fn write_test_store_ident(raft: &RfEngine) {
        let mut ident = StoreIdent::default();
        ident.set_cluster_id(1);
        ident.set_store_id(1);
        let mut wb = WriteBatch::new();
        wb.set_state(0, 0, 0, STORE_IDENT_KEY, &ident.write_to_bytes().unwrap());
        raft.write(wb).unwrap();
    }

    #[test]
    fn test_store_capability_rejects_existing_full_before_data_recovery() {
        let (engines, _dir) = super::super::tests::new_test_engines();
        write_test_store_ident(&engines.raft);
        let error = StoreCapability::LogOnly
            .validate_engine(&engines.raft)
            .unwrap_err();
        assert!(error.to_string().contains("rejects Full"), "{}", error);
        assert!(engines.raft.get_state(0, STORE_CAPABILITY_KEY).is_none());
    }

    #[test]
    fn test_store_capability_is_persistent_and_cannot_be_disabled() {
        let (engines, _dir) = super::super::tests::new_test_engines();
        write_test_store_ident(&engines.raft);
        StoreCapability::Full.persist(&engines.raft).unwrap();
        StoreCapability::Full.persist(&engines.raft).unwrap();
        assert!(
            StoreCapability::Legacy
                .validate_engine(&engines.raft)
                .is_err()
        );
        assert!(
            StoreCapability::LogOnly
                .validate_engine(&engines.raft)
                .is_err()
        );
        assert_eq!(
            engines
                .raft
                .get_state(0, STORE_CAPABILITY_KEY)
                .unwrap()
                .as_ref(),
            &[3, 1]
        );
    }

    #[test]
    fn test_store_capability_upgrades_old_format_and_rejects_future_format() {
        let (engines, _dir) = super::super::tests::new_test_engines();
        write_test_store_ident(&engines.raft);
        let mut wb = WriteBatch::new();
        wb.set_state(0, 0, 0, STORE_CAPABILITY_KEY, &[1, 1]);
        engines.raft.write(wb).unwrap();
        assert!(
            StoreCapability::LogOnly
                .validate_engine(&engines.raft)
                .is_err()
        );
        assert!(
            StoreCapability::Legacy
                .validate_engine(&engines.raft)
                .is_err()
        );
        StoreCapability::Full.persist(&engines.raft).unwrap();
        StoreCapability::Full
            .validate_engine(&engines.raft)
            .unwrap();
        assert_eq!(
            engines
                .raft
                .get_state(0, STORE_CAPABILITY_KEY)
                .unwrap()
                .as_ref(),
            &[3, 1]
        );

        // A future format must not be mistaken for an older upgradeable role.
        let mut wb = WriteBatch::new();
        wb.set_state(0, 0, 0, STORE_CAPABILITY_KEY, &[4, 1]);
        engines.raft.write(wb).unwrap();
        assert!(StoreCapability::Full.persist(&engines.raft).is_err());
        assert_eq!(
            engines
                .raft
                .get_state(0, STORE_CAPABILITY_KEY)
                .unwrap()
                .as_ref(),
            &[4, 1]
        );
    }

    #[test]
    fn test_store_capability_upgrades_generation_budget_format_without_role_change() {
        for (mode, role) in [(StoreCapability::Full, 1), (StoreCapability::LogOnly, 2)] {
            let (engines, _directory) = super::super::tests::new_test_engines();
            write_test_store_ident(&engines.raft);
            // The LogOnly upgrade needs compatible Region metadata; a format
            // transition cannot hide the fixture's existing Full peer.
            if mode == StoreCapability::LogOnly {
                let mut region = super::super::initial_region(1, 1, 1);
                region.mut_peers()[0].set_is_witness(true);
                let mut batch = WriteBatch::new();
                super::super::write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
                engines.raft.write(batch).unwrap();
            }
            let mut batch = WriteBatch::new();
            batch.set_state(0, 0, 0, STORE_CAPABILITY_KEY, &[2, role]);
            engines.raft.write(batch).unwrap();
            mode.persist(&engines.raft).unwrap();
            assert_eq!(
                engines
                    .raft
                    .get_state(0, STORE_CAPABILITY_KEY)
                    .unwrap()
                    .as_ref(),
                &[3, role]
            );
            assert!(
                StoreCapability::Legacy
                    .validate_engine(&engines.raft)
                    .is_err()
            );
            let other = if mode == StoreCapability::Full {
                StoreCapability::LogOnly
            } else {
                StoreCapability::Full
            };
            assert!(other.validate_engine(&engines.raft).is_err());
        }
    }

    #[test]
    fn test_store_capability_cannot_upgrade_while_old_owner_claim_remains() {
        let (engines, _directory) = super::super::tests::new_test_engines();
        write_test_store_ident(&engines.raft);
        let mut batch = WriteBatch::new();
        batch.set_state(0, 0, 0, STORE_CAPABILITY_KEY, &[2, 1]);
        batch.set_state(
            0,
            0,
            0,
            rfengine::DRAIN_OWNER_STATE_KEY,
            b"old persistent claim",
        );
        engines.raft.write(batch).unwrap();
        assert!(
            StoreCapability::Full
                .persist(&engines.raft)
                .unwrap_err()
                .to_string()
                .contains("retire the existing witness owner")
        );
        assert_eq!(
            engines
                .raft
                .get_state(0, STORE_CAPABILITY_KEY)
                .unwrap()
                .as_ref(),
            &[2, 1]
        );
        assert_eq!(
            engines
                .raft
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .unwrap()
                .as_ref(),
            b"old persistent claim"
        );
        // Only the ordinary owner retirement protocol may clear the claim;
        // upgrading the Store format itself never performs that operation.
    }
}
