// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Best-effort cache offers travel beside the normal pre-transfer probe. Only
//! the probe reply and the existing lock fence can advance the Raft transfer.

use std::convert::TryFrom;

use bytes::{Buf, BufMut, Bytes};
use kvengine::{
    IdVer,
    cache_transfer::{SourceLease, TIMEOUT},
};
use raft_proto::eraftpb::Message;
use tokio::task::JoinHandle;

use super::{
    Peer, PeerMsg, RaftContext, metrics::LEADER_CACHE_EVENTS,
    peer::TRANSFER_LEADER_COMMAND_REPLY_CTX,
};

// An older warmup peer understands the readiness probe and ignores the offer.
const PROBE: &[u8] = b"CWT1\x01";
const OFFER: &[u8] = b"CWO2";

enum Work {
    Source {
        lease: Option<SourceLease>,
        offer: Vec<u8>,
    },
    Target,
}

pub(super) struct Handoff {
    token: u128,
    peer: u64,
    term: u64,
    version: u64,
    conf_ver: u64,
    work: Work,
    task: Option<JoinHandle<()>>,
}

impl Drop for Handoff {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Handoff {
    fn message(&self, prefix: &[u8]) -> Vec<u8> {
        let mut buf = Vec::from(prefix);
        buf.put_u128_le(self.token);
        buf.put_u64_le(self.version);
        buf.put_u64_le(self.conf_ver);
        buf
    }

    fn matches(&self, peer: &Peer, from: u64) -> bool {
        let epoch = peer.region().get_region_epoch();
        self.peer == from
            && self.term == peer.term()
            && self.version == epoch.version
            && self.conf_ver == epoch.conf_ver
    }
}

impl Peer {
    pub(super) fn cache_probe(&mut self, ctx: &RaftContext, target: u64) -> Bytes {
        let engine = &ctx.global.engines.kv;
        if !engine.cache_transfer.enabled() {
            return Bytes::new();
        }
        if let Some(h) = self
            .cache_handoff
            .as_ref()
            .filter(|h| matches!(h.work, Work::Source { .. }) && h.matches(self, target))
        {
            return h.message(PROBE).into();
        }
        self.cache_handoff = None;
        let epoch = self.region().get_region_epoch();
        let token = rand::random();
        let mut h = Handoff {
            token,
            peer: target,
            term: self.term(),
            version: epoch.version,
            conf_ver: epoch.conf_ver,
            work: Work::Source {
                lease: None,
                offer: Vec::new(),
            },
            task: None,
        };
        let addr = ctx.global.store.get_status_address();
        if let Ok(len) = u16::try_from(addr.len()) {
            if let Some(lease) = engine
                .cache_transfer
                .begin(token, self.region_id, epoch.version)
            {
                let manifest = engine.hot_cache_offer(IdVer::new(self.region_id, epoch.version));
                if !manifest.is_empty() {
                    let mut offer = Vec::from(OFFER);
                    offer.put_u16_le(len);
                    offer.extend_from_slice(addr.as_bytes());
                    offer.extend_from_slice(&manifest);
                    h.work = Work::Source {
                        lease: Some(lease),
                        offer,
                    };
                    LEADER_CACHE_EVENTS.with_label_values(&["started"]).inc();
                }
            }
        }
        let probe = h.message(PROBE).into();
        self.cache_handoff = Some(Box::new(h));
        probe
    }

    pub(super) fn accept_cache_reply(&self, ctx: &RaftContext, msg: &Message) -> bool {
        if msg.get_context() == TRANSFER_LEADER_COMMAND_REPLY_CTX {
            return true;
        }
        if !ctx.global.engines.kv.cache_transfer.enabled() {
            return msg.get_context().is_empty();
        }
        self.cache_handoff.as_ref().is_some_and(|h| {
            matches!(h.work, Work::Source { .. })
                && h.matches(self, msg.from)
                && (msg.get_context().is_empty() || msg.get_context() == h.message(PROBE))
        })
    }

    /// Carry the optional offer on the ordinary probe's transport envelope.
    /// Legacy peers ignore extra_ctx and answer the same probe.
    pub(super) fn take_cache_offer(&mut self, msg: &Message) -> Vec<u8> {
        if let Some(h) = &mut self.cache_handoff {
            if h.peer == msg.to && msg.get_context() == h.message(PROBE) {
                if let Work::Source { offer, .. } = &mut h.work {
                    return std::mem::take(offer);
                }
            }
        }
        Vec::new()
    }

    pub(super) fn finish_cache_pull(&mut self, token: u128) {
        if self
            .cache_handoff
            .as_ref()
            .is_some_and(|h| h.token == token && matches!(h.work, Work::Target))
        {
            self.cache_handoff = None;
        }
    }

    // A normal transfer crosses Candidate and Follower before the successor
    // serves reads. Keep its bounded work alive through that transition.
    pub(super) fn cache_role_changed(&mut self) {
        let Some(h) = &self.cache_handoff else { return };
        let leader = self.leader_id();
        let term = self.term();
        if term == h.term {
            return;
        }
        let expected = match h.work {
            Work::Source { .. } => h.peer,
            Work::Target => self.peer_id(),
        };
        if term > h.term.saturating_add(1) || (leader != 0 && leader != expected) {
            self.cache_handoff = None;
        } else if leader == expected && matches!(h.work, Work::Source { .. }) {
            let mut h = self.cache_handoff.take().unwrap();
            if let Work::Source { lease, .. } = &mut h.work {
                if let Some(lease) = lease.take() {
                    lease.allow_final_fetch();
                }
            }
        }
    }

    pub(super) fn on_cache_invitation(
        &mut self,
        ctx: &RaftContext,
        msg: &Message,
        extra: Vec<u8>,
    ) -> Option<Bytes> {
        let context = msg.get_context();
        if context.is_empty() {
            return Some(Bytes::new());
        }
        let mut ticket = context.strip_prefix(PROBE)?;
        if ticket.len() != 32 {
            return None;
        }
        let token = ticket.get_u128_le();
        let version = ticket.get_u64_le();
        let conf_ver = ticket.get_u64_le();
        let epoch = self.region().get_region_epoch();
        if epoch.version != version || epoch.conf_ver != conf_ver {
            return None;
        }
        // An empty ACK also tells v1 sources to skip their blocking pull.
        if !extra.starts_with(OFFER) {
            return Some(Bytes::new());
        }
        self.start_cache_pull(
            ctx,
            msg.from,
            token,
            Bytes::from(extra).slice(OFFER.len()..),
        );
        Some(msg.context.clone())
    }

    fn start_cache_pull(
        &mut self,
        ctx: &RaftContext,
        from: u64,
        token: u128,
        mut extra: Bytes,
    ) -> Option<()> {
        if extra.len() < 2 {
            return None;
        }
        let epoch = self.region().get_region_epoch();
        let (version, conf_ver) = (epoch.version, epoch.conf_ver);
        let len = extra.get_u16_le() as usize;
        if len > extra.len() {
            return None;
        }
        let address = extra.split_to(len);
        let address = std::str::from_utf8(&address).ok()?;
        if self
            .cache_handoff
            .as_ref()
            .is_some_and(|h| h.token == token)
        {
            return None;
        }
        let engine = ctx.global.engines.kv.clone();
        let (permit, worker) = engine.cache_transfer.try_receive()?;
        let worker = worker.clone();
        let address = address.to_owned();
        let offer = extra;
        let router = ctx.global.router.clone();
        let region = self.region_id;
        let task = worker.spawn(async move {
            let _permit = permit;
            fail::fail_point!("leader_cache_before_pull");
            let result = tokio::time::timeout(
                TIMEOUT,
                engine.pull_region_cache(IdVer::new(region, version), token, &address, &offer),
            )
            .await;
            if !matches!(result, Ok(Ok(()))) {
                LEADER_CACHE_EVENTS.with_label_values(&["pull_error"]).inc();
            }
            router.send(region, PeerMsg::LeaderCachePulled(token));
        });
        self.cache_handoff = Some(Box::new(Handoff {
            token,
            peer: from,
            term: self.term(),
            version,
            conf_ver,
            work: Work::Target,
            task: Some(task),
        }));
        Some(())
    }
}
