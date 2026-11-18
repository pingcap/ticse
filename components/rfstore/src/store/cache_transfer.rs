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

//! Bind best-effort cache preparation to an acknowledged voluntary transfer.
//! Only control messages travel through Raft. The ticket is scoped to one
//! leader term, Region epoch and target peer.

use bytes::{Buf, BufMut, Bytes};
use kvengine::cache_transfer::{SourceLease, TIMEOUT};
use kvproto::metapb::RegionEpoch;
use raft_proto::eraftpb::{Message, MessageType};
use tikv_util::debug;
use tokio::task::JoinHandle;

use super::{
    Peer, PeerMsg, RaftContext, metrics::LEADER_CACHE_EVENTS,
    peer::TRANSFER_LEADER_COMMAND_REPLY_CTX,
};

const MAGIC: &[u8] = b"CWT1";
const PROBE: u8 = 1;
const PULL: u8 = 2;
const DONE: u8 = 3;

#[derive(Clone, Copy, PartialEq)]
struct Ticket {
    token: u128,
    version: u64,
    conf_ver: u64,
}

impl Ticket {
    fn encode(self, phase: u8, address: &str) -> Bytes {
        let mut buf = Vec::with_capacity(37 + address.len());
        buf.extend_from_slice(MAGIC);
        buf.put_u8(phase);
        buf.put_u128_le(self.token);
        buf.put_u64_le(self.version);
        buf.put_u64_le(self.conf_ver);
        buf.extend_from_slice(address.as_bytes());
        buf.into()
    }

    fn parse(context: &[u8]) -> Option<(Self, u8, &str)> {
        let mut buf = context.strip_prefix(MAGIC)?;
        if buf.len() < 33 {
            return None;
        }
        let phase = buf.get_u8();
        let ticket = Self {
            token: buf.get_u128_le(),
            version: buf.get_u64_le(),
            conf_ver: buf.get_u64_le(),
        };
        Some((ticket, phase, std::str::from_utf8(buf).ok()?))
    }

    fn matches(self, epoch: &RegionEpoch) -> bool {
        self.version == epoch.version && self.conf_ver == epoch.conf_ver
    }
}

enum Phase {
    Probe,
    Serving { _lease: SourceLease, applied: u64 },
    Pulling,
    Recheck,
}

pub(super) struct Handoff {
    ticket: Ticket,
    peer: u64,
    term: u64,
    phase: Phase,
    task: Option<JoinHandle<()>>,
}

impl Drop for Handoff {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Peer {
    /// Repeated PD commands keep the original ticket and deadline. A change of
    /// target revokes the lease before a delayed ACK can start lock handoff.
    pub(super) fn cache_probe(&mut self, ctx: &RaftContext, target: u64) -> Option<Bytes> {
        if !ctx.global.engines.kv.cache_transfer.enabled() {
            return Some(Bytes::new());
        }
        let epoch = self.region().get_region_epoch();
        if let Some(h) = self
            .cache_handoff
            .as_ref()
            .filter(|h| h.peer == target && h.term == self.term() && h.ticket.matches(epoch))
        {
            return matches!(h.phase, Phase::Probe | Phase::Recheck)
                .then(|| h.ticket.encode(PROBE, ""));
        }
        let ticket = Ticket {
            token: rand::random(),
            version: epoch.version,
            conf_ver: epoch.conf_ver,
        };
        self.cache_handoff = Some(Box::new(Handoff {
            peer: target,
            term: self.term(),
            ticket,
            phase: Phase::Probe,
            task: None,
        }));
        Some(ticket.encode(PROBE, ""))
    }

    pub(super) fn accept_cache_reply(&mut self, ctx: &RaftContext, msg: &Message) -> bool {
        let context = msg.get_context();
        if context == TRANSFER_LEADER_COMMAND_REPLY_CTX {
            return true;
        }
        let Some(h) = &self.cache_handoff else {
            return context.is_empty() && !ctx.global.engines.kv.cache_transfer.enabled();
        };
        if h.peer != msg.from
            || h.term != self.term()
            || !h.ticket.matches(self.region().get_region_epoch())
        {
            return false;
        }
        // Older followers return an empty initial ACK.
        if context.is_empty() {
            return matches!(h.phase, Phase::Probe);
        }
        let Some((ticket, phase, "")) = Ticket::parse(context) else {
            return false;
        };
        if ticket != h.ticket {
            return false;
        }
        match (&h.phase, phase) {
            (Phase::Probe | Phase::Recheck, PROBE) => true,
            (Phase::Serving { .. }, DONE) => {
                let h = self.cache_handoff.as_mut().unwrap();
                h.phase = Phase::Recheck;
                if let Some(timer) = h.task.take() {
                    timer.abort();
                }
                true
            }
            _ => false,
        }
    }

    /// Called only after leader readiness checks and before the lock fence.
    pub(super) fn begin_cache_handoff(&mut self, ctx: &RaftContext, msg: &Message) -> bool {
        if msg.get_context() == TRANSFER_LEADER_COMMAND_REPLY_CTX {
            self.cache_handoff = None;
            return false;
        }
        let Some(h) = self.cache_handoff.as_mut() else {
            return false;
        };
        if msg.get_context().is_empty()
            || matches!(h.phase, Phase::Recheck)
            || !self.txn_ext.pessimistic_locks.read().is_writable()
        {
            self.cache_handoff = None;
            return false;
        }
        let ticket = h.ticket;
        let engine = &ctx.global.engines.kv;
        let Some(lease) = engine
            .cache_transfer
            .begin(ticket.token, self.region_id, ticket.version)
        else {
            LEADER_CACHE_EVENTS
                .with_label_values(&["source_busy"])
                .inc();
            self.cache_handoff = None;
            return false;
        };
        let router = ctx.global.router.clone();
        let region = self.region_id;
        h.phase = Phase::Serving {
            _lease: lease,
            applied: msg.index,
        };
        LEADER_CACHE_EVENTS.with_label_values(&["started"]).inc();
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        h.task = Some(engine.fs.get_runtime().spawn(async move {
            tokio::time::sleep_until(deadline).await;
            router.send(region, PeerMsg::LeaderCacheTimeout(ticket.token));
        }));
        self.send_cache_control(
            msg.from,
            ticket.encode(PULL, ctx.global.store.get_status_address()),
        );
        true
    }

    /// The original applied index can age out while the target is pulling.
    /// Refresh it once through the existing handshake without starting another
    /// pull.
    pub(super) fn refresh_cache_ack(&mut self, msg: &Message) {
        if let Some(h) = &self.cache_handoff {
            if matches!(h.phase, Phase::Recheck)
                && Ticket::parse(msg.get_context()).is_some_and(|(_, phase, _)| phase == DONE)
            {
                self.send_cache_control(h.peer, h.ticket.encode(PROBE, ""));
            }
        }
    }

    /// A timeout follows the same target, epoch, term and lag checks as
    /// completion.
    pub(super) fn cache_timeout_reply(&self, token: u128) -> Option<Message> {
        let h = self.cache_handoff.as_ref()?;
        let Phase::Serving { applied, .. } = h.phase else {
            return None;
        };
        if !self.is_leader()
            || self.pending_remove
            || self.is_applying_snapshot()
            || h.ticket.token != token
        {
            return None;
        }
        LEADER_CACHE_EVENTS.with_label_values(&["timeout"]).inc();
        let mut msg = Message::default();
        msg.set_from(h.peer);
        msg.set_log_term(h.term);
        msg.set_index(applied);
        msg.set_context(h.ticket.encode(DONE, ""));
        Some(msg)
    }

    /// The follower has already checked the sender, term and snapshots.
    pub(super) fn on_cache_invitation(
        &mut self,
        ctx: &RaftContext,
        msg: &Message,
    ) -> Option<Bytes> {
        if msg.get_context().is_empty() {
            return Some(Bytes::new());
        }
        let (ticket, phase, address) = Ticket::parse(msg.get_context())?;
        if !ticket.matches(self.region().get_region_epoch()) {
            return None;
        }
        let engine = &ctx.global.engines.kv;
        match phase {
            PROBE if address.is_empty() => Some(if engine.cache_transfer.enabled() {
                ticket.encode(PROBE, "")
            } else {
                Bytes::new()
            }),
            PULL => {
                if let Some(h) = &self.cache_handoff {
                    // Delayed invitations from a previous target selection can
                    // arrive in the same term. Keep the running pull. A new
                    // token can proceed with an ordinary busy fallback.
                    if h.ticket == ticket {
                        return None;
                    }
                    LEADER_CACHE_EVENTS
                        .with_label_values(&["target_busy"])
                        .inc();
                    return Some(ticket.encode(DONE, ""));
                }
                let Some((permit, worker)) = engine.cache_transfer.try_receive() else {
                    LEADER_CACHE_EVENTS
                        .with_label_values(&["target_busy"])
                        .inc();
                    return Some(ticket.encode(DONE, ""));
                };
                let router = ctx.global.router.clone();
                let region = self.region_id;
                let address = address.to_owned();
                let receiver = engine.clone();
                let task = worker.spawn(async move {
                    let _permit = permit;
                    fail::fail_point!("leader_cache_before_pull");
                    let shard = kvengine::IdVer::new(region, ticket.version);
                    let pull = receiver.pull_region_cache(shard, ticket.token, &address);
                    let result = tokio::time::timeout(TIMEOUT, pull).await;
                    if let Ok(Err(err)) = result {
                        LEADER_CACHE_EVENTS.with_label_values(&["pull_error"]).inc();
                        debug!("leader cache pull ended early"; "region_id" => region, "error" => %err);
                    }
                    router.send(region, PeerMsg::LeaderCachePulled(ticket.token));
                });
                self.cache_handoff = Some(Box::new(Handoff {
                    peer: msg.from,
                    term: self.term(),
                    ticket,
                    phase: Phase::Pulling,
                    task: Some(task),
                }));
                None
            }
            _ => None,
        }
    }

    pub(super) fn finish_cache_pull(&mut self, token: u128) {
        let Some(h) = &self.cache_handoff else { return };
        if h.ticket.token != token || !matches!(h.phase, Phase::Pulling) {
            return;
        }
        let h = self.cache_handoff.take().unwrap();
        if h.term == self.term()
            && !self.pending_remove
            && self.leader_id() == h.peer
            && !self.is_applying_snapshot()
            && !self.has_pending_snapshot()
            && h.ticket.matches(self.region().get_region_epoch())
        {
            self.send_cache_control(h.peer, h.ticket.encode(DONE, ""));
        }
    }

    fn send_cache_control(&mut self, to: u64, context: Bytes) {
        let mut msg = Message::new();
        msg.set_msg_type(MessageType::MsgTransferLeader);
        msg.set_from(self.peer_id());
        msg.set_to(to);
        msg.set_log_term(self.term());
        msg.set_index(self.get_store().applied_index());
        msg.set_context(context);
        self.raft_group.raft.msgs.push(msg);
    }
}
