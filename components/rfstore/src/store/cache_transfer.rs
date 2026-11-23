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

//! A readiness reply belongs to the current transfer destination. Cache hints
//! are optional envelope data and never participate in the lock fence.

use std::time::Instant;

use kvengine::cache_transfer::HANDOFF_WINDOW;
use raft_proto::eraftpb::Message;

use super::{Peer, RaftContext, peer::TRANSFER_LEADER_COMMAND_REPLY_CTX};

#[derive(Default)]
pub(super) struct TransferTarget {
    peer: u64,
    term: u64,
    last_hints: Option<Instant>,
    hints: Vec<u8>,
}

impl TransferTarget {
    fn select(&mut self, target: u64, term: u64) {
        if self.peer != target || self.term != term {
            *self = Self {
                peer: target,
                term,
                ..Default::default()
            };
        }
    }

    fn accepts(&self, msg: &Message, term: u64) -> bool {
        self.peer == msg.from
            && self.term == term
            && (msg.context.is_empty() || msg.get_context() == TRANSFER_LEADER_COMMAND_REPLY_CTX)
    }
}

impl Peer {
    pub(super) fn select_transfer_target(&mut self, ctx: &RaftContext, target: u64) {
        let term = self.term();
        let transfer = self.transfer_target.get_or_insert_with(Default::default);
        transfer.select(target, term);
        if transfer
            .last_hints
            .is_some_and(|t| t.elapsed() < HANDOFF_WINDOW)
        {
            return;
        }
        if let Some(samples) = &ctx.global.engines.kv.cache_transfer.samples {
            transfer.hints = samples.hints(
                self.raft_group.store().region(),
                ctx.cfg.pd_store_heartbeat_tick_interval.0,
            );
            transfer.last_hints = Some(Instant::now());
        }
    }

    pub(super) fn take_transfer_hints(&mut self, msg: &Message) -> Vec<u8> {
        if let Some(target) = self
            .transfer_target
            .as_mut()
            .filter(|t| t.peer == msg.to && t.term == msg.log_term && msg.context.is_empty())
        {
            return std::mem::take(&mut target.hints);
        }
        Vec::new()
    }

    pub(super) fn accepts_transfer_reply(&self, msg: &Message) -> bool {
        self.transfer_target
            .as_ref()
            .is_some_and(|t| t.accepts(msg, self.term()))
    }

    /// Older sources send a CWT1 probe and accept an empty readiness reply.
    pub(super) fn accept_transfer_probe(&self, msg: &Message) -> bool {
        if msg.context.is_empty() {
            return true;
        }
        let Some(ticket) = msg.get_context().strip_prefix(b"CWT1\x01") else {
            return false;
        };
        if ticket.len() != 32 {
            return false;
        }
        let epoch = self.region().get_region_epoch();
        ticket[16..24] == epoch.version.to_le_bytes()
            && ticket[24..] == epoch.conf_ver.to_le_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retargeting_rejects_both_replies_from_the_previous_peer() {
        let mut intent = TransferTarget::default();
        intent.select(2, 10);
        intent.select(3, 10);
        let mut reply = Message::default();
        for context in [&[][..], TRANSFER_LEADER_COMMAND_REPLY_CTX] {
            reply.set_context(context.to_vec().into());
            reply.from = 2;
            assert!(!intent.accepts(&reply, 10));
            reply.from = 3;
            assert!(intent.accepts(&reply, 10));
            assert!(!intent.accepts(&reply, 11));
        }
    }
}
