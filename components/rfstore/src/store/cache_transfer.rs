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

use std::time::{Duration, Instant};

use kvproto::raft_serverpb::RaftMessage;
use raft_proto::eraftpb::Message;

use super::{Peer, RaftContext, peer::TRANSFER_LEADER_COMMAND_REPLY_CTX};

const HINT_RESEND_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Default)]
pub(super) struct TransferTarget {
    peer: u64,
    term: u64,
    last_hints: Option<Instant>,
}

impl TransferTarget {
    pub(super) fn select(&mut self, target: u64, term: u64) {
        if self.peer != target || self.term != term {
            *self = Self {
                peer: target,
                term,
                last_hints: None,
            };
        }
    }

    // The receiver already checked the reply's log term against its current term.
    pub(super) fn accepts(&self, msg: &Message) -> bool {
        self.peer == msg.from
            && self.term == msg.log_term
            && (msg.context.is_empty() || msg.get_context() == TRANSFER_LEADER_COMMAND_REPLY_CTX)
    }
}

impl Peer {
    /// A batch can contain probes for different destinations. Only the
    /// current target gets hints, and only a nonempty send starts the cooldown.
    pub(super) fn attach_transfer_hints(&mut self, ctx: &RaftContext, msg: &mut RaftMessage) {
        let (Some(target), Some(transfer)) = (
            &mut self.transfer_target,
            &ctx.global.engines.kv.cache_transfer,
        ) else {
            return;
        };
        let probe = msg.get_message();
        if probe.to != target.peer
            || probe.log_term != target.term
            || !probe.context.is_empty()
            || target
                .last_hints
                .is_some_and(|t| t.elapsed() < HINT_RESEND_INTERVAL)
        {
            return;
        }
        let hints = transfer.hints(
            self.raft_group.store().region(),
            ctx.cfg.pd_store_heartbeat_tick_interval.0,
        );
        if !hints.is_empty() {
            msg.set_extra_ctx(hints);
            target.last_hints = Some(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retargeting_rejects_both_replies_from_the_previous_peer() {
        let mut intent = TransferTarget::default();
        intent.select(2, 10);
        intent.select(3, 10);
        let mut reply = Message::default();
        for context in [&[][..], TRANSFER_LEADER_COMMAND_REPLY_CTX] {
            reply.set_context(context.to_vec().into());
            reply.log_term = 10;
            reply.from = 2;
            assert!(!intent.accepts(&reply));
            reply.from = 3;
            assert!(intent.accepts(&reply));
            reply.log_term = 11;
            assert!(!intent.accepts(&reply));
        }
    }
}
