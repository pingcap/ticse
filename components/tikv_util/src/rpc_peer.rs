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

//! Tells services who sent a request that reached them through this process's
//! own listener.

use std::str;

use grpcio::RpcContext;

/// gRPC metadata naming the client that a request comes from.
pub const CLIENT_PEER_METADATA_KEY: &str = "tikv-client-peer";

/// The address of the client that sent this request.
pub fn client_peer(ctx: &RpcContext<'_>) -> String {
    let peer = ctx.peer();
    // A client with an address of its own could claim another one.
    if is_remote(&peer) {
        return peer;
    }
    let mut metadata = ctx.request_headers().iter();
    metadata
        .find(|(key, _)| *key == CLIENT_PEER_METADATA_KEY)
        .and_then(|(_, value)| str::from_utf8(value).ok())
        .map_or(peer, str::to_owned)
}

fn is_remote(peer: &str) -> bool {
    peer.starts_with("ipv4:") || peer.starts_with("ipv6:")
}
