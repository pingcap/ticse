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

use super::*;
use crate::server::config::RpcWorkerRuntimeConfig;

#[test]
fn test_keyspace_context_registry_shares_only_matching_keyspaces() {
    let config = RpcWorkerRuntimeConfig::default();
    let registry = KeyspaceContextRegistry::new(config.clone());
    config
        .heavy_codec_backlog_limit_per_keyspace
        .store(1, Ordering::Relaxed);
    let first = registry.get(42);
    let shared = registry.clone().get(42);
    assert!(Arc::ptr_eq(&first, &shared));

    // A shard collision must not make distinct keyspaces share admission.
    let other_id = 42 + KEYSPACE_SLOT_COUNT as u32;
    let other = registry.get(other_id);
    assert!(!Arc::ptr_eq(&first, &other));
    assert_eq!(other.id(), other_id);
    let (held, _) = first.in_spawn_limiter().acquire().now_or_never().unwrap();
    let mut blocked = Box::pin(shared.in_spawn_limiter().acquire());
    assert!(blocked.as_mut().now_or_never().is_none());
    let (independent, _) = other.in_spawn_limiter().acquire().now_or_never().unwrap();

    drop(held);
    let (permit, _) = blocked.as_mut().now_or_never().unwrap();
    drop(permit);
    drop(independent);
}

#[test]
fn test_keyspace_context_drop_unregisters_only_the_last_reference() {
    let registry = KeyspaceContextRegistry::new(Default::default());
    let ctx = registry.get(42);
    let retained = ctx.clone();
    let weak = Arc::downgrade(&ctx);
    drop(ctx);
    assert!(weak.upgrade().is_some());
    assert!(registry.slot_for_test(42).read().contains_key(&42));

    drop(retained);
    assert!(weak.upgrade().is_none());
    assert!(!registry.slot_for_test(42).read().contains_key(&42));
    let replacement = registry.get(42);
    assert!(!std::ptr::eq(weak.as_ptr(), Arc::as_ptr(&replacement)));
    assert!(Arc::ptr_eq(&replacement, &registry.get(42)));
    drop(replacement);
    assert!(!registry.slot_for_test(42).read().contains_key(&42));
}

#[test]
fn test_keyspace_context_drop_preserves_a_replacement_entry() {
    let registry = KeyspaceContextRegistry::new(Default::default());
    let previous = registry.get(42);
    // Install a new generation before dropping the old one to exercise
    // delayed cleanup without depending on a concurrent Drop/get race.
    registry.slot_for_test(42).write().remove(&42);
    let replacement = registry.get(42);
    assert!(!Arc::ptr_eq(&previous, &replacement));

    drop(previous);
    assert!(Arc::ptr_eq(&replacement, &registry.get(42)));
    drop(replacement);
    assert!(!registry.slot_for_test(42).read().contains_key(&42));
}

#[test]
fn test_keyspace_context_drop_tolerates_a_missing_entry() {
    let registry = KeyspaceContextRegistry::new(Default::default());
    let ctx = registry.get(42);
    registry.slot_for_test(42).write().remove(&42);
    drop(ctx);
    assert!(!registry.slot_for_test(42).read().contains_key(&42));
}
