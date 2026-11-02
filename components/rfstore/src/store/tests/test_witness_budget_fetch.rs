// Copyright 2026 PingCAP, Inc.

use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;

#[test]
fn test_async_log_fetch_rejects_reopened_storage_incarnation() {
    set_properties(Some(GroupProperties::default()));
    let (engines, _directory) = crate::store::tests::new_test_engines();
    let region = crate::store::initial_region(1, 1, 1);
    let old = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    let generation = old.peer.get_store().fetch_generation;
    drop(old);
    let mut current = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    current.peer.raft_group.raft.state = raft::StateRole::Leader;
    assert_ne!(generation, current.peer.get_store().fetch_generation);
    let term = current.peer.term();
    let mut context = crate::store::tests::new_test_raft_ctx(engines, None);
    // Non-async context would panic inside RawNode::on_entries_fetched. An old
    // incarnation must be rejected before that context or its data is used.
    PeerMsgHandler::new(&mut current, &mut context).on_raft_log_fetched(
        GetEntriesContext::empty(false),
        Box::new(RaftlogFetchResult {
            ents: Ok(vec![]),
            low: 6,
            max_size: 1024,
            hit_size_limit: false,
            tried_cnt: 0,
            term,
            generation,
        }),
    );
    assert_eq!(current.peer.term(), term);
    mark_shutdown();
}
