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

use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use cloud_encryption::{EncryptionKeyManager, EncryptionState, KmsRequestMode, MasterKeyConfig};
use protobuf::Message;

use super::FailpointGuard;

fn new_test_meta(
    manager: &EncryptionKeyManager,
    keyspace: u32,
    cmek: &str,
) -> kvenginepb::EncryptionMeta {
    let config = MasterKeyConfig {
        vendor: "test".to_owned(),
        key_id: cmek.to_owned(),
        ..Default::default()
    };
    let (master, ciphertext) = manager
        .get_runtime()
        .block_on(config.generate_new_master_key())
        .unwrap();
    let mut meta = kvenginepb::EncryptionMeta::default();
    meta.keyspace_id = keyspace;
    meta.mut_master_key().vendor = config.vendor;
    meta.mut_master_key().cmek_id = config.key_id;
    meta.mut_master_key().ciphertext = ciphertext.to_vec();
    meta.mut_current().file_id = 1;
    meta.mut_current().data_key_id = 1;
    let mut data_key = kvenginepb::DataKey::default();
    data_key.ciphertext = master
        .generate_encryption_key_v2()
        .with_key_id(1)
        .unwrap()
        .export();
    meta.data_keys.insert(1, data_key);
    meta
}

#[rstest::rstest]
#[case::pending(false)]
#[case::historical_header(true)]
fn test_cmek_key_lookup_does_not_block_other_keyspaces(#[case] ready: bool) {
    let _guard = FailpointGuard::new()
        .cfg("test_cmek_disabled_key", "off")
        .cfg("test_cmek_decrypt_delay_ms", "return(slow-wrapper,2000)");
    let manager = Arc::new(EncryptionKeyManager::new());
    let mut meta = new_test_meta(&manager, 1, "old-wrapper");
    let old = cloud_encryption::encryption_state_from_meta_bytes(
        manager.clone(),
        &meta.write_to_bytes().unwrap(),
        None,
    );
    let old_key = ready.then(|| old.resolve_ready_key().unwrap().unwrap());
    meta.mut_master_key().cmek_id = "slow-wrapper".to_owned();
    meta.mut_current().file_id += 1;
    if ready {
        meta.data_keys.insert(2, meta.data_keys[&1].clone());
        meta.mut_current().data_key_id = 2;
    }
    let pending = cloud_encryption::encryption_state_from_meta_bytes(
        manager.clone(),
        &meta.write_to_bytes().unwrap(),
        None,
    );
    let header = pending.encryption_header().unwrap();
    let mut state = old_key.map_or(pending.clone(), EncryptionState::Ready);

    // Repeated polls must share the slow request without waiting for it.
    let start = Instant::now();
    for _ in 0..2 {
        assert!(matches!(
            state.switch_if_header_mismatch_and_cache_with_mode(header, KmsRequestMode::Background),
            Err(cloud_encryption::EncryptionKeyError::MasterKeyUnavailable(
                _
            ))
        ));
    }
    // A synchronous caller must retain its original first-attempt waiting
    // behavior, without occupying the KMS runtime needed by another tenant.
    let waiter = manager
        .get_runtime()
        .spawn(async move { pending.resolve_ready_key() });
    let healthy_meta = new_test_meta(&manager, 2, "healthy-wrapper");
    let mut healthy = cloud_encryption::encryption_state_from_meta_bytes(
        manager.clone(),
        &healthy_meta.write_to_bytes().unwrap(),
        None,
    );
    while healthy.resolve_ready_key_and_cache_nonblocking().is_err() {
        assert!(start.elapsed() < Duration::from_secs(1));
        thread::sleep(Duration::from_millis(10));
    }
    assert!(start.elapsed() < Duration::from_secs(1));

    manager
        .get_runtime()
        .block_on(waiter)
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        state
            .switch_if_header_mismatch_and_cache_with_mode(header, KmsRequestMode::Background,)
            .is_ok()
    );
}
