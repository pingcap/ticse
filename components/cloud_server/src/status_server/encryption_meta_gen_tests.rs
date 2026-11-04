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
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use cloud_encryption::{
    EncryptionKeyManager, KeyspaceEncryptionConfig, master_key_encryption_context,
};
use futures::executor::block_on;
use pd_client::{PdClient, PdFuture};
use protobuf::Message;
use security::GetSecurityManager;
use txn_types::TimeStamp;

use super::{
    EncryptionMetaGenRequest, EncryptionMetaGenResponse,
    encryption_meta::{self, DeriveResult, EncryptionMetaGenMode, parse_existing_meta},
};

struct TestPdClient {
    next_tso: AtomicU64,
    calls: AtomicUsize,
}

impl TestPdClient {
    fn new(start_tso: u64) -> Self {
        Self {
            next_tso: AtomicU64::new(start_tso),
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl GetSecurityManager for TestPdClient {}

impl PdClient for TestPdClient {
    fn batch_get_tso(&self, count: u32) -> PdFuture<TimeStamp> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let tso = self.next_tso.fetch_add(count as u64, Ordering::SeqCst);
        Box::pin(async move { Ok(TimeStamp::new(tso)) })
    }
}

fn sample_encryption_cfg(cmek_id: &str) -> KeyspaceEncryptionConfig {
    KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some(cmek_id.to_string()),
        vendor: Some("test".to_string()),
        encryption_context: BTreeMap::from([("ExternalId".to_string(), "customer-42".to_string())]),
        ..Default::default()
    }
}

fn meta_bytes(meta: &kvenginepb::EncryptionMeta) -> Bytes {
    Bytes::from(meta.write_to_bytes().unwrap())
}

#[test]
fn test_gen_meta_pins_trusted_local_kms_target_without_tls() {
    let config = security::SecurityConfig {
        trusted_kms_endpoints: vec![security::TrustedKmsEndpoint {
            vendor: "aws".to_owned(),
            region: "us-east-1".to_owned(),
            endpoint: "http://127.0.0.1:4566".to_owned(),
        }],
        ..Default::default()
    };
    let mut mode = EncryptionMetaGenMode::SwitchCmek {
        cmek_id: "new-cmek".to_owned(),
        vendor: "AWS".to_owned(),
        region: Some("us-east-1".to_owned()),
        endpoint: Some("http://127.0.0.1:4566/".to_owned()),
        encryption_context: BTreeMap::new(),
    };
    block_on(mode.resolve_kms_target(&config)).unwrap();
    match mode {
        EncryptionMetaGenMode::SwitchCmek {
            region, endpoint, ..
        } => {
            assert_eq!(region.as_deref(), Some("us-east-1"));
            assert_eq!(endpoint.as_deref(), Some("http://127.0.0.1:4566"));
        }
        _ => unreachable!(),
    }
}

#[test]
fn test_rotate_data_key_meta_missing_does_not_allocate_tso() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(1000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    let err = match block_on(encryption_meta::derive_rotate_data_key(
        None,
        1,
        None,
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(_) => panic!("expected not_found error"),
        Err(err) => err,
    };

    assert_eq!(err.status_code(), hyper::StatusCode::NOT_FOUND);
    assert_eq!(pd_client.calls(), 0);
}

#[test]
fn test_parse_existing_meta() {
    let mut meta = kvenginepb::EncryptionMeta::default();
    meta.keyspace_id = 1;

    let parsed = parse_existing_meta(Some(meta_bytes(&meta)))
        .unwrap()
        .unwrap();
    assert_eq!(parsed.keyspace_id, 1);
}

#[test]
fn test_rotate_data_key_skip_does_not_allocate_tso() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(1000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    let mut meta = kvenginepb::EncryptionMeta::default();
    meta.keyspace_id = 1;
    meta.mut_current().set_file_id(10);
    meta.mut_current().set_data_key_id(11);
    meta.mut_current()
        .set_created_at(tikv_util::time::UnixSecs::now().into_inner());

    let res = match block_on(encryption_meta::derive_rotate_data_key(
        Some(meta),
        1,
        Some(u64::MAX),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(res) => res,
        Err(err) => panic!("expected Ok, got {}", err),
    };

    match res {
        DeriveResult::Skipped {
            file_id,
            data_key_id,
        } => {
            assert_eq!(file_id, 10);
            assert_eq!(data_key_id, 11);
        }
        DeriveResult::NewMeta { .. } => panic!("expected rotation to be skipped"),
    }

    assert_eq!(pd_client.calls(), 0);
}

#[test]
fn test_rotate_data_key_rotates_and_allocates_tso() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(1000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    let keyspace_id = 42;
    let base_file_id = 100;
    let base_meta = block_on(rfstore::store::worker::build_encryption_meta(
        keyspace_id,
        base_file_id,
        &sample_encryption_cfg("random"),
        encryption_key_manager.get_runtime(),
    ))
    .unwrap();
    let old_epoch = base_meta.get_current().clone();
    let old_data_key_id = base_meta.get_current().get_data_key_id();
    let old_file_id = base_meta.get_current().get_file_id();

    let res = match block_on(encryption_meta::derive_rotate_data_key(
        Some(base_meta),
        keyspace_id,
        Some(0),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(res) => res,
        Err(err) => panic!("expected Ok, got {}", err),
    };

    match res {
        DeriveResult::NewMeta {
            meta,
            file_id,
            data_key_id,
            new_data_key_generated,
        } => {
            assert_eq!(new_data_key_generated, Some(true));
            assert_eq!(file_id, 1000);
            assert_eq!(meta.get_current().get_file_id(), file_id);
            assert_eq!(meta.get_current().get_data_key_id(), data_key_id);
            assert_ne!(data_key_id, old_data_key_id);
            assert!(meta.get_data_keys().contains_key(&old_data_key_id));
            assert!(meta.get_data_keys().contains_key(&data_key_id));
            assert_eq!(meta.get_history().len(), 1);
            let history_epoch = meta.get_history().first().unwrap();
            assert_eq!(history_epoch.get_file_id(), old_file_id);
            assert_eq!(history_epoch.get_data_key_id(), old_epoch.get_data_key_id());
        }
        DeriveResult::Skipped { .. } => panic!("expected rotation to happen"),
    }

    assert_eq!(pd_client.calls(), 1);
}

#[test]
fn test_rotate_data_key_rewrites_keyspace_id_for_restored_meta() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(1000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    let source_keyspace_id = 42;
    let target_keyspace_id = 84;
    let base_meta = block_on(rfstore::store::worker::build_encryption_meta(
        source_keyspace_id,
        100,
        &sample_encryption_cfg("random"),
        encryption_key_manager.get_runtime(),
    ))
    .unwrap();
    let old_data_key_id = base_meta.get_current().get_data_key_id();

    let res = match block_on(encryption_meta::derive_rotate_data_key(
        Some(base_meta),
        target_keyspace_id,
        Some(0),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(res) => res,
        Err(err) => panic!("expected Ok, got {}", err),
    };

    match res {
        DeriveResult::NewMeta {
            meta,
            file_id,
            data_key_id,
            new_data_key_generated,
        } => {
            assert_eq!(new_data_key_generated, Some(true));
            assert_eq!(file_id, 1000);
            assert_eq!(meta.get_keyspace_id(), target_keyspace_id);
            assert_eq!(meta.get_current().get_file_id(), file_id);
            assert_eq!(meta.get_current().get_data_key_id(), data_key_id);
            assert_ne!(data_key_id, old_data_key_id);
            assert!(meta.get_data_keys().contains_key(&old_data_key_id));
            assert_eq!(meta.get_history().len(), 1);
        }
        DeriveResult::Skipped { .. } => panic!("expected rotation to happen"),
    }

    assert_eq!(pd_client.calls(), 1);
}

#[test]
fn test_enable_cmek_conflict_does_not_allocate_tso() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(2000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    // Create a dummy existing meta to trigger conflict
    let existing_meta = kvenginepb::EncryptionMeta::default();

    let err = match block_on(encryption_meta::derive_enable_cmek(
        Some(existing_meta),
        1,
        "cmek".to_string(),
        "test".to_string(),
        Some("us-west-2".to_string()),
        None,
        BTreeMap::new(),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(_) => panic!("expected conflict error"),
        Err(err) => err,
    };

    assert_eq!(err.status_code(), hyper::StatusCode::CONFLICT);
    assert_eq!(pd_client.calls(), 0);
}

#[test]
fn test_enable_cmek_success_allocates_tso_and_sets_master_key() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(2000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();
    let encryption_context = BTreeMap::from([
        ("ExternalId".to_string(), "customer-42".to_string()),
        ("tenant".to_string(), "acme".to_string()),
    ]);

    let keyspace_id = 7;
    let res = match block_on(encryption_meta::derive_enable_cmek(
        None,
        keyspace_id,
        "test-cmek-key".to_string(),
        "test".to_string(),
        Some("us-west-2".to_string()),
        Some("test-endpoint".to_string()),
        encryption_context.clone(),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(res) => res,
        Err(err) => panic!("expected Ok, got {}", err),
    };

    match res {
        DeriveResult::NewMeta {
            meta,
            file_id,
            data_key_id,
            new_data_key_generated,
        } => {
            assert_eq!(new_data_key_generated, None);
            assert_eq!(file_id, 2000);
            assert_eq!(meta.keyspace_id, keyspace_id);
            assert_eq!(meta.get_current().get_file_id(), file_id);
            assert_eq!(meta.get_current().get_data_key_id(), data_key_id);
            assert!(meta.get_data_keys().contains_key(&data_key_id));
            assert!(meta.get_history().is_empty());
            assert_eq!(meta.get_master_key().get_cmek_id(), "test-cmek-key");
            assert_eq!(meta.get_master_key().get_vendor(), "test");
            assert_eq!(meta.get_master_key().get_region(), "us-west-2");
            assert_eq!(meta.get_master_key().get_endpoint(), "test-endpoint");
            assert_eq!(
                master_key_encryption_context(meta.get_master_key()),
                encryption_context
            );
        }
        DeriveResult::Skipped { .. } => panic!("expected enable_cmek to create new meta"),
    }

    assert_eq!(pd_client.calls(), 1);
}

#[test]
fn test_switch_cmek_meta_missing_does_not_allocate_tso() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(3000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    let err = match block_on(encryption_meta::derive_switch_cmek(
        None,
        9,
        "test-cmek-key-2".to_string(),
        "test".to_string(),
        Some("us-east-1".to_string()),
        Some("test-endpoint-2".to_string()),
        BTreeMap::new(),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(_) => panic!("expected not_found error"),
        Err(err) => err,
    };

    assert_eq!(err.status_code(), hyper::StatusCode::NOT_FOUND);
    assert_eq!(pd_client.calls(), 0);
}

#[test]
fn test_switch_cmek_success_rewrites_only_master_key() {
    let encryption_key_manager = EncryptionKeyManager::new();
    let pd_client = Arc::new(TestPdClient::new(3000));
    let pd_client_dyn: Arc<dyn PdClient> = pd_client.clone();

    let keyspace_id = 9;
    let base_meta = block_on(rfstore::store::worker::build_encryption_meta(
        keyspace_id,
        100,
        &sample_encryption_cfg("test-cmek-key-1"),
        encryption_key_manager.get_runtime(),
    ))
    .unwrap();
    let old_current = base_meta.get_current().clone();
    let old_data_keys = base_meta.get_data_keys().clone();
    let old_master_key = base_meta.get_master_key().clone();
    let new_encryption_context =
        BTreeMap::from([("ExternalId".to_string(), "customer-84".to_string())]);

    let res = match block_on(encryption_meta::derive_switch_cmek(
        Some(base_meta),
        keyspace_id,
        "test-cmek-key-2".to_string(),
        "test".to_string(),
        Some("us-east-1".to_string()),
        Some("test-endpoint-2".to_string()),
        new_encryption_context.clone(),
        &encryption_key_manager,
        &pd_client_dyn,
    )) {
        Ok(res) => res,
        Err(err) => panic!("expected Ok, got {}", err),
    };

    match res {
        DeriveResult::NewMeta {
            meta,
            file_id,
            data_key_id,
            new_data_key_generated,
        } => {
            assert_eq!(new_data_key_generated, None);
            assert_eq!(file_id, 3000);
            assert_eq!(data_key_id, old_current.get_data_key_id());
            assert_eq!(meta.get_current().get_file_id(), file_id);
            assert_eq!(
                meta.get_current().get_data_key_id(),
                old_current.get_data_key_id()
            );
            assert_eq!(
                meta.get_current().get_created_at(),
                old_current.get_created_at()
            );
            assert_eq!(meta.get_data_keys(), &old_data_keys);
            assert_eq!(meta.get_history().len(), 1);
            assert_eq!(
                meta.get_history().first().unwrap().get_file_id(),
                old_current.get_file_id()
            );
            assert_eq!(
                meta.get_history().first().unwrap().get_data_key_id(),
                old_current.get_data_key_id()
            );
            assert_eq!(meta.get_master_key().get_cmek_id(), "test-cmek-key-2");
            assert_eq!(meta.get_master_key().get_vendor(), "test");
            assert_eq!(meta.get_master_key().get_region(), "us-east-1");
            assert_eq!(meta.get_master_key().get_endpoint(), "test-endpoint-2");
            assert_eq!(
                master_key_encryption_context(meta.get_master_key()),
                new_encryption_context
            );

            let old_plaintext = encryption_key_manager
                .get_or_decrypt_master_key(&{
                    let mut meta = kvenginepb::EncryptionMeta::default();
                    meta.keyspace_id = keyspace_id;
                    meta.set_master_key(old_master_key);
                    meta
                })
                .unwrap()
                .export();
            let new_plaintext = encryption_key_manager
                .get_or_decrypt_master_key(&meta)
                .unwrap()
                .export();
            assert_eq!(old_plaintext, new_plaintext);
        }
        DeriveResult::Skipped { .. } => panic!("expected switch_cmek to create new meta"),
    }

    assert_eq!(pd_client.calls(), 1);
}

#[test]
fn test_response_serialization_omits_new_data_key_generated_when_none() {
    let response = EncryptionMetaGenResponse {
        file_id: 1,
        data_key_id: 2,
        new_data_key_generated: None,
    };
    let value: serde_json::Value =
        serde_json::from_str(&serde_json::to_string(&response).unwrap()).unwrap();
    assert!(value.get("new_data_key_generated").is_none());
}

#[test]
fn test_request_deserialization_rotate_data_key_defaults() {
    let request: EncryptionMetaGenRequest =
        serde_json::from_str(r#"{"keyspace_id":1,"region_id":2,"mode":"rotate_data_key"}"#)
            .unwrap();
    assert_eq!(request.keyspace_id, 1);
    assert_eq!(request.region_id, 2);
    match request.mode {
        EncryptionMetaGenMode::RotateDataKey { max_data_key_age } => {
            assert!(max_data_key_age.is_none())
        }
        EncryptionMetaGenMode::EnableCmek { .. } | EncryptionMetaGenMode::SwitchCmek { .. } => {
            panic!("unexpected mode")
        }
    }
}

#[test]
fn test_request_deserialization_enable_cmek() {
    let request: EncryptionMetaGenRequest = serde_json::from_str(
        r#"{"keyspace_id":1,"region_id":2,"mode":"enable_cmek","cmek_id":"k","vendor":"test","region":"us-west-2","endpoint":"e","encryption_context":{"ExternalId":"customer-42","tenant":"acme"}}"#,
    )
    .unwrap();
    assert_eq!(request.keyspace_id, 1);
    assert_eq!(request.region_id, 2);
    match request.mode {
        EncryptionMetaGenMode::EnableCmek {
            cmek_id,
            vendor,
            region,
            endpoint,
            encryption_context,
        } => {
            assert_eq!(cmek_id, "k");
            assert_eq!(vendor, "test");
            assert_eq!(region.as_deref(), Some("us-west-2"));
            assert_eq!(endpoint.as_deref(), Some("e"));
            assert_eq!(
                encryption_context,
                BTreeMap::from([
                    ("ExternalId".to_string(), "customer-42".to_string()),
                    ("tenant".to_string(), "acme".to_string()),
                ])
            );
        }
        EncryptionMetaGenMode::RotateDataKey { .. } | EncryptionMetaGenMode::SwitchCmek { .. } => {
            panic!("unexpected mode")
        }
    }
}

#[test]
fn test_request_deserialization_switch_cmek() {
    let request: EncryptionMetaGenRequest = serde_json::from_str(
        r#"{"keyspace_id":1,"region_id":2,"mode":"switch_cmek","cmek_id":"k2","vendor":"test","region":"us-east-1","endpoint":"e2","encryption_context":{"ExternalId":"customer-84"}}"#,
    )
    .unwrap();
    assert_eq!(request.keyspace_id, 1);
    assert_eq!(request.region_id, 2);
    match request.mode {
        EncryptionMetaGenMode::SwitchCmek {
            cmek_id,
            vendor,
            region,
            endpoint,
            encryption_context,
        } => {
            assert_eq!(cmek_id, "k2");
            assert_eq!(vendor, "test");
            assert_eq!(region.as_deref(), Some("us-east-1"));
            assert_eq!(endpoint.as_deref(), Some("e2"));
            assert_eq!(
                encryption_context,
                BTreeMap::from([("ExternalId".to_string(), "customer-84".to_string())])
            );
        }
        EncryptionMetaGenMode::RotateDataKey { .. } | EncryptionMetaGenMode::EnableCmek { .. } => {
            panic!("unexpected mode")
        }
    }
}
