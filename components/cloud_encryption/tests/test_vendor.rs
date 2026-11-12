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

// These integration tests exercise the library without cfg(test). Run both with
// and without testexport to verify the normal-build restriction and test
// support.
use cloud_encryption::{EncryptionKeyError, MasterKeyConfig};

#[test]
fn test_test_vendor_generation_requires_testexport() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for vendor in ["test", "Test", "TEST"] {
        let mut config = MasterKeyConfig {
            vendor: vendor.to_owned(),
            key_id: "test-cmek".to_owned(),
            ..Default::default()
        };
        let result = runtime.block_on(config.generate_new_master_key());
        if cfg!(feature = "testexport") {
            let (master_key, ciphertext) = result.unwrap();
            config.cipher_text = base64::encode(ciphertext.to_vec());
            let decrypted = runtime.block_on(config.decrypt(false)).unwrap();
            assert_eq!(master_key.export(), decrypted.export());
        } else {
            assert!(matches!(
                result,
                Err(EncryptionKeyError::UnsupportedVendor(v)) if v == vendor
            ));
        }
    }
}

#[test]
fn test_test_vendor_decryption_preserved_but_rewrap_requires_testexport() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let plaintext = [7u8; 32];
    for vendor in ["test", "Test", "TEST"] {
        // Existing test-vendor metadata must remain readable in normal builds.
        let config = MasterKeyConfig {
            vendor: vendor.to_owned(),
            cipher_text: base64::encode(plaintext),
            ..Default::default()
        };
        let master_key = runtime.block_on(config.decrypt(false)).unwrap();
        assert_eq!(master_key.export().as_ref(), plaintext);

        let result = runtime.block_on(config.rewrap_master_key(&master_key));
        if cfg!(feature = "testexport") {
            assert_eq!(result.unwrap().as_slice(), plaintext);
        } else {
            assert!(matches!(
                result,
                Err(EncryptionKeyError::UnsupportedVendor(v)) if v == vendor
            ));
        }
    }
}

fn cloud_cmek_lifecycle(vendor: &str, source_env: &str, destination_env: &str) {
    let load_config = |name| {
        let config: MasterKeyConfig =
            serde_json::from_str(&std::env::var(name).expect("missing CMEK test configuration"))
                .expect("invalid CMEK test configuration");
        assert_eq!(config.vendor, vendor);
        config
    };
    let mut source = load_config(source_env);
    let mut destination = load_config(destination_env);
    assert_ne!(source.key_id, destination.key_id, "use two different CMEKs");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        // Persist a new master key and encrypt data with one of its data keys.
        let (master, ciphertext) = source.generate_new_master_key().await.unwrap();
        source.cipher_text = base64::encode(ciphertext.as_slice());
        let data_key = master.generate_encryption_key_v2();
        let persisted_data_key = data_key.export();
        let mut encrypted = Vec::new();
        data_key.encrypt(b"CMEK recovery and rewrap", 42, 7, &mut encrypted);

        // Recover from metadata, then wrap the same master under another CMEK.
        let recovered = source.decrypt(false).await.unwrap();
        assert_eq!(master.export(), recovered.export());
        destination.cipher_text = base64::encode(
            destination
                .rewrap_master_key(&recovered)
                .await
                .unwrap()
                .as_slice(),
        );
        let rewrapped = destination.decrypt(false).await.unwrap();
        assert_eq!(master.export(), rewrapped.export());

        // Existing data stays readable without rewriting either it or its DEK.
        let data_key = rewrapped
            .decrypt_encryption_key(&persisted_data_key)
            .unwrap();
        let mut decrypted = Vec::new();
        data_key.decrypt(&encrypted, 42, 7, &mut decrypted);
        assert_eq!(decrypted, b"CMEK recovery and rewrap");
    });
}

#[test]
#[ignore = "requires GCP credentials and two authorized Cloud KMS keys"]
fn test_gcp_cmek_lifecycle() {
    cloud_cmek_lifecycle(
        "gcp",
        "CSE_TEST_GCP_CMEK_CONFIG",
        "CSE_TEST_GCP_REWRAP_CONFIG",
    );
}

#[test]
#[ignore = "requires Azure credentials and two authorized Key Vault keys"]
fn test_azure_cmek_lifecycle() {
    cloud_cmek_lifecycle(
        "azure",
        "CSE_TEST_AZURE_CMEK_CONFIG",
        "CSE_TEST_AZURE_REWRAP_CONFIG",
    );
}
