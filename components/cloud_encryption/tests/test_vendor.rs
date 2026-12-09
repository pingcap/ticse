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
