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

use serde_json::json;

use super::*;

#[test]
fn rejects_mismatched_manifest_before_reading_shards() {
    let packed = PackedBackup {
        keyspace_id: 2,
        backup_ts: 42,
        ..Default::default()
    };
    let bytes = packed.write_to_bytes().unwrap();
    let spec = json!({"backup_digest":format!("{:x}", Sha256::digest(&bytes)),
                      "keyspace_id":2, "snapshot_ts":42});
    assert_eq!(verified_manifest(&spec, &bytes).unwrap(), packed);
    for name in ["backup_digest", "keyspace_id", "snapshot_ts"] {
        let mut changed = spec.clone();
        changed[name] = if name == "backup_digest" {
            json!("other")
        } else {
            json!(99)
        };
        assert!(verified_manifest(&changed, &bytes).is_err(), "{name}");
    }
}
