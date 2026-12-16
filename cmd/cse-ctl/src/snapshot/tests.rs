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

use std::sync::Arc;

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use futures::{executor::block_on, stream};
use kvengine::dfs::InMemFs;
use kvenginepb::ChangeSet;
use tempfile::tempdir;

use super::*;

#[test]
fn checksum_tracks_only_accepted_bytes() {
    let mut writer = ChecksumWriter::new(io::Cursor::new([0u8; 5]));
    let error = writer.write_all(b"abcdef").unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    assert_eq!(writer.size, 5);
    assert_eq!(writer.hash.finalize(), Sha256::digest(b"abcde"));
}

#[test]
fn checksum_covers_complete_encoded_chunk() {
    let mut encoder = Encoder::new(ChecksumWriter::new(Vec::new()), &json!({})).unwrap();
    encoder.push(b"a", b"value").unwrap();
    let (writer, _) = encoder.finish().unwrap();
    assert!(writer.inner.ends_with(codec::END));
    assert_eq!(writer.size, writer.inner.len() as u64);
    assert_eq!(writer.hash.finalize(), Sha256::digest(&writer.inner));
}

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

#[test]
fn plan_requires_complete_coverage_and_cannot_overwrite_a_receipt() {
    let prefix = ApiV2::get_keyspace_prefix_by_id(2);
    let mut packed = PackedBackup {
        keyspace_id: 2,
        backup_ts: 42,
        ..Default::default()
    };
    for (id, start, end) in [(1, b'a', b'c'), (2, b'c', b'e'), (3, b'g', b'h')] {
        let mut shard = ChangeSet {
            shard_id: id,
            ..Default::default()
        };
        let snap = shard.mut_snapshot();
        snap.inner_key_off = prefix.len() as u32;
        snap.outer_start = [prefix.as_slice(), &[start]].concat();
        snap.outer_end = [prefix.as_slice(), &[end]].concat();
        packed.shards.push(shard);
    }
    let reader = PackedBackupReader::new(
        &packed,
        Arc::new(InMemFs::new()),
        MasterKey::new(&[]),
        None,
        PackedReaderConfig::default(),
    )
    .unwrap();
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.json");
    let mut spec = json!({"job_id":"j","snapshot_id":"s","selected_spans":[
        {"start_key":base64::encode(b"b"),"end_key":base64::encode(b"h"),"physical_table_id":1}]});
    assert!(write_plan(&spec, dir.path(), &reader).is_err());
    assert!(!path.exists());
    spec["selected_spans"][0]["end_key"] = json!(base64::encode(b"d"));
    write_plan(&spec, dir.path(), &reader).unwrap();
    let plan = read_json(&path).unwrap();
    assert_eq!(plan["ranges"].as_array().unwrap().len(), 2);
    assert_eq!(plan["ranges"][0]["end_key"], base64::encode(b"c"));
    assert_eq!(plan["ranges"][0]["end_key"], plan["ranges"][1]["start_key"]);
    spec["job_id"] = json!("another-job");
    assert!(write_plan(&spec, dir.path(), &reader).is_err());
    assert_eq!(read_json(&path).unwrap(), plan);
}

fn row(id: u8) -> Vec<u8> {
    let mut key = b"t\x80\0\0\0\0\0\0\x01_r".to_vec();
    key.push(id);
    key
}

fn batch(id: u8) -> io::Result<Bytes> {
    let key = row(id);
    let mut data = (key.len() as u32).to_le_bytes().to_vec();
    data.extend_from_slice(&600_000u32.to_le_bytes());
    data.extend_from_slice(&key);
    data.resize(data.len() + 600_000, id);
    Ok(data.into())
}

fn export(dir: &Path, table: u64, batches: Vec<io::Result<Bytes>>) -> Result<()> {
    let task = json!({"spec":{"job_id":"j","snapshot_id":"s","snapshot_ts":42},
        "range":{"physical_table_id":table,"range_id":"r","start_key":base64::encode(row(1)),"end_key":base64::encode(row(4))},
        "attempt_id":"a","plan_digest":"p","chunk_bytes":1048576});
    block_on(materialize(
        &task,
        dir,
        &row(1),
        &row(4),
        stream::iter(batches),
    ))
}

#[test]
fn empty_scan_has_a_complete_zero_row_receipt() {
    let dir = tempdir().unwrap();
    export(dir.path(), 1, vec![]).unwrap();
    let candidate = read_json(&dir.path().join("candidate.json")).unwrap();
    assert_eq!(candidate["kv_count"], 0);
    assert_eq!(candidate["chunks"], json!([]));
}

#[test]
fn interrupted_scan_never_publishes_partial_chunks_and_retry_is_independent() {
    let dir = tempdir().unwrap();
    let failed = export(
        dir.path(),
        1,
        vec![batch(1), batch(2), Err(io::Error::other("read failed"))],
    );
    assert!(failed.is_err());
    assert!(dir.path().join("chunk-000000.skv").exists());
    assert!(!dir.path().join("candidate.json").exists());
    let retry = tempdir().unwrap();
    export(retry.path(), 1, vec![batch(1), batch(2)]).unwrap();
    let candidate = read_json(&retry.path().join("candidate.json")).unwrap();
    assert_eq!(candidate["kv_count"], 2);
    let chunks = candidate["chunks"].as_array().unwrap();
    assert_eq!(chunks.len(), 2);
    for (i, c) in chunks.iter().enumerate() {
        let bytes = fs::read(c["uri"].as_str().unwrap()).unwrap();
        assert!(bytes.len() <= 1024 * 1024);
        assert!(bytes.ends_with(codec::END));
        assert_eq!(c["digest"], format!("{:x}", Sha256::digest(&bytes)));
        assert_eq!(c["first_key"], base64::encode(row(i as u8 + 1)));
        assert_eq!(c["kv_count"], 1);
    }
}

#[test]
fn rejects_out_of_bounds_wrong_table_and_nonincreasing_keys() {
    for (table, ids) in [
        (1, vec![0]),
        (1, vec![4]),
        (2, vec![1]),
        (1, vec![2, 1]),
        (1, vec![1, 1]),
    ] {
        let dir = tempdir().unwrap();
        assert!(export(dir.path(), table, ids.into_iter().map(batch).collect()).is_err());
        assert!(!dir.path().join("candidate.json").exists());
    }
}

#[test]
fn chunk_creation_failure_does_not_publish_or_overwrite() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("chunk-000000.skv");
    fs::write(&path, b"previous").unwrap();
    assert!(export(dir.path(), 1, vec![batch(1)]).is_err());
    assert!(!dir.path().join("candidate.json").exists());
    assert_eq!(fs::read(path).unwrap(), b"previous");
}

#[test]
fn rejects_footer_larger_than_the_decoder_limit() {
    let mut encoder = Encoder::new(Vec::new(), &json!({})).unwrap();
    encoder.push(&vec![1; 32 * 1024], b"v").unwrap();
    let err = encoder.finish().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(err.to_string(), "footer too large");
}
