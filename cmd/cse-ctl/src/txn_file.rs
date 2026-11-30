// Copyright 2024 PingCAP, Inc.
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

use std::{ops::Deref, path::PathBuf, sync::Arc};

use clap::Args;
use kvengine::{
    EncryptionState, dfs,
    dfs::{DFSConfig, new_dfs_from_config},
    table::{TxnChunk, TxnChunkIterator, file::InMemFile, sstable::BlockCache},
};
use log_wrappers::Value;

#[derive(Args)]
pub struct ShowTxnChunkArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// The id of the txn chunk file.
    #[clap(long)]
    pub id: u64,
    /// The path of local txn chunk file.
    ///
    /// If specified, the txn chunk file will be get from the path instead of
    /// DFS.
    #[clap(long)]
    pub local: Option<PathBuf>,
    #[clap(long)]
    pub head: Option<usize>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ShowTxnChunkConfig {
    pub dfs: DFSConfig,
}

pub fn execute_show_txn_chunk(args: ShowTxnChunkArgs) -> kvengine::table::Result<()> {
    let mut config = ShowTxnChunkConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    config.dfs.override_from_env();

    let data = match args.local {
        Some(local) => crate::sst::get_file_data_from_local(&local),
        None => get_txn_chunk_data_from_dfs(args.id, config),
    };
    let file = Arc::new(InMemFile::new(args.id, data));
    let txn_chunk = TxnChunk::new(file, BlockCache::None, EncryptionState::Disabled)?;
    print_txn_chunk(&txn_chunk, 0);

    if let Some(head) = args.head {
        println!("Head {}:", head);
        let mut iter = TxnChunkIterator::new(txn_chunk, false);
        for i in 0..head {
            if i == 0 {
                iter.rewind()?;
            } else {
                iter.next()?;
            }
            if !iter.valid() {
                break;
            }
            println!(
                "{}: {}",
                Value::key(iter.key().deref()),
                Value::value(iter.get_value())
            );
        }
    }
    Ok(())
}

fn get_txn_chunk_data_from_dfs(id: u64, config: ShowTxnChunkConfig) -> bytes::Bytes {
    let dfs = new_dfs_from_config(config.dfs);
    let runtime = dfs.get_runtime();
    let opts = dfs::Options::default().with_type(dfs::FileType::TxnChunk);
    runtime
        .block_on(dfs.read_file(id, opts))
        .expect("failed to read file from dfs")
}

pub(crate) fn print_txn_chunk(txn_chunk: &TxnChunk, indent: usize) {
    let indent = " ".repeat(indent);
    println!("{}size: {}", indent, txn_chunk.size());
    println!("{}inserts: {}", indent, txn_chunk.get_inserts());
    println!(
        "{}check_non_exists: {}",
        indent,
        txn_chunk.get_check_non_exists()
    );
    println!(
        "{}check_constraint_blocks: {}",
        indent,
        txn_chunk.get_check_constraint_blocks()
    );
    let chunk_index = txn_chunk.get_index();
    println!("{}num_blocks: {}", indent, chunk_index.num_blocks());
    println!(
        "{}smallest: {}",
        indent,
        log_wrappers::hex_encode_upper(chunk_index.smallest().deref())
    );
    println!(
        "{}biggest: {}",
        indent,
        log_wrappers::hex_encode_upper(chunk_index.biggest().deref())
    );
}

#[cfg(test)]
mod tests {
    use kvengine::table::{
        Error, InnerKey, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunkBuilder,
    };

    use super::*;

    #[test]
    fn test_head_only_decodes_requested_records() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("chunk");
        let show = |head| {
            execute_show_txn_chunk(ShowTxnChunkArgs {
                config: PathBuf::new(),
                id: 1,
                local: Some(local.clone()),
                head: Some(head),
            })
        };
        // Give each record its own block and damage the last block after writing it.
        for valid_prefix in [0, 1] {
            let mut builder = TxnChunkBuilder::new(1, 1, None, TXN_FILE_FORMAT_V2);
            for i in 0..=valid_prefix {
                let value = if i == valid_prefix {
                    b"bad-value"
                } else {
                    b"old-value"
                };
                builder
                    .add_entry(
                        InnerKey::from_inner_buf(&[b'a' + i as u8]),
                        OP_PUT,
                        PessimisticAction::SkipCheck,
                        value,
                    )
                    .unwrap();
            }
            let mut data = Vec::new();
            builder.finish(&mut data).unwrap();
            let pos = data
                .windows(b"bad-value".len())
                .position(|w| w == b"bad-value")
                .unwrap();
            data[pos] ^= 1;
            std::fs::write(&local, data).unwrap();
            show(valid_prefix).unwrap();
            assert!(matches!(
                show(valid_prefix + 1),
                Err(Error::InvalidChecksum(_))
            ));
        }
    }
}
