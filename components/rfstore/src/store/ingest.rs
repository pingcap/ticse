// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::Arc;

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvengine::ShardMeta;
use kvproto::{import_sstpb::SstMeta, raft_cmdpb::RaftCmdRequest};
use sst_importer::SstImporter;
use tikv_util::info;

use super::legacy_sst_converter::LegacyEntryConverter;

pub(crate) fn convert_sst(
    kv: kvengine::Engine,
    importer: Arc<SstImporter>,
    req: &RaftCmdRequest,
    shard_meta: ShardMeta,
) -> crate::Result<kvenginepb::ChangeSet> {
    info!("{} convert sst {:?}", shard_meta.tag(), req);
    let region_id = req.get_header().get_region_id();
    let region_ver = req.get_header().get_region_epoch().get_version();
    let (write_ssts, default_ssts) = collect_sst_metas(req);
    let ingest_id = first_write_ingest_id(&write_ssts);
    let mut iter = LegacyEntryConverter::new(importer, write_ssts, default_ssts);
    let cs = kv.build_ingest_files(region_id, region_ver, &mut iter, ingest_id, shard_meta)?;
    iter.into_result()?;
    Ok(cs)
}

fn collect_sst_metas(req: &RaftCmdRequest) -> (Vec<SstMeta>, Vec<SstMeta>) {
    let mut write_ssts = Vec::new();
    let mut default_ssts = Vec::new();
    for import_req in req.get_requests() {
        let sst_meta = import_req.get_ingest_sst().get_sst();
        match sst_meta.get_cf_name() {
            CF_WRITE => write_ssts.push(sst_meta.clone()),
            CF_DEFAULT | "" => default_ssts.push(sst_meta.clone()),
            otherwise => panic!("cf should't be {:?}", otherwise),
        }
    }
    (write_ssts, default_ssts)
}

fn first_write_ingest_id(write_ssts: &[SstMeta]) -> Vec<u8> {
    // Preserve the classic restore behavior: the first Write SST after sorting
    // by range start supplies the ingest ID used by the CSE file builder.
    write_ssts
        .iter()
        .min_by(|a, b| a.get_range().get_start().cmp(b.get_range().get_start()))
        .unwrap()
        .get_uuid()
        .to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_sst(uuid_byte: u8, range_start: &[u8]) -> SstMeta {
        let mut meta = SstMeta::default();
        meta.set_uuid(vec![uuid_byte; 16]);
        meta.mut_range().set_start(range_start.to_vec());
        meta
    }

    #[test]
    fn test_legacy_ingest_id_uses_first_lowest_range_start() {
        let high = write_sst(1, b"z");
        let first_low = write_sst(2, b"a");
        let second_low = write_sst(3, b"a");

        assert_eq!(
            first_write_ingest_id(&[high, first_low, second_low]),
            vec![2; 16]
        );
    }
}
