// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Region discovery and encoded keyspace bounds shared by backup and restore.

use api_version::ApiV2;
use kvproto::{metapb, pdpb};
use pd_client::PdClient;
use tikv_util::box_err;
use txn_types::Key;

use crate::error::Result;

pub(crate) const SCAN_REGION_BATCH_SIZE: usize = 256;

/// Returns encoded Region boundaries, preserving PD's unbounded sentinel.
pub(crate) fn keyspace_region_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let (start_key, end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let encode_bound = |key: &[u8]| {
        Key::from_raw_maybe_unbounded(key)
            .map(Key::into_encoded)
            .unwrap_or_default()
    };
    (encode_bound(&start_key), encode_bound(&end_key))
}

/// Scans a bounded key range and requires the returned Regions to form an
/// exact, contiguous cover of that range.
pub(crate) async fn scan_regions(
    pd_client: &dyn PdClient,
    start_key: &[u8],
    end_key: &[u8],
) -> Result<Vec<pdpb::Region>> {
    let encoded_start_key = Key::from_raw(start_key).into_encoded();
    let encoded_end_key = Key::from_raw(end_key).into_encoded();
    let mut regions = Vec::new();
    let mut next_key = encoded_start_key;
    // PD uses an empty Region start key as the negative-infinity sentinel,
    // while a scan request encodes an empty raw start into a non-empty
    // memcomparable key.
    let mut expected_region_start = if start_key.is_empty() {
        Vec::new()
    } else {
        next_key.clone()
    };
    while next_key < encoded_end_key && !next_key.is_empty() {
        let scanned_regions = pd_client
            .scan_regions(
                next_key.clone(),
                encoded_end_key.clone(),
                SCAN_REGION_BATCH_SIZE,
            )
            .await?;
        if scanned_regions.is_empty() {
            break;
        }
        for scanned_region in scanned_regions {
            let region = scanned_region.get_region();
            if region.get_start_key() != expected_region_start.as_slice() {
                return Err(box_err!(
                    "Region {} leaves a gap or overlap in Region scan",
                    region.get_id()
                ));
            }
            let region_end = region.get_end_key();
            if region_end.is_empty() || region_end <= next_key.as_slice() {
                return Err(box_err!(
                    "Region {} does not advance Region scan",
                    region.get_id()
                ));
            }
            next_key = region_end.to_vec();
            expected_region_start.clone_from(&next_key);
            regions.push(scanned_region);
        }
    }
    if !regions.is_empty() && next_key != encoded_end_key {
        return Err(box_err!(
            "Regions do not align with the requested range boundaries"
        ));
    }
    Ok(regions)
}

/// Scans one keyspace into an exact Region tree with a known leader for every
/// Region.
pub(crate) async fn scan_keyspace_regions(
    pd_client: &dyn PdClient,
    keyspace_id: u32,
) -> Result<Vec<(metapb::Region, metapb::Peer)>> {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let scanned_regions = scan_regions(pd_client, &start, &end).await?;
    Ok(scanned_regions
        .into_iter()
        .map(|mut scanned_region| {
            let region = scanned_region.take_region();
            let leader = scanned_region.take_leader();
            (region, leader)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use kvproto::metapb::{Peer, Region};
    use test_pd_client::TestPdClient;

    use super::*;

    #[tokio::test]
    async fn test_scan_keyspace_regions_paginates_pd_requests() {
        let keyspace_id = 42;
        let region_count = SCAN_REGION_BATCH_SIZE + 1;
        let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let mut boundaries = Vec::with_capacity(region_count + 1);
        boundaries.push(Key::from_raw(&start).into_encoded());
        for index in 1..region_count {
            let mut key = start.clone();
            key.extend_from_slice(&(index as u16).to_be_bytes());
            boundaries.push(Key::from_raw(&key).into_encoded());
        }
        boundaries.push(Key::from_raw(&end).into_encoded());

        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        for index in 0..region_count {
            let mut leader = Peer::default();
            leader.set_id(index as u64 + 1);
            leader.set_store_id(1);
            let mut region = Region::default();
            region.set_id(index as u64 + 1);
            region.set_start_key(boundaries[index].clone());
            region.set_end_key(boundaries[index + 1].clone());
            region.mut_peers().push(leader.clone());
            pd_client.add_region(&region);
            pd_client
                .region_heartbeat(
                    1,
                    region,
                    leader,
                    pd_client::RegionStat::default(),
                    None,
                    None,
                )
                .await
                .unwrap();
        }

        let regions = scan_keyspace_regions(&pd_client, keyspace_id)
            .await
            .unwrap();
        assert_eq!(regions.len(), region_count);
        assert_eq!(regions.first().unwrap().0.get_start_key(), boundaries[0]);
        assert_eq!(
            regions.last().unwrap().0.get_end_key(),
            boundaries[region_count]
        );
    }
}
