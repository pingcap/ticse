// Copyright 2023 PingCAP, Inc.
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

use std::{convert::TryFrom, sync::Arc, time::Duration};

use futures::executor::block_on;
use kvproto::pdpb::*;
use pd_client::{PdClient, errors::Error as ClientError};
use test_pd::{PdMocker, Result};
use tikv_util::time::UnixSecs;

use crate::TestPdClient;

/// Wrap `TestPdClient` to a `PdMocker` service to provide gRPC interface.
pub struct Service {
    inner: Arc<TestPdClient>,
}

impl Service {
    pub fn new(inner: Arc<TestPdClient>) -> Self {
        Self { inner }
    }

    pub fn header(&self) -> ResponseHeader {
        let mut header = ResponseHeader::default();
        header.set_cluster_id(self.inner.get_cluster_id().unwrap());
        header
    }
}

fn set_error_header(header: &mut ResponseHeader, e: &ClientError, err_type: ErrorType) {
    let mut err = Error::default();
    err.set_type(err_type);
    err.set_message(format!("{:?}", e));
    header.set_error(err);
}

impl PdMocker for Service {
    fn get_cluster_id(&self) -> u64 {
        self.inner.get_cluster_id().unwrap()
    }

    fn tso(&self, req: &TsoRequest) -> Option<Result<TsoResponse>> {
        let mut resp = TsoResponse::default();
        resp.set_header(self.header());
        match block_on(self.inner.batch_get_tso(req.get_count())) {
            Ok(ts) => {
                resp.mut_timestamp().set_physical(ts.physical() as i64);
                resp.mut_timestamp().set_logical(ts.logical() as i64);
                resp.set_count(req.get_count());
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn bootstrap(&self, req: &BootstrapRequest) -> Option<Result<BootstrapResponse>> {
        let mut resp = BootstrapResponse::default();
        resp.set_header(self.header());
        match self
            .inner
            .bootstrap_cluster(req.get_store().clone(), req.get_region().clone())
        {
            Ok(replication_status) => {
                if let Some(replication_status) = replication_status {
                    resp.set_replication_status(replication_status);
                }
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::AlreadyBootstrapped);
            }
        }
        Some(Ok(resp))
    }

    fn is_bootstrapped(&self, _: &IsBootstrappedRequest) -> Option<Result<IsBootstrappedResponse>> {
        let mut resp = IsBootstrappedResponse::default();
        resp.set_header(self.header());
        match self.inner.is_cluster_bootstrapped() {
            Ok(bootstrapped) => {
                resp.set_bootstrapped(bootstrapped);
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn alloc_id(&self, _: &AllocIdRequest) -> Option<Result<AllocIdResponse>> {
        let mut resp = AllocIdResponse::default();
        resp.set_header(self.header());
        match self.inner.alloc_id() {
            Ok(id) => {
                resp.set_id(id);
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        };
        Some(Ok(resp))
    }

    fn get_store(&self, req: &GetStoreRequest) -> Option<Result<GetStoreResponse>> {
        let mut resp = GetStoreResponse::default();
        resp.set_header(self.header());

        let store_id = req.get_store_id();
        match self.inner.get_store(store_id) {
            Ok(store) => {
                resp.set_store(store);
                if let Some(stats) = self.inner.get_store_stats(store_id) {
                    resp.set_stats(stats);
                }
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn put_store(&self, req: &PutStoreRequest) -> Option<Result<PutStoreResponse>> {
        let mut resp = PutStoreResponse::default();
        resp.set_header(self.header());
        match self.inner.put_store(req.get_store().clone()) {
            Ok(replication_status) => {
                if let Some(replication_status) = replication_status {
                    resp.set_replication_status(replication_status);
                }
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn get_all_stores(&self, req: &GetAllStoresRequest) -> Option<Result<GetAllStoresResponse>> {
        let mut resp = GetAllStoresResponse::default();
        resp.set_header(self.header());
        match self
            .inner
            .get_all_stores(req.get_exclude_tombstone_stores())
        {
            Ok(stores) => {
                resp.set_stores(stores.into());
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn store_heartbeat(
        &self,
        req: &StoreHeartbeatRequest,
    ) -> Option<Result<StoreHeartbeatResponse>> {
        let stats = req.get_stats().clone();
        let report = req
            .has_store_report()
            .then(|| req.get_store_report().clone());
        let sync_status = req
            .has_dr_autosync_status()
            .then(|| req.get_dr_autosync_status().clone());
        let resp = match block_on(self.inner.store_heartbeat(stats, report, sync_status)) {
            Ok(mut resp) => {
                resp.set_header(self.header());
                resp
            }
            Err(e) => {
                let mut resp = StoreHeartbeatResponse::default();
                resp.set_header(self.header());
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
                resp
            }
        };
        Some(Ok(resp))
    }

    fn region_heartbeat(
        &self,
        req: &RegionHeartbeatRequest,
    ) -> Option<Result<RegionHeartbeatResponse>> {
        let mut resp = RegionHeartbeatResponse::default();
        resp.set_header(self.header());

        let region_stat = pd_client::RegionStat {
            down_peers: req.get_down_peers().to_vec(),
            pending_peers: req.get_pending_peers().to_vec(),
            written_bytes: req.get_bytes_written(),
            written_keys: req.get_keys_written(),
            read_bytes: req.get_bytes_read(),
            read_keys: req.get_keys_read(),
            query_stats: req.get_query_stats().clone(),
            approximate_size: req.get_approximate_size(),
            approximate_keys: req.get_approximate_keys(),
            approximate_kv_size: req.get_approximate_kv_size(),
            last_report_ts: UnixSecs::from(req.get_interval().get_start_timestamp()),
            cpu_usage: req.get_cpu_usage(),
            cpu_stats: req.get_cpu_stats().clone(),
            ..Default::default()
        };
        let replication_status = req
            .has_replication_status()
            .then(|| req.get_replication_status().clone());
        let bucket_meta = req.has_bucket_meta().then(|| req.get_bucket_meta().clone());
        match block_on(self.inner.region_heartbeat(
            req.get_term(),
            req.get_region().clone(),
            req.get_leader().clone(),
            region_stat,
            replication_status,
            bucket_meta,
        )) {
            Ok(_) => {
                if let Some(queued) = self
                    .inner
                    .take_region_heartbeat_response(req.get_leader().get_store_id())
                {
                    resp = queued;
                    resp.set_header(self.header());
                }
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn get_region(&self, req: &GetRegionRequest) -> Option<Result<GetRegionResponse>> {
        let mut resp = GetRegionResponse::default();
        resp.set_header(self.header());
        match self.inner.get_region_info(req.get_region_key()) {
            Ok(region_info) => {
                resp.set_region(region_info.region);
                if let Some(leader) = region_info.leader {
                    resp.set_leader(leader);
                }
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::RegionNotFound);
            }
        }
        Some(Ok(resp))
    }

    fn get_region_by_id(&self, req: &GetRegionByIdRequest) -> Option<Result<GetRegionResponse>> {
        let mut resp = GetRegionResponse::default();
        resp.set_header(self.header());
        match block_on(self.inner.get_region_leader_by_id(req.get_region_id())) {
            Ok(Some((region, leader))) => {
                resp.set_region(region);
                if leader.get_store_id() != 0 {
                    resp.set_leader(leader);
                }
            }
            Ok(None) => {
                let e = box_err!("region not found, region_id: {}", req.get_region_id());
                set_error_header(resp.mut_header(), &e, ErrorType::RegionNotFound);
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn ask_split(&self, req: &AskSplitRequest) -> Option<Result<AskSplitResponse>> {
        let resp = match block_on(self.inner.ask_split(req.get_region().clone())) {
            Ok(mut resp) => {
                resp.set_header(self.header());
                resp
            }
            Err(e) => {
                let mut resp = AskSplitResponse::default();
                resp.set_header(self.header());
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
                resp
            }
        };
        Some(Ok(resp))
    }

    fn ask_batch_split(&self, req: &AskBatchSplitRequest) -> Option<Result<AskBatchSplitResponse>> {
        let resp = match block_on(self.inner.ask_batch_split(
            req.get_region().clone(),
            req.get_split_count() as usize,
            req.get_reason(),
        )) {
            Ok(mut resp) => {
                resp.set_header(self.header());
                resp
            }
            Err(e) => {
                let mut resp = AskBatchSplitResponse::default();
                resp.set_header(self.header());
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
                resp
            }
        };
        Some(Ok(resp))
    }

    fn report_batch_split(
        &self,
        req: &ReportBatchSplitRequest,
    ) -> Option<Result<ReportBatchSplitResponse>> {
        let mut resp = ReportBatchSplitResponse::default();
        resp.set_header(self.header());
        match block_on(self.inner.report_batch_split(req.get_regions().to_vec())) {
            Ok(_) => {}
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn get_cluster_config(
        &self,
        _: &GetClusterConfigRequest,
    ) -> Option<Result<GetClusterConfigResponse>> {
        let mut resp = GetClusterConfigResponse::default();
        resp.set_header(self.header());
        match self.inner.get_cluster_config() {
            Ok(cluster) => {
                resp.set_cluster(cluster);
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn scatter_region(&self, req: &ScatterRegionRequest) -> Option<Result<ScatterRegionResponse>> {
        let mut resp = ScatterRegionResponse::default();
        resp.set_header(self.header());
        match self
            .inner
            .scatter_regions_by_id(req.get_regions_id().to_vec())
        {
            Ok(_) => {}
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn get_gc_safe_point(
        &self,
        _: &GetGcSafePointRequest,
    ) -> Option<Result<GetGcSafePointResponse>> {
        let mut resp = GetGcSafePointResponse::default();
        resp.set_header(self.header());
        match block_on(self.inner.get_gc_safe_point()) {
            Ok(gc_safe_point) => {
                resp.set_safe_point(gc_safe_point);
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn update_gc_safe_point(
        &self,
        req: &UpdateGcSafePointRequest,
    ) -> Option<Result<UpdateGcSafePointResponse>> {
        let mut resp = UpdateGcSafePointResponse::default();
        resp.set_header(self.header());
        match self.inner.set_gc_safe_point(req.get_safe_point()) {
            Ok(new_safe_point) => {
                resp.set_new_safe_point(new_safe_point);
            }
            Err(e) => {
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
            }
        }
        Some(Ok(resp))
    }

    fn set_global_gc_barrier(
        &self,
        req: &SetGlobalGcBarrierRequest,
    ) -> Option<Result<SetGlobalGcBarrierResponse>> {
        let mut resp = SetGlobalGcBarrierResponse::default();
        resp.set_header(self.header());
        let ttl = Duration::from_secs(u64::try_from(req.get_ttl_seconds()).unwrap_or_default());
        match block_on(self.inner.set_global_gc_barrier(
            req.get_barrier_id().to_owned(),
            req.get_barrier_ts().into(),
            ttl,
        )) {
            Ok(ts) => {
                let barrier = resp.mut_new_barrier_info();
                barrier.set_barrier_id(req.get_barrier_id().to_owned());
                barrier.set_barrier_ts(ts.into_inner());
                barrier.set_ttl_seconds(req.get_ttl_seconds());
            }
            Err(ClientError::Incompatible) => return None,
            Err(e @ ClientError::ClusterNotBootstrapped(_)) => {
                set_error_header(resp.mut_header(), &e, ErrorType::NotBootstrapped);
            }
            Err(e) => set_error_header(resp.mut_header(), &e, ErrorType::Unknown),
        }
        Some(Ok(resp))
    }

    fn update_service_gc_safe_point(
        &self,
        req: &UpdateServiceGcSafePointRequest,
    ) -> Option<Result<UpdateServiceGcSafePointResponse>> {
        let mut resp = UpdateServiceGcSafePointResponse::default();
        resp.set_header(self.header());
        if !self.inner.is_cluster_bootstrapped().unwrap() {
            let err = ClientError::ClusterNotBootstrapped(resp.get_header().get_cluster_id());
            set_error_header(resp.mut_header(), &err, ErrorType::NotBootstrapped);
            return Some(Ok(resp));
        }
        let service_id = match std::str::from_utf8(req.get_service_id()) {
            Ok(id) => id.to_owned(),
            Err(err) => {
                set_error_header(
                    resp.mut_header(),
                    &tikv_util::box_err!(err),
                    ErrorType::InvalidValue,
                );
                return Some(Ok(resp));
            }
        };
        let ttl = Duration::from_secs(u64::try_from(req.get_ttl()).unwrap_or_default());
        match self
            .inner
            .update_service_gc_safe_point(service_id, req.get_safe_point().into(), ttl)
        {
            Ok(min_safe_point) => resp.set_min_safe_point(min_safe_point),
            Err(ClientError::UnsafeServiceGcSafePoint {
                current_minimal, ..
            }) => resp.set_min_safe_point(current_minimal.into_inner()),
            Err(e) => return Some(Err(e.to_string())),
        }
        let service_id = if req.get_service_id() == b"native_br"
            && self.inner.global_gc_barrier("native_br").is_some()
        {
            b"gc_worker".to_vec()
        } else {
            self.inner
                .get_gc_service_safe_points()
                .into_iter()
                .min_by_key(|point| point.safe_point)
                .map_or_else(
                    || req.get_service_id().to_vec(),
                    |point| point.service.into_bytes(),
                )
        };
        resp.set_service_id(service_id);
        resp.set_ttl(req.get_ttl());
        Some(Ok(resp))
    }

    fn get_operator(&self, req: &GetOperatorRequest) -> Option<Result<GetOperatorResponse>> {
        let resp = match self.inner.get_operator(req.get_region_id()) {
            Ok(mut resp) => {
                resp.set_header(self.header());
                resp
            }
            Err(e) => {
                let mut resp = GetOperatorResponse::default();
                resp.set_header(self.header());
                set_error_header(resp.mut_header(), &e, ErrorType::Unknown);
                resp
            }
        };
        Some(Ok(resp))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_update_service_gc_safe_point_checks_bootstrap_and_reports_minimum_service() {
        let pd = Arc::new(TestPdClient::new(1, false));
        let service = Service::new(pd.clone());
        let mut req = UpdateServiceGcSafePointRequest::default();
        req.set_service_id(b"native_br".to_vec());
        req.set_safe_point(60);
        req.set_ttl(60);

        let resp = service.update_service_gc_safe_point(&req).unwrap().unwrap();
        assert_eq!(
            resp.get_header().get_error().get_type(),
            ErrorType::NotBootstrapped
        );
        assert!(
            pd.get_gc_service_safe_points()
                .iter()
                .all(|point| point.service != "native_br")
        );

        pd.set_bootstrap(true);
        pd.set_gc_safe_point(50).unwrap();

        // On legacy Starter PD (without SetGlobalGCBarrier), legacy native_br updates
        // the legacy service safe point table.
        pd.set_global_gc_barrier_unimplemented(true);
        let resp = service.update_service_gc_safe_point(&req).unwrap().unwrap();
        assert!(!resp.get_header().has_error());
        assert_eq!(resp.get_min_safe_point(), 50);
        assert_eq!(resp.get_service_id(), b"gc_worker");

        req.set_service_id(b"other".to_vec());
        req.set_safe_point(40);
        let resp = service.update_service_gc_safe_point(&req).unwrap().unwrap();
        assert!(!resp.get_header().has_error());
        assert_eq!(resp.get_min_safe_point(), 50);
        assert_eq!(resp.get_service_id(), b"gc_worker");

        // On Nextgen PD, legacy native_br shares admission with the global GC barrier.
        pd.set_global_gc_barrier_unimplemented(false);
        pd.set_tso_window_floor(Some(70));
        req.set_service_id(b"native_br".to_vec());
        req.set_safe_point(60);
        let resp = service.update_service_gc_safe_point(&req).unwrap().unwrap();
        assert!(!resp.get_header().has_error());
        assert_eq!(resp.get_min_safe_point(), 70);
        assert_eq!(resp.get_service_id(), b"gc_worker");
        assert!(pd.global_gc_barrier("native_br").is_none());

        req.set_safe_point(80);
        let resp = service.update_service_gc_safe_point(&req).unwrap().unwrap();
        assert!(!resp.get_header().has_error());
        assert_eq!(resp.get_min_safe_point(), 80);
        assert_eq!(resp.get_service_id(), b"gc_worker");
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, 80);
    }
}
