// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp::Reverse, collections::BinaryHeap, hash::Hasher, marker::PhantomData, mem,
    string::ToString, sync::Arc,
};

use api_version::KvFormat;
use async_trait::async_trait;
use bytes::Bytes;
use kvproto::{
    coprocessor::{KeyRange, Response},
    kvrpcpb::ExecDetailsV2,
};
use mur3::Hasher128;
use protobuf::Message;
use rand::{Rng, rngs::StdRng};
use tidb_query_common::{
    execute_stats::ExecuteStats,
    storage::{
        Range,
        scanner::{RangesScanner, RangesScannerOptions, ScanRescheduleOptions},
    },
};
use tidb_query_datatype::{
    FieldTypeAccessor,
    codec::{
        datum::{
            DURATION_FLAG, Datum, DatumDecoder, INT_FLAG, NIL_FLAG, UINT_FLAG, encode_value,
            split_datum,
        },
        table,
    },
    def::Collation,
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{BatchTableScanExecutor, interface::BatchExecutor};
use tidb_query_expr::BATCH_MAX_SIZE;
use tikv_alloc::trace::TraceEvent;
use tikv_util::{
    metrics::{NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC, ThrottleType},
    quota_limiter::QuotaLimiter,
    time::Instant,
};
use tipb::{
    self, AnalyzeColumnsReq, AnalyzeIndexReq, AnalyzeReq, AnalyzeType, ColumnInfo, TableScan,
};

use super::{cmsketch::CmSketch, fmsketch::FmSketch, histogram::Histogram};
use crate::{
    coprocessor::{
        MEMTRACE_ANALYZE,
        dag::TikvStorage,
        metrics::observe_cop_request_memory,
        remote_dispatcher::{
            RemoteContext, encode_remote_cop_request, encode_remote_cop_request_with_tracker,
            remote_handle_request_with_retry,
        },
        *,
    },
    storage::{Snapshot, Statistics, config::StorageRuntimeConfig, txn::CloudStore},
};

const ANALYZE_VERSION_V1: i32 = 1;
const ANALYZE_VERSION_V2: i32 = 2;

// `AnalyzeContext` is used to handle `AnalyzeReq`
pub struct AnalyzeContext<S: Snapshot, F: KvFormat> {
    req: AnalyzeReq,
    storage: Option<TikvStorage<CloudStore<S>>>,
    ranges: Vec<KeyRange>,
    storage_stats: Statistics,
    quota_limiter: Option<Arc<QuotaLimiter>>,
    _phantom: PhantomData<F>,
    remote_ctx: Option<RemoteContext>,
    remote_req: RemoteRequest,
    remote_exec_details: Option<ExecDetailsV2>,
    is_auto_analyze: bool,
    reschedule: ScanRescheduleOptions,
}

impl<S: Snapshot, F: KvFormat> AnalyzeContext<S, F> {
    // Keep the pre-quota constructor available for downstream callers.
    #[allow(dead_code)]
    pub fn new(
        req: AnalyzeReq,
        ranges: Vec<KeyRange>,
        start_ts: u64,
        snap: S,
        req_ctx: &ReqContext,
        remote_ctx: Option<RemoteContext>,
        remote_req: RemoteRequest,
        storage_runtime_config: StorageRuntimeConfig,
    ) -> Result<Self> {
        Self::new_with_quota(
            req,
            ranges,
            start_ts,
            snap,
            req_ctx,
            None,
            remote_ctx,
            remote_req,
            storage_runtime_config,
        )
    }

    pub fn new_with_quota(
        req: AnalyzeReq,
        ranges: Vec<KeyRange>,
        start_ts: u64,
        snap: S,
        req_ctx: &ReqContext,
        quota_limiter: Option<Arc<QuotaLimiter>>,
        remote_ctx: Option<RemoteContext>,
        mut remote_req: RemoteRequest,
        storage_runtime_config: StorageRuntimeConfig,
    ) -> Result<Self> {
        let remote_ctx = remote_ctx
            .filter(|ctx| ctx.active_worker_addr().is_some())
            .inspect(|_ctx| {
                let mut kv_ranges = Vec::with_capacity(ranges.len());
                for range in &ranges {
                    let kv_range = (
                        Bytes::copy_from_slice(&range.start),
                        Bytes::copy_from_slice(&range.end),
                    );
                    kv_ranges.push(kv_range)
                }
                let (key, snap_bytes) =
                    snap.get_kvengine_snap()
                        .unwrap()
                        .marshal(kv_ranges.as_slice(), false, true);
                let req_body_memory_tracker = remote_req.request_memory_tracker().cloned();
                let (req_body, req_body_memory_charge) =
                    if let Some(request_memory_tracker) = req_body_memory_tracker.as_ref() {
                        let (body, charge) = encode_remote_cop_request_with_tracker(
                            &remote_req.cop_req,
                            &[],
                            &snap_bytes,
                            request_memory_tracker,
                        );
                        (body, Some(charge))
                    } else {
                        (
                            encode_remote_cop_request(&remote_req.cop_req, &[], &snap_bytes),
                            None,
                        )
                    };
                remote_req.key = format!("analyze:{}:{}", key, start_ts);
                remote_req.set_req_body(req_body, req_body_memory_charge);
            });
        let read_reschedule_options = storage_runtime_config.read_reschedule().snapshot();
        let store = CloudStore::new(
            snap,
            start_ts,
            req_ctx.bypass_locks.clone(),
            req_ctx.access_locks.clone(),
            !req_ctx.context.get_not_fill_cache(),
            false,
            storage_runtime_config,
        );
        let is_auto_analyze = req.get_flags() & REQ_FLAG_TIDB_SYSSESSION > 0;
        Ok(Self {
            req,
            storage: Some(TikvStorage::new(store, false)),
            ranges,
            storage_stats: Statistics::default(),
            quota_limiter,
            _phantom: PhantomData,
            remote_ctx,
            remote_req,
            remote_exec_details: None,
            is_auto_analyze,
            reschedule: read_reschedule_options.range_scan(),
        })
    }

    // handle_column is used to process `AnalyzeColumnsReq`
    // it would build a histogram for the primary key(if needed) and
    // collectors for each column value.
    async fn handle_column(builder: &mut SampleBuilder<S, F>) -> Result<Vec<u8>> {
        let (col_res, _) = builder.collect_columns_stats().await?;

        let res_data = {
            let res = col_res.into_proto();
            box_try!(res.write_to_bytes())
        };
        Ok(res_data)
    }

    async fn handle_mixed(builder: &mut SampleBuilder<S, F>) -> Result<Vec<u8>> {
        let (col_res, idx_res) = builder.collect_columns_stats().await?;

        let res_data = {
            let resp = AnalyzeMixedResult::new(
                col_res,
                idx_res.ok_or_else(|| {
                    Error::Other("Mixed analyze type should have index response.".into())
                })?,
            )
            .into_proto();
            box_try!(resp.write_to_bytes())
        };
        Ok(res_data)
    }

    // handle_index is used to handle `AnalyzeIndexReq`,
    // it would build a histogram and count-min sketch of index values.
    async fn handle_index(
        req: AnalyzeIndexReq,
        scanner: &mut RangesScanner<TikvStorage<CloudStore<S>>, F>,
        is_common_handle: bool,
    ) -> Result<Vec<u8>> {
        let mut hist = Histogram::new(req.get_bucket_size() as usize);
        let mut cms = CmSketch::new(
            req.get_cmsketch_depth() as usize,
            req.get_cmsketch_width() as usize,
        );
        let mut fms = FmSketch::new(req.get_sketch_size() as usize);
        let mut topn_heap = BinaryHeap::new();
        // cur_val recording the current value's data and its counts when iterating
        // index's rows. Once we met a new value, the old value will be pushed
        // into the topn_heap to maintain the top-n information.
        let mut cur_val: (u32, Vec<u8>) = (0, vec![]);
        let top_n_size = req.get_top_n_size() as usize;
        let stats_version = if req.has_version() {
            req.get_version()
        } else {
            ANALYZE_VERSION_V1
        };
        while let Some(row) = scanner.next().await? {
            let mut key = row.key();
            if is_common_handle {
                table::check_record_key(key)?;
                key = &key[table::PREFIX_LEN..];
            } else {
                table::check_index_key(key)?;
                key = &key[table::PREFIX_LEN + table::ID_LEN..];
            }
            let mut datums = key;
            let mut data = Vec::with_capacity(key.len());
            for i in 0..req.get_num_columns() as usize {
                if datums.is_empty() {
                    return Err(box_err!(
                        "{}th column is missing in datum buffer: {}",
                        i,
                        log_wrappers::Value::key(key)
                    ));
                }
                let (column, remaining) = split_datum(datums, false)?;
                datums = remaining;
                data.extend_from_slice(column);
                if let Some(cms) = cms.as_mut() {
                    cms.insert(&data);
                }
            }
            fms.insert(&data);
            if stats_version == ANALYZE_VERSION_V2 {
                hist.append(&data, true);
                if cur_val.1 == data {
                    cur_val.0 += 1;
                } else {
                    if cur_val.0 > 0 {
                        topn_heap.push(Reverse(cur_val));
                    }
                    if topn_heap.len() > top_n_size {
                        topn_heap.pop();
                    }
                    cur_val = (1, data);
                }
            } else {
                hist.append(&data, false);
            }
        }

        if stats_version == ANALYZE_VERSION_V2 {
            if cur_val.0 > 0 {
                topn_heap.push(Reverse(cur_val));
                if topn_heap.len() > top_n_size {
                    topn_heap.pop();
                }
            }
            if let Some(c) = cms.as_mut() {
                for heap_item in topn_heap {
                    c.sub(&(heap_item.0).1, (heap_item.0).0);
                    c.push_to_top_n((heap_item.0).1, (heap_item.0).0 as u64);
                }
            }
        }

        let res = AnalyzeIndexResult::new(hist, cms, Some(fms)).into_proto();
        let dt = box_try!(res.write_to_bytes());
        Ok(dt)
    }

    async fn local_full_sampling_result(&mut self) -> Result<AnalyzeSamplingResult> {
        let col_req = self.req.take_col_req();
        let storage = self.storage.take().unwrap();
        let ranges = std::mem::take(&mut self.ranges);
        let mut builder = RowSampleBuilder::<_, F>::new(
            col_req,
            storage,
            ranges,
            self.quota_limiter.clone(),
            self.is_auto_analyze,
            self.reschedule,
        )?;

        let result = builder.collect_column_stats().await;
        builder.data.collect_storage_stats(&mut self.storage_stats);
        result
    }

    pub async fn local_handle_request(&mut self) -> Result<Vec<u8>> {
        match self.req.get_tp() {
            AnalyzeType::TypeIndex | AnalyzeType::TypeCommonHandle => {
                let req = self.req.take_idx_req();
                let ranges = std::mem::take(&mut self.ranges);
                table::check_table_ranges::<F>(&ranges)?;
                let mut scanner = RangesScanner::new(RangesScannerOptions {
                    storage: self.storage.take().unwrap(),
                    ranges: ranges
                        .into_iter()
                        .map(|r| Range::from_pb_range(r, false))
                        .collect(),
                    scan_backward_in_range: false,
                    is_key_only: true,
                    load_commit_ts: false,
                    reschedule: self.reschedule,
                });
                let res = AnalyzeContext::<_, F>::handle_index(
                    req,
                    &mut scanner,
                    self.req.get_tp() == AnalyzeType::TypeCommonHandle,
                )
                .await;
                scanner.collect_storage_stats(&mut self.storage_stats);
                res
            }

            AnalyzeType::TypeColumn => {
                let col_req = self.req.take_col_req();
                let storage = self.storage.take().unwrap();
                let ranges = std::mem::take(&mut self.ranges);
                let mut builder =
                    SampleBuilder::new(col_req, None, storage, ranges, self.reschedule)?;
                let res = AnalyzeContext::<_, F>::handle_column(&mut builder).await;
                builder.data.collect_storage_stats(&mut self.storage_stats);
                res
            }

            // Type mixed is analyze common handle and columns by scan table rows once.
            AnalyzeType::TypeMixed => {
                let col_req = self.req.take_col_req();
                let idx_req = self.req.take_idx_req();
                let storage = self.storage.take().unwrap();
                let ranges = std::mem::take(&mut self.ranges);
                let mut builder = SampleBuilder::<_, F>::new(
                    col_req,
                    Some(idx_req),
                    storage,
                    ranges,
                    self.reschedule,
                )?;
                let res = AnalyzeContext::handle_mixed(&mut builder).await;
                builder.data.collect_storage_stats(&mut self.storage_stats);
                res
            }

            AnalyzeType::TypeFullSampling => {
                let result = self.local_full_sampling_result().await?;
                Box::new(result).into_data()
            }

            AnalyzeType::TypeSampleIndex => Err(Error::Other(
                "Analyze of this kind not implemented".to_string(),
            )),
        }
    }
}

#[async_trait]
impl<S: Snapshot, F: KvFormat> RequestHandler for AnalyzeContext<S, F> {
    async fn handle_request(&mut self) -> Result<HandlerOutput> {
        let start_time = Instant::now_coarse();
        let active = self
            .remote_ctx
            .as_ref()
            .and_then(|ctx| ctx.active_worker_addr().map(|url| (ctx, url)));
        let is_remote = active.is_some();
        let remote_tag = active
            .as_ref()
            .map(|(_, url)| format!(" url [{}] [{}]", url, self.remote_req.key))
            .unwrap_or_default();
        let tag = format!("is remote {}{}", is_remote, remote_tag);
        let ret = if let Some((remote_ctx, _)) = active {
            remote_handle_request_with_retry("analyze", &tag, remote_ctx, &self.remote_req).await
            // Do not fallback to local if remote analyze failed. Or else it may
            // cause server overloaded.
        } else {
            self.local_handle_request().await.map(|data| {
                let mut resp = Response::default();
                resp.set_data(data);
                super::super::remote_dispatcher::TrackedRemoteResponse {
                    response: resp,
                    body_memory_charge: None,
                }
            })
        };
        match ret {
            Ok(mut remote_response) => {
                let mut resp = remote_response.response;
                info!(
                    "analyze response data size {}, takes {:?}, {}",
                    resp.data.len(),
                    start_time.saturating_elapsed(),
                    tag,
                );
                if is_remote {
                    self.remote_exec_details = resp.exec_details_v2.take();
                }
                let output = if let Some(request_memory_tracker) =
                    self.remote_req.request_memory_tracker()
                {
                    HandlerOutput::ready_with_trace_for_cop_request(
                        resp,
                        &MEMTRACE_ANALYZE,
                        request_memory_tracker,
                    )
                } else {
                    HandlerOutput::ready_with_trace(resp, &MEMTRACE_ANALYZE)
                };
                drop(remote_response.body_memory_charge.take());
                if let Some(request_memory_tracker) = self.remote_req.request_memory_tracker() {
                    observe_cop_request_memory(request_memory_tracker);
                }
                Ok(output)
            }
            Err(Error::Other(e)) => {
                error!("analyze other failed, {} error {}", tag, e,);
                let mut resp = Response::default();
                resp.set_other_error(e);
                let output = if let Some(request_memory_tracker) =
                    self.remote_req.request_memory_tracker()
                {
                    HandlerOutput::ready_with_trace_for_cop_request(
                        resp,
                        &MEMTRACE_ANALYZE,
                        request_memory_tracker,
                    )
                } else {
                    HandlerOutput::ready_with_trace(resp, &MEMTRACE_ANALYZE)
                };
                if let Some(request_memory_tracker) = self.remote_req.request_memory_tracker() {
                    observe_cop_request_memory(request_memory_tracker);
                }
                Ok(output)
            }
            Err(e) => {
                error!("analyze failed, {} error {:?}", tag, e,);
                if let Some(request_memory_tracker) = self.remote_req.request_memory_tracker() {
                    observe_cop_request_memory(request_memory_tracker);
                }
                Err(e)
            }
        }
    }

    async fn handle_request_for_batch(&mut self) -> Result<HandlerOutput> {
        // Only local full sampling yields an in-memory collector the batch can
        // merge. With an active remote worker the result arrives serialized,
        // so it takes the unary path unchanged.
        if self.req.get_tp() != AnalyzeType::TypeFullSampling
            || self
                .remote_ctx
                .as_ref()
                .and_then(RemoteContext::active_worker_addr)
                .is_some()
        {
            return self.handle_request().await;
        }
        self.local_full_sampling_result().await.map(|result| {
            HandlerOutput::mergeable_with_trace(
                Response::default(),
                Box::new(result),
                &MEMTRACE_ANALYZE,
            )
        })
    }

    fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
        if let Some(exec_details_v2) = self.remote_exec_details.take() {
            if let Some(scan_detail_v2) = exec_details_v2.scan_detail_v2.as_ref() {
                dest.processed_size += scan_detail_v2.processed_versions_size as usize;
                dest.write.processed_keys += scan_detail_v2.processed_versions as usize;
                // TODO: we treat arbitrary versions as write, this is not totally accurate,
                // but it should be enough here.
                dest.write.next += scan_detail_v2.total_versions as usize;
                dest.total_size += scan_detail_v2.total_versions_size as usize;
            }
            return;
        }
        dest.add(&self.storage_stats);
        self.storage_stats = Statistics::default();
    }
}

struct RowSampleBuilder<S: Snapshot, F: KvFormat> {
    data: BatchTableScanExecutor<TikvStorage<CloudStore<S>>, F>,

    max_sample_size: usize,
    max_fm_sketch_size: usize,
    sample_rate: f64,
    ndv_rate: Option<f64>,
    columns_info: Vec<tipb::ColumnInfo>,
    column_groups: Vec<tipb::AnalyzeColumnGroup>,
    quota_limiter: Option<Arc<QuotaLimiter>>,
    is_auto_analyze: bool,
}

impl<S: Snapshot, F: KvFormat> RowSampleBuilder<S, F> {
    fn new(
        mut req: AnalyzeColumnsReq,
        storage: TikvStorage<CloudStore<S>>,
        ranges: Vec<KeyRange>,
        quota_limiter: Option<Arc<QuotaLimiter>>,
        is_auto_analyze: bool,
        reschedule: ScanRescheduleOptions,
    ) -> Result<Self> {
        let columns_info: Vec<_> = req.take_columns_info().into();
        if columns_info.is_empty() {
            return Err(box_err!("empty columns_info"));
        }
        let common_handle_ids = req.take_primary_column_ids();
        // TiDB sends a rate in (0, 1].
        debug_assert!(
            !req.has_ndv_rate() || (req.get_ndv_rate() > 0.0 && req.get_ndv_rate() <= 1.0)
        );
        // A rate of 1 selects every row, so it is the same as no rate.
        let ndv_rate = if req.has_ndv_rate() && req.get_ndv_rate() < 1.0 {
            Some(req.get_ndv_rate())
        } else {
            None
        };
        let snap = storage.get_kvengine_snap();
        let table_scan = new_table_scan(
            columns_info.clone(),
            common_handle_ids.clone(),
            req.take_primary_prefix_column_ids(),
        );
        let mut table_scanner = BatchTableScanExecutor::new(
            storage,
            Arc::new(EvalConfig::default()),
            table_scan,
            ranges,
            snap,
            None,
            true,
            reschedule,
        )?;
        if let Some(rate) = ndv_rate {
            table_scanner.sample_rows(rate);
        }
        Ok(Self {
            data: table_scanner,
            max_sample_size: req.get_sample_size() as usize,
            max_fm_sketch_size: req.get_sketch_size() as usize,
            sample_rate: req.get_sample_rate(),
            ndv_rate,
            columns_info,
            column_groups: req.take_column_groups().into(),
            quota_limiter,
            is_auto_analyze,
        })
    }

    fn new_collector(&mut self) -> Box<dyn RowSampleCollector> {
        let col_and_group_len = self.columns_info.len() + self.column_groups.len();
        let mut collector: Box<dyn RowSampleCollector> = if self.max_sample_size > 0 {
            Box::new(ReservoirRowSampleCollector::new(
                self.max_sample_size,
                self.max_fm_sketch_size,
                col_and_group_len,
            ))
        } else {
            // The histogram is sampled from the rows kept for NDV, so the
            // total chance of a row is the product of the two rates:
            //     ndv_rate * (sample_rate / ndv_rate) = sample_rate
            // TiDB sends `sample_rate <= ndv_rate`.
            let histogram_rate = self.sample_rate / self.ndv_rate.unwrap_or(1.0);
            Box::new(BernoulliRowSampleCollector::new(
                histogram_rate,
                self.max_fm_sketch_size,
                col_and_group_len,
            ))
        };
        if self.ndv_rate.is_some() {
            let base = collector.mut_base();
            for sketch in &mut base.fm_sketches {
                sketch.track_duplicates();
            }
            // `Some` makes the response a sampled one: it sends the count of
            // selected rows also when that count is 0.
            base.ndv_sample_count = Some(0);
        }
        collector
    }

    async fn collect_column_stats(&mut self) -> Result<AnalyzeSamplingResult> {
        use tidb_query_datatype::{codec::collation::Collator, match_template_collator};

        let mut is_drained = false;
        let mut collector = self.new_collector();
        let mut ctx = EvalContext::default();
        let mut exec_stats = ExecuteStats::new(0);
        while !is_drained {
            let quota_limiter = self.quota_limiter.clone();
            let mut quota_sample = quota_limiter
                .as_ref()
                .map(|limiter| limiter.new_sample(!self.is_auto_analyze));
            let quota_active = quota_sample.is_some();
            let mut read_size: usize = 0;
            {
                let result = if let Some(sample) = quota_sample.as_mut() {
                    let (duration, result) = sample
                        .observe_cpu_async(self.data.next_batch(BATCH_MAX_SIZE))
                        .await;
                    sample.add_cpu_time(duration);
                    result
                } else {
                    self.data.next_batch(BATCH_MAX_SIZE).await
                };
                let _guard = quota_sample.as_mut().map(|sample| sample.observe_cpu());
                is_drained = result.is_drained?.stop();
                self.data.collect_exec_stats(&mut exec_stats);
                let base = collector.mut_base();
                base.count += exec_stats.scanned_rows_per_range.iter().sum::<usize>() as u64;
                exec_stats.clear();
                if let Some(count) = &mut base.ndv_sample_count {
                    // A sampled batch has only the rows selected for NDV.
                    *count += result.logical_rows.len() as u64;
                }

                let columns_slice = result.physical_columns.as_slice();
                let mut column_vals: Vec<Vec<u8>> = vec![vec![]; self.columns_info.len()];
                let mut collation_key_vals: Vec<Vec<u8>> = vec![vec![]; self.columns_info.len()];
                for logical_row in &result.logical_rows {
                    for i in 0..self.columns_info.len() {
                        column_vals[i].clear();
                        collation_key_vals[i].clear();
                        columns_slice[i].encode(
                            *logical_row,
                            &self.columns_info[i],
                            &mut ctx,
                            &mut column_vals[i],
                        )?;
                        if self.columns_info[i].as_accessor().is_string_like() {
                            match_template_collator! {
                                TT, match self.columns_info[i].as_accessor().collation()? {
                                    Collation::TT => {
                                        let mut mut_val = &column_vals[i][..];
                                        let decoded_val = table::decode_col_value(&mut mut_val, &mut ctx, &self.columns_info[i])?;
                                        if decoded_val == Datum::Null {
                                            collation_key_vals[i].clone_from(&column_vals[i]);
                                        } else {
                                            // Only if the `decoded_val` is Datum::Null, `decoded_val` is a Ok(None).
                                            // So it is safe the unwrap the Ok value.
                                            TT::write_sort_key(&mut collation_key_vals[i], &decoded_val.as_string()?.unwrap())?;
                                        }
                                    }
                                }
                            };
                        }
                        if quota_active {
                            read_size += column_vals[i].len();
                        }
                    }
                    collector.collect_column_group(
                        &column_vals,
                        &collation_key_vals,
                        &self.columns_info,
                        &self.column_groups,
                    );
                    collector.collect_column(&column_vals, &collation_key_vals, &self.columns_info);
                }
            }

            if let (Some(quota_limiter), Some(mut sample)) = (quota_limiter, quota_sample) {
                sample.add_read_bytes(read_size);
                // Preserve the legacy foreground/background quota classification.
                let quota_delay = quota_limiter
                    .consume_sample(sample, !self.is_auto_analyze)
                    .await;
                if !quota_delay.is_zero() {
                    NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC
                        .get(ThrottleType::analyze_full_sampling)
                        .inc_by(quota_delay.as_micros() as u64);
                }
            }
        }
        for i in 0..self.column_groups.len() {
            let offsets = self.column_groups[i].get_column_offsets();
            if offsets.len() != 1 {
                continue;
            }
            // For the single-column group, its fm_sketch is the same as that of the
            // corresponding column. Hence, we don't maintain its fm_sketch in
            // collect_column_group. We just copy the corresponding column's fm_sketch after
            // iterating all rows. Also, we can directly copy total_size and null_count.
            let col_pos = offsets[0] as usize;
            let col_group_pos = self.columns_info.len() + i;
            collector.mut_base().fm_sketches[col_group_pos] =
                collector.mut_base().fm_sketches[col_pos].clone();
            collector.mut_base().null_count[col_group_pos] =
                collector.mut_base().null_count[col_pos];
            collector.mut_base().total_sizes[col_group_pos] =
                collector.mut_base().total_sizes[col_pos];
        }
        Ok(AnalyzeSamplingResult::new(collector))
    }
}

trait RowSampleCollector: Any + Send {
    fn mut_base(&mut self) -> &mut BaseRowSampleCollector;
    /// Merges `other`, which must have the same concrete type and the same
    /// column and group layout (the `MergeableResult::merge` contract).
    /// Counts, sizes, and sketches are order-independent; only the order of
    /// the retained samples, and their choice on equal reservoir weights, may
    /// vary with merge order.
    fn merge_collector(&mut self, other: Box<dyn RowSampleCollector>);
    fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    );
    fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    );
    fn sampling(&mut self, data: &[Vec<u8>]);
    fn to_proto(&mut self) -> tipb::RowSampleCollector;
    #[cfg(test)]
    fn get_reported_memory_usage(&mut self) -> usize {
        self.mut_base().reported_memory_usage
    }
    #[cfg(test)]
    fn get_memory_usage(&mut self) -> usize {
        self.mut_base().memory_usage
    }
}

#[derive(Clone)]
struct BaseRowSampleCollector {
    null_count: Vec<i64>,
    count: u64,
    fm_sketches: Vec<FmSketch>,
    ndv_sample_count: Option<u64>,
    rng: StdRng,
    total_sizes: Vec<i64>,
    memory_usage: usize,
    reported_memory_usage: usize,
}

impl Default for BaseRowSampleCollector {
    fn default() -> Self {
        BaseRowSampleCollector {
            null_count: vec![],
            count: 0,
            fm_sketches: vec![],
            ndv_sample_count: None,
            rng: StdRng::from_entropy(),
            total_sizes: vec![],
            memory_usage: 0,
            reported_memory_usage: 0,
        }
    }
}

fn row_sample_memory_usage(row: &[Vec<u8>]) -> usize {
    row.iter().map(Vec::capacity).sum()
}

impl BaseRowSampleCollector {
    fn new(max_fm_sketch_size: usize, col_and_group_len: usize) -> BaseRowSampleCollector {
        BaseRowSampleCollector {
            null_count: vec![0; col_and_group_len],
            count: 0,
            fm_sketches: vec![FmSketch::new(max_fm_sketch_size); col_and_group_len],
            ndv_sample_count: None,
            rng: StdRng::from_entropy(),
            total_sizes: vec![0; col_and_group_len],
            memory_usage: 0,
            reported_memory_usage: 0,
        }
    }

    fn merge_from(&mut self, other: &mut BaseRowSampleCollector) {
        // One request gives every task the same column and group layout, so
        // the lengths match; a mismatch would silently truncate the zips.
        debug_assert_eq!(self.null_count.len(), other.null_count.len());
        debug_assert_eq!(self.total_sizes.len(), other.total_sizes.len());
        debug_assert_eq!(self.fm_sketches.len(), other.fm_sketches.len());
        self.count += other.count;
        if let Some(count) = &mut self.ndv_sample_count {
            *count += other
                .ndv_sample_count
                .expect("collectors of one request should have the same NDV sampling mode");
        }
        for (dst, src) in self.null_count.iter_mut().zip(&other.null_count) {
            *dst += src;
        }
        for (dst, src) in self.total_sizes.iter_mut().zip(&other.total_sizes) {
            *dst += src;
        }
        for (sketch, other_sketch) in self.fm_sketches.iter_mut().zip(&other.fm_sketches) {
            sketch.merge(other_sketch);
        }
    }

    pub fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    ) {
        let col_len = columns_val.len();
        for i in 0..column_groups.len() {
            let offsets = column_groups[i].get_column_offsets();
            if offsets.len() == 1 {
                // For the single-column group, its fm_sketch is the same as that of the
                // corresponding column. Hence, we don't need to maintain its
                // fm_sketch. We just copy the corresponding column's fm_sketch after iterating
                // all rows. Also, we can directly copy total_size and null_count.
                continue;
            }
            // We don't maintain the null count information for the multi-column group.
            for j in offsets {
                if columns_val[*j as usize][0] == NIL_FLAG {
                    continue;
                }
                self.total_sizes[col_len + i] += columns_val[*j as usize].len() as i64 - 1
            }
            let mut hasher = Hasher128::with_seed(0);
            for j in offsets {
                if columns_info[*j as usize].as_accessor().is_string_like() {
                    hasher.write(&collation_keys_val[*j as usize]);
                } else {
                    hasher.write(&columns_val[*j as usize]);
                }
            }
            self.fm_sketches[col_len + i].insert_hash_value(hasher.finish());
        }
    }

    pub fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    ) {
        for i in 0..columns_val.len() {
            if columns_val[i][0] == NIL_FLAG {
                self.null_count[i] += 1;
                continue;
            }
            if columns_info[i].as_accessor().is_string_like() {
                self.fm_sketches[i].insert(&collation_keys_val[i]);
            } else {
                self.fm_sketches[i].insert(&columns_val[i]);
            }
            self.total_sizes[i] += columns_val[i].len() as i64 - 1;
        }
    }

    pub fn fill_proto(&mut self, proto_collector: &mut tipb::RowSampleCollector) {
        proto_collector.set_count(self.count as i64);
        if let Some(count) = self.ndv_sample_count {
            proto_collector.set_ndv_sample_count(count as i64);
        }
        // Scale only the response, after any batch merge. TiDB can keep adding
        // these population estimates through its existing merge path.
        //     estimate = value * (visible rows / selected rows)
        // Without selected rows the values are 0. The product is widened so
        // that it cannot overflow.
        let scale = |value: i64| match self.ndv_sample_count {
            Some(samples) if samples > 0 => {
                ((value as u128 * self.count as u128 + samples as u128 / 2) / samples as u128)
                    as i64
            }
            _ => value,
        };
        proto_collector.set_null_counts(self.null_count.iter().copied().map(scale).collect());
        proto_collector.set_total_size(self.total_sizes.iter().copied().map(scale).collect());
        let pb_fm_sketches = mem::take(&mut self.fm_sketches)
            .into_iter()
            .map(|fm_sketch| fm_sketch.into_proto())
            .collect();
        proto_collector.set_fm_sketch(pb_fm_sketches);
    }

    fn release_reported_memory_usage(&mut self) {
        self.memory_usage = 0;
        self.report_memory_usage(true);
    }

    fn report_memory_usage(&mut self, on_finish: bool) {
        let diff = self.memory_usage as isize - self.reported_memory_usage as isize;
        if on_finish || diff.abs() > 1024 * 1024 {
            let event = if diff >= 0 {
                TraceEvent::Add(diff as usize)
            } else {
                TraceEvent::Sub(-diff as usize)
            };
            MEMTRACE_ANALYZE.trace(event);
            self.reported_memory_usage = self.memory_usage;
        }
    }
}

#[derive(Clone)]
struct BernoulliRowSampleCollector {
    base: BaseRowSampleCollector,
    samples: Vec<Vec<Vec<u8>>>,
    sample_rate: f64,
}

impl BernoulliRowSampleCollector {
    fn new(
        sample_rate: f64,
        max_fm_sketch_size: usize,
        col_and_group_len: usize,
    ) -> BernoulliRowSampleCollector {
        BernoulliRowSampleCollector {
            base: BaseRowSampleCollector::new(max_fm_sketch_size, col_and_group_len),
            samples: Vec::new(),
            sample_rate,
        }
    }

    fn samples_memory_usage(&self) -> usize {
        self.samples
            .iter()
            .map(|row| row_sample_memory_usage(row))
            .sum()
    }
}

impl Default for BernoulliRowSampleCollector {
    fn default() -> Self {
        BernoulliRowSampleCollector {
            base: Default::default(),
            samples: Vec::new(),
            sample_rate: 0.0,
        }
    }
}

impl RowSampleCollector for BernoulliRowSampleCollector {
    fn mut_base(&mut self) -> &mut BaseRowSampleCollector {
        &mut self.base
    }

    fn merge_collector(&mut self, other: Box<dyn RowSampleCollector>) {
        // `new_collector` picks the concrete type from the request, and all
        // tasks of one request share it, so the downcast cannot fail.
        let mut other = (other as Box<dyn Any>)
            .downcast::<BernoulliRowSampleCollector>()
            .unwrap();
        let sample_memory_usage = other.samples_memory_usage();
        self.samples.append(&mut other.samples);
        self.base.memory_usage += sample_memory_usage;
        // Report the destination's growth before releasing the source's charge
        // so `MEMTRACE_ANALYZE` never dips below the bytes actually held.
        self.base.report_memory_usage(true);

        other.base.release_reported_memory_usage();
        self.base.merge_from(&mut other.base);
    }

    fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    ) {
        self.base.collect_column_group(
            columns_val,
            collation_keys_val,
            columns_info,
            column_groups,
        );
    }
    fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    ) {
        self.base
            .collect_column(columns_val, collation_keys_val, columns_info);
        self.sampling(columns_val);
    }
    fn sampling(&mut self, data: &[Vec<u8>]) {
        let cur_rng = self.base.rng.gen_range(0.0..1.0);
        if cur_rng >= self.sample_rate {
            return;
        }
        let sample = data.to_vec();
        self.base.memory_usage += sample.iter().map(|x| x.capacity()).sum::<usize>();
        self.base.report_memory_usage(false);
        self.samples.push(sample);
    }
    fn to_proto(&mut self) -> tipb::RowSampleCollector {
        self.base.release_reported_memory_usage();
        let mut s = tipb::RowSampleCollector::default();
        let samples = mem::take(&mut self.samples)
            .into_iter()
            .map(|row| {
                let mut pb_sample = tipb::RowSample::default();
                pb_sample.set_row(row.into());
                pb_sample
            })
            .collect();
        s.set_samples(samples);
        self.base.fill_proto(&mut s);
        s
    }
}

#[derive(Clone, Default)]
struct ReservoirRowSampleCollector {
    base: BaseRowSampleCollector,
    samples: BinaryHeap<Reverse<(i64, Vec<Vec<u8>>)>>,
    max_sample_size: usize,
}

impl ReservoirRowSampleCollector {
    fn new(
        max_sample_size: usize,
        max_fm_sketch_size: usize,
        col_and_group_len: usize,
    ) -> ReservoirRowSampleCollector {
        ReservoirRowSampleCollector {
            base: BaseRowSampleCollector::new(max_fm_sketch_size, col_and_group_len),
            samples: BinaryHeap::new(),
            max_sample_size,
        }
    }

    fn should_keep_weight(&self, weight: i64) -> bool {
        // `new_collector` never builds a zero-capacity reservoir, but tests
        // construct one directly; on an empty heap `peek()` would be `None`.
        if self.max_sample_size == 0 {
            return false;
        }
        self.samples.len() < self.max_sample_size || self.samples.peek().unwrap().0.0 < weight
    }

    fn push_weighted_sample(&mut self, weight: i64, sample: Vec<Vec<u8>>) {
        if self.samples.len() >= self.max_sample_size {
            let (_, evicted) = self.samples.pop().unwrap().0;
            self.base.memory_usage -= row_sample_memory_usage(&evicted);
        }
        self.base.memory_usage += row_sample_memory_usage(&sample);
        self.samples.push(Reverse((weight, sample)));
    }
}

impl RowSampleCollector for ReservoirRowSampleCollector {
    fn mut_base(&mut self) -> &mut BaseRowSampleCollector {
        &mut self.base
    }

    fn merge_collector(&mut self, other: Box<dyn RowSampleCollector>) {
        // `new_collector` picks the concrete type from the request, and all
        // tasks of one request share it, so the downcast cannot fail.
        let mut other = (other as Box<dyn Any>)
            .downcast::<ReservoirRowSampleCollector>()
            .unwrap();
        for Reverse((weight, sample)) in mem::take(&mut other.samples) {
            if self.should_keep_weight(weight) {
                self.push_weighted_sample(weight, sample);
            }
        }
        // Report the destination's growth before releasing the source's charge
        // so `MEMTRACE_ANALYZE` never dips below the bytes actually held.
        self.base.report_memory_usage(true);

        other.base.release_reported_memory_usage();
        self.base.merge_from(&mut other.base);
    }

    fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    ) {
        self.base.collect_column_group(
            columns_val,
            collation_keys_val,
            columns_info,
            column_groups,
        );
    }

    fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    ) {
        self.base
            .collect_column(columns_val, collation_keys_val, columns_info);
        self.sampling(columns_val);
    }

    fn sampling(&mut self, data: &[Vec<u8>]) {
        // Tolerate the abnormal zero-capacity request without drawing a
        // weight; `should_keep_weight` would reject it anyway.
        if self.max_sample_size == 0 {
            return;
        }
        let cur_rng = self.base.rng.gen_range(0..i64::MAX);
        if self.should_keep_weight(cur_rng) {
            self.push_weighted_sample(cur_rng, data.to_vec());
            self.base.report_memory_usage(false);
        }
    }

    fn to_proto(&mut self) -> tipb::RowSampleCollector {
        self.base.release_reported_memory_usage();
        let mut s = tipb::RowSampleCollector::default();
        let samples = mem::take(&mut self.samples)
            .into_iter()
            .map(|r_tuple| {
                let mut pb_sample = tipb::RowSample::default();
                pb_sample.set_row(r_tuple.0.1.into());
                pb_sample.set_weight(r_tuple.0.0);
                pb_sample
            })
            .collect();
        s.set_samples(samples);
        self.base.fill_proto(&mut s);
        s
    }
}

impl Drop for BaseRowSampleCollector {
    fn drop(&mut self) {
        self.release_reported_memory_usage();
    }
}

struct SampleBuilder<S: Snapshot, F: KvFormat> {
    data: BatchTableScanExecutor<TikvStorage<CloudStore<S>>, F>,

    max_bucket_size: usize,
    max_sample_size: usize,
    max_fm_sketch_size: usize,
    cm_sketch_depth: usize,
    cm_sketch_width: usize,
    stats_version: i32,
    top_n_size: usize,
    columns_info: Vec<tipb::ColumnInfo>,
    analyze_common_handle: bool,
    common_handle_col_ids: Vec<i64>,
}

/// `SampleBuilder` is used to analyze columns. It collects sample from
/// the result set using Reservoir Sampling algorithm, estimates NDVs
/// using FM Sketch during the collecting process, and builds count-min sketch.
impl<S: Snapshot, F: KvFormat> SampleBuilder<S, F> {
    fn new(
        mut req: AnalyzeColumnsReq,
        common_handle_req: Option<tipb::AnalyzeIndexReq>,
        storage: TikvStorage<CloudStore<S>>,
        ranges: Vec<KeyRange>,
        reschedule: ScanRescheduleOptions,
    ) -> Result<Self> {
        let columns_info: Vec<_> = req.take_columns_info().into();
        if columns_info.is_empty() {
            return Err(box_err!("empty columns_info"));
        }
        let common_handle_ids = req.take_primary_column_ids();
        let snap = storage.get_kvengine_snap();
        let table_scan = new_table_scan(
            columns_info.clone(),
            common_handle_ids.clone(),
            req.take_primary_prefix_column_ids(),
        );
        let table_scanner = BatchTableScanExecutor::new(
            storage,
            Arc::new(EvalConfig::default()),
            table_scan,
            ranges,
            snap,
            None,
            true,
            reschedule,
        )?;
        Ok(Self {
            data: table_scanner,
            max_bucket_size: req.get_bucket_size() as usize,
            max_fm_sketch_size: req.get_sketch_size() as usize,
            max_sample_size: req.get_sample_size() as usize,
            cm_sketch_depth: req.get_cmsketch_depth() as usize,
            cm_sketch_width: req.get_cmsketch_width() as usize,
            stats_version: common_handle_req.as_ref().map_or_else(
                || ANALYZE_VERSION_V1,
                |req| match req.has_version() {
                    true => req.get_version(),
                    _ => ANALYZE_VERSION_V1,
                },
            ),
            top_n_size: common_handle_req
                .as_ref()
                .map_or_else(|| 0_usize, |req| req.get_top_n_size() as usize),
            common_handle_col_ids: common_handle_ids,
            columns_info,
            analyze_common_handle: common_handle_req.is_some(),
        })
    }

    // `collect_columns_stats` returns the sample collectors which contain total
    // count, null count, distinct values count and count-min sketch. And it
    // also returns the statistic builder for PK which contains the histogram.
    // When PK is common handle, it returns index stats for PK.
    // See https://en.wikipedia.org/wiki/Reservoir_sampling
    async fn collect_columns_stats(
        &mut self,
    ) -> Result<(AnalyzeColumnsResult, Option<AnalyzeIndexResult>)> {
        use tidb_query_datatype::{codec::collation::Collator, match_template_collator};
        let columns_without_handle_len =
            self.columns_info.len() - self.columns_info[0].get_pk_handle() as usize;

        // The number of columns need to be sampled is `columns_without_handle_len`.
        // It equals to `columns_info.len()` if the first column doesn't contain a
        // handle. Otherwise, it equals to `columns_info.len() - 1`.
        let mut pk_builder = Histogram::new(self.max_bucket_size);
        let mut collectors = vec![
            SampleCollector::new(
                self.max_sample_size,
                self.max_fm_sketch_size,
                self.cm_sketch_depth,
                self.cm_sketch_width,
            );
            columns_without_handle_len
        ];
        let mut is_drained = false;
        let mut common_handle_hist = Histogram::new(self.max_bucket_size);
        let mut common_handle_cms = CmSketch::new(self.cm_sketch_depth, self.cm_sketch_width);
        let mut common_handle_fms = FmSketch::new(self.max_fm_sketch_size);
        let mut ctx = EvalContext::default();
        while !is_drained {
            let result = self.data.next_batch(BATCH_MAX_SIZE).await;
            is_drained = result.is_drained?.stop();

            let mut columns_slice = result.physical_columns.as_slice();
            let mut columns_info = &self.columns_info[..];
            if columns_without_handle_len + 1 == columns_slice.len() {
                for logical_row in &result.logical_rows {
                    let mut data = vec![];
                    columns_slice[0].encode(*logical_row, &columns_info[0], &mut ctx, &mut data)?;
                    pk_builder.append(&data, false);
                }
                columns_slice = &columns_slice[1..];
                columns_info = &columns_info[1..];
            }

            if self.analyze_common_handle {
                // cur_val recording the current value's data and its counts when iterating
                // index's rows. Once we met a new value, the old value will be pushed into the
                // topn_heap to maintain the top-n information.
                let mut cur_val: (u32, Vec<u8>) = (0, vec![]);
                let mut topn_heap = BinaryHeap::new();
                for logical_row in &result.logical_rows {
                    let mut data = vec![];
                    for i in 0..self.common_handle_col_ids.len() {
                        let mut handle_col_val = vec![];
                        columns_slice[i].encode(
                            *logical_row,
                            &columns_info[i],
                            &mut ctx,
                            &mut handle_col_val,
                        )?;
                        data.extend_from_slice(&handle_col_val);
                        if let Some(common_handle_cms) = common_handle_cms.as_mut() {
                            common_handle_cms.insert(&data);
                        }
                    }
                    common_handle_fms.insert(&data);
                    if self.stats_version == ANALYZE_VERSION_V2 {
                        common_handle_hist.append(&data, true);
                        if cur_val.1 == data {
                            cur_val.0 += 1;
                        } else {
                            if cur_val.0 > 0 {
                                topn_heap.push(Reverse(cur_val));
                            }
                            if topn_heap.len() > self.top_n_size {
                                topn_heap.pop();
                            }
                            cur_val = (1, data);
                        }
                    } else {
                        common_handle_hist.append(&data, false)
                    }
                }
                if self.stats_version == ANALYZE_VERSION_V2 {
                    if cur_val.0 > 0 {
                        topn_heap.push(Reverse(cur_val));
                        if topn_heap.len() > self.top_n_size {
                            topn_heap.pop();
                        }
                    }
                    if let Some(c) = common_handle_cms.as_mut() {
                        for heap_item in topn_heap {
                            c.sub(&(heap_item.0).1, (heap_item.0).0);
                            c.push_to_top_n((heap_item.0).1, (heap_item.0).0 as u64);
                        }
                    }
                }
            }

            for (i, collector) in collectors.iter_mut().enumerate() {
                for logical_row in &result.logical_rows {
                    let mut val = vec![];
                    columns_slice[i].encode(*logical_row, &columns_info[i], &mut ctx, &mut val)?;

                    // This is a workaround for different encoding methods used by TiDB and TiKV for
                    // CM Sketch. We need this because we must ensure we are using the same encoding
                    // method when we are querying values from CM Sketch (in TiDB) and inserting
                    // values into CM Sketch (here).
                    // We are inserting raw bytes from TableScanExecutor into CM Sketch here and
                    // query CM Sketch using bytes encoded by tablecodec.EncodeValue() in TiDB.
                    // Their results are different after row format becomes ver 2.
                    //
                    // Here we:
                    // - convert INT bytes to VAR_INT bytes
                    // - convert UINT bytes to VAR_UINT bytes
                    // - "flatten" the duration value from DURATION bytes into i64 value, then
                    //   convert it to VAR_INT bytes.
                    // These are the only 3 cases we need to care about according to TiDB's
                    // tablecodec.EncodeValue() and TiKV's V1CompatibleEncoder::write_v2_as_datum().
                    val = match val[0] {
                        INT_FLAG | UINT_FLAG | DURATION_FLAG => {
                            let mut mut_val = &val[..];
                            let decoded_val = mut_val.read_datum()?;
                            let flattened = table::flatten(&mut ctx, decoded_val)?;
                            encode_value(&mut ctx, &[flattened])?
                        }
                        _ => val,
                    };

                    if columns_info[i].as_accessor().is_string_like() {
                        let sorted_val = match_template_collator! {
                            TT, match columns_info[i].as_accessor().collation()? {
                                Collation::TT => {
                                    let mut mut_val = &val[..];
                                    let decoded_val = table::decode_col_value(&mut mut_val, &mut ctx, &columns_info[i])?;
                                    if decoded_val == Datum::Null {
                                        val
                                    } else {
                                        // Only if the `decoded_val` is Datum::Null, `decoded_val` is a Ok(None).
                                        // So it is safe the unwrap the Ok value.
                                        let decoded_sorted_val = TT::sort_key(&decoded_val.as_string()?.unwrap().into_owned())?;
                                        encode_value(&mut ctx, &[Datum::Bytes(decoded_sorted_val)])?
                                    }
                                }
                            }
                        };
                        collector.collect(sorted_val);
                        continue;
                    }
                    collector.collect(val);
                }
            }
        }
        let idx_res = if self.analyze_common_handle {
            Some(AnalyzeIndexResult::new(
                common_handle_hist,
                common_handle_cms,
                Some(common_handle_fms),
            ))
        } else {
            None
        };
        Ok((AnalyzeColumnsResult::new(collectors, pk_builder), idx_res))
    }
}

/// `SampleCollector` will collect Samples and calculate the count, ndv and
/// total size of an attribute.
#[derive(Clone)]
struct SampleCollector {
    samples: Vec<Vec<u8>>,
    null_count: u64,
    count: u64,
    max_sample_size: usize,
    fm_sketch: FmSketch,
    cm_sketch: Option<CmSketch>,
    rng: StdRng,
    total_size: u64,
}

impl SampleCollector {
    fn new(
        max_sample_size: usize,
        max_fm_sketch_size: usize,
        cm_sketch_depth: usize,
        cm_sketch_width: usize,
    ) -> SampleCollector {
        SampleCollector {
            samples: Default::default(),
            null_count: 0,
            count: 0,
            max_sample_size,
            fm_sketch: FmSketch::new(max_fm_sketch_size),
            cm_sketch: CmSketch::new(cm_sketch_depth, cm_sketch_width),
            rng: StdRng::from_entropy(),
            total_size: 0,
        }
    }

    fn into_proto(self) -> tipb::SampleCollector {
        let mut s = tipb::SampleCollector::default();
        s.set_null_count(self.null_count as i64);
        s.set_count(self.count as i64);
        s.set_fm_sketch(self.fm_sketch.into_proto());
        s.set_samples(self.samples.into());
        if let Some(c) = self.cm_sketch {
            s.set_cm_sketch(c.into_proto())
        }
        s.set_total_size(self.total_size as i64);
        s
    }

    pub fn collect(&mut self, data: Vec<u8>) {
        if data[0] == NIL_FLAG {
            self.null_count += 1;
            return;
        }
        self.count += 1;
        self.fm_sketch.insert(&data);
        if let Some(c) = self.cm_sketch.as_mut() {
            c.insert(&data);
        }
        self.total_size += data.len() as u64 - 1;
        if self.samples.len() < self.max_sample_size {
            self.samples.push(data);
            return;
        }
        if self.rng.gen_range(0..self.count) < self.max_sample_size as u64 {
            let idx = self.rng.gen_range(0..self.max_sample_size);
            // https://github.com/pingcap/tidb/blob/master/statistics/sample.go#L173
            self.samples.remove(idx);
            self.samples.push(data);
        }
    }
}

struct AnalyzeSamplingResult {
    row_sample_collector: Box<dyn RowSampleCollector>,
}

impl AnalyzeSamplingResult {
    fn new(row_sample_collector: Box<dyn RowSampleCollector>) -> AnalyzeSamplingResult {
        AnalyzeSamplingResult {
            row_sample_collector,
        }
    }
}

impl MergeableResult for AnalyzeSamplingResult {
    fn merge(&mut self, other: Box<dyn MergeableResult>) {
        // Results of one request have the same concrete type by the
        // `MergeableResult::merge` contract, so the downcast cannot fail.
        let other = (other as Box<dyn std::any::Any>)
            .downcast::<AnalyzeSamplingResult>()
            .unwrap();
        self.row_sample_collector
            .merge_collector(other.row_sample_collector);
    }

    fn into_data(self: Box<Self>) -> Result<Vec<u8>> {
        let response: tipb::AnalyzeColumnsResp = (*self).into();
        Ok(box_try!(response.write_to_bytes()))
    }
}

impl From<AnalyzeSamplingResult> for tipb::AnalyzeColumnsResp {
    fn from(mut result: AnalyzeSamplingResult) -> Self {
        let mut response = Self::default();
        response.set_row_collector(result.row_sample_collector.to_proto());
        response
    }
}

impl Default for AnalyzeSamplingResult {
    fn default() -> Self {
        AnalyzeSamplingResult::new(Box::<ReservoirRowSampleCollector>::default())
    }
}

/// `AnalyzeColumnsResult` collect the result of analyze columns request.
#[derive(Default)]
struct AnalyzeColumnsResult {
    sample_collectors: Vec<SampleCollector>,
    pk_hist: Histogram,
}

impl AnalyzeColumnsResult {
    fn new(sample_collectors: Vec<SampleCollector>, pk_hist: Histogram) -> AnalyzeColumnsResult {
        AnalyzeColumnsResult {
            sample_collectors,
            pk_hist,
        }
    }

    fn into_proto(self) -> tipb::AnalyzeColumnsResp {
        let hist = self.pk_hist.into_proto();
        let cols: Vec<tipb::SampleCollector> = self
            .sample_collectors
            .into_iter()
            .map(|col| col.into_proto())
            .collect();
        let mut res = tipb::AnalyzeColumnsResp::default();
        res.set_collectors(cols.into());
        res.set_pk_hist(hist);
        res
    }
}

/// `AnalyzeIndexResult` collect the result of analyze index request.
#[derive(Default)]
struct AnalyzeIndexResult {
    hist: Histogram,
    cms: Option<CmSketch>,
    fms: Option<FmSketch>,
}

impl AnalyzeIndexResult {
    fn new(hist: Histogram, cms: Option<CmSketch>, fms: Option<FmSketch>) -> AnalyzeIndexResult {
        AnalyzeIndexResult { hist, cms, fms }
    }

    fn into_proto(self) -> tipb::AnalyzeIndexResp {
        let mut res = tipb::AnalyzeIndexResp::default();
        res.set_hist(self.hist.into_proto());
        if let Some(c) = self.cms {
            res.set_cms(c.into_proto());
        }
        if let Some(f) = self.fms {
            let mut s = tipb::SampleCollector::default();
            s.set_fm_sketch(f.into_proto());
            res.set_collector(s);
        }
        res
    }
}

/// `AnalyzeMixedResult` collect the result of analyze mixed request.
#[derive(Default)]
struct AnalyzeMixedResult {
    col_res: AnalyzeColumnsResult,
    idx_res: AnalyzeIndexResult,
}

impl AnalyzeMixedResult {
    fn new(col_res: AnalyzeColumnsResult, idx_res: AnalyzeIndexResult) -> AnalyzeMixedResult {
        AnalyzeMixedResult { col_res, idx_res }
    }

    fn into_proto(self) -> tipb::AnalyzeMixedResp {
        let mut res = tipb::AnalyzeMixedResp::default();
        res.set_index_resp(self.idx_res.into_proto());
        res.set_columns_resp(self.col_res.into_proto());
        res
    }
}

fn new_table_scan(
    columns_info: Vec<ColumnInfo>,
    primary_column_ids: Vec<i64>,
    primary_prefix_column_ids: Vec<i64>,
) -> TableScan {
    let mut table_scan = TableScan::default();
    table_scan.set_columns(columns_info.clone().into());
    table_scan.set_primary_column_ids(primary_column_ids);
    table_scan.set_primary_prefix_column_ids(primary_prefix_column_ids);
    table_scan
}

#[cfg(test)]
mod tests {
    use ::std::collections::HashMap;
    use tidb_query_datatype::codec::{datum, datum::Datum};

    use super::*;

    #[test]
    fn test_sample_collector() {
        let max_sample_size = 3;
        let max_fm_sketch_size = 10;
        let cm_sketch_depth = 2;
        let cm_sketch_width = 16;
        let mut sample = SampleCollector::new(
            max_sample_size,
            max_fm_sketch_size,
            cm_sketch_depth,
            cm_sketch_width,
        );
        let cases = vec![Datum::I64(1), Datum::Null, Datum::I64(2), Datum::I64(5)];

        let mut ctx = EvalContext::default();
        for data in cases {
            sample.collect(datum::encode_value(&mut ctx, &[data]).unwrap());
        }
        assert_eq!(sample.samples.len(), max_sample_size);
        assert_eq!(sample.null_count, 1);
        assert_eq!(sample.count, 3);
        assert_eq!(sample.cm_sketch.unwrap().count(), 3);
        assert_eq!(sample.total_size, 3)
    }

    #[test]
    fn test_row_reservoir_sample_collector() {
        let sample_num = 20;
        let row_num = 100;
        let loop_cnt = 1000;
        let mut item_cnt: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut nums: Vec<Vec<u8>> = Vec::with_capacity(row_num);
        let mut ctx = EvalContext::default();
        for i in 0..row_num {
            nums.push(datum::encode_value(&mut ctx, &[Datum::I64(i as i64)]).unwrap());
        }
        for loop_i in 0..loop_cnt {
            let mut collector = ReservoirRowSampleCollector::new(sample_num, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            assert_eq!(collector.samples.len(), sample_num);
            for sample in &collector.samples {
                *item_cnt.entry(sample.0.1[0].clone()).or_insert(0) += 1;
            }

            // Test memory usage tracing is correct.
            collector.mut_base().report_memory_usage(true);
            assert_eq!(
                collector.get_reported_memory_usage(),
                collector.get_memory_usage()
            );
            if loop_i % 2 == 0 {
                collector.to_proto();
                assert_eq!(collector.get_memory_usage(), 0);
            }
            drop(collector);
        }

        let exp_freq = sample_num as f64 * loop_cnt as f64 / row_num as f64;
        let delta = 0.5;
        for (_, v) in item_cnt.into_iter() {
            assert!(
                v as f64 >= exp_freq / (1.0 + delta) && v as f64 <= exp_freq * (1.0 + delta),
                "v: {}",
                v
            );
        }
    }

    #[test]
    fn test_row_bernoulli_sample_collector() {
        let sample_num = 20;
        let row_num = 100;
        let loop_cnt = 1000;
        let mut item_cnt: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut nums: Vec<Vec<u8>> = Vec::with_capacity(row_num);
        let mut ctx = EvalContext::default();
        for i in 0..row_num {
            nums.push(datum::encode_value(&mut ctx, &[Datum::I64(i as i64)]).unwrap());
        }
        for loop_i in 0..loop_cnt {
            let mut collector =
                BernoulliRowSampleCollector::new(sample_num as f64 / row_num as f64, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            for sample in &collector.samples {
                *item_cnt.entry(sample[0].clone()).or_insert(0) += 1;
            }

            // Test memory usage tracing is correct.
            collector.mut_base().report_memory_usage(true);
            assert_eq!(
                collector.get_reported_memory_usage(),
                collector.get_memory_usage()
            );
            if loop_i % 2 == 0 {
                collector.to_proto();
                assert_eq!(collector.get_memory_usage(), 0);
            }
            drop(collector);
        }

        let exp_freq = sample_num as f64 * loop_cnt as f64 / row_num as f64;
        let delta = 0.5;
        for (_, v) in item_cnt.into_iter() {
            assert!(
                v as f64 >= exp_freq / (1.0 + delta) && v as f64 <= exp_freq * (1.0 + delta),
                "v: {}",
                v
            );
        }
    }

    #[test]
    fn test_abnormal_sampling() {
        let sample_num = 0; // abnormal.
        let row_num = 100;
        let mut nums: Vec<Vec<u8>> = Vec::with_capacity(row_num);
        let mut ctx = EvalContext::default();
        for i in 0..row_num {
            nums.push(datum::encode_value(&mut ctx, &[Datum::I64(i as i64)]).unwrap());
        }
        {
            // Test for ReservoirRowSampleCollector
            let mut collector = ReservoirRowSampleCollector::new(sample_num, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            assert_eq!(collector.samples.len(), 0);
        }
        {
            // Test for BernoulliRowSampleCollector
            let mut collector =
                BernoulliRowSampleCollector::new(sample_num as f64 / row_num as f64, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            assert_eq!(collector.samples.len(), 0);
        }
    }

    fn sorted_hashes(sketch: &tipb::FmSketch) -> Vec<u64> {
        let mut hashes = sketch.get_hashset().to_vec();
        hashes.sort_unstable();
        hashes
    }

    fn reservoir_sampling_result(
        max_sample_size: usize,
        count: u64,
        null_count: i64,
        total_size: i64,
        samples: &[(i64, u8)],
        hashes: &[u64],
    ) -> AnalyzeSamplingResult {
        let mut collector = ReservoirRowSampleCollector::new(max_sample_size, 100, 1);
        collector.base.count = count;
        collector.base.null_count[0] = null_count;
        collector.base.total_sizes[0] = total_size;
        for hash in hashes {
            collector.base.fm_sketches[0].insert_hash_value(*hash);
        }
        for (weight, sample) in samples {
            collector.push_weighted_sample(*weight, vec![vec![*sample]]);
        }
        collector.base.report_memory_usage(true);
        AnalyzeSamplingResult::new(Box::new(collector))
    }

    #[test]
    fn test_reservoir_sampling_merge_keeps_top_k_and_memory_accounted() {
        for (max_sample_size, expected_weights) in [(2, vec![3, 4]), (3, vec![2, 3, 4])] {
            let mut result =
                reservoir_sampling_result(max_sample_size, 2, 1, 10, &[(1, 1), (3, 3)], &[10, 20]);
            let mut other =
                reservoir_sampling_result(max_sample_size, 2, 2, 20, &[(4, 4), (2, 2)], &[10, 30]);
            assert!(result.row_sample_collector.get_reported_memory_usage() > 0);
            assert!(other.row_sample_collector.get_reported_memory_usage() > 0);

            result.merge(Box::new(other));
            assert_eq!(
                result.row_sample_collector.get_reported_memory_usage(),
                result.row_sample_collector.get_memory_usage()
            );

            let data = Box::new(result).into_data().unwrap();
            let mut response = tipb::AnalyzeColumnsResp::default();
            response.merge_from_bytes(&data).unwrap();
            let collector = response.get_row_collector();
            assert_eq!(collector.get_count(), 4);
            assert_eq!(collector.get_null_counts(), &[3]);
            assert_eq!(collector.get_total_size(), &[30]);
            let mut weights: Vec<_> = collector
                .get_samples()
                .iter()
                .map(|sample| sample.get_weight())
                .collect();
            weights.sort_unstable();
            assert_eq!(weights, expected_weights);
            assert_eq!(
                sorted_hashes(&collector.get_fm_sketch()[0]),
                vec![10, 20, 30]
            );
        }
    }

    fn bernoulli_sampling_result(
        count: u64,
        null_count: i64,
        total_size: i64,
        samples: &[u8],
        hashes: &[u64],
        ndv_sample_count: Option<u64>,
    ) -> AnalyzeSamplingResult {
        let mut collector = BernoulliRowSampleCollector::new(1.0, 100, 1);
        collector.base.count = count;
        collector.base.null_count[0] = null_count;
        collector.base.total_sizes[0] = total_size;
        collector.base.ndv_sample_count = ndv_sample_count;
        if ndv_sample_count.is_some() {
            collector.base.fm_sketches[0].track_duplicates();
        }
        for hash in hashes {
            collector.base.fm_sketches[0].insert_hash_value(*hash);
        }
        for sample in samples {
            collector.samples.push(vec![vec![*sample]]);
            collector.base.memory_usage += 1;
        }
        collector.base.report_memory_usage(true);
        AnalyzeSamplingResult::new(Box::new(collector))
    }

    #[test]
    fn test_bernoulli_sampling_merge_and_memory_accounted() {
        let mut result = bernoulli_sampling_result(2, 1, 10, &[1, 3], &[10, 20], None);
        let mut other = bernoulli_sampling_result(2, 2, 20, &[4], &[10, 30], None);
        assert!(result.row_sample_collector.get_reported_memory_usage() > 0);
        assert!(other.row_sample_collector.get_reported_memory_usage() > 0);

        result.merge(Box::new(other));
        assert_eq!(
            result.row_sample_collector.get_reported_memory_usage(),
            result.row_sample_collector.get_memory_usage()
        );

        let data = Box::new(result).into_data().unwrap();
        let mut response = tipb::AnalyzeColumnsResp::default();
        response.merge_from_bytes(&data).unwrap();
        let collector = response.get_row_collector();
        assert_eq!(collector.get_count(), 4);
        assert_eq!(collector.get_null_counts(), &[3]);
        assert_eq!(collector.get_total_size(), &[30]);
        let mut samples: Vec<_> = collector
            .get_samples()
            .iter()
            .map(|sample| sample.get_row()[0][0])
            .collect();
        samples.sort_unstable();
        assert_eq!(samples, vec![1, 3, 4]);
        assert_eq!(
            sorted_hashes(&collector.get_fm_sketch()[0]),
            vec![10, 20, 30]
        );
    }

    #[test]
    fn test_sampled_ndv_sampling_merge() {
        let mut result = bernoulli_sampling_result(20, 1, 12, &[], &[10, 20], Some(3));
        result.merge(Box::new(bernoulli_sampling_result(
            20,
            2,
            20,
            &[],
            &[10, 30],
            Some(4),
        )));

        let data = Box::new(result).into_data().unwrap();
        let mut response = tipb::AnalyzeColumnsResp::default();
        response.merge_from_bytes(&data).unwrap();
        let collector = response.get_row_collector();
        // `count` has all visible rows; the merge adds the selected rows
        // separately.
        assert_eq!(collector.get_count(), 40);
        assert_eq!(collector.get_ndv_sample_count(), 7);
        // The 7 selected rows have 3 NULLs and 32 bytes. The response scales
        // both to the 40 visible rows: 120 / 7 rounds to 17, and 1280 / 7
        // rounds to 183. A truncating division gives 182, so the size also
        // checks the rounding.
        assert_eq!(collector.get_null_counts(), &[17]);
        assert_eq!(collector.get_total_size(), &[183]);
        let sketch = &collector.get_fm_sketch()[0];
        // Each input has the hash 10 one time, so the merge moves it to
        // `multi_hashset`.
        assert_eq!(sorted_hashes(sketch), vec![20, 30]);
        assert_eq!(sketch.get_multi_hashset(), &[10]);
    }
}

#[cfg(test)]
mod benches {
    use tidb_query_datatype::{
        EvalType, FieldTypeTp,
        codec::{
            batch::LazyBatchColumn,
            collation::{Collator, collator::CollatorUtf8Mb4Bin},
        },
    };

    use super::*;

    fn prepare_arguments() -> (
        Vec<Vec<u8>>,
        Vec<Vec<u8>>,
        Vec<tipb::ColumnInfo>,
        Vec<tipb::AnalyzeColumnGroup>,
    ) {
        let mut columns_info = Vec::new();
        for i in 1..4 {
            let mut col_info = tipb::ColumnInfo::default();
            col_info.set_column_id(i as i64);
            col_info.as_mut_accessor().set_tp(FieldTypeTp::VarChar);
            col_info
                .as_mut_accessor()
                .set_collation(Collation::Utf8Mb4Bin);
            columns_info.push(col_info);
        }
        let mut columns_slice = Vec::new();
        for _ in 0..3 {
            let mut col = LazyBatchColumn::decoded_with_capacity_and_tp(1, EvalType::Bytes);
            col.mut_decoded().push_bytes(Some(b"abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789".to_vec()));
            columns_slice.push(col)
        }
        let mut column_vals = Vec::new();
        let mut collation_key_vals = Vec::new();
        let mut ctx = EvalContext::default();
        for i in 0..columns_info.len() {
            let mut val = vec![];
            columns_slice[i]
                .encode(0, &columns_info[i], &mut ctx, &mut val)
                .unwrap();
            if columns_info[i].as_accessor().is_string_like() {
                let mut mut_val = &val[..];
                let decoded_val =
                    table::decode_col_value(&mut mut_val, &mut ctx, &columns_info[i]).unwrap();
                let decoded_sorted_val =
                    CollatorUtf8Mb4Bin::sort_key(&decoded_val.as_string().unwrap().unwrap())
                        .unwrap();
                collation_key_vals.push(decoded_sorted_val);
            } else {
                collation_key_vals.push(Vec::new());
            }
            column_vals.push(val);
        }
        let mut column_group = tipb::AnalyzeColumnGroup::default();
        column_group.set_column_offsets(vec![0, 1, 2]);
        column_group.set_prefix_lengths(vec![-1, -1, -1]);
        let column_groups = vec![column_group];
        (column_vals, collation_key_vals, columns_info, column_groups)
    }

    #[bench]
    fn bench_collect_column(b: &mut test::Bencher) {
        let mut collector = BaseRowSampleCollector::new(10000, 4);
        let (column_vals, collation_key_vals, columns_info, _) = prepare_arguments();
        b.iter(|| {
            collector.collect_column(&column_vals, &collation_key_vals, &columns_info);
        })
    }

    #[bench]
    fn bench_collect_column_group(b: &mut test::Bencher) {
        let mut collector = BaseRowSampleCollector::new(10000, 4);
        let (column_vals, collation_key_vals, columns_info, column_groups) = prepare_arguments();
        b.iter(|| {
            collector.collect_column_group(
                &column_vals,
                &collation_key_vals,
                &columns_info,
                &column_groups,
            );
        })
    }
}
