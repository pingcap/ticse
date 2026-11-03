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

use super::*;

impl<E: Engine> Endpoint<E> {
    /// Handle a unary request and run on the read pool.
    ///
    /// Returns `Err(err)` if the read pool is full. Returns `Ok(future)` in
    /// other cases. The future inside may be an error however.
    pub(super) fn handle_unary_request(
        &self,
        r: ParseCopRequestResult<E::Snap>,
    ) -> impl Future<Output = Result<TracedResponse>> {
        let remote_dispatch_precharge_bytes = r.remote_dispatch_precharge_bytes;
        let req_ctx = r.req_ctx;
        let req_tag = r.req_tag;
        let priority = req_ctx.context.get_priority();
        let keyspace_id = req_ctx.context.get_keyspace_id();
        let region_id = req_ctx.context.region_id;
        let task_id = req_ctx.build_task_id();
        #[cfg(feature = "testexport")]
        let task_id = crate::read_pool::test_util::mock_spawn_task_id(
            req_ctx.context.get_resource_group_tag(),
            req_ctx.context.get_region_id(),
        )
        .unwrap_or(task_id);
        let request_deadline = req_ctx.deadline.to_std_instant();
        let raw_key_ranges = if is_user_read_req(req_tag) {
            req_ctx
                .ranges
                .iter()
                .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
                .collect()
        } else {
            Vec::new()
        };
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, raw_key_ranges);
        let mut allocated_bytes = resource_tag.approximate_heap_size();
        // box the tracker so that moving it is cheap.
        let tracker = Box::new(Tracker::new(req_ctx, r.req_tag, self.slow_log_threshold));
        allocated_bytes += tracker.approximate_mem_size();

        let remote_ctx = self.remote_ctx.clone();
        let (resource_enabled, resource_dry_run, resource_debug) = self
            .resource_controller
            .as_ref()
            .map(|controller| {
                (
                    controller.get_enabled(),
                    controller.get_dry_run(),
                    controller.get_debug(),
                )
            })
            .unwrap_or_default();
        let (resource_publisher, read_limiter) = if resource_enabled {
            (self.resource_publisher.clone(), self.read_limiter.clone())
        } else {
            (None, None)
        };
        let tracker_token = get_tls_tracker_token();
        let (tx, rx) = oneshot::channel();
        let request_memory_quota_guard =
            Arc::new(Mutex::new(OwnedAllocated::new(self.memory_quota.clone())));
        let fair_cpu_task_type = match req_tag {
            ReqTag::select => Some(FairCpuTaskType::DagSelect),
            ReqTag::index => Some(FairCpuTaskType::DagIndex),
            _ => None,
        };
        let poll_cpu_recorder = read_limiter.as_ref().and_then(|read_limiter| {
            if !read_limiter.is_cpu_throttle_enabled() || fair_cpu_task_type.is_none() {
                return None;
            }
            resource_publisher.as_ref().map(|publisher| {
                Arc::new(CoprReadPoolPollCpuRecorder::new(
                    keyspace_id,
                    region_id,
                    resource_debug,
                    publisher.clone(),
                ))
            })
        });
        let fair_global_cpu_gate_active =
            self.read_pool.uses_fair_global_cpu_gate() && poll_cpu_recorder.is_some();
        let future = Self::handle_unary_request_impl(
            tracker,
            r.handler_builder,
            remote_dispatch_precharge_bytes,
            Some(Arc::clone(&request_memory_quota_guard)),
            remote_ctx,
            tracker_token,
            resource_publisher,
            poll_cpu_recorder.clone(),
            fair_global_cpu_gate_active,
            read_limiter,
            resource_dry_run,
            resource_debug,
        )
        .in_resource_metering_tag(resource_tag)
        .map(|res| {
            sync_read_pool_metrics_to_current_tracker(true);
            let _ = tx.send(res);
        });
        let task_options = match (poll_cpu_recorder.as_ref(), fair_cpu_task_type) {
            (Some(recorder), Some(task_type)) => ReadPoolTaskOptions::default()
                .with_poll_cpu_recorder(recorder.clone() as Arc<dyn ReadPoolTaskPollCpuRecorder>)
                .with_fair_cpu_admission(task_type, Some(request_deadline)),
            _ => ReadPoolTaskOptions::default(),
        };
        let read_pool = self.read_pool.clone();
        TrackedFuture::new(async move {
            Self::read_pool_spawn_with_memory_quota_check(
                &read_pool,
                allocated_bytes,
                remote_dispatch_precharge_bytes,
                future,
                request_memory_quota_guard,
                priority,
                keyspace_id,
                task_id,
                task_options,
            )?;
            let HandlerOutput { response, state } =
                rx.map_err(|_| Error::MaxPendingTasksExceeded).await??;
            match state {
                HandlerOutputState::Ready => Ok(response),
                HandlerOutputState::Mergeable(_) => {
                    unreachable!("ordinary store output must be materialized")
                }
            }
        })
    }

    /// The real implementation of handling a unary request.
    ///
    /// It first retrieves a snapshot, then builds the `RequestHandler` over the
    /// snapshot and the given `handler_builder`. Finally, it calls the unary
    /// request interface of the `RequestHandler` to process the request and
    /// produce a result.
    pub(super) async fn handle_unary_request_impl(
        mut tracker: Box<Tracker<E>>,
        handler_builder: RequestHandlerBuilder<E::Snap>,
        remote_dispatch_precharge_bytes: usize,
        request_memory_quota_guard: Option<SharedOwnedAllocated>,
        remote_ctx: Option<RemoteContext>,
        tracker_token: TrackerToken,
        resource_publisher: Option<Arc<dyn ResourcePublisher>>,
        poll_cpu_recorder: Option<Arc<CoprReadPoolPollCpuRecorder>>,
        fair_global_cpu_gate_active: bool,
        read_limiter: Option<ReadLimiter>,
        resource_dry_run: bool,
        resource_debug: bool,
    ) -> Result<HandlerOutput> {
        with_tls_tracker(|tracker1| {
            record_network_in_bytes(tracker1.metrics.grpc_req_size);
        });
        // When this function is being executed, it may be queued for a long time, so
        // that deadline may exceed.
        tracker.on_scheduled();
        tracker.req_ctx.deadline.check()?;

        // Safety: spawning this function using a `FuturePool` ensures that a TLS engine
        // exists.
        let snapshot =
            unsafe { with_tls_engine(|engine| Self::async_snapshot(engine, &tracker.req_ctx)) }
                .await?;
        let latest_buckets = snapshot.ext().get_buckets();

        // Check if the buckets version is latest.
        if let Some(ref buckets) = latest_buckets {
            if buckets.version > tracker.req_ctx.context.buckets_version {
                // check if the request has large range, we don't need to return error if the
                // range is small.
                let lower_bound_key = encode_bytes(&tracker.req_ctx.lower_bound);
                let upper_bound_key = encode_bytes(&tracker.req_ctx.upper_bound);
                if buckets.span_count(&lower_bound_key, &upper_bound_key) > 1 {
                    let mut bucket_not_match = errorpb::BucketVersionNotMatch::default();
                    bucket_not_match.set_version(buckets.version);
                    bucket_not_match.set_keys(buckets.keys.clone().into());
                    let mut err = errorpb::Error::default();
                    err.set_bucket_version_not_match(bucket_not_match);
                    return Err(Error::Region(err));
                }
            }
        }
        // When snapshot is retrieved, deadline may exceed.
        tracker.on_snapshot_finished();
        tracker.req_ctx.deadline.check()?;
        tracker.buckets = latest_buckets;
        let buckets_version = tracker.buckets.as_ref().map_or(0, |b| b.version);

        let mut handler = if can_handle_by_cached_request(&snapshot, &tracker.req_ctx) {
            // Build a cached request handler instead if cache version is matching.
            CachedRequestHandler::builder()(snapshot, &tracker.req_ctx)?
        } else {
            handler_builder(snapshot, &tracker.req_ctx)?
        };
        Self::refund_remote_dispatch_precharge_if_local(
            &request_memory_quota_guard,
            remote_dispatch_precharge_bytes,
        );

        tracker.on_slow_down();

        let (mut request_type, mut is_remote) = (RequestType::Unknown, false);
        GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
            request_type = tracker.req_info.request_type;
            is_remote = tracker.req_info.is_remote;
        });
        if is_remote {
            if let Some(recorder) = &poll_cpu_recorder {
                let recorder = recorder.clone();
                handler.set_fallback_cpu_token_observer(Box::new(move |handle| {
                    recorder.set_token_handle(handle);
                }));
            }
        }
        let priority = tracker.req_ctx.context.get_priority();
        let is_low_priority_dag = !is_remote
            && read_limiter.as_ref().is_some_and(|limiter| {
                is_low_priority_dag_request(limiter, request_type, priority)
            });
        let deadline_remaining = tracker.req_ctx.deadline.check().unwrap_or_default();
        if resource_debug {
            info!(
                "Handling unary cop request";
                "keyspace_id" => tracker.req_ctx.context.get_keyspace_id(),
                "region_id" => tracker.req_ctx.context.region_id,
                "peer" => ?tracker.req_ctx.context.peer,
                "priority" => ?priority,
                "request_type" => ?request_type,
                "is_remote" => is_remote,
                "is_low_priority_dag" => is_low_priority_dag,
                "deadline_remaining" => ?deadline_remaining,
            );
        }
        // Pre-admission: allocate CPU tokens with deadline-aware retry.
        //
        // TODO(#5480): intermediate fair-gate state. When the fair global CPU gate
        // is active, this legacy DAG admission path is intentionally skipped,
        // including the low-priority DAG sub-bucket, keyspace buckets, and tenant
        // caps. Admission then happens in the fair read-pool wrapper against the
        // global bucket only. Converge these paths when keyspace-level throttle
        // moves into the fair pool.
        let (cpu_token_handle, estimated_cpu_us_opt) = if let Some(read_limiter) =
            read_limiter.as_ref().filter(|_| {
                !fair_global_cpu_gate_active
                    && !is_remote
                    && matches!(request_type, RequestType::CoprocessorDag)
            }) {
            let (handle, estimated_cpu_us) = Self::allocate_dag_cpu_tokens(
                &tracker.req_ctx,
                read_limiter,
                resource_dry_run,
                resource_debug,
                priority,
            )
            .await?;
            if let (Some(recorder), Some(handle)) = (&poll_cpu_recorder, &handle) {
                recorder.set_token_handle(handle.clone());
            }
            (handle, estimated_cpu_us)
        } else {
            (None, None)
        };

        tracker.on_begin_all_items();

        // Step 2: Execute request with CPU token checking and CpuObserveFuture
        // Extract necessary values before passing tracker to track()
        let deadline = tracker.req_ctx.deadline;
        let keyspace_id = tracker.req_ctx.context.get_keyspace_id();
        let region_id = tracker.req_ctx.context.region_id;
        let peer = tracker.req_ctx.context.peer.clone().into_option();

        let runtime_check_handle = if fair_global_cpu_gate_active {
            None
        } else {
            prepare_cpu_token_runtime_check(
                handler.as_mut(),
                cpu_token_handle.as_ref().cloned(),
                resource_debug,
                keyspace_id,
                region_id,
            )
        };

        let handle_request_future = check_deadline(handler.handle_request(), deadline);
        let handle_request_future = track(handle_request_future, &mut tracker);

        let cpu_metrics_ctx = CpuThrottleMetricsContext {
            keyspace_id,
            region_id,
            peer,
            request_type,
            is_remote,
            is_low_priority_dag,
            estimated_cpu_us: estimated_cpu_us_opt,
            resource_publisher: resource_publisher.clone(),
            resource_debug,
        };
        let (cpu_time, deadline_res) = run_with_cpu_token_check(
            handle_request_future,
            runtime_check_handle,
            resource_debug,
            keyspace_id,
            region_id,
        )
        .await?;

        if let Some(ref handle) = cpu_token_handle {
            finalize_cpu_throttle_metrics(
                &cpu_metrics_ctx,
                handle,
                cpu_time,
                poll_cpu_recorder.is_none(),
            );
        }

        // Keep the handle alive so it gets dropped and tokens are returned
        drop(cpu_token_handle);

        let result = deadline_res.map_err(Error::from).and_then(|res| res);

        // There might be errors when handling requests. In this case, we still need its
        // execution metrics.
        let mut exec_summary = ExecSummary::default();
        handler.collect_scan_summary(&mut exec_summary);
        tracker.collect_scan_process_time(exec_summary);
        let mut storage_stats = Statistics::default();
        handler.collect_scan_statistics(&mut storage_stats);
        let total_size = storage_stats.total_size;
        tracker.collect_storage_statistics(storage_stats);
        let final_is_remote = {
            let mut final_is_remote = is_remote;
            GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
                final_is_remote = tracker.req_info.is_remote;
            });
            final_is_remote
        };
        if is_remote && !final_is_remote {
            Self::refund_remote_dispatch_precharge_if_local(
                &request_memory_quota_guard,
                remote_dispatch_precharge_bytes,
            );
        }
        let (exec_details, exec_details_v2) = tracker.get_exec_details();
        tracker.on_finish_all_items();
        record_logical_read_bytes(exec_details_v2.get_scan_detail_v2().processed_versions_size);
        // Using "process_wall_time_ns"(in exec_details) here is better than
        // "time_processed_ns" (in ExecSummary) as the latter may also include
        // task suspending duration.
        let processed_time =
            Duration::from_nanos(exec_details_v2.get_time_detail_v2().process_wall_time_ns);
        if let Some(lazy_remote_pattern) = tracker.req_ctx.lazy_remote_pattern.clone() {
            if let Some(remote_ctx) = remote_ctx {
                remote_ctx.report_lazy_remote_pattern(
                    lazy_remote_pattern,
                    total_size,
                    processed_time,
                );
            }
        }
        LOCAL_COPR_CPU_STATS.with_borrow_mut(|local_stats| {
            local_stats.record_cpu_time(tracker.req_ctx.context.get_keyspace_id(), processed_time);
        });

        let mut output = match result {
            Ok(output) => {
                let resp_size = output.response.data.len() as u64;
                COPR_RESP_SIZE.inc_by(resp_size);
                record_network_out_bytes(resp_size);
                output
            }
            Err(e) => HandlerOutput::ready(make_error_response(e)),
        };
        output.response.set_exec_details(exec_details);
        if !output.response.has_exec_details_v2() {
            output.response.set_exec_details_v2(exec_details_v2);
        }
        // Fill RUV2 coprocessor-specific fields.
        let resp_bytes = output.response.get_data().len() as u64;
        handler.set_ru_v2_metrics(
            output.response.mut_exec_details_v2().mut_ru_v2(),
            resp_bytes,
        );
        output.response.set_latest_buckets_version(buckets_version);
        Ok(output)
    }
}
