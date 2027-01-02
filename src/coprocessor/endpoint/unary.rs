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

use resource_metering::ResourceMeteringTag;
use tikv_util::yatp_pool::cop_fairness::CopRequest;

use super::*;
use crate::{coprocessor::CopIdentity, rpc_worker::CodecTaskMetering};

impl<E: Engine> Endpoint<E> {
    /// Handles a unary request on the read pool and materializes its response.
    pub(super) fn handle_unary_request(
        &self,
        r: ParseCopRequestResult<E::Snap>,
    ) -> impl Future<Output = Result<TracedResponse>> {
        let req_tag = r.req_tag;
        let tracker = Box::new(Tracker::new(r.req_ctx, req_tag, self.slow_log_threshold));
        let submission =
            ReadPoolSubmission::new(self, &tracker, req_tag, r.remote_dispatch_precharge_bytes);
        let keyspace_id = tracker.req_ctx.context.get_keyspace_id();
        let region_id = tracker.req_ctx.context.region_id;
        let request_deadline = tracker.req_ctx.deadline.to_std_instant();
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
        let fair_cpu_task_type = match req_tag {
            ReqTag::select => Some(FairCpuTaskType::DagSelect),
            ReqTag::index => Some(FairCpuTaskType::DagIndex),
            _ => None,
        };
        let poll_cpu_recorder = read_limiter.as_ref().and_then(|limiter| {
            if !limiter.is_cpu_throttle_enabled() || fair_cpu_task_type.is_none() {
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
            r.execution_builder,
            r.remote_dispatch_precharge_bytes,
            Some(Arc::clone(&submission.memory_quota_guard)),
            self.remote_ctx.clone(),
            submission.tracker_token,
            submission.resource_tag.clone(),
            resource_publisher,
            poll_cpu_recorder.clone(),
            fair_global_cpu_gate_active,
            read_limiter,
            resource_dry_run,
            resource_debug,
        );
        let options = match (poll_cpu_recorder, fair_cpu_task_type) {
            (Some(recorder), Some(task_type)) => ReadPoolTaskOptions::default()
                .with_poll_cpu_recorder(recorder as Arc<dyn ReadPoolTaskPollCpuRecorder>)
                .with_fair_cpu_admission(task_type, Some(request_deadline)),
            _ => ReadPoolTaskOptions::default(),
        };
        let future = submission.spawn(future, options);
        async move {
            let HandlerOutput { response, state } = future.await?;
            match state {
                HandlerOutputState::Ready => Ok(response),
                HandlerOutputState::Mergeable(_) => {
                    unreachable!("ordinary store output must be materialized")
                }
            }
        }
    }

    /// The real implementation of handling a unary request.
    ///
    /// It first retrieves a snapshot, then builds the `RequestHandler` over the
    /// snapshot and the given `execution_builder`. Finally, it calls the unary
    /// request interface of the `RequestHandler` to process the request and
    /// produce a materialized result.
    pub(super) async fn handle_unary_request_impl(
        mut tracker: Box<Tracker<E>>,
        execution_builder: RequestExecutionBuilder<E::Snap>,
        remote_dispatch_precharge_bytes: usize,
        request_memory_quota_guard: Option<SharedOwnedAllocated>,
        remote_ctx: Option<RemoteContext>,
        tracker_token: TrackerToken,
        resource_tag: ResourceMeteringTag,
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
        let (execution, buckets_version) = Self::prepare_unary_request(
            &mut tracker,
            execution_builder,
            remote_dispatch_precharge_bytes,
            &request_memory_quota_guard,
        )
        .await?;
        let mut handler = execution.into_handler();
        tracker.on_slow_down();

        let (mut request_type, mut is_remote) = (RequestType::Unknown, false);
        GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
            request_type = tracker.req_info.request_type;
            is_remote = tracker.req_info.is_remote;
        });
        if is_remote {
            // Share the request's CPU recorder with offloaded decodes.
            handler.set_codec_metering(CodecTaskMetering {
                resource_tag,
                cpu_recorder: poll_cpu_recorder
                    .clone()
                    .map(|recorder| recorder as Arc<dyn ReadPoolTaskPollCpuRecorder>),
            });
            if let Some(recorder) = &poll_cpu_recorder {
                let recorder = recorder.clone();
                handler.set_fallback_cpu_token_observer(Box::new(move |handle| {
                    recorder.set_token_handle(handle);
                }));
            }
        }
        let _scan_slot = if is_remote {
            None
        } else {
            crate::coprocessor::acquire_local_scan_slot()?
        };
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

        let handle_request_future = check_deadline(
            async {
                let output = handler.handle_request().await?;
                let response = output
                    .into_response()
                    .unwrap_or_else(|failure| make_error_response(failure.error).into());
                Ok(HandlerOutput::ready_traced(response))
            },
            deadline,
        );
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
        let mut final_is_remote = is_remote;
        GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
            final_is_remote = tracker.req_info.is_remote;
        });
        if is_remote && !final_is_remote {
            Self::refund_remote_dispatch_precharge_if_local(
                &request_memory_quota_guard,
                remote_dispatch_precharge_bytes,
            );
        }
        let output = Self::finish_unary_request(
            &mut tracker,
            handler.as_mut(),
            result,
            buckets_version,
            remote_ctx,
        );
        Self::record_response_bytes(&output.response);
        Ok(output)
    }

    /// Takes the request's snapshot and builds its execution over it. Returns
    /// the execution and the buckets version.
    pub(super) async fn prepare_unary_request(
        tracker: &mut Tracker<E>,
        execution_builder: RequestExecutionBuilder<E::Snap>,
        remote_dispatch_precharge_bytes: usize,
        request_memory_quota_guard: &Option<SharedOwnedAllocated>,
    ) -> Result<(RequestExecution<E::Snap>, u64)> {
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
            check_bucket_version(buckets, &tracker.req_ctx)?;
        }
        // When snapshot is retrieved, deadline may exceed.
        tracker.on_snapshot_finished();
        tracker.req_ctx.deadline.check()?;
        tracker.buckets = latest_buckets;
        let buckets_version = tracker.buckets.as_ref().map_or(0, |b| b.version);

        let execution = if can_handle_by_cached_request(&snapshot, &tracker.req_ctx) {
            // Build a cached request handler instead if cache version is matching.
            RequestExecution::Handler(CachedRequestHandler::builder()(snapshot, &tracker.req_ctx)?)
        } else {
            execution_builder(snapshot, &tracker.req_ctx)?
        };
        Self::refund_remote_dispatch_precharge_if_local(
            request_memory_quota_guard,
            remote_dispatch_precharge_bytes,
        );

        Ok((execution, buckets_version))
    }

    /// Collects the handler's statistics into the tracker, finishes the
    /// tracker, and fills the execution details of the handler's output.
    pub(super) fn finish_unary_request(
        tracker: &mut Tracker<E>,
        handler: &mut dyn RequestHandler,
        result: Result<HandlerOutput>,
        buckets_version: u64,
        remote_ctx: Option<RemoteContext>,
    ) -> HandlerOutput {
        // There might be errors when handling requests. In this case, we still need its
        // execution metrics.
        let mut exec_summary = ExecSummary::default();
        handler.collect_scan_summary(&mut exec_summary);
        tracker.collect_scan_process_time(exec_summary);
        let mut storage_stats = Statistics::default();
        let mut result = result;
        handler.collect_scan_statistics(&mut storage_stats);
        if let Some(request) = CopRequest::current() {
            with_tls_tracker(|t| {
                if !t.req_info.is_remote {
                    request.finish_scan(
                        storage_stats.total_size as u64,
                        storage_stats.write.total_op_count() as u64,
                    );
                }
            });
            if let Ok(output) = &mut result {
                let capacity = output.response.data.capacity() as u64;
                let mut bytes = request.memory();
                if !bytes.resize(capacity) {
                    result = Err(Error::MaxPendingTasksExceeded);
                } else {
                    if capacity > 0 {
                        output.response.hold_reservation(bytes);
                    }
                    if !output.response.has_region_error()
                        && !output.response.has_locked()
                        && output.response.get_other_error().is_empty()
                    {
                        request.complete();
                    }
                }
            }
        }
        let total_size = storage_stats.total_size;
        tracker.collect_storage_statistics(storage_stats);
        let (exec_details, exec_details_v2) = tracker.get_exec_details();
        tracker.on_finish_all_items();
        record_logical_read_bytes(exec_details_v2.get_scan_detail_v2().processed_versions_size);
        // Using "process_wall_time_ns"(in exec_details) here is better than
        // "time_processed_ns" (in ExecSummary) as the latter may also include
        // task suspending duration.
        let processed_time =
            Duration::from_nanos(exec_details_v2.get_time_detail_v2().process_wall_time_ns);
        // Remote runs are skipped: their process time excludes the cop-worker wait.
        with_tls_tracker(|tls_tracker| {
            let reason = tls_tracker.req_info.remote_decision_reason;
            if !reason.is_empty() && !tls_tracker.req_info.is_remote {
                COPR_REMOTE_DECISION_DURATION_HISTOGRAM
                    .with_label_values(&[reason])
                    .observe(processed_time.as_secs_f64());
            }
        });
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
            Ok(output) => output,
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
        output
    }

    /// Records the data bytes that `response` returns, with its batch tasks.
    pub(super) fn record_response_bytes(response: &coppb::Response) {
        let bytes = response
            .get_batch_responses()
            .iter()
            .fold(response.get_data().len() as u64, |sum, item| {
                sum.saturating_add(item.get_data().len() as u64)
            });
        COPR_RESP_SIZE.inc_by(bytes);
        record_network_out_bytes(bytes);
    }

    /// Adds the store's scan and read-pool details from the request's tracker.
    pub(super) fn fill_store_exec_details(response: &mut coppb::Response, token: TrackerToken) {
        GLOBAL_TRACKERS.with_tracker(token, |tracker| {
            let details = response.mut_exec_details_v2();
            tracker.write_scan_detail(details.mut_scan_detail_v2());
            if let Some(pool) = tracker.read_pool_task_details() {
                details.set_read_pool_task_details(pool);
            }
        });
    }
}

/// What a request needs to run as a read-pool task: its resource tag, task ID,
/// priority, memory charge, and tracker.
pub(super) struct ReadPoolSubmission {
    pool: ReadPoolHandle,
    identity: Option<CopIdentity>,
    memory_limit: u64,
    resource_tag: ResourceMeteringTag,
    pub(super) tracker_token: TrackerToken,
    priority: kvrpcpb::CommandPri,
    keyspace_id: u32,
    task_id: u64,
    allocated_bytes: usize,
    remote_dispatch_precharge_bytes: usize,
    pub(super) memory_quota_guard: SharedOwnedAllocated,
}

impl ReadPoolSubmission {
    /// Captures the TLS tracker token, so the request's tracker must be
    /// installed when this is called.
    pub(super) fn new<E: Engine>(
        endpoint: &Endpoint<E>,
        tracker: &Tracker<E>,
        req_tag: ReqTag,
        remote_dispatch_precharge_bytes: usize,
    ) -> Self {
        let req_ctx = &tracker.req_ctx;
        let tag_infos = new_cop_resource_tag(req_ctx, req_tag, tracker.load_based_split_enabled());
        let resource_tag = endpoint.resource_tag_factory.new_tag_from_infos(tag_infos);
        let task_id = req_ctx.build_task_id();
        #[cfg(feature = "testexport")]
        let task_id = crate::read_pool::test_util::mock_spawn_task_id(
            req_ctx.context.get_resource_group_tag(),
            req_ctx.context.region_id,
        )
        .unwrap_or(task_id);
        Self {
            pool: endpoint.read_pool.clone(),
            identity: endpoint.read_pool.cop_fairness().map(|_| {
                CopIdentity::from_context(&req_ctx.context, req_ctx.txn_start_ts.into_inner())
            }),
            memory_limit: endpoint.memory_quota.capacity() as u64,
            allocated_bytes: resource_tag.approximate_heap_size() + tracker.approximate_mem_size(),
            resource_tag,
            tracker_token: get_tls_tracker_token(),
            priority: req_ctx.context.get_priority(),
            keyspace_id: req_ctx.context.get_keyspace_id(),
            task_id,
            remote_dispatch_precharge_bytes,
            memory_quota_guard: Arc::new(Mutex::new(OwnedAllocated::new(Arc::clone(
                &endpoint.memory_quota,
            )))),
        }
    }

    /// Charges the request's memory and submits `future` to the read pool when
    /// the returned future is first polled. The memory charge lasts until
    /// `future` ends.
    pub(super) fn spawn<T: Send + 'static>(
        self,
        future: impl Future<Output = Result<T>> + Send + 'static,
        options: ReadPoolTaskOptions,
    ) -> impl Future<Output = Result<T>> + Send + 'static {
        let (tx, rx) = oneshot::channel();
        let memory_quota_guard = Arc::clone(&self.memory_quota_guard);
        // Send outside the tag: the send can poll the waiting future on this
        // thread, and that future can attach its own tag.
        // Recover inside the read-pool task so both unary and Analyze batch
        // requests still deliver their error and release the memory charge.
        let future = CatchCopPanic(future)
            .in_resource_metering_tag(self.resource_tag)
            .map(move |result| {
                sync_read_pool_metrics_to_current_tracker(true);
                let _ = tx.send(result);
                drop(memory_quota_guard);
            });
        let bytes =
            self.allocated_bytes + self.remote_dispatch_precharge_bytes + mem::size_of_val(&future);
        let pool = self.pool;
        let memory_quota_guard = self.memory_quota_guard;
        let priority = self.priority;
        let keyspace_id = self.keyspace_id;
        let task_id = self.task_id;
        let identity = self.identity;
        let memory_limit = self.memory_limit;
        // Capture the parsing tracker before the caller restores its TLS token.
        TrackedFuture::new(async move {
            let options = if let (Some(controller), Some(identity)) =
                (pool.cop_fairness(), identity)
            {
                match controller.admit(
                    identity.keyspace,
                    identity.digest,
                    identity.statement,
                    0,
                    pool.local_cop_limits(memory_limit),
                ) {
                    Some(request) => {
                        memory_quota_guard
                            .lock()
                            .unwrap()
                            .attach_cop_memory(request.memory());
                        options.with_cop_request(Some(request))
                    }
                    None if controller.enforcing() => return Err(Error::MaxPendingTasksExceeded),
                    None => options,
                }
            } else {
                options
            };
            memory_quota_guard.lock().unwrap().alloc(bytes)?;
            pool.spawn_with_options(future, priority, keyspace_id, task_id, options)
                .map_err(|_| Error::MaxPendingTasksExceeded)?;
            rx.await.map_err(|_| Error::MaxPendingTasksExceeded)?
        })
    }
}

fn check_bucket_version(buckets: &pd_client::BucketMeta, req_ctx: &ReqContext) -> Result<()> {
    if buckets.version <= req_ctx.context.buckets_version {
        return Ok(());
    }
    // Only return `BucketVersionNotMatch` when the request spans more than one
    // internal bucket boundary; empty `ranges` cover no keys.
    let Some((lower, upper)) = req_ctx.encoded_key_span() else {
        return Ok(());
    };
    if buckets.span_count(&lower, &upper) > 1 {
        let mut bucket_not_match = errorpb::BucketVersionNotMatch::default();
        bucket_not_match.set_version(buckets.version);
        bucket_not_match.set_keys(buckets.keys.clone().into());
        let mut err = errorpb::Error::default();
        err.set_bucket_version_not_match(bucket_not_match);
        return Err(Error::Region(err));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use pd_client::BucketMeta;
    use tikv_util::codec::bytes::encode_bytes_maybe_empty;

    use super::*;
    use crate::coprocessor::tests::req_ctx;

    #[test]
    fn test_check_bucket_version_handles_unbounded_and_empty_ranges() {
        let buckets = BucketMeta {
            version: 5,
            keys: [b"a".as_slice(), b"g", b"p", b""]
                .map(encode_bytes_maybe_empty)
                .into(),
            ..Default::default()
        };
        let check = |version, ranges: &[(&[u8], &[u8])]| {
            let mut ctx = kvrpcpb::Context::default();
            ctx.set_buckets_version(version);
            check_bucket_version(&buckets, &req_ctx(ctx, ranges, false))
        };
        let open = [(b"b".as_slice(), b"".as_slice())];
        check(1, &[]).unwrap();
        check(5, &open).unwrap();
        check(1, &[(b"g", b"")]).unwrap();
        check(1, &[(b"g", b"p")]).unwrap();
        let Err(Error::Region(err)) = check(1, &open) else {
            panic!("expected BucketVersionNotMatch");
        };
        assert_eq!(err.get_bucket_version_not_match().get_version(), 5);
    }
}
