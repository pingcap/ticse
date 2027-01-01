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
    /// Sends the top request and its batch tasks as one V2 request. If the
    /// worker cannot take the batch, each task sends its prepared request
    /// alone over V1. Each task's read-pool task gets its result and records
    /// the request's metrics as V1 does.
    pub(super) fn handle_remote_analyze_batch(
        &self,
        mut request: coppb::Request,
        peer: Option<String>,
        remote_ctx: RemoteContext,
        worker_addr: Arc<str>,
    ) -> future::BoxFuture<'static, TracedResponse> {
        let deadline = Deadline::from_now(max_execution_duration(
            request.get_context(),
            self.max_handle_duration,
        ));
        let execute_serially = request.get_execute_batch_tasks_serially();
        let resource_tag = self.resource_tag_factory.new_tag(request.get_context());
        let mut tasks = request.take_tasks();
        let grpc_req_size = request.compute_size() as u64;
        let children = tasks
            .iter_mut()
            .map(|task| Self::make_store_batch_request(&request, task))
            .map(|(request, id)| {
                let future = self.prepare_analyze_batch_task(
                    request,
                    peer.clone(),
                    deadline,
                    Arc::clone(&worker_addr),
                );
                async move { (id, future.await) }
            })
            .collect();
        let top = self.prepare_analyze_batch_task(request, peer, deadline, worker_addr);
        let batch = async move {
            record_network_in_bytes(grpc_req_size);
            let (top, children) = collect_store_batch_task_responses(
                top,
                ordered_batch_task_stream(children, execute_serially),
                execute_serially,
            )
            .await;
            let requests = children
                .iter()
                .map(|(id, task)| task.remote_request().map(|request| (*id, request)))
                .collect::<Option<Vec<_>>>();
            let outcome = match (top.remote_request(), requests) {
                (Some(top_request), Some(requests)) => {
                    try_remote_analyze_batch(execute_serially, &top_request, &requests).await
                }
                _ => Ok(Err(AnalyzeBatchFallback::TaskNotPrepared)),
            };
            let (result, reason) = match &outcome {
                Ok(Ok(_)) => ("v2", ""),
                Ok(Err(fallback)) => ("v1", fallback.as_str()),
                Err(_) => ("error", ""),
            };
            COPR_REMOTE_ANALYZE_BATCH_TOTAL
                .with_label_values(&[result, reason])
                .inc();
            let response = match outcome {
                Ok(Ok(response)) => Self::complete_analyze_batch(top, children, response).await,
                Ok(Err(_)) => {
                    let top = top.send_unbatched();
                    let children = children
                        .into_iter()
                        .map(|(id, task)| async move {
                            BatchTaskOutput::from_handler_output(
                                id,
                                HandlerOutput::ready_traced(task.send_unbatched().await),
                            )
                        })
                        .collect();
                    let (top, children) = collect_store_batch_task_responses(
                        top,
                        ordered_batch_task_stream(children, execute_serially),
                        execute_serially,
                    )
                    .await;
                    attach_batch_task_outputs(top, children)
                }
                Err(error) => Self::fail_analyze_batch(top, children, error).await,
            };
            Self::record_response_bytes(&response);
            Ok(response)
        }
        .in_resource_metering_tag(resource_tag)
        .boxed();
        // gRPC polls the returned future on the thread that wakes it, such as
        // a task's read-pool thread with that task's tag attached. Run the
        // batch as its own task, so that its tag never nests in another.
        async move {
            run_on_remote_runtime(&remote_ctx, "remote Analyze batch", batch)
                .await
                .unwrap_or_else(|error| make_error_response(error).into())
        }
        .boxed()
    }

    /// Parses one task of a remote Analyze batch. The returned future submits
    /// the task's read-pool task when it is first polled, and yields once the
    /// task's remote request is ready or the task is done.
    fn prepare_analyze_batch_task(
        &self,
        request: coppb::Request,
        peer: Option<String>,
        deadline: Deadline,
        worker_addr: Arc<str>,
    ) -> future::BoxFuture<'static, AnalyzeBatchTask<E::Snap>> {
        let previous = get_tls_tracker_token();
        let (tracker_guard, parsed) = self.parse_store_batch_task(request, peer, Some(worker_addr));
        let parsed = match parsed {
            Ok(mut parsed) => {
                // Every task of the batch shares the batch's deadline.
                Arc::make_mut(&mut parsed.req_ctx.0).deadline = deadline;
                parsed
            }
            Err(error) => {
                set_tls_tracker_token(previous);
                return future::ready(AnalyzeBatchTask::Done(make_error_response(error).into()))
                    .boxed();
            }
        };
        let ParseCopRequestResult {
            req_ctx,
            req_tag,
            execution_builder,
            remote_dispatch_precharge_bytes,
        } = parsed;
        let mut tracker = Box::new(Tracker::new(req_ctx, req_tag, self.slow_log_threshold));
        let submission =
            ReadPoolSubmission::new(self, &tracker, req_tag, remote_dispatch_precharge_bytes);
        let memory_quota_guard = Arc::clone(&submission.memory_quota_guard);
        let tracker_token = submission.tracker_token;
        let (request_tx, request_rx) = oneshot::channel();
        let (result_tx, result_rx) = oneshot::channel::<Result<TracedResponse>>();
        let future = async move {
            let prepared = timeout_at(
                deadline,
                Self::prepare_unary_request(
                    &mut tracker,
                    execution_builder,
                    remote_dispatch_precharge_bytes,
                    &Some(memory_quota_guard),
                ),
            )
            .await
            .map_err(Error::from)
            .and_then(|result| result);
            let (handler, buckets_version) = match prepared {
                Ok((RequestExecution::RemoteAnalyze(handler), buckets_version)) => {
                    (handler, buckets_version)
                }
                // The batch expects a prepared Analyze request from every task.
                Ok((RequestExecution::Handler(_), _)) => {
                    let error = Error::Other("remote Analyze worker is unavailable".to_owned());
                    return Ok(make_error_response(error).into());
                }
                Err(error) => return Ok(make_error_response(error).into()),
            };
            tracker.on_slow_down();
            tracker.on_begin_all_items();
            let output = Self::wait_for_analyze_batch(
                &mut tracker,
                handler,
                request_tx,
                result_rx,
                deadline,
                buckets_version,
            )
            .await?;
            Ok(output.response)
        };
        let task = submission.spawn(future, ReadPoolTaskOptions::default());
        set_tls_tracker_token(previous);
        // Fill the details once the read-pool task has synced its metrics to
        // the tracker.
        let task = async move {
            let _tracker_guard = tracker_guard;
            let mut response = task.await?;
            Self::fill_store_exec_details(&mut response, tracker_token);
            Ok(response)
        }
        .boxed();
        async move {
            let done = |result: Result<TracedResponse>| {
                AnalyzeBatchTask::Done(
                    result.unwrap_or_else(|error| make_error_response(error).into()),
                )
            };
            match future::select(task, request_rx).await {
                future::Either::Right((Ok(request), output)) => AnalyzeBatchTask::Prepared {
                    request,
                    waiting: WaitingTask { result_tx, output },
                },
                future::Either::Right((Err(_), task)) => done(task.await),
                future::Either::Left((result, _)) => done(result),
            }
        }
        .boxed()
    }

    /// Sends the task's remote request to the batch, and waits for the batch to
    /// return the result.
    async fn wait_for_analyze_batch(
        tracker: &mut Tracker<E>,
        mut handler: RemoteAnalyzeHandler<E::Snap>,
        request_tx: oneshot::Sender<Arc<RemoteAnalyzeRequest<E::Snap>>>,
        result_rx: oneshot::Receiver<Result<TracedResponse>>,
        deadline: Deadline,
        buckets_version: u64,
    ) -> Result<HandlerOutput> {
        if request_tx.send(Arc::clone(&handler.request)).is_err() {
            return Err(Error::Other("remote Analyze request aborted".to_owned()));
        }
        // Keep the admitted task and its tracker here. Only the batch sends
        // HTTP; this wait does not block a thread.
        let result = match track(timeout_at(deadline, result_rx), tracker).await {
            Ok(result) => {
                result.map_err(|_| Error::Other("remote Analyze request aborted".to_owned()))?
            }
            Err(error) => Err(error.into()),
        };
        let result = result.map(|response| handler.handle_remote_response(response));
        Ok(Self::finish_unary_request(
            tracker,
            &mut handler,
            result,
            buckets_version,
            None,
        ))
    }

    async fn complete_analyze_batch(
        top: AnalyzeBatchTask<E::Snap>,
        children: Vec<(u64, AnalyzeBatchTask<E::Snap>)>,
        mut response: TracedResponse,
    ) -> TracedResponse {
        let mut items = response
            .get_batch_responses()
            .iter()
            .map(|item| (item.get_task_id(), item))
            .collect::<HashMap<_, _>>();
        let exec_details_response = |details: &kvrpcpb::ExecDetailsV2| -> TracedResponse {
            let mut item = coppb::Response::default();
            item.set_exec_details_v2(details.clone());
            item.into()
        };
        let top_result = top.complete(Ok(exec_details_response(response.get_exec_details_v2())));
        let child_results = children
            .into_iter()
            .map(|(id, task)| {
                let result = items
                    .remove(&id)
                    .map(|item| Ok(exec_details_response(item.get_exec_details_v2())))
                    .unwrap_or_else(|| {
                        Err(Error::Other(
                            "remote Analyze batch has no item result".to_owned(),
                        ))
                    });
                let completion = task.complete(result);
                async move { (id, completion.await) }
            })
            .collect::<Vec<_>>();
        let (top, children) = futures::join!(top_result, join_all(child_results));
        // A task can panic while finishing its local stats after the worker
        // has merged its data. We can no longer remove just that item.
        if matches!(top, Err(Error::Panicked))
            || children
                .iter()
                .any(|(_, result)| matches!(result, Err(Error::Panicked)))
        {
            return make_error_response(Error::Panicked).into();
        }
        // As in V1, TiDB gets the store's timing, and the worker's scan details.
        if let Ok(mut top) = top {
            response.exec_details = mem::take(&mut top.exec_details);
            response.latest_buckets_version = top.latest_buckets_version;
            Self::move_store_time_details(
                response.mut_exec_details_v2(),
                top.mut_exec_details_v2(),
            );
        }
        let mut children = children.into_iter().collect::<HashMap<_, _>>();
        for item in response.mut_batch_responses().iter_mut() {
            if let Some(Ok(mut completed)) = children.remove(&item.get_task_id()) {
                Self::move_store_time_details(
                    item.mut_exec_details_v2(),
                    completed.mut_exec_details_v2(),
                );
            }
        }
        response
    }

    async fn fail_analyze_batch(
        top: AnalyzeBatchTask<E::Snap>,
        children: Vec<(u64, AnalyzeBatchTask<E::Snap>)>,
        error: Error,
    ) -> TracedResponse {
        let message = error.to_string();
        let top = top.complete(Err(error));
        let children = children
            .into_iter()
            .map(|(_, task)| task.complete(Err(Error::Other(message.clone()))));
        let (top, _) = futures::join!(top, join_all(children));
        top.unwrap_or_else(|error| make_error_response(error).into())
    }

    fn move_store_time_details(
        dest: &mut kvrpcpb::ExecDetailsV2,
        source: &mut kvrpcpb::ExecDetailsV2,
    ) {
        dest.time_detail = mem::take(&mut source.time_detail);
        dest.time_detail_v2 = mem::take(&mut source.time_detail_v2);
        dest.read_pool_task_details = mem::take(&mut source.read_pool_task_details);
    }
}

type TaskOutput = future::BoxFuture<'static, Result<TracedResponse>>;

/// One task of a remote Analyze batch, as the batch sees it.
enum AnalyzeBatchTask<Snap> {
    /// Its request is ready to send, and its read-pool task waits for the
    /// result.
    Prepared {
        request: Arc<RemoteAnalyzeRequest<Snap>>,
        waiting: WaitingTask,
    },
    /// It has its response: its preparation failed.
    Done(TracedResponse),
}

impl<Snap: Snapshot + 'static> AnalyzeBatchTask<Snap> {
    fn remote_request(&self) -> Option<Arc<RemoteAnalyzeRequest<Snap>>> {
        match self {
            Self::Prepared { request, .. } => Some(Arc::clone(request)),
            Self::Done(_) => None,
        }
    }

    /// Completes the task with `result`, and yields its response.
    fn complete(self, result: Result<TracedResponse>) -> TaskOutput {
        match self {
            Self::Prepared { waiting, .. } => waiting.complete(result),
            Self::Done(response) => future::ready(Ok(response)).boxed(),
        }
    }

    /// Sends the request alone over V1, and completes the task with the
    /// result.
    async fn send_unbatched(self) -> TracedResponse {
        match self {
            Self::Done(response) => response,
            Self::Prepared { request, waiting } => {
                let result = request.send().await;
                waiting
                    .complete(result)
                    .await
                    .unwrap_or_else(|error| make_error_response(error).into())
            }
        }
    }
}

/// The read-pool task of a prepared batch task, which waits for its result.
struct WaitingTask {
    result_tx: oneshot::Sender<Result<TracedResponse>>,
    output: TaskOutput,
}

impl WaitingTask {
    /// Sends `result` to the read-pool task, and yields the task's response.
    fn complete(self, result: Result<TracedResponse>) -> TaskOutput {
        let _ = self.result_tx.send(result);
        self.output
    }
}
