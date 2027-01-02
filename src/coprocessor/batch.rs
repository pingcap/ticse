// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Batch assembly. Only the worker merges Analyze data; stores use the same
//! assembly without merging results.

use std::sync::Arc;

use kvproto::coprocessor as coppb;
use tikv_alloc::trace::MemoryTraceGuard;
use tokio::task::yield_now;

use super::{
    HandlerOutput, HandlerOutputState, MergeableResult, ResponseMaterializationFailure,
    TracedResponse,
    endpoint::{make_error_batch_response, make_error_response},
    interceptors::CatchCopPanic,
};

/// A batched task response with an optional unserialized result. While the
/// result is present, `response.data` is empty; it is either merged into the
/// top task or serialized by `into_response`. The response rides in its trace
/// guard so its data stays accounted until it is attached or dropped.
pub(super) struct BatchTaskOutput {
    response: MemoryTraceGuard<coppb::StoreBatchTaskResponse>,
    mergeable_result: Option<Box<dyn MergeableResult>>,
}

impl BatchTaskOutput {
    pub(super) fn from_handler_output(task_id: u64, output: HandlerOutput) -> Self {
        let HandlerOutput { response, state } = output;
        let mergeable_result = match state {
            HandlerOutputState::Ready => None,
            HandlerOutputState::Mergeable(result) => Some(result),
        };
        // Carry the trace guard along so the moved data stays accounted until
        // attachment.
        let response = response.map(|mut response| {
            let mut batch_response = coppb::StoreBatchTaskResponse::default();
            batch_response.set_task_id(task_id);
            batch_response.set_data(response.take_data());
            if let Some(error) = response.region_error.take() {
                batch_response.set_region_error(error);
            }
            if let Some(lock) = response.locked.take() {
                batch_response.set_locked(lock);
            }
            batch_response.set_other_error(response.take_other_error());
            // Keep the execution details the handler collected; the client
            // reads this task's stats from them.
            batch_response.set_exec_details_v2(response.take_exec_details_v2());
            batch_response
        });
        Self {
            response,
            mergeable_result,
        }
    }

    /// Materializes an unmerged result, confining serialization errors to this
    /// task.
    fn into_response(mut self) -> MemoryTraceGuard<coppb::StoreBatchTaskResponse> {
        if let Some(result) = self.mergeable_result {
            match result.into_data() {
                Ok(data) => {
                    self.response.set_data(data);
                    let data_capacity = self.response.data.capacity();
                    self.response.retrace(data_capacity);
                }
                Err(error) => make_error_batch_response(&mut self.response, error),
            }
        }
        self.response
    }
}

/// Merges compatible batch results into the top result and serializes the rest
/// as per-task responses identified by task ID.
///
/// It yields between tasks so that cancellation can stop a long merge. It does
/// not enforce the execution deadline: the scans have already finished, and a
/// timeout here would discard their results. The caller records bytes only for
/// the response it returns.
pub(super) async fn merge_batch_task_responses(
    mut output: HandlerOutput,
    batch_outputs: Vec<BatchTaskOutput>,
) -> super::Result<TracedResponse> {
    // Once merging begins, a panic invalidates all data and acknowledgments.
    CatchCopPanic(async move {
        let merge_batch_results = matches!(&output.state, HandlerOutputState::Mergeable(_))
            && !unary_response_has_error(&output.response);
        let mut batch_responses = Vec::with_capacity(batch_outputs.len());

        for mut batch_output in batch_outputs {
            let can_merge = merge_batch_results
                && !batch_response_has_error(&batch_output.response)
                && batch_output.mergeable_result.is_some();
            if can_merge {
                debug_assert!(batch_output.response.get_data().is_empty());
                let HandlerOutputState::Mergeable(result) = &mut output.state else {
                    unreachable!("batch merging requires a mergeable top result");
                };
                result.merge(batch_output.mergeable_result.take().unwrap());
                batch_output.response.set_data_merged_into_response(true);
            }
            batch_responses.push(batch_output.into_response());
            yield_now().await;
        }

        fail_point!("coprocessor_batch_after_merge");
        finalize_batch_merge_response(output, batch_responses)
    })
    .await
}

/// Attaches already executed store tasks without merging their data.
pub(super) fn attach_batch_task_outputs(
    response: TracedResponse,
    children: Vec<BatchTaskOutput>,
) -> TracedResponse {
    attach_batch_responses(
        response,
        children
            .into_iter()
            .map(BatchTaskOutput::into_response)
            .collect(),
    )
}

/// Materializes the response produced by the batch merge path.
fn finalize_batch_merge_response(
    output: HandlerOutput,
    batch_responses: Vec<MemoryTraceGuard<coppb::StoreBatchTaskResponse>>,
) -> super::Result<TracedResponse> {
    let merged_batch_result = batch_responses
        .iter()
        .any(|response| response.get_data_merged_into_response());
    let batch_data_len: u64 = batch_responses
        .iter()
        .map(|response| response.get_data().len() as u64)
        .sum();
    let mut response = match output.into_response() {
        Ok(response) => response,
        // Once a child result has been merged it cannot be recovered for an
        // individual response. No acknowledgments or partial data are returned,
        // so a retry cannot lose or double-count results.
        Err(ResponseMaterializationFailure { error, .. }) if merged_batch_result => {
            return Err(error);
        }
        // Without a merged child, confine serialization failure to the top task
        // and preserve its trace guard for the attached batch responses.
        Err(ResponseMaterializationFailure {
            error,
            partial_response,
        }) => {
            let mut response = (*partial_response).map(|_| make_error_response(error));
            let data_capacity = response.data.capacity();
            response.retrace(data_capacity);
            response
        }
    };
    let response_bytes = response.get_data().len() as u64 + batch_data_len;
    response
        .mut_exec_details_v2()
        .mut_ru_v2()
        .set_coprocessor_response_bytes(response_bytes);
    Ok(attach_batch_responses(response, batch_responses))
}

fn unary_response_has_error(response: &coppb::Response) -> bool {
    response.has_region_error() || response.has_locked() || !response.get_other_error().is_empty()
}

fn batch_response_has_error(response: &coppb::StoreBatchTaskResponse) -> bool {
    response.has_region_error() || response.has_locked() || !response.get_other_error().is_empty()
}

/// Attaches per-task responses and rebuilds the trace guard so the combined
/// data stays accounted until the response drops. The guard keeps the top
/// response's node, adopting the first tracked batch response's node when the
/// top is untracked (e.g. a top task error); with no tracked participant the
/// response stays untracked.
fn attach_batch_responses(
    mut response: TracedResponse,
    batch_responses: Vec<MemoryTraceGuard<coppb::StoreBatchTaskResponse>>,
) -> TracedResponse {
    let node = response.trace_node().or_else(|| {
        batch_responses
            .iter()
            .find_map(|response| response.trace_node())
    });
    // Batched tasks are clones of the top request, so every tracked
    // participant shares one node and adoption cannot misattribute memory.
    debug_assert!(node.as_ref().is_none_or(|node| {
        batch_responses
            .iter()
            .filter_map(|response| response.trace_node())
            .all(|child| Arc::ptr_eq(node, &child))
    }));
    if batch_responses.is_empty() {
        let bytes = response.data.capacity();
        response.retrace(bytes);
        return response;
    }
    let mut reservations = Vec::new();
    reservations.extend(response.take_reservation());
    let mut response = response.consume();
    response.set_batch_responses(
        batch_responses
            .into_iter()
            .map(|mut response| {
                reservations.extend(response.take_reservation());
                response.consume()
            })
            .collect::<Vec<_>>()
            .into(),
    );
    let retained_capacity = response
        .get_batch_responses()
        .iter()
        .fold(response.data.capacity(), |capacity, batch_response| {
            capacity.saturating_add(batch_response.data.capacity())
        });
    let mut response = match node {
        Some(node) => node.trace_guard(response, retained_capacity),
        None => response.into(),
    };
    if !reservations.is_empty() {
        response.hold_reservation(reservations);
    }
    response
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::executor::block_on;
    use tikv_alloc::{MemoryTrace, mem_trace};

    use super::{super::Error, *};

    fn mergeable_output(
        response: coppb::Response,
        result: Box<dyn MergeableResult>,
        trace: &Arc<MemoryTrace>,
    ) -> HandlerOutput {
        let capacity = response.data.capacity();
        HandlerOutput {
            response: trace.trace_guard(response, capacity),
            state: HandlerOutputState::Mergeable(result),
        }
    }

    fn bytes_output(data: Vec<u8>, trace: &Arc<MemoryTrace>) -> HandlerOutput {
        mergeable_output(
            coppb::Response::default(),
            Box::new(BytesResult(data)),
            trace,
        )
    }

    struct BytesResult(Vec<u8>);

    impl MergeableResult for BytesResult {
        fn merge(&mut self, other: Box<dyn MergeableResult>) {
            let mut other = (other as Box<dyn std::any::Any>)
                .downcast::<BytesResult>()
                .unwrap();
            self.0.append(&mut other.0);
        }

        fn into_data(self: Box<Self>) -> super::super::Result<Vec<u8>> {
            Ok(self.0)
        }
    }

    struct FailingResult;

    impl MergeableResult for FailingResult {
        fn merge(&mut self, _other: Box<dyn MergeableResult>) {}

        fn into_data(self: Box<Self>) -> super::super::Result<Vec<u8>> {
            Err(Error::Other("synthetic serialization failure".to_owned()))
        }
    }

    #[test]
    fn test_worker_batch_internalizes_top_and_child_errors() {
        let mut region_error = kvproto::errorpb::Error::default();
        region_error.set_message("top region error".to_owned());
        let mut lock = kvproto::kvrpcpb::LockInfo::default();
        lock.set_key(b"locked-key".to_vec());
        let response = block_on(super::super::endpoint::finalize_remote_cop_batch(
            Err(Error::Region(region_error)),
            vec![
                (7, Err(Error::Locked(lock))),
                (8, Err(Error::Other("child error".to_owned()))),
                (9, Err(Error::Panicked)),
            ],
        ))
        .unwrap();

        assert_eq!(
            response.get_region_error().get_message(),
            "top region error"
        );
        assert_eq!(response.get_batch_responses().len(), 3);
        assert_eq!(response.get_batch_responses()[0].get_task_id(), 7);
        assert_eq!(
            response.get_batch_responses()[0].get_locked().get_key(),
            b"locked-key"
        );
        assert_eq!(response.get_batch_responses()[1].get_task_id(), 8);
        assert_eq!(
            response.get_batch_responses()[1].get_other_error(),
            "child error"
        );
        let failed = &response.get_batch_responses()[2];
        assert_eq!(failed.get_task_id(), 9);
        assert_eq!(failed.get_other_error(), "coprocessor request panicked");
    }

    #[test]
    fn test_merge_materializes_once_and_marks_child() {
        let trace = mem_trace!(worker_batch_merge);
        let top = bytes_output(vec![1], &trace);
        let child = bytes_output(vec![2], &trace);

        let response = block_on(merge_batch_task_responses(
            top,
            vec![BatchTaskOutput::from_handler_output(7, child)],
        ))
        .unwrap();

        assert_eq!(response.get_data(), &[1, 2]);
        assert_eq!(response.get_batch_responses().len(), 1);
        assert_eq!(response.get_batch_responses()[0].get_task_id(), 7);
        assert!(response.get_batch_responses()[0].get_data_merged_into_response());
        assert!(response.get_batch_responses()[0].get_data().is_empty());
        assert_eq!(
            response
                .get_exec_details_v2()
                .get_ru_v2()
                .get_coprocessor_response_bytes(),
            2
        );
        drop(response);
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_serialization_errors_stay_per_task_with_exact_trace() {
        // A failing child keeps its task and error, an untraced top adopts the
        // traced child's node, and the trace equals the retained capacities.
        let trace = mem_trace!(worker_batch_serialization_errors);
        let mut top = coppb::Response::default();
        top.set_other_error("top error".to_owned());
        let top = HandlerOutput::ready(top);
        let mut partial = coppb::Response::default();
        partial.set_data(Vec::with_capacity(5));
        let failing = mergeable_output(partial, Box::new(FailingResult), &trace);
        let ok = bytes_output(vec![7], &trace);

        let response = block_on(merge_batch_task_responses(
            top,
            vec![
                BatchTaskOutput::from_handler_output(7, failing),
                BatchTaskOutput::from_handler_output(9, ok),
            ],
        ))
        .unwrap();

        assert_eq!(response.get_other_error(), "top error");
        let children = response.get_batch_responses();
        assert_eq!(children[0].get_task_id(), 7);
        assert!(!children[0].get_other_error().is_empty());
        assert_eq!(children[1].get_task_id(), 9);
        assert_eq!(children[1].get_data(), &[7]);
        assert!(
            children
                .iter()
                .all(|child| !child.get_data_merged_into_response())
        );
        assert_eq!(
            trace.sum(),
            response.data.capacity() + children[0].data.capacity() + children[1].data.capacity()
        );
        drop(response);
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_merge_panic_discards_already_merged_children() {
        let trace = mem_trace!(worker_batch_merge_panic);
        // The second child fails BytesResult's downcast after the first merge.
        let mut partial = coppb::Response::default();
        partial.set_data(Vec::with_capacity(16));
        let wrong_type = mergeable_output(partial, Box::new(FailingResult), &trace);
        assert!(trace.sum() > 0);
        let response = block_on(merge_batch_task_responses(
            bytes_output(vec![1], &trace),
            vec![
                BatchTaskOutput::from_handler_output(7, bytes_output(vec![2], &trace)),
                BatchTaskOutput::from_handler_output(8, wrong_type),
            ],
        ));
        assert!(matches!(response, Err(Error::Panicked)));
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_merged_child_and_top_failure_return_no_partial_response() {
        let trace = mem_trace!(worker_batch_merged_top_failure);
        let top = mergeable_output(coppb::Response::default(), Box::new(FailingResult), &trace);
        let child = bytes_output(vec![1], &trace);

        let response = block_on(merge_batch_task_responses(
            top,
            vec![BatchTaskOutput::from_handler_output(7, child)],
        ));

        assert!(matches!(response, Err(Error::Other(_))));
        assert_eq!(trace.sum(), 0);
    }
}
