// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// #[PerformanceCriticalPath]
use std::sync::atomic::{AtomicU64, Ordering};

use collections::HashMap;
use tikv_util::Either;
use txn_types::{Key, TimeStamp};

use crate::storage::{
    Snapshot,
    metrics::{ASYNC_RESOLVE_LOCK_INCOMPATIBLE_COUNTER, CommandKind},
    mvcc::SnapshotReader,
    txn::{
        ProcessResult, RESOLVE_LOCK_BATCH_SIZE, Result,
        commands::{Command, CommandExt, ReadCommand, ReadContext, ResolveLock, TypedCommand},
        sched_pool::tls_collect_keyread_histogram_vec,
    },
};

const ASYNC_RESOLVE_LOCK_INCOMPATIBLE_LOG_INTERVAL_SECS: u64 = 60;
static LAST_ASYNC_RESOLVE_LOCK_INCOMPATIBLE_LOG_SECS: AtomicU64 = AtomicU64::new(u64::MAX);

fn should_log_async_resolve_lock_incompatible() -> bool {
    let now_secs = tikv_util::time::Instant::now_coarse().second().max(0) as u64;
    let mut last = LAST_ASYNC_RESOLVE_LOCK_INCOMPATIBLE_LOG_SECS.load(Ordering::Relaxed);
    loop {
        if last != u64::MAX
            && now_secs.saturating_sub(last) < ASYNC_RESOLVE_LOCK_INCOMPATIBLE_LOG_INTERVAL_SECS
        {
            return false;
        }
        match LAST_ASYNC_RESOLVE_LOCK_INCOMPATIBLE_LOG_SECS.compare_exchange_weak(
            last,
            now_secs,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return true,
            Err(current) => last = current,
        }
    }
}

command! {
    /// Scan locks for resolving according to `txn_status`.
    ///
    /// During the GC operation, this should be called to find out stale locks whose timestamp is
    /// before safe point.
    /// This should followed by a `ResolveLock`.
    ResolveLockReadPhase:
        cmd_ty => (),
        display => "kv::resolve_lock_readphase {:?} scan_key({:?}) | {:?}", (txn_status, scan_key, ctx),
        content => {
            /// Maps lock_ts to commit_ts. See ./resolve_lock.rs for details.
            txn_status: HashMap<TimeStamp, TimeStamp>,
            scan_key: Option<Key>,
            is_background: bool,
        }
}

impl CommandExt for ResolveLockReadPhase {
    ctx!();
    request_type!(KvResolveLock);
    property!(readonly);

    #[inline]
    fn tag(&self) -> CommandKind {
        if self.is_background {
            CommandKind::resolve_lock_background
        } else {
            CommandKind::resolve_lock
        }
    }

    fn write_bytes(&self) -> usize {
        0
    }

    gen_lock!(empty);
}

#[maybe_async::async_trait]
impl<S: Snapshot + 'static> ReadCommand<S> for ResolveLockReadPhase {
    #[maybe_async]
    async fn process_read(self, snapshot: S, context: ReadContext<'_>) -> Result<ProcessResult> {
        let tag = self.tag();
        let (ctx, txn_status, is_background) = (self.ctx, self.txn_status, self.is_background);
        let mut reader = SnapshotReader::new_with_ctx_and_policy(
            TimeStamp::default(),
            snapshot,
            &ctx,
            context.txn_protocol_policy,
        );
        let result = reader
            .scan_locks(
                self.scan_key.as_ref(),
                None,
                |lock| txn_status.contains_key(&lock.ts),
                RESOLVE_LOCK_BATCH_SIZE,
            )
            .await;
        context.statistics.add(&reader.take_statistics());
        let (kv_pairs, has_remain) = result?;
        let mut flatten_pairs = Vec::with_capacity(kv_pairs.len());
        for (key, lock_or_shared) in kv_pairs {
            match lock_or_shared {
                Either::Left(lock) => {
                    flatten_pairs.push((key, lock));
                    super::check_command_batch_reschedule(flatten_pairs.len()).await;
                }
                Either::Right(mut shared_locks) => {
                    let ts_to_process: Vec<_> = shared_locks
                        .iter_ts()
                        .filter(|ts| txn_status.contains_key(ts))
                        .cloned()
                        .collect();
                    if !ts_to_process.is_empty() {
                        if let Err(err) = reader.validate_shared_lock_declaration() {
                            if is_background {
                                ASYNC_RESOLVE_LOCK_INCOMPATIBLE_COUNTER.inc();
                                if should_log_async_resolve_lock_incompatible() {
                                    warn!(
                                        "async resolve-lock batch stopped by transaction protocol incompatibility";
                                        "region_id" => ctx.get_region_id(),
                                        "request_origin" => ?ctx.get_request_origin(),
                                        "txn_protocol_version" => ctx.get_txn_protocol_version(),
                                        "request_source" => ctx.get_request_source(),
                                    );
                                }
                            }
                            return Err(err.into());
                        }
                    }
                    for ts in ts_to_process {
                        if let Some(lock) = shared_locks
                            .get_lock(&ts)
                            .map_err(crate::storage::mvcc::Error::from)
                            .map_err(crate::storage::txn::Error::from)?
                        {
                            flatten_pairs.push((key.clone(), lock.clone()));
                            super::check_command_batch_reschedule(flatten_pairs.len()).await;
                        }
                    }
                }
            }
        }
        tls_collect_keyread_histogram_vec(tag.get_str(), flatten_pairs.len() as f64);

        if flatten_pairs.is_empty() {
            Ok(ProcessResult::Res)
        } else {
            let next_scan_key = if has_remain {
                // There might be more locks.
                flatten_pairs.last().map(|(k, _lock)| k.clone())
            } else {
                // All locks are scanned
                None
            };
            let next_cmd = ResolveLock {
                ctx,
                deadline: self.deadline,
                txn_status,
                scan_key: next_scan_key,
                key_locks: flatten_pairs,
                txn_file_status: Default::default(),
                is_background,
            };
            Ok(ProcessResult::NextCommand {
                cmd: Command::ResolveLock(next_cmd),
            })
        }
    }
}
