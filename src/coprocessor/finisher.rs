// Copyright 2026 PingCAP, Inc.

//! Serializes large results on threads of their own.
//!
//! The result of an `ANALYZE` request can take more than 10 ms to serialize,
//! and nothing in between could give up the thread. A thread that also serves
//! writes must not be held that long.

use std::{sync::OnceLock, thread, time::Duration};

use cpu_time::ThreadTime;
use crossbeam::channel::{Sender, unbounded};
use file_system::{IoType, set_io_type};
use futures::channel::oneshot;
use resource_metering::ResourceMeteringTag;
use tikv_util::{
    sys::thread::{StdThreadBuildWrapper, UNIFIED_READ_POOL_THREAD, set_priority},
    warn,
    yatp_pool::YatpDispatchContext,
};

use super::{Error, MergeableResult, Result};

/// A smaller result takes about half a millisecond at most, which is less than
/// a wait for another thread can cost.
const MIN_SIZE: usize = 512 * 1024;

const THREADS: usize = 2;

/// Nobody waits for such a result as urgently as for other reads and writes.
const NICE: i32 = 10;

struct Job {
    result: Box<dyn MergeableResult>,
    resource_tag: ResourceMeteringTag,
    done: oneshot::Sender<(Result<Vec<u8>>, Duration)>,
}

impl Job {
    fn run(self) {
        // The request may have reached its deadline while this waited.
        if self.done.is_canceled() {
            return;
        }
        let _tag = self.resource_tag.attach();
        let timer = ThreadTime::now();
        // This also frees the result, which takes long too.
        let data = self.result.into_data();
        let _ = self.done.send((data, timer.elapsed()));
    }
}

fn finisher() -> &'static Sender<Job> {
    static FINISHER: OnceLock<Sender<Job>> = OnceLock::new();
    FINISHER.get_or_init(|| {
        let (sender, receiver) = unbounded::<Job>();
        for i in 0..THREADS {
            let receiver = receiver.clone();
            thread::Builder::new()
                // With this prefix, the CPU time counts as the read pool's.
                .name(format!("{UNIFIED_READ_POOL_THREAD}-finish-{i}"))
                .spawn_wrapper(move || {
                    set_io_type(IoType::ForegroundRead);
                    if let Err(e) = set_priority(NICE) {
                        warn!("failed to lower a thread's priority"; "err" => ?e);
                    }
                    receiver.into_iter().for_each(Job::run);
                })
                .expect("spawn a thread to serialize results");
        }
        sender
    })
}

/// Serializes `result`, on another thread if it is large and this thread also
/// serves other kinds of work. The CPU time counts as the current task's
/// either way.
pub(super) async fn into_data(
    result: Box<dyn MergeableResult>,
    resource_tag: &ResourceMeteringTag,
) -> Result<Vec<u8>> {
    if YatpDispatchContext::current_slice().is_none() || result.estimated_size() < MIN_SIZE {
        return result.into_data();
    }
    let (done, finished) = oneshot::channel();
    let job = Job {
        result,
        resource_tag: resource_tag.clone(),
        done,
    };
    finisher().send(job).expect("the finishers never exit");
    let (data, cpu_time) = finished
        .await
        .map_err(|_| Error::Other("serializing the result panicked".to_owned()))?;
    YatpDispatchContext::charge(cpu_time);
    data
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Instant};

    use futures::{FutureExt, executor::block_on};
    use resource_metering::ResourceTagFactory;
    use tikv_util::yatp_pool::{TaskMetadata, Turns};
    use tokio::runtime::Builder;

    use super::*;

    const CPU_TIME: Duration = Duration::from_millis(5);

    /// Serializes to the name of the thread that does it.
    struct Probe {
        size: usize,
        fails: bool,
    }

    impl MergeableResult for Probe {
        fn merge(&mut self, _other: Box<dyn MergeableResult>) {
            unreachable!()
        }

        fn estimated_size(&self) -> usize {
            self.size
        }

        fn into_data(self: Box<Self>) -> Result<Vec<u8>> {
            let timer = ThreadTime::now();
            while timer.elapsed() < CPU_TIME {}
            if self.fails {
                return Err(Error::Other("too bad".to_owned()));
            }
            Ok(thread::current().name().unwrap().as_bytes().to_vec())
        }
    }

    fn tag() -> ResourceMeteringTag {
        ResourceTagFactory::new_for_test().new_tag(&Default::default())
    }

    async fn finish(size: usize, fails: bool) -> Result<String> {
        let data = into_data(Box::new(Probe { size, fails }), &tag()).await?;
        Ok(String::from_utf8(data).unwrap())
    }

    #[test]
    fn test_only_large_results_leave_a_shared_thread() {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("shared")
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let turns = Turns::new(
            1,
            None,
            Arc::new(move |task| {
                handle.spawn(task);
            }),
        );
        let metadata = TaskMetadata {
            keyspace_id: 0,
            fair_cpu_admission: None,
        };
        let (tx, rx) = oneshot::channel();
        turns.spawn(metadata, 1, None, async move {
            let small = finish(MIN_SIZE - 1, false).await.unwrap();
            let small_charge = YatpDispatchContext::charged();
            let large = finish(MIN_SIZE, false).await.unwrap();
            let large_charge = YatpDispatchContext::charged();
            let error = finish(MIN_SIZE, true).await.unwrap_err();
            tx.send((small, small_charge, large, large_charge, error))
                .unwrap();
        });
        let (small, small_charge, large, large_charge, error) = runtime.block_on(rx).unwrap();
        assert_eq!(small, "shared");
        assert_eq!(small_charge, Duration::ZERO);
        assert!(large.starts_with("unified-read-pool-finish-"), "{}", large);
        assert!(large_charge >= CPU_TIME, "{:?}", large_charge);
        assert!(error.to_string().contains("too bad"), "{}", error);

        // A thread that serves only reads keeps its results.
        let name = finish(MIN_SIZE, false).now_or_never().unwrap().unwrap();
        assert_eq!(name, thread::current().name().unwrap());
    }

    #[test]
    fn test_skip_results_that_nobody_waits_for() {
        let job = |done| Job {
            result: Box::new(Probe {
                size: MIN_SIZE,
                fails: false,
            }),
            resource_tag: tag(),
            done,
        };
        let (done, finished) = oneshot::channel();
        drop(finished);
        let start = Instant::now();
        job(done).run();
        assert!(start.elapsed() < CPU_TIME);

        let (done, finished) = oneshot::channel();
        job(done).run();
        assert!(block_on(finished).unwrap().1 >= CPU_TIME);
    }
}
