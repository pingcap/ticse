// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    future::Future,
    io, iter,
    marker::Unpin,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures::{
    TryStreamExt,
    future::try_join_all,
    stream::{self, Stream},
};
use futures_util::io::AsyncRead;
use rand::{Rng, thread_rng};
use tokio::{runtime::Builder, time::sleep};

/// Merges streams sorted by `key` into ascending order, preserving duplicates.
///
/// Reads the first item of every input concurrently, then advances only the
/// stream whose item was yielded. Buffers one item per input, in addition to
/// any buffering inside the inputs. The first encountered error terminates the
/// output. Every input must already be sorted by the same key.
pub fn try_merge_sorted<S, T, E, K: Ord>(
    streams: impl IntoIterator<Item = S>,
    key: impl Fn(&T) -> K,
) -> impl Stream<Item = Result<T, E>>
where
    S: Stream<Item = Result<T, E>>,
{
    let mut streams: Vec<_> = streams.into_iter().map(Box::pin).collect();
    let initialize = async move {
        let heads = try_join_all(streams.iter_mut().map(|stream| stream.try_next())).await?;
        let heap: BinaryHeap<_> = heads
            .iter()
            .enumerate()
            .filter_map(|(index, head)| head.as_ref().map(|item| Reverse((key(item), index))))
            .collect();
        Ok::<_, E>(stream::try_unfold(
            (streams, heads, heap, None::<usize>, key),
            |(mut streams, mut heads, mut heap, previous, key)| async move {
                if let Some(index) = previous {
                    if let Some(item) = streams[index].try_next().await? {
                        heap.push(Reverse((key(&item), index)));
                        heads[index] = Some(item);
                    }
                }
                let Some(Reverse((_, index))) = heap.pop() else {
                    return Ok(None);
                };
                let item = heads[index].take().unwrap();
                Ok(Some((item, (streams, heads, heap, Some(index), key))))
            },
        ))
    };
    stream::once(initialize).try_flatten()
}

/// Wrapper of an `AsyncRead` instance, exposed as a `Sync` `Stream` of `Bytes`.
pub struct AsyncReadAsSyncStreamOfBytes<R> {
    // we need this Mutex to ensure the type is Sync (provided R is Send).
    // this is because rocksdb::SequentialFile is *not* Sync
    // (according to the documentation it cannot be Sync either,
    // requiring "external synchronization".)
    reader: Mutex<R>,
    // we use this member to ensure every call to `poll_next()` reuse the same
    // buffer.
    buf: Vec<u8>,
}

pub const READ_BUF_SIZE: usize = 1024 * 1024 * 2;

impl<R> AsyncReadAsSyncStreamOfBytes<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader: Mutex::new(reader),
            buf: vec![0; READ_BUF_SIZE],
        }
    }
}

impl<R: AsyncRead + Unpin> Stream for AsyncReadAsSyncStreamOfBytes<R> {
    type Item = io::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let reader = this.reader.get_mut().expect("lock was poisoned");
        let read_size = Pin::new(reader).poll_read(cx, &mut this.buf);

        match read_size {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
            Poll::Ready(Ok(0)) => Poll::Ready(None),
            Poll::Ready(Ok(n)) => Poll::Ready(Some(Ok(Bytes::copy_from_slice(&this.buf[..n])))),
        }
    }
}

pub fn error_stream(e: io::Error) -> impl Stream<Item = io::Result<Bytes>> + Unpin + Send + Sync {
    stream::iter(iter::once(Err(e)))
}

/// Runs a future on the current thread involving external storage.
///
/// # Caveat
///
/// This function must never be nested. The future invoked by
/// `block_on_external_io` must never call `block_on_external_io` again itself,
/// otherwise the executor's states may be disrupted.
///
/// This means the future must only use async functions.
// FIXME: get rid of this function, so that futures_executor::block_on is
// sufficient.
pub fn block_on_external_io<F: Future>(f: F) -> F::Output {
    // we need a Tokio runtime, Tokio futures require Tokio executor.
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to create Tokio runtime")
        .block_on(f)
}

/// Trait for errors which can be retried inside [`retry()`].
pub trait RetryError {
    /// Returns whether this error can be retried.
    fn is_retryable(&self) -> bool;
}

/// Retries a future execution.
///
/// This method implements truncated exponential back-off retry strategies
/// outlined in <https://docs.aws.amazon.com/general/latest/gr/api-retries.html> and
/// <https://cloud.google.com/storage/docs/exponential-backoff>
/// Since rusoto does not have transparent auto-retry
/// (<https://github.com/rusoto/rusoto/issues/234>), we need to implement this manually.
pub async fn retry<G, T, F, E>(action: G) -> Result<T, E>
where
    G: FnMut() -> F,
    F: Future<Output = Result<T, E>>,
    E: RetryError,
{
    retry_ext(action, RetryExt::default()).await
}

/// The extra configuration for retry.
pub struct RetryExt<E> {
    // NOTE: we can move `MAX_RETRY_DELAY` and `MAX_RETRY_TIMES`
    // to here, for making the retry more configurable.
    // However those are constant for now and no place for configure them.
    on_failure: Option<Box<dyn FnMut(&E) + Send + Sync + 'static>>,
}

impl<E> RetryExt<E> {
    /// Attaches the failure hook to the ext.
    pub fn with_fail_hook<F>(mut self, f: F) -> Self
    where
        F: FnMut(&E) + Send + Sync + 'static,
    {
        self.on_failure = Some(Box::new(f));
        self
    }
}

// If we use the default derive macro, it would complain that `E` isn't
// `Default` :(
impl<E> Default for RetryExt<E> {
    fn default() -> Self {
        Self {
            on_failure: Default::default(),
        }
    }
}

/// Retires a future execution. Comparing to `retry`, this version allows more
/// configurations.
pub async fn retry_ext<G, T, F, E>(mut action: G, mut ext: RetryExt<E>) -> Result<T, E>
where
    G: FnMut() -> F,
    F: Future<Output = Result<T, E>>,
    E: RetryError,
{
    const MAX_RETRY_DELAY: Duration = Duration::from_secs(32);
    const MAX_RETRY_TIMES: usize = 14;
    fn max_retry_times(default: usize) -> usize {
        fail::fail_point!("retry_count", |t| t
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(default));
        default
    }

    let max_retry_times = max_retry_times(MAX_RETRY_TIMES);

    let mut retry_wait_dur = Duration::from_secs(1);
    let mut retry_time = 0;
    loop {
        match action().await {
            Ok(r) => return Ok(r),
            Err(e) => {
                if let Some(ref mut f) = ext.on_failure {
                    f(&e);
                }
                if !e.is_retryable() {
                    return Err(e);
                }
                retry_time += 1;
                if retry_time > max_retry_times {
                    return Err(e);
                }
            }
        }

        let backoff = thread_rng().gen_range(0..1000);
        sleep(retry_wait_dur + Duration::from_millis(backoff)).await;
        retry_wait_dur = MAX_RETRY_DELAY.min(retry_wait_dur * 2);
    }
}

// Return an error if the future does not finish by the timeout
pub async fn with_timeout<T, E, Fut>(timeout_duration: Duration, fut: Fut) -> Result<T, E>
where
    Fut: Future<Output = Result<T, E>> + std::marker::Unpin,
    E: From<Box<dyn std::error::Error + Send + Sync>>,
{
    match tokio::time::timeout(timeout_duration, fut).await {
        Ok(resp) => resp,
        Err(_) => Err(box_err!(
            "request timeout. duration: {:?}",
            timeout_duration
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, pin::Pin};

    use futures::{Future, FutureExt, StreamExt, TryStreamExt, stream};

    use super::{RetryError, try_merge_sorted};
    use crate::stream::retry;

    #[derive(Debug)]
    struct TriviallyRetry;

    impl RetryError for TriviallyRetry {
        fn is_retryable(&self) -> bool {
            true
        }
    }

    fn assert_send<T: Send>(_t: T) {}

    #[tokio::test]
    async fn test_try_merge_sorted_preserves_duplicates_and_skips_empty_streams() {
        for inputs in [
            vec![],
            vec![vec![]],
            vec![vec![], vec![(1, "a"), (3, "c")], vec![(1, "b"), (4, "d")]],
        ] {
            let mut expected: Vec<_> = inputs.iter().flatten().copied().collect();
            expected.sort_by_key(|(key, _)| *key);
            let inputs = inputs
                .into_iter()
                .map(|items| stream::iter(items.into_iter().map(Ok::<_, ()>)));
            let actual: Vec<_> = try_merge_sorted(inputs, |(key, _)| *key)
                .try_collect()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn test_try_merge_sorted_initializes_concurrently_and_advances_lazily() {
        use std::{cell::Cell, rc::Rc, time::Duration};

        let (tx, rx) = futures::channel::oneshot::channel();
        let inputs = [
            stream::once(async { Ok::<_, ()>(rx.await.unwrap()) }).boxed_local(),
            stream::once(async {
                tx.send(1).unwrap();
                Ok(2)
            })
            .boxed_local(),
        ];
        let merged = try_merge_sorted(inputs, |item| *item).try_collect::<Vec<_>>();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), merged)
                .await
                .unwrap()
                .unwrap(),
            vec![1, 2]
        );

        let reads = Rc::new(Cell::new(0));
        let inputs = vec![vec![1, 4], vec![2, 3]].into_iter().map(|items| {
            let reads = reads.clone();
            stream::iter(items.into_iter().map(Ok::<_, ()>))
                .inspect(move |_| reads.set(reads.get() + 1))
        });
        let merged = try_merge_sorted(inputs, |item| *item);
        futures::pin_mut!(merged);
        assert_eq!(reads.get(), 0);
        assert_eq!(merged.try_next().await.unwrap(), Some(1));
        assert_eq!(reads.get(), 2);
        assert_eq!(merged.try_next().await.unwrap(), Some(2));
        assert_eq!(reads.get(), 3);
    }

    #[tokio::test]
    async fn test_try_merge_sorted_terminates_on_initial_or_later_error() {
        for (inputs, expected) in [
            (
                vec![vec![Ok(1)], vec![Err("initial")]],
                vec![Err("initial")],
            ),
            (
                vec![vec![Ok(1), Err("later")], vec![Ok(2)]],
                vec![Ok(1), Err("later")],
            ),
        ] {
            let actual: Vec<_> =
                try_merge_sorted(inputs.into_iter().map(stream::iter), |item| *item)
                    .collect()
                    .await;
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn test_retry_is_send_even_return_type_not_sync() {
        #[allow(dead_code)]
        struct BangSync(Option<RefCell<()>>);
        let fut = retry(|| futures::future::ok::<_, TriviallyRetry>(BangSync(None)));
        assert_send(fut)
    }

    fn gen_action_fail_for(
        n_times: usize,
    ) -> impl FnMut() -> Pin<Box<dyn Future<Output = Result<(), TriviallyRetry>>>> {
        let mut n = 0;
        move || {
            if n < n_times {
                n += 1;
                futures::future::err(TriviallyRetry).boxed()
            } else {
                futures::future::ok(()).boxed()
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_failure() {
        fail::cfg("retry_count", "return(2)").unwrap();
        let r = retry(gen_action_fail_for(3)).await;
        assert!(r.is_err(), "{:?}", r);
        let r = retry(gen_action_fail_for(1)).await;
        assert!(r.is_ok(), "{:?}", r);
    }
}
