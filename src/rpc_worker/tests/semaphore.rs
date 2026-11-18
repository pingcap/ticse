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

#[test]
fn test_codec_semaphore_tracks_permits_across_clones() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let shared = semaphore.clone();
    let (permit, wait) = semaphore.acquire().now_or_never().unwrap();
    assert!(wait.is_none());
    assert_eq!(semaphore.in_use(), 1);
    assert_eq!(shared.in_use(), 1);
    assert_eq!(shared.waiting(), 0);

    drop(semaphore);
    drop(permit);
    assert_eq!(shared.in_use(), 0);

    let (permit, wait) = shared.acquire().now_or_never().unwrap();
    assert!(wait.is_none());
    assert_eq!(shared.in_use(), 1);
    drop(permit);
    assert_eq!(shared.in_use(), 0);
}

#[test]
fn test_codec_semaphore_waits_until_a_permit_is_released() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let (held, _) = semaphore.acquire().now_or_never().unwrap();
    let mut acquire = Box::pin(semaphore.acquire());
    assert!(acquire.as_mut().now_or_never().is_none());
    assert_eq!(semaphore.in_use(), 1);
    assert_eq!(semaphore.waiting(), 1);
    // Re-polling the same acquisition must not count another waiter.
    assert!(acquire.as_mut().now_or_never().is_none());
    assert_eq!(semaphore.waiting(), 1);

    drop(held);
    let (permit, wait) = acquire.as_mut().now_or_never().unwrap();
    assert!(wait.is_some());
    assert_eq!(semaphore.waiting(), 0);
    assert_eq!(semaphore.in_use(), 1);
    drop(permit);
    assert_eq!(semaphore.in_use(), 0);
}

#[test]
fn test_codec_semaphore_cancelled_waiter_does_not_consume_capacity() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let (held, _) = semaphore.acquire().now_or_never().unwrap();
    let mut cancelled = Box::pin(semaphore.acquire());
    let mut remaining = Box::pin(semaphore.acquire());
    assert!(cancelled.as_mut().now_or_never().is_none());
    assert!(remaining.as_mut().now_or_never().is_none());
    assert_eq!(semaphore.waiting(), 2);

    drop(cancelled);
    assert_eq!(semaphore.waiting(), 1);
    assert_eq!(semaphore.in_use(), 1);
    drop(held);
    let (permit, wait) = remaining.as_mut().now_or_never().unwrap();
    assert!(wait.is_some());
    assert_eq!(semaphore.waiting(), 0);
    assert_eq!(semaphore.in_use(), 1);
    drop(permit);
    assert_eq!(semaphore.in_use(), 0);
}

#[test]
fn test_codec_semaphore_applies_online_limits_across_clones() {
    let limit = Arc::new(AtomicUsize::new(1));
    let semaphore = CodecSemaphore::new(limit.clone());
    let shared = semaphore.clone();
    let (first, _) = semaphore.acquire().now_or_never().unwrap();

    limit.store(2, Ordering::Relaxed);
    assert_eq!(shared.semaphore().limit(), 1);
    let (second, wait) = shared.acquire().now_or_never().unwrap();
    assert!(wait.is_none());
    assert_eq!(semaphore.semaphore().limit(), 2);
    assert_eq!(semaphore.in_use(), 2);

    // Shrinking retires capacity but keeps both existing holders alive.
    limit.store(1, Ordering::Relaxed);
    let mut acquire = Box::pin(shared.acquire());
    assert!(acquire.as_mut().now_or_never().is_none());
    assert_eq!(semaphore.semaphore().limit(), 1);
    assert_eq!(semaphore.in_use(), 2);
    assert_eq!(semaphore.waiting(), 1);
    drop(first);
    drop(second);
    assert_eq!(semaphore.in_use(), 0);

    let (permit, wait) = acquire.as_mut().now_or_never().unwrap();
    assert!(wait.is_some());
    assert_eq!(semaphore.in_use(), 1);
    assert_eq!(semaphore.waiting(), 0);
    // Releasing retired holders must not restore the old capacity.
    let mut excess = Box::pin(semaphore.acquire());
    assert!(excess.as_mut().now_or_never().is_none());
    drop(excess);
    drop(permit);
    assert_eq!(semaphore.in_use(), 0);
    assert_eq!(semaphore.waiting(), 0);
}
