// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! This module provides an implementation of mpsc channel based on
//! crossbeam_channel. Comparing to the crossbeam_channel, this implementation
//! supports closed detection and try operations.
pub mod future;

use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicIsize, AtomicU64, Ordering},
    },
    time::Duration,
};

pub use crossbeam::channel::SendError;
use crossbeam::{
    channel::{self, RecvError, RecvTimeoutError, TryRecvError, TrySendError},
    utils::CachePadded,
};
use fail::fail_point;

struct State {
    sender_cnt: AtomicIsize,
    connected: AtomicBool,
}

impl State {
    fn new() -> State {
        State {
            sender_cnt: AtomicIsize::new(1),
            connected: AtomicBool::new(true),
        }
    }

    #[inline]
    fn is_sender_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }
}

/// A sender that can be closed.
///
/// Closed means that sender can no longer send out any messages after closing.
/// However, receiver may still block at receiving.
///
/// Note that a receiver should reports error in such case.
/// However, to fully implement a close mechanism, like waking up waiting
/// receivers, requires a cost of performance. And the mechanism is unnecessary
/// for current usage.
///
/// TODO: use builtin close when crossbeam-rs/crossbeam#236 is resolved.
pub struct Sender<T> {
    sender: channel::Sender<T>,
    state: Arc<State>,
}

impl<T> Clone for Sender<T> {
    #[inline]
    fn clone(&self) -> Sender<T> {
        self.state.sender_cnt.fetch_add(1, Ordering::AcqRel);
        Sender {
            sender: self.sender.clone(),
            state: self.state.clone(),
        }
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        let res = self.state.sender_cnt.fetch_add(-1, Ordering::AcqRel);
        if res == 1 {
            self.close_sender();
        }
    }
}

/// The receive end of a channel.
pub struct Receiver<T> {
    receiver: channel::Receiver<T>,
    state: Arc<State>,
}

impl<T> Sender<T> {
    /// Returns the number of messages in the channel.
    #[inline]
    pub fn len(&self) -> usize {
        self.sender.len()
    }

    /// Returns true if the channel is empty.
    ///
    /// Note: Zero-capacity channels are always empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sender.is_empty()
    }

    /// Blocks the current thread until a message is sent or the channel is
    /// disconnected.
    #[inline]
    pub fn send(&self, t: T) -> Result<(), SendError<T>> {
        if self.state.is_sender_connected() {
            self.sender.send(t)
        } else {
            Err(SendError(t))
        }
    }

    /// Attempts to send a message into the channel without blocking.
    #[inline]
    pub fn try_send(&self, t: T) -> Result<(), TrySendError<T>> {
        if self.state.is_sender_connected() {
            self.sender.try_send(t)
        } else {
            Err(TrySendError::Disconnected(t))
        }
    }

    /// Stop the sender from sending any further messages.
    #[inline]
    pub fn close_sender(&self) {
        self.state.connected.store(false, Ordering::Release);
    }

    /// Check if the sender is still connected.
    #[inline]
    pub fn is_sender_connected(&self) -> bool {
        self.state.is_sender_connected()
    }
}

impl<T> Receiver<T> {
    /// Returns the number of messages in the channel.
    #[inline]
    pub fn len(&self) -> usize {
        self.receiver.len()
    }

    /// Returns true if the channel is empty.
    ///
    /// Note: Zero-capacity channels are always empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.receiver.is_empty()
    }

    /// Blocks the current thread until a message is received or
    /// the channel is empty and disconnected.
    #[inline]
    pub fn recv(&self) -> Result<T, RecvError> {
        self.receiver.recv()
    }

    /// Attempts to receive a message from the channel without blocking.
    #[inline]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.receiver.try_recv()
    }

    /// Waits for a message to be received from the channel,
    /// but only for a limited time.
    #[inline]
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }
}

impl<T> Drop for Receiver<T> {
    #[inline]
    fn drop(&mut self) {
        self.state.connected.store(false, Ordering::Release);
    }
}

/// Create an unbounded channel.
#[inline]
pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
    let state = Arc::new(State::new());
    let (sender, receiver) = channel::unbounded();
    (
        Sender {
            sender,
            state: state.clone(),
        },
        Receiver { receiver, state },
    )
}

/// Create a bounded channel.
#[inline]
pub fn bounded<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
    let state = Arc::new(State::new());
    let (sender, receiver) = channel::bounded(cap);
    (
        Sender {
            sender,
            state: state.clone(),
        },
        Receiver { receiver, state },
    )
}

const CHECK_INTERVAL: usize = 8;

/// A sender of channel that limits the maximun pending messages count loosely.
pub struct LooseBoundedSender<T> {
    sender: Sender<T>,
    tried_cnt: Cell<usize>,
    limit: usize,
}

impl<T> LooseBoundedSender<T> {
    /// Returns the number of messages in the channel.
    #[inline]
    pub fn len(&self) -> usize {
        self.sender.len()
    }

    /// Returns true if the channel is empty.
    ///
    /// Note: Zero-capacity channels are always empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sender.is_empty()
    }

    /// Send a message regardless its capacity limit.
    #[inline]
    pub fn force_send(&self, t: T) -> Result<(), SendError<T>> {
        let cnt = self.tried_cnt.get();
        self.tried_cnt.set(cnt + 1);
        self.sender.send(t)
    }

    /// Attempts to send a message into the channel without blocking.
    #[inline]
    pub fn try_send(&self, t: T) -> Result<(), TrySendError<T>> {
        let cnt = self.tried_cnt.get();
        let check_interval = || {
            fail_point!("loose_bounded_sender_check_interval", |_| 0);
            CHECK_INTERVAL
        };
        if cnt < check_interval() {
            self.tried_cnt.set(cnt + 1);
        } else if self.len() < self.limit {
            self.tried_cnt.set(1);
        } else {
            return Err(TrySendError::Full(t));
        }

        match self.sender.send(t) {
            Ok(()) => Ok(()),
            Err(SendError(t)) => Err(TrySendError::Disconnected(t)),
        }
    }

    /// Stop the sender from sending any further messages.
    #[inline]
    pub fn close_sender(&self) {
        self.sender.close_sender();
    }

    /// Check if the sender is still connected.
    #[inline]
    pub fn is_sender_connected(&self) -> bool {
        self.sender.state.is_sender_connected()
    }
}

impl<T> Clone for LooseBoundedSender<T> {
    #[inline]
    fn clone(&self) -> LooseBoundedSender<T> {
        LooseBoundedSender {
            sender: self.sender.clone(),
            tried_cnt: self.tried_cnt.clone(),
            limit: self.limit,
        }
    }
}

/// Create a loosely bounded channel with the given capacity.
pub fn loose_bounded<T>(cap: usize) -> (LooseBoundedSender<T>, Receiver<T>) {
    let (sender, receiver) = unbounded();
    (
        LooseBoundedSender {
            sender,
            tried_cnt: Cell::new(0),
            limit: cap,
        },
        receiver,
    )
}

pub fn paired_callback<T>() -> (Box<dyn FnOnce(T) + Send>, Receiver<T>)
where
    T: Send + 'static,
{
    let (tx, rx) = bounded::<T>(1);
    let callback = Box::new(move |result| {
        let r = tx.send(result);
        if r.is_err() {
            warn!("paired_callback: Failed to send result to the future rx, discarded.");
        }
    });
    (callback, rx)
}

struct Tracked<T> {
    bytes: usize,
    msg: T,
}

/// Default refill/refund batch size for `loose_memory_bounded` channels.
pub const DEFAULT_LOOSE_MEMORY_BOUNDED_PREFERRED_CHUNK_SIZE: usize = 4 * 1024;

struct LooseMemoryBoundedState {
    remaining_bytes: CachePadded<AtomicU64>,
    cap_bytes: u64,
    preferred_chunk_size: u64,
}

impl LooseMemoryBoundedState {
    fn new(cap_bytes: usize, preferred_chunk_size: usize) -> Self {
        let cap_bytes = cap_bytes as u64;
        Self {
            remaining_bytes: CachePadded::new(AtomicU64::new(cap_bytes)),
            cap_bytes,
            preferred_chunk_size: loose_memory_bounded_preferred_chunk_size(preferred_chunk_size),
        }
    }

    #[inline]
    fn inflight_bytes_u64(&self) -> u64 {
        self.cap_bytes
            .saturating_sub(self.remaining_bytes.load(Ordering::Relaxed))
    }

    #[inline]
    fn inflight_bytes_usize(&self) -> usize {
        let bytes = self.inflight_bytes_u64();
        if bytes > usize::MAX as u64 {
            usize::MAX
        } else {
            bytes as usize
        }
    }

    #[inline]
    fn try_reserve_chunk(&self, bytes: u64) -> Option<u64> {
        let mut remaining = self.remaining_bytes.load(Ordering::Relaxed);
        loop {
            let chunk = if bytes > self.preferred_chunk_size {
                (remaining >= bytes).then_some(bytes)
            } else if remaining >= self.preferred_chunk_size {
                Some(self.preferred_chunk_size)
            } else if remaining >= bytes {
                Some(bytes)
            } else {
                None
            }?;

            match self.remaining_bytes.compare_exchange_weak(
                remaining,
                remaining - chunk,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(chunk),
                Err(actual) => remaining = actual,
            }
        }
    }

    #[inline]
    fn refund_remaining_bytes(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut remaining = self.remaining_bytes.load(Ordering::Relaxed);
        loop {
            let updated = remaining.saturating_add(bytes).min(self.cap_bytes);
            debug_assert!(updated <= self.cap_bytes);
            match self.remaining_bytes.compare_exchange_weak(
                remaining,
                updated,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => remaining = actual,
            }
        }
    }

    #[inline]
    fn low_watermark(&self) -> u64 {
        (self.cap_bytes / 16).min(self.preferred_chunk_size.saturating_mul(2))
    }

    #[inline]
    fn refund_flush_threshold(&self) -> u64 {
        if self.remaining_bytes.load(Ordering::Relaxed) <= self.low_watermark() {
            1
        } else {
            self.preferred_chunk_size
        }
    }
}

#[inline]
fn loose_memory_bounded_preferred_chunk_size(preferred_chunk_size: usize) -> u64 {
    fail_point!("loose_memory_bounded_sender_check_interval", |_| 1u64);
    preferred_chunk_size.max(1) as u64
}

/// A sender of an unbounded channel with a loose byte-based admission limit.
pub struct LooseMemoryBoundedSender<T> {
    sender: Sender<Tracked<T>>,
    state: Arc<LooseMemoryBoundedState>,
    local_credit: CachePadded<AtomicU64>,
}

impl<T> LooseMemoryBoundedSender<T> {
    /// Returns the number of queued messages.
    #[inline]
    pub fn len(&self) -> usize {
        self.sender.len()
    }

    /// Returns whether the channel is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sender.is_empty()
    }

    /// Sends an unaccounted message.
    #[inline]
    pub fn send(&self, t: T) -> Result<(), SendError<T>> {
        self.sender
            .send(Tracked { bytes: 0, msg: t })
            .map_err(|SendError(tracked)| SendError(tracked.msg))
    }

    /// Sends an unaccounted message regardless of the configured byte cap.
    #[inline]
    pub fn force_send(&self, t: T) -> Result<(), SendError<T>> {
        self.send(t)
    }

    #[inline]
    fn try_consume_local_credit(&self, bytes: u64) -> bool {
        let mut local_credit = self.local_credit.load(Ordering::Relaxed);
        while local_credit >= bytes {
            match self.local_credit.compare_exchange_weak(
                local_credit,
                local_credit - bytes,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => local_credit = actual,
            }
        }
        false
    }

    #[inline]
    fn try_refill_local_credit(&self, bytes: u64) -> bool {
        match self.state.try_reserve_chunk(bytes) {
            Some(chunk) => {
                self.local_credit.fetch_add(chunk, Ordering::Relaxed);
                true
            }
            None => false,
        }
    }

    /// Attempts to send a message with caller-provided accounted bytes.
    #[inline]
    pub fn try_send_accounted(&self, t: T, bytes: usize) -> Result<(), TrySendError<T>> {
        if self.state.cap_bytes == 0 || bytes == 0 {
            return self
                .send(t)
                .map_err(|SendError(msg)| TrySendError::Disconnected(msg));
        }

        let bytes = bytes as u64;
        while !self.try_consume_local_credit(bytes) {
            if !self.try_refill_local_credit(bytes) {
                return if self.sender.is_sender_connected() {
                    Err(TrySendError::Full(t))
                } else {
                    Err(TrySendError::Disconnected(t))
                };
            }
        }

        match self.sender.send(Tracked {
            bytes: bytes as usize,
            msg: t,
        }) {
            Ok(()) => Ok(()),
            Err(SendError(tracked)) => {
                self.local_credit.fetch_add(bytes, Ordering::Relaxed);
                Err(TrySendError::Disconnected(tracked.msg))
            }
        }
    }

    /// Returns the approximate accounted bytes currently reserved by the
    /// channel.
    ///
    /// This includes queued accounted messages, sender-local reserved credit,
    /// and receiver-local refunds that have not been flushed yet.
    #[inline]
    pub fn inflight_bytes(&self) -> usize {
        self.state.inflight_bytes_usize()
    }

    /// Returns the configured accounted-byte cap.
    #[inline]
    pub fn cap_bytes(&self) -> usize {
        self.state.cap_bytes.min(usize::MAX as u64) as usize
    }

    /// Stops the sender from sending any further messages.
    #[inline]
    pub fn close_sender(&self) {
        self.sender.close_sender();
    }

    /// Returns whether the sender is still connected.
    #[inline]
    pub fn is_sender_connected(&self) -> bool {
        self.sender.is_sender_connected()
    }
}

impl<T> Clone for LooseMemoryBoundedSender<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            state: self.state.clone(),
            local_credit: CachePadded::new(AtomicU64::new(0)),
        }
    }
}

impl<T> Drop for LooseMemoryBoundedSender<T> {
    #[inline]
    fn drop(&mut self) {
        let local_credit = self.local_credit.swap(0, Ordering::Relaxed);
        self.state.refund_remaining_bytes(local_credit);
    }
}

/// A receiver for a loose memory-bounded channel.
pub struct LooseMemoryBoundedReceiver<T> {
    receiver: Receiver<Tracked<T>>,
    state: Arc<LooseMemoryBoundedState>,
    local_refund: Cell<u64>,
}

impl<T> LooseMemoryBoundedReceiver<T> {
    /// Returns the number of queued messages.
    #[inline]
    pub fn len(&self) -> usize {
        self.receiver.len()
    }

    /// Returns whether the channel is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.receiver.is_empty()
    }

    #[inline]
    fn record_refund(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }

        let pending_refund = self.local_refund.get().saturating_add(bytes as u64);
        if pending_refund >= self.state.refund_flush_threshold() {
            self.local_refund.set(0);
            self.state.refund_remaining_bytes(pending_refund);
        } else {
            self.local_refund.set(pending_refund);
        }
    }

    #[inline]
    fn take_msg(&self, tracked: Tracked<T>) -> T {
        self.record_refund(tracked.bytes);
        tracked.msg
    }

    /// Blocks until a message is received or the channel is disconnected.
    #[inline]
    pub fn recv(&self) -> Result<T, RecvError> {
        self.receiver.recv().map(|tracked| self.take_msg(tracked))
    }

    /// Attempts to receive a message without blocking.
    #[inline]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.receiver
            .try_recv()
            .map(|tracked| self.take_msg(tracked))
    }

    /// Waits for a message to be received up to the provided timeout.
    #[inline]
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        self.receiver
            .recv_timeout(timeout)
            .map(|tracked| self.take_msg(tracked))
    }

    /// Returns the approximate accounted bytes currently reserved by the
    /// channel.
    ///
    /// This includes queued accounted messages, sender-local reserved credit,
    /// and receiver-local refunds that have not been flushed yet.
    #[inline]
    pub fn inflight_bytes(&self) -> usize {
        self.state.inflight_bytes_usize()
    }

    /// Returns the configured accounted-byte cap.
    #[inline]
    pub fn cap_bytes(&self) -> usize {
        self.state.cap_bytes.min(usize::MAX as u64) as usize
    }
}

impl<T> Drop for LooseMemoryBoundedReceiver<T> {
    #[inline]
    fn drop(&mut self) {
        let local_refund = self.local_refund.get();
        if local_refund != 0 {
            self.local_refund.set(0);
            self.state.refund_remaining_bytes(local_refund);
        }
    }
}

/// Creates an unbounded channel with a loose accounted-byte limit.
///
/// `preferred_chunk_size` controls the target size used for sender-side credit
/// refills and receiver-side refund flushes.
pub fn loose_memory_bounded<T>(
    cap_bytes: usize,
    preferred_chunk_size: usize,
) -> (LooseMemoryBoundedSender<T>, LooseMemoryBoundedReceiver<T>) {
    let state = Arc::new(LooseMemoryBoundedState::new(
        cap_bytes,
        preferred_chunk_size,
    ));
    let (sender, receiver) = unbounded();
    (
        LooseMemoryBoundedSender {
            sender,
            state: state.clone(),
            local_credit: CachePadded::new(AtomicU64::new(0)),
        },
        LooseMemoryBoundedReceiver {
            receiver,
            state,
            local_refund: Cell::new(0),
        },
    )
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Barrier},
        thread,
        time::Duration,
    };

    use crossbeam::channel::*;
    #[cfg(feature = "failpoints")]
    use fail::{cfg, remove};

    use crate::time::Instant;

    #[cfg(feature = "failpoints")]
    struct ScopedFailPoint(&'static str);

    #[cfg(feature = "failpoints")]
    impl ScopedFailPoint {
        fn new(name: &'static str, actions: &str) -> Self {
            cfg(name, actions).unwrap();
            Self(name)
        }
    }

    #[cfg(feature = "failpoints")]
    impl Drop for ScopedFailPoint {
        fn drop(&mut self) {
            remove(self.0);
        }
    }

    #[test]
    fn test_bounded() {
        let (tx, rx) = super::bounded::<u64>(10);
        tx.try_send(1).unwrap();
        for i in 2..11 {
            tx.clone().send(i).unwrap();
        }
        assert_eq!(tx.try_send(11), Err(TrySendError::Full(11)));

        assert_eq!(rx.try_recv(), Ok(1));
        for i in 2..11 {
            assert_eq!(rx.recv(), Ok(i));
        }
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        let timer = Instant::now();
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Timeout)
        );
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{:?}", elapsed);

        drop(rx);
        assert_eq!(tx.send(2), Err(SendError(2)));
        assert_eq!(tx.try_send(2), Err(TrySendError::Disconnected(2)));
        assert!(!tx.is_sender_connected());

        let (tx, rx) = super::bounded::<u64>(10);
        tx.send(2).unwrap();
        tx.send(3).unwrap();
        drop(tx);
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.recv(), Ok(3));
        assert_eq!(rx.recv(), Err(RecvError));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Disconnected)
        );

        let (tx, rx) = super::bounded::<u64>(10);
        assert!(tx.is_empty());
        assert!(tx.is_sender_connected());
        assert_eq!(tx.len(), 0);
        assert!(rx.is_empty());
        assert_eq!(rx.len(), 0);
        tx.send(2).unwrap();
        tx.send(3).unwrap();
        assert_eq!(tx.len(), 2);
        assert_eq!(rx.len(), 2);
        tx.close_sender();
        assert_eq!(tx.send(3), Err(SendError(3)));
        assert_eq!(tx.try_send(3), Err(TrySendError::Disconnected(3)));
        assert!(!tx.is_sender_connected());
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.recv(), Ok(3));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        // assert_eq!(rx.recv(), Err(RecvError));

        let (tx1, rx1) = super::bounded::<u64>(10);
        let (tx2, rx2) = super::bounded::<u64>(0);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            tx1.send(10).unwrap();
            thread::sleep(Duration::from_millis(100));
            assert_eq!(rx2.recv(), Ok(2));
        });
        let timer = Instant::now();
        assert_eq!(rx1.recv(), Ok(10));
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{:?}", elapsed);
        let timer = Instant::now();
        tx2.send(2).unwrap();
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(50), "{:?}", elapsed);
    }

    #[test]
    fn test_unbounded() {
        let (tx, rx) = super::unbounded::<u64>();
        tx.try_send(1).unwrap();
        tx.send(2).unwrap();

        assert_eq!(rx.try_recv(), Ok(1));
        assert_eq!(rx.recv(), Ok(2));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        let timer = Instant::now();
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Timeout)
        );
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{:?}", elapsed);

        drop(rx);
        assert_eq!(tx.send(2), Err(SendError(2)));
        assert_eq!(tx.try_send(2), Err(TrySendError::Disconnected(2)));
        assert!(!tx.is_sender_connected());

        let (tx, rx) = super::unbounded::<u64>();
        drop(tx);
        assert_eq!(rx.recv(), Err(RecvError));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Disconnected)
        );

        let (tx, rx) = super::unbounded::<u64>();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            tx.send(10).unwrap();
        });
        let timer = Instant::now();
        assert_eq!(rx.recv(), Ok(10));
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{:?}", elapsed);

        let (tx, rx) = super::unbounded::<u64>();
        assert!(tx.is_empty());
        assert!(tx.is_sender_connected());
        assert_eq!(tx.len(), 0);
        assert!(rx.is_empty());
        assert_eq!(rx.len(), 0);
        tx.send(2).unwrap();
        tx.send(3).unwrap();
        assert_eq!(tx.len(), 2);
        assert_eq!(rx.len(), 2);
        tx.close_sender();
        assert_eq!(tx.send(3), Err(SendError(3)));
        assert_eq!(tx.try_send(3), Err(TrySendError::Disconnected(3)));
        assert!(!tx.is_sender_connected());
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.recv(), Ok(3));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        // assert_eq!(rx.recv(), Err(RecvError));
    }

    #[test]
    fn test_loose() {
        let (tx, rx) = super::loose_bounded(10);
        tx.try_send(1).unwrap();
        for i in 2..11 {
            tx.clone().try_send(i).unwrap();
        }
        for i in 1..super::CHECK_INTERVAL {
            tx.force_send(i).unwrap();
        }
        assert_eq!(tx.try_send(4), Err(TrySendError::Full(4)));
        tx.force_send(5).unwrap();
        assert_eq!(tx.try_send(6), Err(TrySendError::Full(6)));

        assert_eq!(rx.try_recv(), Ok(1));
        for i in 2..11 {
            assert_eq!(rx.recv(), Ok(i));
        }
        for i in 1..super::CHECK_INTERVAL {
            assert_eq!(rx.try_recv(), Ok(i));
        }
        assert_eq!(rx.try_recv(), Ok(5));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        let timer = Instant::now();
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Timeout)
        );
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{:?}", elapsed);

        tx.force_send(1).unwrap();
        drop(rx);
        assert_eq!(tx.force_send(2), Err(SendError(2)));
        assert_eq!(tx.try_send(2), Err(TrySendError::Disconnected(2)));
        for _ in 0..super::CHECK_INTERVAL {
            assert_eq!(tx.try_send(2), Err(TrySendError::Disconnected(2)));
        }

        let (tx, rx) = super::loose_bounded(10);
        tx.try_send(2).unwrap();
        drop(tx);
        assert_eq!(rx.recv(), Ok(2));
        assert_eq!(rx.recv(), Err(RecvError));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Disconnected)
        );

        let (tx, rx) = super::loose_bounded(10);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            tx.try_send(10).unwrap();
        });
        let timer = Instant::now();
        assert_eq!(rx.recv(), Ok(10));
        let elapsed = timer.saturating_elapsed();
        assert!(elapsed >= Duration::from_millis(100), "{:?}", elapsed);
    }

    #[test]
    fn test_loose_memory_bounded_try_send_accounted() {
        let (tx, rx) = super::loose_memory_bounded(10, 4);
        for value in 1..=5 {
            tx.try_send_accounted(value, 2).unwrap();
        }
        assert_eq!(tx.inflight_bytes(), 10);
        assert_eq!(tx.cap_bytes(), 10);
        assert_eq!(tx.try_send_accounted(6, 2), Err(TrySendError::Full(6)));
        assert_eq!(tx.inflight_bytes(), 10);
        for value in 1..=5 {
            assert_eq!(rx.recv(), Ok(value));
        }
        assert_eq!(rx.inflight_bytes(), 0);
    }

    #[test]
    fn test_loose_memory_bounded_receive_decrements_inflight_bytes() {
        let (tx, rx) = super::loose_memory_bounded(64, 1);
        tx.try_send_accounted(1, 10).unwrap();
        tx.try_send_accounted(2, 20).unwrap();
        tx.try_send_accounted(3, 30).unwrap();

        assert_eq!(tx.inflight_bytes(), 60);
        assert_eq!(rx.recv(), Ok(1));
        assert_eq!(rx.inflight_bytes(), 50);
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.inflight_bytes(), 30);
        assert_eq!(rx.recv_timeout(Duration::from_millis(1)), Ok(3));
        assert_eq!(rx.inflight_bytes(), 0);
    }

    #[test]
    fn test_loose_memory_bounded_tracks_reserved_bytes() {
        let (tx, rx) = super::loose_memory_bounded(64, 16);
        let observer = tx.clone();
        tx.try_send_accounted(1, 4).unwrap();
        tx.try_send_accounted(2, 4).unwrap();

        assert_eq!(observer.inflight_bytes(), 16);
        assert_eq!(rx.recv(), Ok(1));
        assert_eq!(observer.inflight_bytes(), 16);
        assert_eq!(rx.recv(), Ok(2));
        assert_eq!(observer.inflight_bytes(), 16);

        drop(tx);
        assert_eq!(observer.inflight_bytes(), 8);
        drop(rx);
        assert_eq!(observer.inflight_bytes(), 0);
    }

    #[test]
    fn test_loose_memory_bounded_bypass_accounting() {
        let (tx, rx) = super::loose_memory_bounded(1, 1);
        for value in 0..16 {
            tx.try_send_accounted(value, 0).unwrap();
        }
        assert_eq!(tx.inflight_bytes(), 0);
        for value in 0..16 {
            assert_eq!(rx.recv(), Ok(value));
        }

        let (tx, rx) = super::loose_memory_bounded::<u64>(0, 1);
        for value in 0..16 {
            tx.try_send_accounted(value, 64).unwrap();
        }
        assert_eq!(tx.inflight_bytes(), 0);
        for value in 0..16 {
            assert_eq!(rx.recv(), Ok(value));
        }
    }

    #[test]
    fn test_loose_memory_bounded_disconnect_rolls_back_inflight_bytes() {
        let (tx, rx) = super::loose_memory_bounded(10, 1);
        let observer = tx.clone();
        drop(rx);
        assert_eq!(
            tx.try_send_accounted(1, 8),
            Err(TrySendError::Disconnected(1))
        );
        assert_eq!(observer.inflight_bytes(), 8);
        drop(tx);
        assert_eq!(observer.inflight_bytes(), 0);
    }

    #[test]
    fn test_loose_memory_bounded_sender_drop_refunds_local_credit() {
        let (tx, rx) = super::loose_memory_bounded(64, 16);
        let observer = tx.clone();
        tx.try_send_accounted(1, 4).unwrap();
        assert_eq!(observer.inflight_bytes(), 16);

        drop(tx);
        assert_eq!(observer.inflight_bytes(), 4);
        assert_eq!(rx.recv(), Ok(1));
        assert_eq!(observer.inflight_bytes(), 4);
        drop(rx);
        assert_eq!(observer.inflight_bytes(), 0);
    }

    #[test]
    fn test_loose_memory_bounded_receiver_drop_flushes_pending_refund() {
        let (tx, rx) = super::loose_memory_bounded(64, 16);
        let observer = tx.clone();
        tx.try_send_accounted(1, 4).unwrap();
        drop(tx);

        assert_eq!(rx.recv(), Ok(1));
        assert_eq!(observer.inflight_bytes(), 4);
        drop(rx);
        assert_eq!(observer.inflight_bytes(), 0);
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn test_loose_memory_bounded_failpoint_check_interval() {
        let _guard =
            ScopedFailPoint::new("loose_memory_bounded_sender_check_interval", "return(0)");

        let (tx, _rx) = super::loose_memory_bounded(1, 64);
        tx.try_send_accounted(1, 1).unwrap();
        assert_eq!(tx.try_send_accounted(2, 1), Err(TrySendError::Full(2)));
    }

    #[test]
    fn test_loose_memory_bounded_disconnected_beats_full() {
        let (tx, rx) = super::loose_memory_bounded(1, 1);
        tx.try_send_accounted(0, 1).unwrap();
        drop(rx);
        assert_eq!(
            tx.try_send_accounted(1, 1),
            Err(TrySendError::Disconnected(1))
        );
    }

    #[test]
    fn test_loose_memory_bounded_oversize_message_returns_full() {
        let (tx, _rx) = super::loose_memory_bounded(8, 4);
        assert_eq!(tx.try_send_accounted(1, 9), Err(TrySendError::Full(1)));
        assert_eq!(tx.inflight_bytes(), 0);
    }

    #[test]
    fn test_loose_memory_bounded_multi_producer_accounting_converges() {
        const PRODUCERS: usize = 8;
        const MSGS_PER_PRODUCER: usize = 10_000;
        const BYTES_PER_MSG: usize = 3;

        let (tx, rx) = super::loose_memory_bounded::<u64>(usize::MAX, 256);
        let observer = tx.clone();

        let barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let mut handles = Vec::with_capacity(PRODUCERS);
        for producer_id in 0..PRODUCERS {
            let tx = tx.clone();
            let barrier = barrier.clone();
            handles.push(thread::spawn(move || {
                barrier.wait();
                for i in 0..MSGS_PER_PRODUCER {
                    // Ensure messages are distinct to avoid accidental compiler tricks.
                    let v = (producer_id as u64) << 32 | (i as u64);
                    tx.try_send_accounted(v, BYTES_PER_MSG).unwrap();
                }
            }));
        }

        barrier.wait();

        let total = PRODUCERS * MSGS_PER_PRODUCER;
        for _ in 0..total {
            rx.recv().unwrap();
        }

        for h in handles {
            h.join().unwrap();
        }

        drop(tx);
        drop(rx);
        assert_eq!(observer.inflight_bytes(), 0);
    }
}
