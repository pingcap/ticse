// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    ptr::null_mut,
    sync::{atomic::AtomicPtr, Arc},
};

use lazy_static::lazy_static;
use parking_lot::Mutex;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TraceId(Arc<[u8]>);

impl TraceId {
    /// Checks if the trace ID contains the flag indicating that the relevant
    /// events need to be output immediately.
    /// Returns `None` if the trace ID is in an unrecognizable version.
    pub fn needs_immediately_output(&self) -> Option<bool> {
        unimplemented!()
    }

    /// Checks if the trace ID contains the flag that indicates whether the
    /// events of specific category need to be recorded.
    pub fn needs_recording(&self, _category: Category) -> Option<bool> {
        unimplemented!()
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Category {
    // TODO: Fill the categories
    Default,
}

#[derive(Debug, Clone)]
pub struct Event {
    trace_id: TraceId,
    #[allow(dead_code)]
    category: Category,
    // TODO: Fill the fields
}

/// A very simple ring buffer implemented with mutex and `VecDeque`. Its purpose
/// is to quickly provide the necessary functionality, and we will need
/// optimization soon.
struct RingBuffer<T> {
    inner: Mutex<VecDeque<T>>,
    max_capacity: usize,
}

impl<T> RingBuffer<T> {
    pub fn new(max_capacity: usize) -> Self {
        assert_ne!(max_capacity, 0);
        Self {
            inner: Mutex::new(VecDeque::with_capacity(max_capacity)),
            max_capacity,
        }
    }

    pub fn push(&self, item: T) {
        let mut buffer = self.inner.lock();
        if buffer.len() >= self.max_capacity {
            buffer.pop_front();
        }
        buffer.push_back(item);
    }

    pub fn for_each(&self, f: impl FnMut(&T)) {
        let buffer = self.inner.lock();
        buffer.iter().for_each(f);
    }
}

unsafe impl<T: Send> Send for RingBuffer<T> {}
unsafe impl<T: Send> Sync for RingBuffer<T> {}
pub struct FlightRecorder {
    buffer: RingBuffer<Event>,
}

impl FlightRecorder {
    pub fn new(capacity: usize) -> Self {
        Self {
            buffer: RingBuffer::new(capacity),
        }
    }

    pub fn record(&self, event: Event) {
        // If necessary:
        // if event.trace_id.needs_recording(event.category).unwrap_or(true) {
        self.buffer.push(event);
    }

    pub fn for_each_event(&self, f: impl FnMut(&Event)) {
        self.buffer.for_each(f);
    }

    pub fn for_each_event_by_trace_id(&self, trace_id: &TraceId, mut f: impl FnMut(&Event)) {
        self.buffer.for_each(|e| {
            if e.trace_id == *trace_id {
                f(e);
            }
        });
    }
}

lazy_static! {
    static ref GLOBAL_FLIGHT_RECORDER: Arc<AtomicPtr<FlightRecorder>> =
        Arc::new(AtomicPtr::new(null_mut()));
}

pub const DEFAULT_GLOBAL_FLIGHT_RECORDER_CAPACITY: usize = 1024;

pub fn set_global_flight_recorder(capacity: usize) {
    // TODO: Maybe needs to keep the already-collected content when dynamically
    // changing the capacity.
    let ptr = if capacity > 0 {
        let recorder = Box::new(FlightRecorder::new(capacity));
        Box::into_raw(recorder)
    } else {
        null_mut()
    };
    let previous = GLOBAL_FLIGHT_RECORDER.swap(ptr, std::sync::atomic::Ordering::SeqCst);
    if !previous.is_null() {
        drop(unsafe { Box::from_raw(previous) });
    }
}

pub fn get_global_flight_recorder() -> Option<&'static FlightRecorder> {
    let ptr = GLOBAL_FLIGHT_RECORDER.load(std::sync::atomic::Ordering::SeqCst);
    if ptr.is_null() {
        None
    } else {
        Some(unsafe { &*ptr })
    }
}

#[cfg(test)]
mod tests {
    use byteorder::{BigEndian, ByteOrder};
    use tikv_util::codec::number::NumberEncoder;

    use super::*;

    #[test]
    fn test_global_flight_recorder() {
        set_global_flight_recorder(0);
        assert!(get_global_flight_recorder().is_none());
        set_global_flight_recorder(10);
        assert_eq!(
            get_global_flight_recorder().unwrap().buffer.max_capacity,
            10
        );
        set_global_flight_recorder(0);
        assert!(get_global_flight_recorder().is_none());
        set_global_flight_recorder(DEFAULT_GLOBAL_FLIGHT_RECORDER_CAPACITY);
        assert_eq!(
            get_global_flight_recorder().unwrap().buffer.max_capacity,
            DEFAULT_GLOBAL_FLIGHT_RECORDER_CAPACITY
        );
    }

    #[test]
    fn test_ring_buffer() {
        let b = RingBuffer::new(5);
        assert_eq!(b.max_capacity, 5);
        assert!(b.inner.lock().capacity() >= 5);

        let collect_by_for_each = || {
            let mut res = vec![];
            b.for_each(|item| res.push(*item));
            res
        };

        assert!(collect_by_for_each().is_empty());

        for i in 0..5 {
            b.push(i);
        }
        {
            let buffer = b.inner.lock();
            assert_eq!(
                buffer.iter().cloned().collect::<Vec<_>>(),
                vec![0, 1, 2, 3, 4]
            );
        }
        assert_eq!(collect_by_for_each(), vec![0, 1, 2, 3, 4]);

        b.push(5);
        {
            let buffer = b.inner.lock();
            assert_eq!(
                buffer.iter().cloned().collect::<Vec<_>>(),
                vec![1, 2, 3, 4, 5]
            );
        }
        assert_eq!(collect_by_for_each(), vec![1, 2, 3, 4, 5]);

        for i in 6..10 {
            b.push(i);
        }
        {
            let buffer = b.inner.lock();
            assert_eq!(
                buffer.iter().cloned().collect::<Vec<_>>(),
                vec![5, 6, 7, 8, 9]
            );
        }
        assert_eq!(collect_by_for_each(), vec![5, 6, 7, 8, 9]);
    }

    #[test]
    fn test_flight_recorder() {
        let r = FlightRecorder::new(5);
        // The actual format is still TBD. This only satisfies the test temporarily.
        let make_id = |version: u8, ts: u64, rnd: u64, flags: u8| {
            let mut buffer = vec![];
            buffer.push(version);
            buffer.encode_u64(ts).unwrap();
            buffer.encode_u64(rnd).unwrap();
            buffer.push(flags);
            TraceId(buffer.into())
        };

        let make_event = |id, category| Event {
            trace_id: id,
            category,
        };

        let extract_rnd =
            |trace_id: TraceId| BigEndian::read_u64(&trace_id.0.iter().as_slice()[9..17]);

        let collect_rnds = || {
            let mut res = vec![];
            r.for_each_event(|e| res.push(extract_rnd(e.trace_id.clone())));
            res
        };

        let count_by_trace_id = |trace_id: &TraceId| {
            let mut count = 0;
            r.for_each_event_by_trace_id(trace_id, |_e| count += 1);
            count
        };

        assert!(collect_rnds().is_empty());
        assert_eq!(count_by_trace_id(&make_id(1, 100, 1000, 0)), 0);

        r.record(make_event(make_id(1, 100, 1000, 0), Category::Default));
        assert_eq!(collect_rnds(), vec![1000]);

        r.record(make_event(make_id(1, 200, 1001, 0), Category::Default));
        assert_eq!(collect_rnds(), vec![1000, 1001]);

        r.record(make_event(make_id(1, 100, 1000, 0), Category::Default));
        assert_eq!(collect_rnds(), vec![1000, 1001, 1000]);

        assert_eq!(count_by_trace_id(&make_id(1, 100, 1000, 0)), 2);
        assert_eq!(count_by_trace_id(&make_id(1, 200, 1001, 0)), 1);
        assert_eq!(count_by_trace_id(&make_id(1, 100, 1002, 0)), 0);

        for i in 0..4 {
            r.record(make_event(
                make_id(1, 300, 1002 + i as u64, 0),
                Category::Default,
            ));
        }

        assert_eq!(collect_rnds(), vec![1000, 1002, 1003, 1004, 1005]);
    }
}
