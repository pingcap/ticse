// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::Formatter,
    sync::{Arc, LazyLock},
    time::SystemTime,
};

use bitflags::bitflags;
use slog::{Record, Serializer, Value};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TraceId(pub Arc<[u8]>);

impl From<&[u8]> for TraceId {
    fn from(bytes: &[u8]) -> Self {
        TraceId(Arc::from(bytes))
    }
}

#[derive(Clone, Default, Debug)]
pub struct TraceContext {
    pub trace_id: Option<TraceId>,
    pub control_flags: u64,
}

impl TraceContext {
    pub fn new(trace_id: &[u8], control_flags: u64) -> TraceContext {
        if !trace_id.is_empty() {
            TraceContext {
                trace_id: Some(trace_id.into()),
                control_flags,
            }
        } else {
            TraceContext {
                trace_id: None,
                control_flags,
            }
        }
    }

    pub fn control_flags(&self) -> u64 {
        self.control_flags
    }
}

impl Value for TraceId {
    fn serialize(
        &self,
        _record: &Record<'_>,
        key: slog::Key,
        serializer: &mut dyn Serializer,
    ) -> slog::Result {
        serializer.emit_str(key, &hex::encode(&self.0))
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Category {
    // TODO: Exhaust the categories and remove `Other`.
    Other,
    ReqResp,
    WriteDetails,
    ReadDetails,
}

#[derive(Clone)]
pub struct EventField {
    name: &'static str,
    value: Arc<LazyLock<String, Box<dyn FnOnce() -> String>>>,
}

impl EventField {
    pub fn new(name: &'static str, value_fn: impl FnOnce() -> String + 'static) -> Self {
        EventField {
            name,
            value: Arc::new(LazyLock::new(Box::new(value_fn))),
        }
    }

    pub fn new_with_string(name: &'static str, value: String) -> Self {
        EventField {
            name,
            value: Arc::new(LazyLock::new(Box::new(|| value))),
        }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn value_string(&self) -> &String {
        &self.value
    }
}

impl std::fmt::Debug for EventField {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventField")
            .field("name", &self.name)
            .field("value", &self.value_string())
            .finish()
    }
}

impl std::fmt::Display for EventField {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}

bitflags! {
    pub struct ControlFlags: u64 {
        const IMMEDIATE_LOG = 1;
        const ENABLE_CATEGORY_REQ_RESP = 1 << 1;
        const ENABLE_CATEGORY_WRITE_DETAILS = 1 << 2;
        const ENABLE_CATEGORY_READ_DETAILS = 1 << 3;
    }
}

impl Default for ControlFlags {
    fn default() -> Self {
        ControlFlags::ENABLE_CATEGORY_REQ_RESP
            | ControlFlags::ENABLE_CATEGORY_WRITE_DETAILS
            | ControlFlags::ENABLE_CATEGORY_READ_DETAILS
    }
}

#[derive(Debug, Clone)]
pub struct Event {
    pub trace_ctx: TraceContext,
    pub control_flags: ControlFlags,
    pub category: Category,
    pub name: &'static str,
    pub time: SystemTime,
    pub fields: Vec<EventField>,
}

impl Event {
    pub fn new(
        trace_ctx: TraceContext,
        control_flags: ControlFlags,
        category: Category,
        name: &'static str,
        time: SystemTime,
        fields: Vec<EventField>,
    ) -> Self {
        Event {
            trace_ctx,
            control_flags,
            category,
            name,
            time,
            fields,
        }
    }

    /// Checks if the event contains the flag indicating that it needs to be
    /// output immediately.
    pub fn needs_immediately_output(&self) -> bool {
        self.control_flags.contains(ControlFlags::IMMEDIATE_LOG)
    }

    /// Checks if the event contains the flag that indicates the event needs to
    /// be recorded.
    pub fn needs_recording(&self) -> bool {
        match self.category {
            Category::Other => true,
            Category::ReqResp => self
                .control_flags
                .contains(ControlFlags::ENABLE_CATEGORY_REQ_RESP),
            Category::WriteDetails => self
                .control_flags
                .contains(ControlFlags::ENABLE_CATEGORY_WRITE_DETAILS),
            Category::ReadDetails => self
                .control_flags
                .contains(ControlFlags::ENABLE_CATEGORY_READ_DETAILS),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_event_flags() {
        let create_mock_event = |category: Category, flags: u64| Event {
            trace_ctx: TraceContext::new(&[], 0),
            control_flags: ControlFlags::from_bits_truncate(flags),
            category,
            name: "event1",
            time: SystemTime::now(),
            fields: vec![],
        };

        let e = create_mock_event(Category::ReqResp, 0);
        assert!(!e.needs_immediately_output());
        assert!(!e.needs_recording());
        let e = create_mock_event(Category::ReqResp, 1);
        assert!(e.needs_immediately_output());
        assert!(!e.needs_recording());
        let e = create_mock_event(Category::ReqResp, 3);
        assert!(e.needs_immediately_output());
        assert!(e.needs_recording());
        let e = create_mock_event(Category::ReqResp, 4);
        assert!(!e.needs_immediately_output());
        assert!(!e.needs_recording());
        let e = create_mock_event(Category::WriteDetails, 4);
        assert!(!e.needs_immediately_output());
        assert!(e.needs_recording());
        let e = create_mock_event(Category::ReadDetails, 8);
        assert!(!e.needs_immediately_output());
        assert!(e.needs_recording());
        let e = create_mock_event(Category::ReadDetails, 0xf);
        assert!(e.needs_immediately_output());
        assert!(e.needs_recording());
        let e = create_mock_event(Category::WriteDetails, 0xa);
        assert!(!e.needs_immediately_output());
        assert!(!e.needs_recording());
    }
}
