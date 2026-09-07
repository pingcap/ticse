// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::collections::HashSet;

use chrono::{DateTime, SecondsFormat, Utc};
use cloud::Result;
use serde::Deserialize;

use super::{AliyunIoCapacityProvider, message, other};

/// A CloudLens notification that a disk reached its own provisioned limit.
/// Notifications can already be marked recovered when they are delivered.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct DiskIoExceededEvent {
    /// Event occurrence time in Unix milliseconds, not the API receipt time.
    pub started_at_millis: i64,
    /// Stable dimension label: `iops` or `bandwidth`.
    pub dimension: &'static str,
}

impl AliyunIoCapacityProvider {
    /// Reads single-volume CloudLens exceed notifications in an inclusive time
    /// window. Requires `ebs:DescribeEvents`; does not modify capacity
    /// discovery or apply any pacing policy. Callers must bound the request
    /// duration.
    pub async fn disk_io_exceeded_events(
        &self,
        volume_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<DiskIoExceededEvent>> {
        let mut next_token = String::new();
        let mut tokens = HashSet::new();
        let mut events = Vec::new();
        // Bound both API work and retained data even if the service keeps
        // returning new tokens. A partial round must not become a baseline.
        for _ in 0..10 {
            let page: DescribeEventsResponse = self
                .service_rpc(
                    "ebs",
                    "2021-07-30",
                    "DescribeEvents",
                    vec![
                        ("ResourceId".to_owned(), volume_id.to_owned()),
                        ("ResourceType".to_owned(), "disk".to_owned()),
                        (
                            "StartTime".to_owned(),
                            start.to_rfc3339_opts(SecondsFormat::Secs, true),
                        ),
                        (
                            "EndTime".to_owned(),
                            end.to_rfc3339_opts(SecondsFormat::Secs, true),
                        ),
                        ("MaxResults".to_owned(), "100".to_owned()),
                        ("NextToken".to_owned(), next_token),
                    ],
                )
                .await?;
            for event in page.resource_events {
                if let Some(event) = event.exceeded(
                    volume_id,
                    &self.instance_id,
                    start.timestamp_millis(),
                    end.timestamp_millis(),
                )? {
                    events.push(event);
                }
            }
            next_token = page.next_token.unwrap_or_default();
            if next_token.is_empty() {
                return Ok(events);
            }
            if !tokens.insert(next_token.clone()) {
                return Err(message("DescribeEvents repeated a pagination token"));
            }
        }
        Err(message("DescribeEvents exceeded the pagination limit"))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DescribeEventsResponse {
    // Required: a malformed/error payload must not establish an empty baseline.
    resource_events: Vec<ResourceEvent>,
    next_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ResourceEvent {
    event_name: String,
    resource_id: String,
    resource_type: String,
    start_time: Option<String>,
    extra_attributes: Option<String>,
}

impl ResourceEvent {
    fn exceeded(
        self,
        volume_id: &str,
        instance_id: &str,
        start_millis: i64,
        end_millis: i64,
    ) -> Result<Option<DiskIoExceededEvent>> {
        if self.resource_type != "disk" || self.resource_id != volume_id {
            return Ok(None);
        }
        let dimension = match self.event_name.as_str() {
            "DiskIOPSExceedDiskMaxLimit" => "iops",
            "DiskBPSExceedDiskMaxLimit" => "bandwidth",
            // Instance limits and other event families have no pacing policy.
            _ => return Ok(None),
        };
        if let Some(extra) = self.extra_attributes.filter(|extra| !extra.is_empty()) {
            #[derive(Deserialize)]
            #[serde(rename_all = "PascalCase")]
            struct Attributes {
                ecs_instance_id: Option<String>,
            }
            let attributes: Attributes = serde_json::from_str(&extra).map_err(other)?;
            if attributes
                .ecs_instance_id
                .is_some_and(|id| id != instance_id)
            {
                return Ok(None);
            }
        }
        let started_at_millis = self
            .start_time
            .ok_or_else(|| message("DescribeEvents exceed notification has no StartTime"))?
            .parse::<i64>()
            .map_err(other)?;
        if started_at_millis <= 0
            || started_at_millis < start_millis
            || started_at_millis > end_millis
        {
            return Ok(None);
        }
        Ok(Some(DiskIoExceededEvent {
            started_at_millis,
            dimension,
        }))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn filters_scope_and_time_without_discarding_recovered_notifications() {
        let base = json!({
            "EventName": "DiskIOPSExceedDiskMaxLimit", "ResourceId": "d-1",
            "ResourceType": "disk", "StartTime": "10000", "Status": "Executed",
            "ExtraAttributes": "{\"EcsInstanceId\":\"i-1\"}"
        });
        let parse = |value| {
            serde_json::from_value::<ResourceEvent>(value)
                .unwrap()
                .exceeded("d-1", "i-1", 9000, 11000)
        };
        assert_eq!(parse(base.clone()).unwrap().unwrap().dimension, "iops");
        for (field, value) in [
            ("ResourceId", "d-other"),
            ("ResourceType", "instance"),
            ("EventName", "InstanceIOPSExceedInstanceMaxLimit"),
            ("EventName", "DiskBPSExceedInstanceMaxLimit"),
            ("StartTime", "8999"),
            ("StartTime", "11001"),
            ("ExtraAttributes", "{\"EcsInstanceId\":\"i-other\"}"),
        ] {
            let mut value_json = base.clone();
            value_json[field] = json!(value);
            assert!(parse(value_json).unwrap().is_none(), "{field}: {value}");
        }
        let mut bandwidth = base.clone();
        bandwidth["EventName"] = json!("DiskBPSExceedDiskMaxLimit");
        assert_eq!(parse(bandwidth).unwrap().unwrap().dimension, "bandwidth");
        let mut malformed = base;
        malformed["StartTime"] = json!("invalid");
        parse(malformed).unwrap_err();
        assert!(
            serde_json::from_value::<DescribeEventsResponse>(json!({"Code": "Forbidden"})).is_err()
        );
    }
}
