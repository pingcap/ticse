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

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::SystemTime,
};

use async_trait::async_trait;
use cloud::{
    CapacityModification, CapacityModificationState, CapacityProbeIssue, Error, IoCapacity,
    IoCapacityProvider, IoCapacitySnapshot, IoDimension, LocalDevice, Result, VolumeCapacity,
    VolumeStorageKind,
};
use hyper::{Body, Client, client::HttpConnector};
use hyper_tls::HttpsConnector;
use rusoto_credential::ProvideAwsCredentials;
use serde::Deserialize;

use super::{
    DOMAIN_STRING, EcsRamRoleCredentialsProvider, build_signed_query_owned, new_credential_provider,
};

const ECS_VERSION: &str = "2014-05-26";
const DECIMAL_MB: u64 = 1_000_000;
const MAX_RPC_ERROR_MESSAGE_CHARS: usize = 512;
const MAX_TASK_RESOURCE_IDS: usize = 100;

/// Discovers provisioned ECS disk capacity using the existing Aliyun credential
/// chain and RPC signer.
pub struct AliyunIoCapacityProvider {
    region: String,
    instance_id: String,
    credentials: Arc<dyn ProvideAwsCredentials + Send + Sync>,
    client: Client<HttpsConnector<HttpConnector>>,
}

impl AliyunIoCapacityProvider {
    pub async fn new() -> Result<Self> {
        let metadata = EcsRamRoleCredentialsProvider::new().map_err(other)?;
        let instance_id = metadata
            .get_metadata_value("instance-id")
            .await
            .map_err(other)?;
        let region = metadata
            .get_metadata_value("region-id")
            .await
            .map_err(other)?;
        Ok(Self {
            region,
            instance_id,
            credentials: Arc::new(new_credential_provider().map_err(other)?),
            client: Client::builder().build(HttpsConnector::new()),
        })
    }

    async fn rpc<T: for<'de> Deserialize<'de>>(
        &self,
        action: &str,
        mut params: Vec<(String, String)>,
    ) -> Result<T> {
        let credentials = self.credentials.credentials().await.map_err(other)?;
        params.push(("Action".to_owned(), action.to_owned()));
        params.push(("Version".to_owned(), ECS_VERSION.to_owned()));
        params.push(("RegionId".to_owned(), self.region.clone()));
        let query = build_signed_query_owned("GET", params, &credentials);
        let uri = format!("https://ecs.{}.{}/?{}", self.region, DOMAIN_STRING, query);
        let request = hyper::Request::get(uri)
            .body(Body::empty())
            .map_err(other)?;
        let response = self.client.request(request).await.map_err(other)?;
        let status = response.status();
        let body = hyper::body::to_bytes(response.into_body())
            .await
            .map_err(other)?;
        if !status.is_success() {
            return Err(message(rpc_failure_message(action, status, &body)));
        }
        serde_json::from_slice(&body).map_err(other)
    }

    /// Matches a local device only through a stable serial or disk identifier.
    /// Kernel device names can change when a volume is re-attached and are not
    /// safe to use for publishing provider capacity.
    fn matching_disk<'a>(device: &LocalDevice, disks: &'a [Disk]) -> Option<&'a Disk> {
        let serial = device.serial.as_deref()?.trim();
        if serial.is_empty() {
            return None;
        }
        let expected = normalize_disk_identifier(serial);
        let mut matches = disks.iter().filter(|disk| {
            disk.serial_number
                .as_deref()
                .is_some_and(|serial| normalize_disk_identifier(serial) == expected)
                || normalize_disk_identifier(&disk.disk_id) == expected
        });
        let disk = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        Some(disk)
    }

    async fn disk_modifications(
        &self,
        disk_ids: &[String],
    ) -> (
        HashMap<String, CapacityModification>,
        Vec<CapacityProbeIssue>,
    ) {
        let mut modifications = HashMap::new();
        let mut issues = Vec::new();
        for disk_id_chunk in task_resource_id_chunks(disk_ids) {
            let mut task_params = vec![
                ("TaskAction".to_owned(), "ModifyDiskSpec".to_owned()),
                ("TaskStatus".to_owned(), "Processing".to_owned()),
                ("PageSize".to_owned(), "100".to_owned()),
            ];
            for (index, disk_id) in disk_id_chunk.iter().enumerate() {
                task_params.push((format!("ResourceIds.{}", index + 1), disk_id.clone()));
            }
            let tasks = match self
                .rpc::<DescribeTasksResponse>("DescribeTasks", task_params)
                .await
            {
                Ok(tasks) => tasks,
                Err(error) => {
                    issues.push(CapacityProbeIssue::Modification(format!(
                        "DescribeTasks failed: {error}"
                    )));
                    continue;
                }
            };
            if tasks
                .total_count
                .is_some_and(|total| total > tasks.task_set.task.len() as u64)
            {
                issues.push(CapacityProbeIssue::Modification(
                    "DescribeTasks returned a truncated page".to_owned(),
                ));
                continue;
            }
            let requested_ids: HashSet<_> = disk_id_chunk.iter().map(String::as_str).collect();
            for task in tasks.task_set.task {
                if !requested_ids.contains(task.resource_id.as_str()) {
                    issues.push(CapacityProbeIssue::Modification(format!(
                        "DescribeTasks returned unexpected disk {}",
                        task.resource_id
                    )));
                    continue;
                }
                if let Some(modification) = task_modification(&task) {
                    modifications.insert(task.resource_id, modification);
                }
            }
        }
        (modifications, issues)
    }
}

#[async_trait]
impl IoCapacityProvider for AliyunIoCapacityProvider {
    async fn detect(&self, devices: &[LocalDevice]) -> Result<IoCapacitySnapshot> {
        let disks: DescribeDisksResponse = tokio::time::timeout(
            cloud::io_capacity::CAPACITY_QUERY_TIMEOUT,
            self.rpc(
                "DescribeDisks",
                vec![
                    ("InstanceId".to_owned(), self.instance_id.clone()),
                    ("MaxResults".to_owned(), "500".to_owned()),
                ],
            ),
        )
        .await
        .map_err(other)??;
        if disks
            .next_token
            .as_deref()
            .is_some_and(|token| !token.is_empty())
        {
            return Err(message("DescribeDisks returned a truncated page"));
        }
        let mut issues = Vec::new();
        let mut matched_disk_ids = HashSet::new();
        let mut matched_devices = Vec::new();
        for device in devices {
            let Some(disk) = Self::matching_disk(device, &disks.disks.disk) else {
                issues
                    .push(device.mapping_issue("could not uniquely match local device by serial"));
                continue;
            };
            let disk_id = disk.disk_id.as_str();
            if !matched_disk_ids.insert(disk_id) {
                issues.push(CapacityProbeIssue::DeviceMapping(format!(
                    "multiple local devices matched disk {disk_id}"
                )));
                continue;
            }
            matched_devices.push((device, disk));
        }

        let disk_ids: Vec<_> = matched_devices
            .iter()
            .map(|(_, disk)| disk.disk_id.clone())
            .collect();
        let (modifying_disks, modification_issues) = match tokio::time::timeout(
            cloud::io_capacity::CAPACITY_QUERY_TIMEOUT,
            self.disk_modifications(&disk_ids),
        )
        .await
        {
            Ok(result) => result,
            Err(error) => (
                HashMap::new(),
                vec![CapacityProbeIssue::Modification(error.to_string())],
            ),
        };
        issues.extend(modification_issues);
        let mut volumes = Vec::new();
        for (device, disk) in matched_devices {
            let (baseline, sustained, burst) = disk_capacities(disk);
            let modification = modifying_disks.get(&disk.disk_id).cloned();
            volumes.push(VolumeCapacity {
                st_dev: device.st_dev,
                volume_id: disk.disk_id.clone(),
                storage_kind: volume_storage_kind(&disk.category),
                baseline,
                sustained,
                burst,
                modification,
            });
        }
        Ok(IoCapacitySnapshot {
            provider: "aliyun".to_owned(),
            observed_at: SystemTime::now(),
            volumes,
            issues,
        })
    }
}

fn task_resource_id_chunks(disk_ids: &[String]) -> impl Iterator<Item = &[String]> {
    disk_ids.chunks(MAX_TASK_RESOURCE_IDS)
}

fn normalize_disk_identifier(value: &str) -> &str {
    let value = value.trim();
    value.strip_prefix("d-").unwrap_or(value)
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RpcErrorResponse {
    code: Option<String>,
    message: Option<String>,
    request_id: Option<String>,
    access_denied_detail: Option<AccessDeniedDetail>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AccessDeniedDetail {
    auth_action: Option<String>,
    no_permission_type: Option<String>,
}

fn rpc_failure_message(action: &str, status: hyper::StatusCode, body: &[u8]) -> String {
    let mut result = format!("Aliyun {action} failed: http {status}");
    let Ok(error) = serde_json::from_slice::<RpcErrorResponse>(body) else {
        return result;
    };
    if let Some(code) = error.code {
        result.push_str(&format!(", code={code}"));
    }
    if let Some(message) = error.message {
        let mut chars = message.chars();
        let shortened: String = chars.by_ref().take(MAX_RPC_ERROR_MESSAGE_CHARS).collect();
        result.push_str(&format!(", message={shortened}"));
        if chars.next().is_some() {
            result.push_str("...");
        }
    }
    if let Some(request_id) = error.request_id {
        result.push_str(&format!(", request_id={request_id}"));
    }
    if let Some(details) = error.access_denied_detail {
        if let Some(auth_action) = details.auth_action {
            result.push_str(&format!(", auth_action={auth_action}"));
        }
        if let Some(permission) = details.no_permission_type {
            result.push_str(&format!(", permission={permission}"));
        }
    }
    result
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DescribeDisksResponse {
    disks: Disks,
    next_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DescribeTasksResponse {
    task_set: TaskSet,
    total_count: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TaskSet {
    #[serde(default)]
    task: Vec<DiskTask>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DiskTask {
    task_status: String,
    resource_id: String,
}

fn task_modification(task: &DiskTask) -> Option<CapacityModification> {
    (task.task_status == "Processing").then_some(CapacityModification::StateOnly {
        state: CapacityModificationState::Modifying,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Disks {
    #[serde(default)]
    disk: Vec<Disk>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Disk {
    disk_id: String,
    #[serde(alias = "DiskCategory")]
    category: String,
    size: u64,
    serial_number: Option<String>,
    #[serde(rename = "IOPS")]
    iops: Option<u64>,
    #[serde(rename = "IOPSRead")]
    iops_read: Option<u64>,
    #[serde(rename = "IOPSWrite")]
    iops_write: Option<u64>,
    provisioned_iops: Option<u64>,
    throughput: Option<u64>,
    throughput_read: Option<u64>,
    throughput_write: Option<u64>,
    #[allow(dead_code)]
    bursting_enabled: Option<bool>,
}

fn disk_capacities(disk: &Disk) -> (IoCapacity, IoCapacity, IoCapacity) {
    if disk.category == "cloud_auto" {
        let baseline_iops = (1_800 + 50 * disk.size).clamp(3_000, 50_000);
        let baseline_throughput_tenths = (1_200 + 5 * disk.size).clamp(1_250, 3_500);
        let provisioned_iops = disk.provisioned_iops.unwrap_or(0).min(50_000);
        let sustained_iops = baseline_iops.saturating_add(provisioned_iops).min(100_000);
        // Official formula: 16 KB * provisioned IOPS / 1,024,
        // expressed in decimal MB/s.
        let provisioned_bytes = provisioned_iops.saturating_mul(DECIMAL_MB) / 64;
        let baseline_bytes = baseline_throughput_tenths.saturating_mul(DECIMAL_MB) / 10;
        let sustained_bytes = baseline_bytes.saturating_add(provisioned_bytes);
        let baseline = aggregate_capacity(Some(baseline_bytes), Some(baseline_iops));
        let sustained = aggregate_capacity(Some(sustained_bytes), Some(sustained_iops));
        let burst = if disk.bursting_enabled.unwrap_or(false) && disk.size >= 4 {
            let burst_iops = disk.size.saturating_mul(1_000).min(1_000_000);
            let burst_bytes = (burst_iops.saturating_mul(DECIMAL_MB) / 64)
                .min(4_000 * DECIMAL_MB)
                .max(sustained_bytes);
            aggregate_capacity(Some(burst_bytes), Some(burst_iops))
        } else {
            IoCapacity::default()
        };
        return (baseline, sustained, burst);
    }
    let sustained = IoCapacity {
        bytes_per_sec: IoDimension {
            aggregate: disk.throughput.and_then(decimal_mb_per_sec),
            read: disk.throughput_read.and_then(decimal_mb_per_sec),
            write: disk.throughput_write.and_then(decimal_mb_per_sec),
        },
        iops: IoDimension {
            // The generic IOPS field is retained only as an observed
            // aggregate. It is never used to infer bytes/s.
            aggregate: disk.iops,
            read: disk.iops_read,
            write: disk.iops_write,
        },
    };
    (sustained.clone(), sustained, IoCapacity::default())
}

fn volume_storage_kind(category: &str) -> VolumeStorageKind {
    match category {
        "cloud"
        | "cloud_efficiency"
        | "cloud_ssd"
        | "cloud_essd"
        | "cloud_auto"
        | "cloud_regional_disk_auto"
        | "cloud_essd_entry" => VolumeStorageKind::CloudBlock,
        "local_ssd_pro" | "local_hdd_pro" | "ephemeral" | "ephemeral_ssd" => {
            VolumeStorageKind::Local
        }
        _ => VolumeStorageKind::Unknown,
    }
}

fn aggregate_capacity(bytes_per_sec: Option<u64>, iops: Option<u64>) -> IoCapacity {
    IoCapacity {
        bytes_per_sec: IoDimension {
            aggregate: bytes_per_sec,
            ..Default::default()
        },
        iops: IoDimension {
            aggregate: iops,
            ..Default::default()
        },
    }
}

fn decimal_mb_per_sec(value: u64) -> Option<u64> {
    value.checked_mul(DECIMAL_MB)
}

fn message(message: impl Into<String>) -> Error {
    Error::Other(message.into().into())
}

fn other(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Other(Box::new(error))
}

#[cfg(test)]
mod tests {
    use cloud::LocalDeviceRole;

    use super::*;

    fn matching_disk(disk_id: &str, serial_number: Option<&str>) -> Disk {
        Disk {
            disk_id: disk_id.into(),
            category: "cloud_auto".into(),
            size: 100,
            serial_number: serial_number.map(str::to_owned),
            iops: None,
            iops_read: None,
            iops_write: None,
            provisioned_iops: Some(3_000),
            throughput: None,
            throughput_read: None,
            throughput_write: None,
            bursting_enabled: Some(true),
        }
    }

    #[test]
    fn disk_matching_requires_a_unique_serial() {
        let local = LocalDevice {
            path: "/data".into(),
            role: LocalDeviceRole::Data,
            st_dev: 1,
            serial: None,
            identity_error: None,
            disk_dev: 1,
            kernel_device: Some("vdb".into()),
        };
        let disk = matching_disk("d-1", None);
        assert_eq!(
            AliyunIoCapacityProvider::matching_disk(&local, &[disk])
                .map(|disk| disk.disk_id.clone()),
            None
        );

        let local = LocalDevice {
            serial: Some("d-1".into()),
            ..local
        };
        let disk = matching_disk("d-1", None);
        assert_eq!(
            AliyunIoCapacityProvider::matching_disk(&local, &[disk])
                .map(|disk| disk.disk_id.clone()),
            Some("d-1".into())
        );

        let disks = vec![
            matching_disk("d-1", Some("d-1")),
            matching_disk("d-2", Some("d-1")),
        ];
        assert_eq!(
            AliyunIoCapacityProvider::matching_disk(&local, &disks)
                .map(|disk| disk.disk_id.clone()),
            None
        );
    }

    #[test]
    fn task_resource_ids_are_chunked_at_api_limit() {
        let disk_ids: Vec<_> = (0..201).map(|id| format!("d-{id}")).collect();
        let chunks: Vec<_> = task_resource_id_chunks(&disk_ids)
            .map(|chunk| chunk.len())
            .collect();

        assert_eq!(chunks, vec![100, 100, 1]);
    }

    fn auto_disk(size: u64, provisioned_iops: u64, bursting_enabled: bool) -> Disk {
        Disk {
            disk_id: "d-1".into(),
            category: "cloud_auto".into(),
            size,
            serial_number: None,
            iops: None,
            iops_read: None,
            iops_write: None,
            provisioned_iops: Some(provisioned_iops),
            throughput: None,
            throughput_read: None,
            throughput_write: None,
            bursting_enabled: Some(bursting_enabled),
        }
    }

    #[test]
    fn autopl_excludes_burst_from_sustained_capacity() {
        let disk = auto_disk(100, 200, true);
        let (baseline, sustained, burst) = disk_capacities(&disk);
        assert_eq!(baseline.iops.aggregate, Some(6_800));
        assert_eq!(sustained.iops.aggregate, Some(7_000));
        assert_eq!(sustained.bytes_per_sec.aggregate, Some(173_125_000));
        assert_eq!(burst.iops.aggregate, Some(100_000));
        assert_eq!(burst.bytes_per_sec.aggregate, Some(1_562_500_000));
    }

    #[test]
    fn autopl_burst_throughput_respects_capacity_and_product_cap() {
        let (_, sustained, burst) = disk_capacities(&auto_disk(4, 0, true));
        assert_eq!(sustained.bytes_per_sec.aggregate, Some(125_000_000));
        assert_eq!(burst.iops.aggregate, Some(4_000));
        assert_eq!(burst.bytes_per_sec.aggregate, Some(125_000_000));

        let (_, _, burst) = disk_capacities(&auto_disk(2_000, 0, true));
        assert_eq!(burst.iops.aggregate, Some(1_000_000));
        assert_eq!(burst.bytes_per_sec.aggregate, Some(4_000_000_000));

        let (_, _, burst) = disk_capacities(&auto_disk(100, 0, false));
        assert_eq!(burst, IoCapacity::default());
    }

    #[test]
    fn distinguishes_instance_block_storage_from_local_and_unknown_disks() {
        for category in [
            "cloud",
            "cloud_efficiency",
            "cloud_ssd",
            "cloud_essd",
            "cloud_auto",
            "cloud_regional_disk_auto",
            "cloud_essd_entry",
        ] {
            assert_eq!(volume_storage_kind(category), VolumeStorageKind::CloudBlock);
        }
        for category in [
            "local_ssd_pro",
            "local_hdd_pro",
            "ephemeral",
            "ephemeral_ssd",
        ] {
            assert_eq!(volume_storage_kind(category), VolumeStorageKind::Local);
        }
        assert_eq!(
            volume_storage_kind("elastic_ephemeral_disk_standard"),
            VolumeStorageKind::Unknown
        );
    }

    #[test]
    fn parses_describe_disks_units_and_iops_field_names() {
        let response: DescribeDisksResponse = serde_json::from_str(
            r#"{"Disks":{"Disk":[{"DiskId":"d-bp1","Category":"cloud_essd","Size":500,"IOPS":4000,"IOPSRead":3500,"IOPSWrite":3000,"Throughput":300,"ThroughputRead":275,"ThroughputWrite":250}]}}"#,
        )
        .unwrap();
        let disk = &response.disks.disk[0];
        let (_, sustained, _) = disk_capacities(disk);

        assert_eq!(sustained.iops.aggregate, Some(4_000));
        assert_eq!(sustained.iops.read, Some(3_500));
        assert_eq!(sustained.iops.write, Some(3_000));
        assert_eq!(sustained.bytes_per_sec.aggregate, Some(300_000_000));
        assert_eq!(sustained.bytes_per_sec.write, Some(250_000_000));
    }

    #[test]
    fn parses_pagination_markers() {
        let disks: DescribeDisksResponse =
            serde_json::from_str(r#"{"NextToken":"next","Disks":{"Disk":[]}}"#).unwrap();
        assert_eq!(disks.next_token.as_deref(), Some("next"));

        let tasks: DescribeTasksResponse = serde_json::from_str(
            r#"{"TotalCount":2,"TaskSet":{"Task":[{"TaskStatus":"Processing","ResourceId":"d-1"}]}}"#,
        )
        .unwrap();
        assert_eq!(tasks.total_count, Some(2));
        assert_eq!(tasks.task_set.task.len(), 1);
    }

    #[test]
    fn marks_only_processing_tasks_as_state_only_modifications() {
        let processing = DiskTask {
            task_status: "Processing".into(),
            resource_id: "d-1".into(),
        };
        assert_eq!(
            task_modification(&processing),
            Some(CapacityModification::StateOnly {
                state: CapacityModificationState::Modifying,
            })
        );

        let finished = DiskTask {
            task_status: "Finished".into(),
            resource_id: "d-1".into(),
        };
        assert_eq!(task_modification(&finished), None);
    }

    #[test]
    fn rpc_failure_omits_encoded_diagnostic_message() {
        let body = br#"{
            "RequestId":"request-id",
            "Code":"Forbidden.RAM",
            "Message":"not authorized",
            "AccessDeniedDetail":{
                "AuthAction":"ecs:DescribeDisks",
                "NoPermissionType":"ImplicitDeny",
                "EncodedDiagnosticMessage":"large-sensitive-diagnostic"
            }
        }"#;

        let error = rpc_failure_message("DescribeDisks", hyper::StatusCode::FORBIDDEN, body);

        assert_eq!(
            error,
            "Aliyun DescribeDisks failed: http 403 Forbidden, code=Forbidden.RAM, message=not authorized, request_id=request-id, auth_action=ecs:DescribeDisks, permission=ImplicitDeny"
        );
        assert!(!error.contains("large-sensitive-diagnostic"));
    }
}
