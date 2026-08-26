// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashMap, sync::Arc, time::SystemTime};

use async_trait::async_trait;
use cloud::{
    CapacityModificationState, CapacityProbeIssue, Error, InstanceCapacity, IoCapacity,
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

/// Discovers ECS disk and instance EBS capacity using the existing Aliyun
/// credential chain and RPC signer.
pub struct AliyunIoCapacityProvider {
    region: String,
    instance_id: String,
    instance_type: String,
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
        let instance_type = metadata
            .get_metadata_value("instance/instance-type")
            .await
            .map_err(other)?;
        Ok(Self {
            region,
            instance_id,
            instance_type,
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

    async fn instance_capacities(&self) -> Result<(IoCapacity, IoCapacity)> {
        let attribute: InstanceAttribute = self
            .rpc(
                "DescribeInstanceAttribute",
                vec![("InstanceId".to_owned(), self.instance_id.clone())],
            )
            .await?;
        if attribute.instance_type != self.instance_type {
            return Err(message(format!(
                "DescribeInstanceAttribute returned instance type {}, expected {}",
                attribute.instance_type, self.instance_type
            )));
        }
        let weighting = attribute
            .network_options
            .and_then(|options| options.bandwidth_weighting);
        let types: InstanceTypesResponse = self
            .rpc(
                "DescribeInstanceTypes",
                vec![
                    ("InstanceTypes.1".to_owned(), self.instance_type.clone()),
                    (
                        "AdditionalAttributes.1".to_owned(),
                        "NetworkInfo.BandwidthWeighting".to_owned(),
                    ),
                ],
            )
            .await?;
        let Some(info) = find_weighting_info(types, &self.instance_type, weighting.as_deref())
        else {
            return Ok((IoCapacity::default(), IoCapacity::default()));
        };
        Ok((
            IoCapacity {
                bytes_per_sec: IoDimension {
                    aggregate: info.ebs_bandwidth.and_then(kbit_per_sec),
                    ..Default::default()
                },
                ..Default::default()
            },
            IoCapacity {
                bytes_per_sec: IoDimension {
                    aggregate: info.ebs_burst_bandwidth.and_then(kbit_per_sec),
                    ..Default::default()
                },
                ..Default::default()
            },
        ))
    }

    fn disk_id(device: &LocalDevice, disks: &[Disk]) -> Option<String> {
        if let Some(serial) = device.serial.as_deref() {
            let serial = serial.trim();
            let expected = serial
                .strip_prefix("d-")
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| serial.to_owned());
            if let Some(disk) = disks.iter().find(|disk| {
                disk.serial_number
                    .as_deref()
                    .is_some_and(|serial| serial.trim_start_matches("d-") == expected)
                    || disk.disk_id.trim_start_matches("d-") == expected
            }) {
                return Some(disk.disk_id.clone());
            }
        }
        let kernel_device = device.kernel_device.as_deref()?;
        disks
            .iter()
            .find(|disk| {
                disk.device
                    .as_deref()
                    .and_then(|path| path.rsplit('/').next())
                    .is_some_and(|name| {
                        name == kernel_device
                            || name.trim_start_matches("xvd")
                                == kernel_device.trim_start_matches("vd")
                    })
            })
            .map(|disk| disk.disk_id.clone())
    }
}

#[async_trait]
impl IoCapacityProvider for AliyunIoCapacityProvider {
    async fn detect(&self, devices: &[LocalDevice]) -> Result<IoCapacitySnapshot> {
        let (instance_sustained, instance_burst, mut issues) =
            match self.instance_capacities().await {
                Ok((sustained, burst)) => (sustained, burst, Vec::new()),
                Err(error) => (
                    IoCapacity::default(),
                    IoCapacity::default(),
                    vec![CapacityProbeIssue::new(
                        "instance",
                        format!("instance capacity discovery failed: {error}"),
                    )],
                ),
            };

        let disks: DescribeDisksResponse = self
            .rpc(
                "DescribeDisks",
                vec![
                    ("InstanceId".to_owned(), self.instance_id.clone()),
                    ("MaxResults".to_owned(), "500".to_owned()),
                ],
            )
            .await?;
        if disks
            .next_token
            .as_deref()
            .is_some_and(|token| !token.is_empty())
        {
            return Err(message("DescribeDisks returned a truncated page"));
        }
        let disks_by_id: HashMap<_, _> = disks
            .disks
            .disk
            .iter()
            .map(|disk| (disk.disk_id.clone(), disk))
            .collect();
        let mut task_params = vec![
            ("TaskAction".to_owned(), "ModifyDiskSpec".to_owned()),
            ("TaskStatus".to_owned(), "Processing".to_owned()),
            ("PageSize".to_owned(), "100".to_owned()),
        ];
        for (index, disk) in disks.disks.disk.iter().enumerate() {
            task_params.push((format!("ResourceIds.{}", index + 1), disk.disk_id.clone()));
        }
        let (modifying_disks, modification_issues): (HashMap<String, ()>, Vec<CapacityProbeIssue>) =
            if task_params.len() == 3 {
                (HashMap::new(), Vec::new())
            } else {
                match self
                    .rpc::<DescribeTasksResponse>("DescribeTasks", task_params)
                    .await
                {
                    Ok(tasks)
                        if tasks
                            .total_count
                            .is_none_or(|total| total <= tasks.task_set.task.len() as u64) =>
                    {
                        (
                            tasks
                                .task_set
                                .task
                                .into_iter()
                                .filter(|task| task.task_status == "Processing")
                                .map(|task| (task.resource_id, ()))
                                .collect(),
                            Vec::new(),
                        )
                    }
                    Ok(_) => (
                        HashMap::new(),
                        vec![CapacityProbeIssue::new(
                            "modification",
                            "DescribeTasks returned a truncated page",
                        )],
                    ),
                    Err(error) => (
                        HashMap::new(),
                        vec![CapacityProbeIssue::new(
                            "modification",
                            format!("DescribeTasks failed: {error}"),
                        )],
                    ),
                }
            };
        issues.extend(modification_issues);
        let mut volumes = Vec::new();
        for device in devices {
            let Some(disk_id) = Self::disk_id(device, &disks.disks.disk) else {
                continue;
            };
            let disk = disks_by_id[&disk_id];
            let (baseline, sustained, burst) = disk_capacities(disk);
            let modification = modifying_disks
                .contains_key(&disk_id)
                .then_some(CapacityModificationState::Modifying);
            volumes.push(VolumeCapacity {
                st_dev: device.st_dev,
                volume_id: disk_id,
                volume_type: disk.category.clone(),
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
            instance: InstanceCapacity {
                instance_id: self.instance_id.clone(),
                instance_type: self.instance_type.clone(),
                baseline: instance_sustained.clone(),
                sustained: instance_sustained,
                burst: instance_burst,
            },
            volumes,
            issues,
        })
    }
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
struct InstanceAttribute {
    instance_type: String,
    network_options: Option<NetworkOptions>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct NetworkOptions {
    bandwidth_weighting: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InstanceTypesResponse {
    instance_types: InstanceTypes,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InstanceTypes {
    #[serde(default)]
    instance_type: Vec<InstanceType>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InstanceType {
    instance_type_id: String,
    network_info: Option<NetworkInfo>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct NetworkInfo {
    bandwidth_weighting: Option<BandwidthWeighting>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BandwidthWeighting {
    weighting_infos: Option<WeightingInfos>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WeightingInfos {
    #[serde(default)]
    weighting_info: Vec<WeightingInfo>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WeightingInfo {
    name: String,
    ebs_bandwidth: Option<u64>,
    ebs_burst_bandwidth: Option<u64>,
}

fn find_weighting_info(
    types: InstanceTypesResponse,
    instance_type: &str,
    current_weighting: Option<&str>,
) -> Option<WeightingInfo> {
    let current_weighting = current_weighting?;
    types
        .instance_types
        .instance_type
        .into_iter()
        .find(|value| value.instance_type_id == instance_type)?
        .network_info?
        .bandwidth_weighting?
        .weighting_infos?
        .weighting_info
        .into_iter()
        .find(|info| info.name.eq_ignore_ascii_case(current_weighting))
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
    device: Option<String>,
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

fn kbit_per_sec(value: u64) -> Option<u64> {
    value.checked_mul(1_000)?.checked_div(8)
}

fn message(message: impl Into<String>) -> Error {
    Error::Other(message.into().into())
}

fn other(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Other(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auto_disk(size: u64, provisioned_iops: u64, bursting_enabled: bool) -> Disk {
        Disk {
            disk_id: "d-1".into(),
            category: "cloud_auto".into(),
            size,
            serial_number: None,
            device: None,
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
    fn weighting_must_match_exact_name() {
        let response: InstanceTypesResponse = serde_json::from_str(
            r#"{"InstanceTypes":{"InstanceType":[{"InstanceTypeId":"ecs.c8i.large","NetworkInfo":{"BandwidthWeighting":{"WeightingInfos":{"WeightingInfo":[{"Name":"Default","EbsBandwidth":10000000}]}}}}]}}"#,
        )
        .unwrap();
        assert_eq!(
            find_weighting_info(response, "ecs.c8i.large", Some("Default"))
                .unwrap()
                .ebs_bandwidth,
            Some(10_000_000)
        );

        for weighting in [None, Some("Vpc-L1")] {
            let response: InstanceTypesResponse = serde_json::from_str(
                r#"{"InstanceTypes":{"InstanceType":[{"InstanceTypeId":"ecs.c8i.large","NetworkInfo":{"BandwidthWeighting":{"WeightingInfos":{"WeightingInfo":[{"Name":"Default","EbsBandwidth":10000000}]}}}}]}}"#,
            )
            .unwrap();
            assert!(find_weighting_info(response, "ecs.c8i.large", weighting).is_none());
        }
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
    fn rpc_failure_omits_encoded_diagnostic_message() {
        let body = br#"{
            "RequestId":"request-id",
            "Code":"Forbidden.RAM",
            "Message":"not authorized",
            "AccessDeniedDetail":{
                "AuthAction":"ecs:DescribeInstanceAttribute",
                "NoPermissionType":"ImplicitDeny",
                "EncodedDiagnosticMessage":"large-sensitive-diagnostic"
            }
        }"#;

        let error = rpc_failure_message(
            "DescribeInstanceAttribute",
            hyper::StatusCode::FORBIDDEN,
            body,
        );

        assert_eq!(
            error,
            "Aliyun DescribeInstanceAttribute failed: http 403 Forbidden, code=Forbidden.RAM, message=not authorized, request_id=request-id, auth_action=ecs:DescribeInstanceAttribute, permission=ImplicitDeny"
        );
        assert!(!error.contains("large-sensitive-diagnostic"));
    }
}
