// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    time::SystemTime,
};

use async_trait::async_trait;
use aws_config::{
    BehaviorVersion, Region, imds::client::Client as ImdsClient, provider_config::ProviderConfig,
};
use aws_sdk_ec2::{
    Client,
    config::HttpClient,
    types::{Filter, InstanceBandwidthWeighting},
};
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use cloud::{
    CapacityModificationState, CapacityProbeIssue, Error, InstanceCapacity, IoCapacity,
    IoCapacityProvider, IoCapacitySnapshot, IoDimension, LocalDevice, Result, VolumeCapacity,
    VolumeStorageKind,
};
use serde::Deserialize;

use crate::util::{new_credentials_provider, new_http_client};

const MIB: u64 = 1024 * 1024;
const MB: u64 = 1_000_000;
const GP3_BASELINE_IOPS: u64 = 3_000;
const GP3_BASELINE_THROUGHPUT_MIB: u64 = 125;
const NO_VOLUME_MODIFICATION: &str = "InvalidVolumeModification.NotFound";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentityDocument {
    instance_id: String,
    region: String,
}

/// Discovers EBS and instance EBS capacity using the node role used by the
/// existing AWS runtime. The provider reports cloud API facts without deriving
/// a local policy.
pub struct AwsIoCapacityProvider {
    client: Client,
    instance_id: String,
}

impl AwsIoCapacityProvider {
    pub async fn new() -> Result<Self> {
        let http_client = new_http_client();
        let document = new_imds_client(http_client.clone())
            .get("/latest/dynamic/instance-identity/document")
            .await
            .map_err(other)?;
        let identity: IdentityDocument = serde_json::from_str(document.as_ref()).map_err(other)?;
        let credentials = new_credentials_provider(http_client.clone());
        let sdk_config = aws_config::defaults(BehaviorVersion::v2024_03_28())
            .region(Region::new(identity.region))
            .http_client(http_client)
            .credentials_provider(credentials)
            .load()
            .await;
        Ok(Self {
            client: Client::new(&sdk_config),
            instance_id: identity.instance_id,
        })
    }

    fn volume_id(device: &LocalDevice) -> Option<String> {
        let serial = device.serial.as_deref()?.trim();
        let serial = serial
            .strip_prefix("Amazon Elastic Block Store_")
            .unwrap_or(serial);
        if let Some(suffix) = serial.strip_prefix("vol") {
            return Some(if suffix.starts_with('-') {
                serial.to_owned()
            } else {
                format!("vol-{suffix}")
            });
        }
        None
    }

    async fn volume_modifications(
        &self,
        volume_ids: &[String],
    ) -> (
        HashMap<String, CapacityModificationState>,
        Vec<CapacityProbeIssue>,
    ) {
        let requested: HashSet<_> = volume_ids.iter().map(String::as_str).collect();
        let filter = Filter::builder()
            .name("volume-id")
            .set_values(Some(volume_ids.to_vec()))
            .build();
        let result = self
            .client
            .describe_volumes_modifications()
            .filters(filter)
            .send()
            .await;
        let mut modifications = HashMap::new();
        let mut issues = Vec::new();
        match result {
            Ok(output) => {
                if output.next_token().is_some() {
                    issues.push(CapacityProbeIssue::new(
                        "modification",
                        "DescribeVolumesModifications unexpectedly returned a pagination token",
                    ));
                    return (HashMap::new(), issues);
                }
                for modification in output.volumes_modifications() {
                    let Some(id) = modification.volume_id() else {
                        issues.push(CapacityProbeIssue::new(
                            "modification",
                            "DescribeVolumesModifications returned an entry without a volume ID",
                        ));
                        return (HashMap::new(), issues);
                    };
                    if !requested.contains(id) {
                        issues.push(CapacityProbeIssue::new(
                            "modification",
                            format!("DescribeVolumesModifications returned unexpected volume {id}"),
                        ));
                        return (HashMap::new(), issues);
                    }
                    modifications.insert(id.to_owned(), capacity_modification(modification));
                }
            }
            Err(error) if is_no_volume_modification(&error) => {}
            Err(error) => issues.push(modification_probe_issue(&error)),
        }
        (modifications, issues)
    }
}

fn new_imds_client(http_client: impl HttpClient + 'static) -> ImdsClient {
    let provider_config = ProviderConfig::without_region().with_http_client(http_client);
    ImdsClient::builder().configure(&provider_config).build()
}

#[async_trait]
impl IoCapacityProvider for AwsIoCapacityProvider {
    async fn detect(&self, devices: &[LocalDevice]) -> Result<IoCapacitySnapshot> {
        let instance_output = self
            .client
            .describe_instances()
            .instance_ids(&self.instance_id)
            .send()
            .await
            .map_err(other)?;
        let instance = instance_output
            .reservations()
            .iter()
            .flat_map(|reservation| reservation.instances())
            .next()
            .ok_or_else(|| message("DescribeInstances returned no current instance"))?;
        let instance_type = instance
            .instance_type()
            .ok_or_else(|| message("current instance type is unavailable"))?;
        let weighting = instance
            .network_performance_options()
            .and_then(|options| options.bandwidth_weighting());

        let instance_type_output = self
            .client
            .describe_instance_types()
            .instance_types(instance_type.clone())
            .send()
            .await
            .map_err(other)?;
        let type_info = instance_type_output
            .instance_types()
            .first()
            .ok_or_else(|| message("DescribeInstanceTypes returned no matching type"))?;
        let ebs = type_info
            .ebs_info()
            .and_then(|info| info.ebs_optimized_info())
            .ok_or_else(|| message("instance EBS optimized capacity is unavailable"))?;
        let allow_default_baseline = matches!(
            weighting,
            None | Some(InstanceBandwidthWeighting::Default)
                | Some(InstanceBandwidthWeighting::Ebs1)
        );
        let baseline = IoCapacity {
            bytes_per_sec: IoDimension {
                aggregate: allow_default_baseline
                    .then(|| ebs.baseline_throughput_in_m_bps())
                    .flatten()
                    .and_then(decimal_mb_per_sec),
                ..Default::default()
            },
            iops: IoDimension {
                aggregate: allow_default_baseline
                    .then(|| ebs.baseline_iops())
                    .flatten()
                    .and_then(non_negative_i32),
                ..Default::default()
            },
        };
        let burst = IoCapacity {
            bytes_per_sec: IoDimension {
                aggregate: ebs
                    .maximum_throughput_in_m_bps()
                    .and_then(decimal_mb_per_sec),
                ..Default::default()
            },
            iops: IoDimension {
                aggregate: ebs.maximum_iops().and_then(non_negative_i32),
                ..Default::default()
            },
        };

        let volume_ids: Vec<_> = devices.iter().filter_map(Self::volume_id).collect();
        let (volume_output, modifications, issues) = if volume_ids.is_empty() {
            (None, HashMap::new(), Vec::new())
        } else {
            let volumes = self
                .client
                .describe_volumes()
                .set_volume_ids(Some(volume_ids.clone()))
                .send()
                .await
                .map_err(other)?;
            let (modifications, issues) = self.volume_modifications(&volume_ids).await;
            (Some(volumes), modifications, issues)
        };
        let volumes_by_id: HashMap<_, _> = volume_output
            .iter()
            .flat_map(|output| output.volumes())
            .filter_map(|volume| volume.volume_id().map(|id| (id.to_owned(), volume)))
            .collect();
        let mut volumes = Vec::new();
        for device in devices {
            let Some(volume_id) = Self::volume_id(device) else {
                continue;
            };
            let Some(volume) = volumes_by_id.get(&volume_id) else {
                continue;
            };
            let (baseline, sustained) = volume_capacities(
                volume.volume_type().map(|value| value.as_str()),
                volume.iops(),
                volume.throughput(),
            );
            let modification = modifications.get(&volume_id).copied();
            volumes.push(VolumeCapacity {
                st_dev: device.st_dev,
                volume_id,
                volume_type: volume
                    .volume_type()
                    .map(|value| value.as_str().to_owned())
                    .unwrap_or_default(),
                storage_kind: VolumeStorageKind::CloudBlock,
                baseline,
                sustained,
                burst: IoCapacity::default(),
                modification,
            });
        }
        Ok(IoCapacitySnapshot {
            provider: "aws".to_owned(),
            observed_at: SystemTime::now(),
            instance: InstanceCapacity {
                instance_id: self.instance_id.clone(),
                instance_type: instance_type.as_str().to_owned(),
                baseline: baseline.clone(),
                sustained: baseline,
                burst,
            },
            volumes,
            issues,
        })
    }
}

fn volume_capacities(
    volume_type: Option<&str>,
    iops: Option<i32>,
    throughput_mib: Option<i32>,
) -> (IoCapacity, IoCapacity) {
    let sustained = volume_capacity(iops, throughput_mib);
    let baseline = if volume_type == Some("gp3") {
        aggregate_capacity(
            Some(GP3_BASELINE_THROUGHPUT_MIB * MIB),
            Some(GP3_BASELINE_IOPS),
        )
    } else {
        IoCapacity::default()
    };
    (baseline, sustained)
}

fn volume_capacity(iops: Option<i32>, throughput_mib: Option<i32>) -> IoCapacity {
    IoCapacity {
        bytes_per_sec: IoDimension {
            aggregate: throughput_mib
                .and_then(non_negative_i32)
                .and_then(|value| value.checked_mul(MIB)),
            ..Default::default()
        },
        iops: IoDimension {
            aggregate: iops.and_then(non_negative_i32),
            ..Default::default()
        },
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

fn capacity_modification(
    value: &aws_sdk_ec2::types::VolumeModification,
) -> CapacityModificationState {
    match value.modification_state().map(|state| state.as_str()) {
        Some("modifying") => CapacityModificationState::Modifying,
        Some("optimizing") => CapacityModificationState::Optimizing,
        Some("completed") => CapacityModificationState::Completed,
        _ => CapacityModificationState::Failed,
    }
}

fn is_no_volume_modification(error: &impl ProvideErrorMetadata) -> bool {
    error.code() == Some(NO_VOLUME_MODIFICATION)
}

fn modification_probe_issue(
    error: &(impl ProvideErrorMetadata + std::fmt::Display),
) -> CapacityProbeIssue {
    let details = match (error.code(), error.message()) {
        (Some(code), Some(message)) => format!("code={code}, message={message}"),
        (Some(code), None) => format!("code={code}"),
        (None, Some(message)) => format!("message={message}"),
        (None, None) => error.to_string(),
    };
    CapacityProbeIssue::new(
        "modification",
        format!("DescribeVolumesModifications failed: {details}"),
    )
}

fn decimal_mb_per_sec(value: f64) -> Option<u64> {
    (value.is_finite() && value >= 0.0).then_some((value * MB as f64) as u64)
}

fn non_negative_i32(value: i32) -> Option<u64> {
    (value >= 0).then_some(value as u64)
}

fn message(message: impl Into<String>) -> Error {
    Error::Other(message.into().into())
}

fn other(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Other(Box::new(error))
}

#[cfg(test)]
mod tests {
    use aws_credential_types::Credentials;
    use aws_smithy_runtime::client::http::test_util::{ReplayEvent, StaticReplayClient};
    use aws_smithy_types::body::SdkBody;
    use http::Uri;

    use super::*;

    const EC2_ENDPOINT: &str = "https://ec2.us-west-2.amazonaws.com/";
    const FILTER_REQUEST: &str = "Action=DescribeVolumesModifications&Version=2016-11-15&Filter.1.Name=volume-id&Filter.1.Value.1=vol-data&Filter.1.Value.2=vol-raft";

    fn test_provider(events: Vec<ReplayEvent>) -> (AwsIoCapacityProvider, StaticReplayClient) {
        let http_client = StaticReplayClient::new(events);
        let config = aws_sdk_ec2::Config::builder()
            .behavior_version(BehaviorVersion::v2024_03_28())
            .region(Region::new("us-west-2"))
            .credentials_provider(Credentials::from_keys("abc", "xyz", None))
            .http_client(http_client.clone())
            .build();
        (
            AwsIoCapacityProvider {
                client: Client::from_conf(config),
                instance_id: "i-test".to_owned(),
            },
            http_client,
        )
    }

    fn modification_replay(response: &str) -> ReplayEvent {
        ReplayEvent::new(
            http::Request::builder()
                .uri(Uri::from_static(EC2_ENDPOINT))
                .method("POST")
                .body(SdkBody::from(FILTER_REQUEST))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(response))
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn imds_client_uses_configured_http_client() {
        const TOKEN: &str = "test-token";
        const TOKEN_TTL: &str = "21600";
        const IDENTITY_DOCUMENT: &str =
            r#"{"instanceId":"i-0123456789abcdef0","region":"us-west-2"}"#;
        let http_client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder()
                    .uri(Uri::from_static("http://169.254.169.254/latest/api/token"))
                    .method("PUT")
                    .header("x-aws-ec2-metadata-token-ttl-seconds", TOKEN_TTL)
                    .body(SdkBody::empty())
                    .unwrap(),
                http::Response::builder()
                    .status(200)
                    .header("x-aws-ec2-metadata-token-ttl-seconds", TOKEN_TTL)
                    .body(SdkBody::from(TOKEN))
                    .unwrap(),
            ),
            ReplayEvent::new(
                http::Request::builder()
                    .uri(Uri::from_static(
                        "http://169.254.169.254/latest/dynamic/instance-identity/document",
                    ))
                    .method("GET")
                    .header("x-aws-ec2-metadata-token", TOKEN)
                    .body(SdkBody::empty())
                    .unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(IDENTITY_DOCUMENT))
                    .unwrap(),
            ),
        ]);

        let document = new_imds_client(http_client.clone())
            .get("/latest/dynamic/instance-identity/document")
            .await
            .unwrap();
        let identity: IdentityDocument = serde_json::from_str(document.as_ref()).unwrap();

        assert_eq!(identity.instance_id, "i-0123456789abcdef0");
        assert_eq!(identity.region, "us-west-2");
        http_client.assert_requests_match(&[]);
    }

    #[test]
    fn maps_nvme_serial_to_volume_id() {
        let device = LocalDevice {
            path: "/data".into(),
            role: cloud::LocalDeviceRole::Data,
            st_dev: 1,
            serial: Some("vol012345".into()),
            kernel_device: None,
        };
        assert_eq!(
            AwsIoCapacityProvider::volume_id(&device).as_deref(),
            Some("vol-012345")
        );
    }

    #[test]
    fn reports_modification_state() {
        let value = aws_sdk_ec2::types::VolumeModification::builder()
            .modification_state(aws_sdk_ec2::types::VolumeModificationState::Modifying)
            .build();
        let modification = capacity_modification(&value);
        assert_eq!(modification, CapacityModificationState::Modifying);
    }

    #[tokio::test]
    async fn filter_returns_only_modified_volume() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet>
                <item>
                    <volumeId>vol-raft</volumeId>
                    <modificationState>optimizing</modificationState>
                </item>
            </volumeModificationSet>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let (modifications, issues) = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await;

        assert_eq!(
            modifications,
            HashMap::from([("vol-raft".to_owned(), CapacityModificationState::Optimizing)])
        );
        assert!(issues.is_empty());
        http_client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn filter_returns_empty_set_for_unmodified_volumes() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet/>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let (modifications, issues) = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await;

        assert!(modifications.is_empty());
        assert!(issues.is_empty());
        http_client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn rejects_partial_paginated_modification_response() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet>
                <item>
                    <volumeId>vol-raft</volumeId>
                    <modificationState>modifying</modificationState>
                </item>
            </volumeModificationSet>
            <nextToken>next-page</nextToken>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let (modifications, issues) = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await;

        assert!(modifications.is_empty());
        assert_eq!(issues.len(), 1);
        assert!(issues[0].error.contains("pagination token"));
        http_client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn rejects_modification_for_unrequested_volume() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet>
                <item>
                    <volumeId>vol-other</volumeId>
                    <modificationState>modifying</modificationState>
                </item>
            </volumeModificationSet>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let (modifications, issues) = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await;

        assert!(modifications.is_empty());
        assert_eq!(issues.len(), 1);
        assert!(issues[0].error.contains("unexpected volume vol-other"));
        http_client.assert_requests_match(&[]);
    }

    #[test]
    fn missing_modification_is_not_an_issue() {
        let error = aws_sdk_ec2::operation::describe_volumes_modifications::DescribeVolumesModificationsError::generic(
            aws_smithy_types::error::ErrorMetadata::builder()
                .code(NO_VOLUME_MODIFICATION)
                .message("Modification for volume 'vol-012345' does not exist.")
                .build(),
        );

        assert!(is_no_volume_modification(&error));
    }

    #[test]
    fn modification_issue_keeps_service_metadata() {
        let error = aws_sdk_ec2::operation::describe_volumes_modifications::DescribeVolumesModificationsError::generic(
            aws_smithy_types::error::ErrorMetadata::builder()
                .code("UnauthorizedOperation")
                .message("not authorized")
                .build(),
        );

        let issue = modification_probe_issue(&error);

        assert_eq!(issue.stage, "modification");
        assert_eq!(
            issue.error,
            "DescribeVolumesModifications failed: code=UnauthorizedOperation, message=not authorized"
        );
    }

    #[test]
    fn separates_gp3_baseline_from_provisioned_capacity() {
        let (baseline, sustained) = volume_capacities(Some("gp3"), Some(4_000), Some(300));

        assert_eq!(baseline.iops.aggregate, Some(3_000));
        assert_eq!(baseline.bytes_per_sec.aggregate, Some(125 * 1024 * 1024));
        assert_eq!(sustained.iops.aggregate, Some(4_000));
        assert_eq!(sustained.bytes_per_sec.aggregate, Some(300 * 1024 * 1024));
    }

    #[test]
    fn leaves_unknown_volume_baseline_unavailable() {
        let (baseline, sustained) = volume_capacities(Some("future"), Some(4_000), Some(300));

        assert_eq!(baseline, IoCapacity::default());
        assert_eq!(sustained.iops.aggregate, Some(4_000));
    }
}
