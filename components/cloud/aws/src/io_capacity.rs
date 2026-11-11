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
    time::SystemTime,
};

use async_trait::async_trait;
use aws_config::{
    BehaviorVersion, Region, imds::client::Client as ImdsClient, provider_config::ProviderConfig,
};
use aws_sdk_ec2::{Client, config::HttpClient, types::Filter};
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use cloud::{
    CapacityModification, CapacityModificationState, CapacityProbeIssue, Error, IoCapacity,
    IoCapacityProvider, IoCapacitySnapshot, IoDimension, LocalDevice, Result, VolumeCapacity,
    VolumeStorageKind,
};
use serde::Deserialize;

use crate::util::{new_credentials_provider, new_http_client};

const MIB: u64 = 1024 * 1024;
const NO_VOLUME_MODIFICATION: &str = "InvalidVolumeModification.NotFound";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentityDocument {
    region: String,
}

/// Discovers provisioned EBS volume capacity using the node role used by the
/// existing AWS runtime.
pub struct AwsIoCapacityProvider {
    client: Client,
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
    ) -> Result<HashMap<String, CapacityModification>> {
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
        match result {
            Ok(output) => {
                if output.next_token().is_some() {
                    return Err(message(
                        "DescribeVolumesModifications unexpectedly returned a pagination token",
                    ));
                }
                for modification in output.volumes_modifications() {
                    let Some(id) = modification.volume_id() else {
                        return Err(message(
                            "DescribeVolumesModifications returned an entry without a volume ID",
                        ));
                    };
                    if !requested.contains(id) {
                        return Err(message(format!(
                            "DescribeVolumesModifications returned unexpected volume {id}"
                        )));
                    }
                    if modifications
                        .insert(id.to_owned(), capacity_modification(modification)?)
                        .is_some()
                    {
                        return Err(message(format!(
                            "DescribeVolumesModifications returned duplicate volume {id}"
                        )));
                    }
                }
            }
            Err(error) if is_no_volume_modification(&error) => {}
            Err(error) => return Err(modification_probe_error(&error)),
        }
        Ok(modifications)
    }
}

fn new_imds_client(http_client: impl HttpClient + 'static) -> ImdsClient {
    let provider_config = ProviderConfig::without_region().with_http_client(http_client);
    ImdsClient::builder().configure(&provider_config).build()
}

#[async_trait]
impl IoCapacityProvider for AwsIoCapacityProvider {
    async fn detect(&self, devices: &[LocalDevice]) -> Result<IoCapacitySnapshot> {
        let (devices_by_id, mut issues) = resolve_devices(devices);
        let volume_ids: Vec<_> = devices_by_id.keys().cloned().collect();
        let (volume_output, modifications) = if volume_ids.is_empty() {
            (None, HashMap::new())
        } else {
            let volumes = tokio::time::timeout(
                cloud::io_capacity::CAPACITY_QUERY_TIMEOUT,
                self.client
                    .describe_volumes()
                    .set_volume_ids(Some(volume_ids.clone()))
                    .send(),
            )
            .await
            .map_err(other)?
            .map_err(other)?;
            let modifications = match tokio::time::timeout(
                cloud::io_capacity::CAPACITY_QUERY_TIMEOUT,
                self.volume_modifications(&volume_ids),
            )
            .await
            .map_err(other)
            .and_then(|result| result)
            {
                Ok(modifications) => modifications,
                Err(error) => {
                    issues.push(CapacityProbeIssue::Modification(error.to_string()));
                    HashMap::new()
                }
            };
            (Some(volumes), modifications)
        };
        let provider_volumes = volume_output
            .as_ref()
            .map_or(&[][..], |output| output.volumes());
        let (volumes, mapping_issues) =
            map_volumes(&devices_by_id, provider_volumes, &modifications);
        issues.extend(mapping_issues);
        Ok(IoCapacitySnapshot {
            provider: "aws".to_owned(),
            observed_at: SystemTime::now(),
            volumes,
            issues,
        })
    }
}

fn resolve_devices(
    devices: &[LocalDevice],
) -> (HashMap<String, &LocalDevice>, Vec<CapacityProbeIssue>) {
    let mut devices_by_id = HashMap::new();
    let mut issues = Vec::new();
    for device in devices {
        let Some(id) = AwsIoCapacityProvider::volume_id(device) else {
            issues.push(device.mapping_issue("could not derive an AWS volume ID"));
            continue;
        };
        if devices_by_id.insert(id.clone(), device).is_some() {
            issues.push(CapacityProbeIssue::DeviceMapping(format!(
                "multiple local devices matched volume {id}"
            )));
        }
    }
    (devices_by_id, issues)
}

fn map_volumes(
    devices_by_id: &HashMap<String, &LocalDevice>,
    provider_volumes: &[aws_sdk_ec2::types::Volume],
    modifications: &HashMap<String, CapacityModification>,
) -> (Vec<VolumeCapacity>, Vec<cloud::CapacityProbeIssue>) {
    let mut volumes_by_id = HashMap::new();
    let mut issues = Vec::new();
    for volume in provider_volumes {
        let Some(volume_id) = volume.volume_id() else {
            issues.push(CapacityProbeIssue::DeviceMapping(
                "DescribeVolumes returned an entry without a volume ID".to_owned(),
            ));
            continue;
        };
        if !devices_by_id.contains_key(volume_id) {
            issues.push(CapacityProbeIssue::DeviceMapping(format!(
                "DescribeVolumes returned unexpected volume {volume_id}"
            )));
        }
        if volumes_by_id.insert(volume_id.to_owned(), volume).is_some() {
            issues.push(CapacityProbeIssue::DeviceMapping(format!(
                "DescribeVolumes returned duplicate volume {volume_id}"
            )));
        }
    }

    let mut volumes = Vec::new();
    for (volume_id, device) in devices_by_id {
        let Some(volume) = volumes_by_id.get(volume_id) else {
            issues.push(CapacityProbeIssue::DeviceMapping(format!(
                "DescribeVolumes did not return requested volume {volume_id}"
            )));
            continue;
        };
        let sustained = volume_capacity(volume.iops(), volume.throughput());
        let modification = modifications.get(volume_id).cloned();
        volumes.push(VolumeCapacity {
            st_dev: device.st_dev,
            volume_id: volume_id.clone(),
            storage_kind: VolumeStorageKind::CloudBlock,
            baseline: IoCapacity::default(),
            sustained,
            burst: IoCapacity::default(),
            modification,
        });
    }
    (volumes, issues)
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

fn capacity_modification(
    value: &aws_sdk_ec2::types::VolumeModification,
) -> Result<CapacityModification> {
    let state = match value.modification_state().map(|state| state.as_str()) {
        Some("modifying") => CapacityModificationState::Modifying,
        Some("optimizing") => CapacityModificationState::Optimizing,
        Some("completed") => CapacityModificationState::Completed,
        Some("failed") => CapacityModificationState::Failed,
        Some(state) => {
            return Err(message(format!(
                "DescribeVolumesModifications returned unknown state {state}"
            )));
        }
        None => {
            return Err(message(
                "DescribeVolumesModifications returned an entry without a state",
            ));
        }
    };
    Ok(CapacityModification::WithCapacities {
        state,
        original: volume_capacity(value.original_iops(), value.original_throughput()),
        target: volume_capacity(value.target_iops(), value.target_throughput()),
    })
}

fn is_no_volume_modification(error: &impl ProvideErrorMetadata) -> bool {
    error.code() == Some(NO_VOLUME_MODIFICATION)
}

fn modification_probe_error(error: &(impl ProvideErrorMetadata + std::fmt::Display)) -> Error {
    let details = match (error.code(), error.message()) {
        (Some(code), Some(message)) => format!("code={code}, message={message}"),
        (Some(code), None) => format!("code={code}"),
        (None, Some(message)) => format!("message={message}"),
        (None, None) => error.to_string(),
    };
    message(format!("DescribeVolumesModifications failed: {details}"))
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
            identity_error: None,
            disk_dev: 1,
            kernel_device: None,
        };
        assert_eq!(
            AwsIoCapacityProvider::volume_id(&device).as_deref(),
            Some("vol-012345")
        );
    }

    #[test]
    fn incomplete_volume_response_is_reported_as_a_mapping_issue() {
        let devices = vec![
            LocalDevice {
                path: "/data".into(),
                role: cloud::LocalDeviceRole::Data,
                st_dev: 1,
                serial: Some("vol-data".into()),
                identity_error: None,
                disk_dev: 1,
                kernel_device: Some("nvme0n1".into()),
            },
            LocalDevice {
                path: "/raft".into(),
                role: cloud::LocalDeviceRole::Raft,
                st_dev: 2,
                serial: Some("vol-raft".into()),
                identity_error: None,
                disk_dev: 2,
                kernel_device: Some("nvme1n1".into()),
            },
        ];
        let provider_volumes = vec![
            aws_sdk_ec2::types::Volume::builder()
                .volume_id("vol-data")
                .iops(4_000)
                .throughput(300)
                .build(),
        ];

        let (devices_by_id, _) = resolve_devices(&devices);
        let (volumes, issues) = map_volumes(&devices_by_id, &provider_volumes, &HashMap::new());

        assert_eq!(volumes.len(), 1);
        assert!(issues.iter().any(|issue| matches!(issue, CapacityProbeIssue::DeviceMapping(error) if error.contains("vol-raft"))));

        let duplicate = vec![devices[0].clone(), devices[0].clone()];
        let (resolved, issues) = resolve_devices(&duplicate);
        assert_eq!(resolved.len(), 1);
        assert_eq!(issues.len(), 1);
        assert!(matches!(issues[0], CapacityProbeIssue::DeviceMapping(_)));
        let mut missing_serial = devices[0].clone();
        missing_serial.serial = None;
        missing_serial.identity_error = Some("stage=sysfs_resolve: lookup failed".into());
        let devices = [missing_serial];
        let (resolved, issues) = resolve_devices(&devices);
        assert!(resolved.is_empty());
        assert_eq!(issues.len(), 1);
        assert!(
            matches!(&issues[0], CapacityProbeIssue::DeviceMapping(message)
            if message.contains("stage=sysfs_resolve: lookup failed") && message.contains("path=\"/data\""))
        );
    }

    #[test]
    fn reports_modification_state_and_capacity_endpoints() {
        let value = aws_sdk_ec2::types::VolumeModification::builder()
            .modification_state(aws_sdk_ec2::types::VolumeModificationState::Modifying)
            .original_iops(20_000)
            .target_iops(6_000)
            .original_throughput(300)
            .target_throughput(625)
            .build();
        let modification = capacity_modification(&value).unwrap();
        assert_eq!(
            modification,
            CapacityModification::WithCapacities {
                state: CapacityModificationState::Modifying,
                original: volume_capacity(Some(20_000), Some(300)),
                target: volume_capacity(Some(6_000), Some(625)),
            }
        );
    }

    #[tokio::test]
    async fn modification_failure_keeps_discovered_capacity() {
        let replay = |request: &'static str, response: &'static str| {
            ReplayEvent::new(
                http::Request::builder()
                    .uri(Uri::from_static(EC2_ENDPOINT))
                    .method("POST")
                    .body(SdkBody::from(request))
                    .unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(response))
                    .unwrap(),
            )
        };
        let (provider, http_client) = test_provider(vec![
            replay(
                "Action=DescribeVolumes&Version=2016-11-15&VolumeId.1=vol-data",
                r#"<DescribeVolumesResponse><volumeSet><item><volumeId>vol-data</volumeId><iops>4000</iops><throughput>300</throughput></item></volumeSet></DescribeVolumesResponse>"#,
            ),
            replay(
                "Action=DescribeVolumesModifications&Version=2016-11-15&Filter.1.Name=volume-id&Filter.1.Value.1=vol-data",
                r#"<DescribeVolumesModificationsResponse><nextToken>truncated</nextToken></DescribeVolumesModificationsResponse>"#,
            ),
        ]);
        let device = LocalDevice {
            path: "/data".into(),
            role: cloud::LocalDeviceRole::Data,
            st_dev: 1,
            serial: Some("vol-data".into()),
            identity_error: None,
            disk_dev: 1,
            kernel_device: None,
        };
        let snapshot = provider.detect(&[device]).await.unwrap();
        assert!(snapshot.capacity_complete());
        assert!(!snapshot.modifications_complete());
        assert_eq!(snapshot.volumes[0].sustained.iops.aggregate, Some(4_000));
        assert_eq!(snapshot.issues.len(), 1);
        assert!(
            matches!(&snapshot.issues[0], CapacityProbeIssue::Modification(error)
            if error.contains("pagination token"))
        );
        http_client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn filter_returns_only_modified_volume() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet>
                <item>
                    <volumeId>vol-raft</volumeId>
                    <modificationState>optimizing</modificationState>
                    <originalIops>4000</originalIops>
                    <targetIops>8000</targetIops>
                    <originalThroughput>300</originalThroughput>
                    <targetThroughput>500</targetThroughput>
                </item>
            </volumeModificationSet>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let modifications = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await
            .unwrap();

        assert_eq!(
            modifications,
            HashMap::from([(
                "vol-raft".to_owned(),
                CapacityModification::WithCapacities {
                    state: CapacityModificationState::Optimizing,
                    original: volume_capacity(Some(4_000), Some(300)),
                    target: volume_capacity(Some(8_000), Some(500)),
                },
            )])
        );
        http_client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn filter_returns_empty_set_for_unmodified_volumes() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet/>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let modifications = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await
            .unwrap();

        assert!(modifications.is_empty());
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

        let error = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await
            .unwrap_err();

        assert!(error.to_string().contains("unexpected volume vol-other"));
        http_client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn rejects_duplicate_modification_records() {
        let response = r#"<DescribeVolumesModificationsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">
            <requestId>request-id</requestId>
            <volumeModificationSet>
                <item>
                    <volumeId>vol-data</volumeId>
                    <modificationState>modifying</modificationState>
                </item>
                <item>
                    <volumeId>vol-data</volumeId>
                    <modificationState>optimizing</modificationState>
                </item>
            </volumeModificationSet>
        </DescribeVolumesModificationsResponse>"#;
        let (provider, http_client) = test_provider(vec![modification_replay(response)]);

        let error = provider
            .volume_modifications(&["vol-data".to_owned(), "vol-raft".to_owned()])
            .await
            .unwrap_err();

        assert!(error.to_string().contains("duplicate volume vol-data"));
        http_client.assert_requests_match(&[]);
    }

    #[test]
    fn missing_modification_is_not_an_error() {
        let error = aws_sdk_ec2::operation::describe_volumes_modifications::DescribeVolumesModificationsError::generic(
            aws_smithy_types::error::ErrorMetadata::builder()
                .code(NO_VOLUME_MODIFICATION)
                .message("Modification for volume 'vol-012345' does not exist.")
                .build(),
        );

        assert!(is_no_volume_modification(&error));
    }

    #[test]
    fn modification_error_keeps_service_metadata() {
        let error = aws_sdk_ec2::operation::describe_volumes_modifications::DescribeVolumesModificationsError::generic(
            aws_smithy_types::error::ErrorMetadata::builder()
                .code("UnauthorizedOperation")
                .message("not authorized")
                .build(),
        );

        let error = modification_probe_error(&error);

        assert!(error.to_string().contains(
            "DescribeVolumesModifications failed: code=UnauthorizedOperation, message=not authorized"
        ));
    }

    #[test]
    fn rejects_missing_or_unknown_modification_state() {
        let missing = aws_sdk_ec2::types::VolumeModification::builder().build();
        assert!(
            capacity_modification(&missing)
                .unwrap_err()
                .to_string()
                .contains("without a state")
        );

        let unknown = aws_sdk_ec2::types::VolumeModification::builder()
            .modification_state(aws_sdk_ec2::types::VolumeModificationState::from(
                "future-state",
            ))
            .build();
        assert!(
            capacity_modification(&unknown)
                .unwrap_err()
                .to_string()
                .contains("unknown state future-state")
        );
    }

    #[test]
    fn uses_provisioned_volume_capacity() {
        let sustained = volume_capacity(Some(4_000), Some(300));

        assert_eq!(sustained.iops.aggregate, Some(4_000));
        assert_eq!(sustained.bytes_per_sec.aggregate, Some(300 * 1024 * 1024));
    }
}
