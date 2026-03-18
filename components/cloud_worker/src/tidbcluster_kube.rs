// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::fs;

use kube::{
    Client as KubeClient,
    api::{Api, ListParams, PostParams},
    core::{ApiResource, DynamicObject, GroupVersionKind},
};
use serde::{Deserialize, Serialize};
use serde_json::{self, Value, json};
use tikv_util::warn;

use crate::error::{Error, Result};

const K8S_NAMESPACE_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";
const TIDBCLUSTER_UPDATE_MAX_RETRY: usize = 8;
const TIDBCLUSTER_FIELD_MANAGER: &str = "tikv-worker-restore-placement";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TidbClusterRef {
    pub namespace: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IsolatedSourcePlacement {
    pub tier: String,
    pub zone_redundant: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PrepareResult {
    pub changed: bool,
    pub source: IsolatedSourcePlacement,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiscoveredTidbCluster {
    pub tc_ref: TidbClusterRef,
    pub source: IsolatedSourcePlacement,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PreparePlan {
    source: IsolatedSourcePlacement,
    target_already_present: bool,
}

#[derive(Debug, Deserialize)]
struct TidbClusterIsolatedView {
    #[serde(default)]
    tier: String,
    #[serde(default)]
    #[serde(rename = "zoneRedundant")]
    zone_redundant: bool,
    #[serde(default)]
    #[serde(rename = "onlyLeader")]
    only_leader: bool,
    #[serde(default)]
    #[serde(rename = "regionIDs")]
    region_ids: Vec<u64>,
    #[serde(default)]
    keyspaces: Vec<IsolatedKeyspaceView>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct IsolatedKeyspaceView {
    #[serde(default)]
    #[serde(rename = "keyspaceName")]
    keyspace_name: String,
    #[serde(default)]
    #[serde(rename = "tableIDs")]
    table_ids: Vec<u64>,
}

pub(crate) fn read_k8s_namespace() -> Result<Option<String>> {
    match fs::read_to_string(K8S_NAMESPACE_PATH) {
        Ok(namespace) => {
            let namespace = namespace.trim().to_string();
            if namespace.is_empty() {
                Ok(None)
            } else {
                Ok(Some(namespace))
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(crate) async fn prepare_target_isolated_keyspace(
    tc_ref: &TidbClusterRef,
    source_keyspace: &str,
    target_keyspace: &str,
) -> Result<Option<PrepareResult>> {
    let kube_client = KubeClient::try_default()
        .await
        .map_err(|err| Error::K8sError(err.to_string()))?;
    let api = tidbcluster_api(kube_client, &tc_ref.namespace);

    for attempt in 0..TIDBCLUSTER_UPDATE_MAX_RETRY {
        let current = api
            .get(&tc_ref.name)
            .await
            .map_err(|err| Error::K8sError(err.to_string()))?;
        let mut doc = serde_json::to_value(&current)?;
        let Some(prepare_result) =
            ensure_target_keyspace(&mut doc, source_keyspace, target_keyspace)?
        else {
            return Ok(None);
        };
        if !prepare_result.changed {
            return Ok(Some(prepare_result));
        }

        let replacement: DynamicObject = serde_json::from_value(doc)?;
        let params = PostParams {
            field_manager: Some(TIDBCLUSTER_FIELD_MANAGER.to_string()),
            ..Default::default()
        };
        match api.replace(&tc_ref.name, &params, &replacement).await {
            Ok(_) => return Ok(Some(prepare_result)),
            Err(kube::Error::Api(err))
                if err.code == 409 && attempt + 1 < TIDBCLUSTER_UPDATE_MAX_RETRY =>
            {
                warn!(
                    "conflict when updating TidbCluster isolated keyspaces, retry";
                    "namespace" => &tc_ref.namespace,
                    "name" => &tc_ref.name,
                    "source_keyspace" => source_keyspace,
                    "target_keyspace" => target_keyspace,
                    "attempt" => attempt + 1,
                );
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
            Err(err) => return Err(Error::K8sError(err.to_string())),
        }
    }

    Err(Error::CheckError(format!(
        "failed to update TidbCluster {}/{} isolated keyspaces due to repeated conflicts",
        tc_ref.namespace, tc_ref.name
    )))
}

pub(crate) async fn discover_tidbcluster_for_isolated_keyspace(
    source_keyspace: &str,
    target_keyspace: &str,
) -> Result<Option<DiscoveredTidbCluster>> {
    let Some(namespace) = read_k8s_namespace()? else {
        return Ok(None);
    };
    let kube_client = KubeClient::try_default()
        .await
        .map_err(|err| Error::K8sError(err.to_string()))?;
    let api = tidbcluster_api(kube_client, &namespace);
    let current = api
        .list(&ListParams::default())
        .await
        .map_err(|err| Error::K8sError(err.to_string()))?;
    let mut discovered = Vec::new();
    for item in current {
        let Some(name) = item.metadata.name.clone() else {
            continue;
        };
        let doc = serde_json::to_value(item)?;
        let isolated = extract_isolated_view(&doc)?;
        let Some(plan) = analyze_prepare_plan(&isolated, source_keyspace, target_keyspace)? else {
            continue;
        };
        discovered.push(DiscoveredTidbCluster {
            tc_ref: TidbClusterRef {
                namespace: namespace.clone(),
                name,
            },
            source: plan.source,
        });
    }
    select_discovered_tidbcluster(discovered, source_keyspace, target_keyspace)
}

fn tidbcluster_api(kube_client: KubeClient, namespace: &str) -> Api<DynamicObject> {
    let gvk = GroupVersionKind::gvk("pingcap.com", "v1alpha1", "TidbCluster");
    let api_resource = ApiResource::from_gvk(&gvk);
    Api::namespaced_with(kube_client, namespace, &api_resource)
}

fn ensure_target_keyspace(
    doc: &mut Value,
    source_keyspace: &str,
    target_keyspace: &str,
) -> Result<Option<PrepareResult>> {
    let isolated = extract_isolated_view(doc)?;
    let Some(plan) = analyze_prepare_plan(&isolated, source_keyspace, target_keyspace)? else {
        return Ok(None);
    };

    if plan.target_already_present {
        return Ok(Some(PrepareResult {
            changed: false,
            source: plan.source,
        }));
    }

    let keyspaces = keyspaces_mut(doc)?;
    keyspaces.push(json!({
        "keyspaceName": target_keyspace,
        "tableIDs": [],
    }));
    Ok(Some(PrepareResult {
        changed: true,
        source: plan.source,
    }))
}

fn analyze_prepare_plan(
    isolated: &TidbClusterIsolatedView,
    source_keyspace: &str,
    target_keyspace: &str,
) -> Result<Option<PreparePlan>> {
    if isolated.tier.is_empty() || isolated.only_leader || !isolated.region_ids.is_empty() {
        return Ok(None);
    }

    let mut source_matches = 0;
    let mut target_matches = 0;
    for keyspace in &isolated.keyspaces {
        if keyspace.keyspace_name == source_keyspace {
            source_matches += 1;
            if !keyspace.table_ids.is_empty() {
                return Ok(None);
            }
            continue;
        }
        if keyspace.keyspace_name == target_keyspace {
            target_matches += 1;
            if !keyspace.table_ids.is_empty() {
                return Ok(None);
            }
            continue;
        }
        return Ok(None);
    }

    if source_matches != 1 || target_matches > 1 {
        warn!(
            "skip isolated keyspace restore placement for invalid source or target keyspace entries";
            "source_keyspace" => source_keyspace,
            "target_keyspace" => target_keyspace,
            "source_matches" => source_matches,
            "target_matches" => target_matches,
        );
        return Ok(None);
    };
    Ok(Some(PreparePlan {
        source: IsolatedSourcePlacement {
            tier: isolated.tier.clone(),
            zone_redundant: isolated.zone_redundant,
        },
        target_already_present: target_matches == 1,
    }))
}

fn select_discovered_tidbcluster(
    discovered: Vec<DiscoveredTidbCluster>,
    source_keyspace: &str,
    target_keyspace: &str,
) -> Result<Option<DiscoveredTidbCluster>> {
    match discovered.len() {
        0 => Ok(None),
        1 => Ok(discovered.into_iter().next()),
        count => {
            warn!(
                "skip isolated keyspace restore placement for ambiguous TidbCluster ownership";
                "source_keyspace" => source_keyspace,
                "target_keyspace" => target_keyspace,
                "count" => count,
            );
            Ok(None)
        }
    }
}

fn extract_isolated_view(doc: &Value) -> Result<TidbClusterIsolatedView> {
    let isolated = doc
        .pointer("/spec/tikv/isolatedCluster")
        .cloned()
        .unwrap_or(Value::Null);
    if isolated.is_null() {
        return Ok(TidbClusterIsolatedView {
            tier: String::new(),
            zone_redundant: false,
            only_leader: false,
            region_ids: vec![],
            keyspaces: vec![],
        });
    }
    serde_json::from_value(isolated).map_err(Into::into)
}

fn keyspaces_mut(doc: &mut Value) -> Result<&mut Vec<Value>> {
    let spec = doc
        .as_object_mut()
        .ok_or_else(|| Error::CheckError("TidbCluster document must be an object".to_string()))?;
    let spec = spec
        .entry("spec")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| Error::CheckError("TidbCluster spec must be an object".to_string()))?;
    let tikv = spec
        .entry("tikv")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| Error::CheckError("TidbCluster spec.tikv must be an object".to_string()))?;
    let isolated = tikv
        .entry("isolatedCluster")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| {
            Error::CheckError("TidbCluster spec.tikv.isolatedCluster must be an object".to_string())
        })?;
    let keyspaces = isolated
        .entry("keyspaces")
        .or_insert_with(|| Value::Array(Vec::new()));
    keyspaces.as_array_mut().ok_or_else(|| {
        Error::CheckError("TidbCluster isolated keyspaces must be an array".to_string())
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        DiscoveredTidbCluster, IsolatedSourcePlacement, PrepareResult, TidbClusterRef,
        ensure_target_keyspace, select_discovered_tidbcluster,
    };

    #[test]
    fn test_ensure_target_keyspace_skip_when_source_not_isolated() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "keyspaces": [
                            {
                                "keyspaceName": "other",
                                "tableIDs": [],
                            }
                        ]
                    }
                }
            }
        });
        assert!(
            ensure_target_keyspace(&mut doc, "src", "dst")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_ensure_target_keyspace_skip_when_source_is_table_level() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "keyspaces": [
                            {
                                "keyspaceName": "src",
                                "tableIDs": [42],
                            }
                        ]
                    }
                }
            }
        });
        assert!(
            ensure_target_keyspace(&mut doc, "src", "dst")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_ensure_target_keyspace_skip_when_only_leader() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "onlyLeader": true,
                        "keyspaces": [{"keyspaceName": "src", "tableIDs": []}],
                    },
                }
            }
        });
        assert!(
            ensure_target_keyspace(&mut doc, "src", "dst")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_ensure_target_keyspace_append_target_for_zone_redundant() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "zoneRedundant": true,
                        "keyspaces": [
                            {"keyspaceName": "src", "tableIDs": []},
                        ]
                    }
                }
            }
        });
        let ret = ensure_target_keyspace(&mut doc, "src", "dst").unwrap();
        assert_eq!(
            ret,
            Some(PrepareResult {
                changed: true,
                source: super::IsolatedSourcePlacement {
                    tier: "isolated-a".to_string(),
                    zone_redundant: true,
                },
            })
        );
    }

    #[test]
    fn test_ensure_target_keyspace_append_target() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "keyspaces": [
                            {"keyspaceName": "src", "tableIDs": []},
                        ]
                    }
                }
            }
        });
        let ret = ensure_target_keyspace(&mut doc, "src", "dst").unwrap();
        assert_eq!(
            ret,
            Some(PrepareResult {
                changed: true,
                source: super::IsolatedSourcePlacement {
                    tier: "isolated-a".to_string(),
                    zone_redundant: false,
                },
            })
        );
        assert_eq!(
            doc.pointer("/spec/tikv/isolatedCluster/keyspaces")
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            doc.pointer("/spec/tikv/isolatedCluster/keyspaces/1/keyspaceName")
                .unwrap()
                .as_str()
                .unwrap(),
            "dst"
        );
    }

    #[test]
    fn test_ensure_target_keyspace_no_change_when_target_already_present() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "keyspaces": [
                            {"keyspaceName": "src", "tableIDs": []},
                            {"keyspaceName": "dst", "tableIDs": []},
                        ]
                    }
                }
            }
        });
        let ret = ensure_target_keyspace(&mut doc, "src", "dst").unwrap();
        assert_eq!(
            ret,
            Some(PrepareResult {
                changed: false,
                source: super::IsolatedSourcePlacement {
                    tier: "isolated-a".to_string(),
                    zone_redundant: false,
                },
            })
        );
        assert_eq!(
            doc.pointer("/spec/tikv/isolatedCluster/keyspaces")
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn test_ensure_target_keyspace_skip_when_region_ids_present() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "regionIDs": [42],
                        "keyspaces": [
                            {"keyspaceName": "src", "tableIDs": []},
                        ]
                    }
                }
            }
        });
        assert!(
            ensure_target_keyspace(&mut doc, "src", "dst")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_ensure_target_keyspace_skip_when_isolated_cluster_is_shared() {
        let mut doc = json!({
            "spec": {
                "tikv": {
                    "isolatedCluster": {
                        "tier": "isolated-a",
                        "keyspaces": [
                            {"keyspaceName": "src", "tableIDs": []},
                            {"keyspaceName": "other", "tableIDs": []},
                        ]
                    }
                }
            }
        });
        assert!(
            ensure_target_keyspace(&mut doc, "src", "dst")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_select_discovered_tidbcluster_skips_ambiguous_matches() {
        let discovered = vec![
            DiscoveredTidbCluster {
                tc_ref: TidbClusterRef {
                    namespace: "ns".to_string(),
                    name: "tc-a".to_string(),
                },
                source: IsolatedSourcePlacement {
                    tier: "isolated-a".to_string(),
                    zone_redundant: false,
                },
            },
            DiscoveredTidbCluster {
                tc_ref: TidbClusterRef {
                    namespace: "ns".to_string(),
                    name: "tc-b".to_string(),
                },
                source: IsolatedSourcePlacement {
                    tier: "isolated-a".to_string(),
                    zone_redundant: false,
                },
            },
        ];
        assert!(
            select_discovered_tidbcluster(discovered, "src", "dst")
                .unwrap()
                .is_none()
        );
    }
}
