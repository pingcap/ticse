// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::Infallible,
    net::TcpListener,
    sync::{Arc, Mutex},
    thread::sleep,
    time::Duration,
};

use http::{Method, StatusCode};
use hyper::{
    Body, Request, Response, Server,
    service::{make_service_fn, service_fn},
};
use kvproto::metapb::{self, PeerRole};
use pd_client::PdClient;
use serde::Deserialize;
use slog_global::warn;
use tokio::runtime::Runtime;

use crate::{PdClientExt, TestPdClient};

type KeyspaceLookup = dyn Fn(&str) -> Option<u32> + Send + Sync;

/// Minimal PD HTTP control surface backed by an in-memory [`TestPdClient`].
///
/// TestPD exposes the gRPC APIs but not PD's HTTP APIs. This server supports
/// the keyspace lookup, scheduling rule, and transfer-region endpoints needed
/// by native BR integration and random tests.
pub struct TestPdControlServer {
    endpoint: String,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl TestPdControlServer {
    /// Starts a PD HTTP control server.
    ///
    /// `keyspace_lookup` must reflect keyspaces created after the server
    /// starts.
    pub fn start(
        runtime: &Runtime,
        pd_client: Arc<TestPdClient>,
        keyspace_lookup: impl Fn(&str) -> Option<u32> + Send + Sync + 'static,
    ) -> Self {
        Self::start_with_active_operators(runtime, pd_client, keyspace_lookup, Vec::new())
    }

    /// Starts a control server reporting persistent move operators for the
    /// supplied Region IDs, without actually changing their topology.
    pub fn start_with_active_operators(
        runtime: &Runtime,
        pd_client: Arc<TestPdClient>,
        keyspace_lookup: impl Fn(&str) -> Option<u32> + Send + Sync + 'static,
        operator_region_ids: Vec<u64>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let keyspace_lookup: Arc<KeyspaceLookup> = Arc::new(keyspace_lookup);
        let transfer_lock = Arc::new(Mutex::new(()));
        let operator_region_ids = Arc::new(operator_region_ids);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        runtime.spawn(async move {
            let make_service = make_service_fn(move |_| {
                let pd_client = pd_client.clone();
                let keyspace_lookup = keyspace_lookup.clone();
                let transfer_lock = transfer_lock.clone();
                let operator_region_ids = operator_region_ids.clone();
                async move {
                    Ok::<_, Infallible>(service_fn(move |request| {
                        handle_request(
                            request,
                            pd_client.clone(),
                            keyspace_lookup.clone(),
                            transfer_lock.clone(),
                            operator_region_ids.clone(),
                        )
                    }))
                }
            });
            let server = Server::from_tcp(listener)
                .unwrap()
                .serve(make_service)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                });
            if let Err(err) = server.await {
                warn!("test PD control server stopped with error: {:?}", err);
            }
        });
        Self {
            endpoint,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    /// Returns the HTTP endpoint without a URL scheme.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Drop for TestPdControlServer {
    fn drop(&mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
    }
}

#[derive(Deserialize)]
struct IndexedLabelRule {
    #[serde(default)]
    index: i64,
    #[serde(flatten)]
    rule: pd_client::pd_control::LabelRule,
}

#[derive(Deserialize)]
struct TransferRegionRequest {
    name: String,
    region_id: u64,
    to_store_ids: Vec<u64>,
    peer_roles: Vec<String>,
}

async fn handle_request(
    request: Request<Body>,
    pd_client: Arc<TestPdClient>,
    keyspace_lookup: Arc<KeyspaceLookup>,
    transfer_lock: Arc<Mutex<()>>,
    operator_region_ids: Arc<Vec<u64>>,
) -> Result<Response<Body>, Infallible> {
    const KEYSPACE_PREFIX: &str = "/pd/api/v2/keyspaces/";
    const LABEL_RULE_PATH: &str = "/pd/api/v1/config/region-label/rule";
    const OPERATORS_PATH: &str = "/pd/api/v1/operators";
    const EVICT_LEADER_CONFIG_PATH: &str =
        "/pd/api/v1/scheduler-config/evict-leader-scheduler/list";

    let method = request.method().clone();
    let path = request.uri().path().to_string();
    #[cfg(test)]
    pd_client
        .control_request_paths
        .write()
        .unwrap()
        .push(path.clone());
    let region_labels_id = path
        .strip_prefix("/pd/api/v1/region/id/")
        .and_then(|rest| rest.strip_suffix("/labels"));
    let placement_key = path.strip_prefix("/pd/api/v1/config/rules/key/");
    let response = if method == Method::GET && path.starts_with(KEYSPACE_PREFIX) {
        let keyspace_name = &path[KEYSPACE_PREFIX.len()..];
        match keyspace_lookup(keyspace_name) {
            Some(keyspace_id) => json_response(
                StatusCode::OK,
                serde_json::json!({
                    "id": keyspace_id,
                    "name": keyspace_name,
                    "state": "ENABLED",
                }),
            ),
            None => text_response(StatusCode::NOT_FOUND, "keyspace not found"),
        }
    } else if method == Method::POST && path == LABEL_RULE_PATH {
        match hyper::body::to_bytes(request.into_body()).await {
            Ok(body) => match serde_json::from_slice::<IndexedLabelRule>(&body) {
                Ok(rule) => {
                    match pd_client.set_region_label_rule_at_index(&rule.rule, rule.index) {
                        Ok(()) => json_response(StatusCode::OK, serde_json::json!("ok")),
                        Err(err) => text_response(StatusCode::BAD_REQUEST, &err),
                    }
                }
                Err(err) => text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("invalid Region label rule: {err}"),
                ),
            },
            Err(err) => text_response(
                StatusCode::BAD_REQUEST,
                &format!("failed to read Region label rule: {err}"),
            ),
        }
    } else if method == Method::GET && path == "/pd/api/v1/config" {
        json_response(StatusCode::OK, serde_json::json!({"schedule": {}}))
    } else if method == Method::GET && path == "/pd/api/v1/schedulers" {
        let mut schedulers = vec!["balance-leader-scheduler", "balance-region-scheduler"];
        if !pd_client.evict_leader_stores().is_empty() {
            schedulers.push("evict-leader-scheduler");
        }
        let slow = pd_client.slow_schedulers.read().unwrap();
        schedulers.extend(slow.persisted.keys().map(String::as_str));
        json_response(StatusCode::OK, serde_json::json!(schedulers))
    } else if method == Method::GET && path == "/pd/api/v1/scheduler-config" {
        match &pd_client.slow_schedulers.read().unwrap().aggregate {
            Some((status, configs)) => json_response(*status, configs.clone()),
            None => text_response(StatusCode::NOT_FOUND, "no aggregate scheduler config"),
        }
    } else if method == Method::GET && path == EVICT_LEADER_CONFIG_PATH {
        let ranges: serde_json::Map<_, _> = pd_client
            .evict_leader_stores()
            .into_iter()
            .map(|store| {
                (
                    store.to_string(),
                    serde_json::json!([{"start-key": "", "end-key": ""}]),
                )
            })
            .collect();
        if ranges.is_empty() {
            text_response(StatusCode::NOT_FOUND, "evict-leader scheduler not found")
        } else {
            json_response(
                StatusCode::OK,
                serde_json::json!({"store-id-ranges": ranges, "batch": 3}),
            )
        }
    } else if method == Method::GET && path == "/pd/api/v1/config/region-label/rules" {
        json_response(
            StatusCode::OK,
            serde_json::json!(pd_client.list_active_label_rules()),
        )
    } else if method == Method::GET && path == "/pd/api/v1/config/rule_groups" {
        json_response(StatusCode::OK, serde_json::json!([]))
    } else if let Some(key) = placement_key.filter(|_| method == Method::GET) {
        if hex::decode(key).is_err() {
            text_response(StatusCode::BAD_REQUEST, "invalid encoded key")
        } else {
            json_response(
                StatusCode::OK,
                serde_json::json!([{
                    "group_id": "pd", "id": "default", "role": "voter", "count": 3,
                    "start_key": "", "end_key": "", "index": 0,
                }]),
            )
        }
    } else if let Some(id) = region_labels_id.filter(|_| method == Method::GET) {
        let Ok(id) = id.parse() else {
            return Ok(text_response(StatusCode::BAD_REQUEST, "invalid Region ID"));
        };
        match pd_client.get_region_by_id(id).await {
            Ok(Some(region)) => json_response(
                StatusCode::OK,
                serde_json::json!(pd_client.region_labels(&region)),
            ),
            Ok(None) => text_response(StatusCode::NOT_FOUND, "Region not found"),
            Err(err) => text_response(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
        }
    } else if method == Method::GET && path == OPERATORS_PATH {
        let operators = operator_region_ids
            .iter()
            .map(|id| {
                serde_json::json!({
                    "desc": "move-region", "brief": "pending", "region_id": id,
                    "region_epoch": {"conf_ver": 1, "version": 1},
                    "kind": pd_client::pd_control::OpKind::OpRegion as u32,
                })
            })
            .collect::<Vec<_>>();
        json_response(StatusCode::OK, serde_json::json!(operators))
    } else if method == Method::POST && path == OPERATORS_PATH {
        match hyper::body::to_bytes(request.into_body()).await {
            Ok(body) => match serde_json::from_slice::<TransferRegionRequest>(&body) {
                Ok(transfer) => {
                    let pd_client = pd_client.clone();
                    let result = tokio::task::spawn_blocking(move || {
                        let _guard = transfer_lock.lock().unwrap();
                        apply_transfer_region(&pd_client, transfer)
                    })
                    .await;
                    match result {
                        Ok(Ok(())) => json_response(StatusCode::OK, serde_json::json!("ok")),
                        Ok(Err(err)) => text_response(StatusCode::INTERNAL_SERVER_ERROR, &err),
                        Err(err) => text_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            &format!("transfer-region task failed: {err}"),
                        ),
                    }
                }
                Err(err) => text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("invalid transfer-region request: {err}"),
                ),
            },
            Err(err) => text_response(
                StatusCode::BAD_REQUEST,
                &format!("failed to read transfer-region request: {err}"),
            ),
        }
    } else {
        text_response(
            StatusCode::NOT_FOUND,
            &format!("unsupported test PD control request: {method} {path}"),
        )
    };
    Ok(response)
}

fn apply_transfer_region(
    pd_client: &TestPdClient,
    transfer: TransferRegionRequest,
) -> Result<(), String> {
    if transfer.name != "transfer-region" {
        return Err(format!("unsupported operator {}", transfer.name));
    }
    if transfer.to_store_ids.len() != transfer.peer_roles.len() {
        return Err("transfer-region Store IDs and peer roles have different lengths".to_string());
    }
    let desired_leaders = transfer
        .to_store_ids
        .iter()
        .zip(&transfer.peer_roles)
        .filter_map(|(&store_id, role)| (role == "leader").then_some(store_id))
        .collect::<Vec<_>>();
    let [desired_leader_store] = desired_leaders.as_slice() else {
        return Err(format!(
            "transfer-region requires exactly one leader, got {:?}",
            desired_leaders
        ));
    };

    for _ in 0..3 {
        let (region, _) =
            futures::executor::block_on(pd_client.get_region_leader_by_id(transfer.region_id))
                .map_err(|err| format!("get Region {} failed: {err}", transfer.region_id))?
                .ok_or_else(|| format!("Region {} not found", transfer.region_id))?;

        for &store_id in &transfer.to_store_ids {
            if region
                .get_peers()
                .iter()
                .any(|peer| peer.get_store_id() == store_id)
            {
                continue;
            }
            let mut peer = metapb::Peer::default();
            peer.set_id(
                pd_client
                    .alloc_id()
                    .map_err(|err| format!("allocate peer ID failed: {err}"))?,
            );
            peer.set_store_id(store_id);
            peer.set_role(PeerRole::Voter);
            pd_client.add_peer(transfer.region_id, peer);
            wait_for_region_state(
                pd_client,
                transfer.region_id,
                &format!("add peer on Store {store_id}"),
                |region, _| {
                    region
                        .get_peers()
                        .iter()
                        .any(|peer| peer.get_store_id() == store_id)
                },
            )?;
        }

        let (region, leader) =
            futures::executor::block_on(pd_client.get_region_leader_by_id(transfer.region_id))
                .map_err(|err| format!("refresh Region {} failed: {err}", transfer.region_id))?
                .ok_or_else(|| format!("Region {} disappeared", transfer.region_id))?;
        let desired_leader = region
            .get_peers()
            .iter()
            .find(|peer| peer.get_store_id() == *desired_leader_store)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "Region {} has no peer on desired leader Store {}",
                    transfer.region_id, desired_leader_store
                )
            })?;
        if leader.get_store_id() != *desired_leader_store {
            pd_client.transfer_leader(
                transfer.region_id,
                desired_leader.clone(),
                vec![desired_leader],
            );
            wait_for_region_state(
                pd_client,
                transfer.region_id,
                &format!("transfer leader to Store {desired_leader_store}"),
                |_, leader| leader.get_store_id() == *desired_leader_store,
            )?;
        }

        let (region, _) =
            futures::executor::block_on(pd_client.get_region_leader_by_id(transfer.region_id))
                .map_err(|err| {
                    format!(
                        "refresh Region {} before removing peers failed: {err}",
                        transfer.region_id
                    )
                })?
                .ok_or_else(|| format!("Region {} disappeared", transfer.region_id))?;
        for peer in region.get_peers() {
            if !transfer.to_store_ids.contains(&peer.get_store_id()) {
                let store_id = peer.get_store_id();
                pd_client.remove_peer(transfer.region_id, peer.clone());
                wait_for_region_state(
                    pd_client,
                    transfer.region_id,
                    &format!("remove peer from Store {store_id}"),
                    |region, _| {
                        region
                            .get_peers()
                            .iter()
                            .all(|peer| peer.get_store_id() != store_id)
                    },
                )?;
            }
        }

        let (region, leader) =
            futures::executor::block_on(pd_client.get_region_leader_by_id(transfer.region_id))
                .map_err(|err| {
                    format!(
                        "verify Region {} placement failed: {err}",
                        transfer.region_id
                    )
                })?
                .ok_or_else(|| format!("Region {} disappeared", transfer.region_id))?;
        let mut actual_stores = region
            .get_peers()
            .iter()
            .filter(|peer| peer.get_role() == PeerRole::Voter)
            .map(|peer| peer.get_store_id())
            .collect::<Vec<_>>();
        let mut desired_stores = transfer.to_store_ids.clone();
        actual_stores.sort_unstable();
        desired_stores.sort_unstable();
        if actual_stores == desired_stores && leader.get_store_id() == *desired_leader_store {
            return Ok(());
        }
    }

    Err(format!(
        "Region {} placement did not converge to {:?}",
        transfer.region_id, transfer.to_store_ids
    ))
}

fn wait_for_region_state(
    pd_client: &TestPdClient,
    region_id: u64,
    operation: &str,
    predicate: impl Fn(&metapb::Region, &metapb::Peer) -> bool,
) -> Result<(metapb::Region, metapb::Peer), String> {
    let mut last_region = None;
    for _ in 0..300 {
        match futures::executor::block_on(pd_client.get_region_leader_by_id(region_id)) {
            Ok(Some((region, leader))) => {
                if predicate(&region, &leader) {
                    return Ok((region, leader));
                }
                last_region = Some(region);
            }
            Ok(None) => {
                return Err(format!(
                    "Region {region_id} disappeared while waiting to {operation}"
                ));
            }
            Err(err) => {
                return Err(format!(
                    "get Region {region_id} while waiting to {operation} failed: {err}"
                ));
            }
        }
        sleep(Duration::from_millis(10));
    }
    Err(format!(
        "Region {region_id} did not finish {operation}, last state: {last_region:?}"
    ))
}

fn json_response(status: StatusCode, value: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Body::from(value.to_string()))
        .unwrap()
}

fn text_response(status: StatusCode, message: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .body(Body::from(message.to_string()))
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slow_eviction_policy_refreshes_from_the_scheduling_service_or_monolithic_pd() {
        use pd_client::pd_control::PdControl;
        use security::GetSecurityManager;
        use serde_json::json;

        const SLOW: &str = "evict-slow-store-scheduler";
        const TREND: &str = "evict-slow-trend-scheduler";
        let rt = Runtime::new().unwrap();
        let pd = Arc::new(TestPdClient::new(171, false));
        let server = TestPdControlServer::start(&rt, pd.clone(), |_| None);
        let ctl = PdControl::new(
            pd_client::Config::new(vec![server.endpoint().into()]),
            pd.get_security_mgr(),
        )
        .unwrap();
        let read = |store_id| {
            let mut store = metapb::Store::default();
            store.id = store_id;
            rt.block_on(ctl.ia_leader_transfer_policy(&*pd, &store))
        };
        let write_persisted = |name: &str, value| {
            pd.slow_schedulers
                .write()
                .unwrap()
                .persisted
                .insert(name.into(), value);
        };
        let set_aggregate = |response: Option<serde_json::Value>| {
            pd.slow_schedulers.write().unwrap().aggregate =
                response.map(|body| (StatusCode::OK, body));
        };

        for aggregate_available in [false, true] {
            let config = |slow, trend| {
                json!({
                    (SLOW): {"evict-stores": slow},
                    (TREND): {"evict-by-trend-stores": trend}
                })
            };
            let set = |slow, trend| {
                let current = config(slow, trend);
                // A scheduling service may have fresher data than persisted KV.
                let persisted = if aggregate_available {
                    config(json!([99]), json!([99]))
                } else {
                    current.clone()
                };
                write_persisted(SLOW, Some(persisted[SLOW].clone()));
                write_persisted(TREND, Some(persisted[TREND].clone()));
                set_aggregate(aggregate_available.then_some(current));
            };
            set(json!([]), json!([]));
            let policy = read(1).unwrap().unwrap();
            assert!(policy.accepts_leader);
            assert!(!policy.is_evicting(99));

            pd.set_evict_leader(4, true);
            set(json!([2, 5]), json!([3, 5]));
            for id in 1..=5 {
                let policy = read(id).unwrap().unwrap();
                assert_eq!(policy.accepts_leader, id == 1);
                for target in [1, 2, 3, 4, 5, 99] {
                    assert_eq!(policy.is_evicting(target), (2..=5).contains(&target));
                }
            }

            // A partial or malformed authoritative response must fail closed,
            // including when the other source still contains a valid document.
            if aggregate_available {
                pd.slow_schedulers.write().unwrap().aggregate =
                    Some((StatusCode::SERVICE_UNAVAILABLE, json!("unavailable")));
                read(1).unwrap_err();
                set_aggregate(Some(json!({(SLOW): {"evict-stores": []}})));
            } else {
                write_persisted(TREND, None);
            }
            read(1).unwrap_err();
            if aggregate_available {
                set_aggregate(Some(json!({(SLOW): {"evict-stores": []}, (TREND): {}})));
            } else {
                write_persisted(TREND, Some(json!({})));
            }
            read(1).unwrap_err();
            set(json!([2]), json!(null));
            read(1).unwrap_err();
            set(json!([2]), json!(["invalid-id"]));
            read(1).unwrap_err();

            pd.set_evict_leader(4, false);
            set(json!([]), json!([]));
            let policy = read(3).unwrap().unwrap();
            assert!(policy.accepts_leader);
            assert!((1..=5).all(|id| !policy.is_evicting(id)));
        }
    }

    #[test]
    fn test_ia_policy_queries_once_per_keyspace_per_window() {
        use api_version::ApiV2;
        use pd_client::pd_control::{IaKeyspace, IaKeyspacePolicies, PdControl};
        use security::GetSecurityManager;
        use tikv_util::store::new_peer;
        use txn_types::Key;

        let region = |id, keyspace, suffix: u8| {
            let bound = |suffix| {
                let mut key = ApiV2::get_txn_keyspace_prefix(keyspace);
                key.push(suffix);
                Key::from_raw(&key).into_encoded()
            };
            let mut region = metapb::Region::default();
            region.id = id;
            region.set_start_key(bound(suffix));
            region.set_end_key(bound(suffix + 1));
            region.set_peers(vec![new_peer(1, id * 10 + 1), new_peer(2, id * 10 + 2)].into());
            region
        };
        let first = region(101, 9, 1);
        let second = region(102, 9, 2);
        let third = region(103, 10, 1);
        let pd = Arc::new(TestPdClient::new(1, false));
        let mut store = metapb::Store::default();
        store.id = 1;
        pd.bootstrap_cluster(store.clone(), first.clone()).unwrap();
        store.id = 2;
        pd.put_store(store).unwrap();
        pd.add_region(&second);
        pd.add_region(&third);
        let rt = Runtime::new().unwrap();
        let server = TestPdControlServer::start(&rt, pd.clone(), |_| None);
        let ctl = PdControl::new(
            pd_client::Config::new(vec![server.endpoint().to_string()]),
            pd.get_security_mgr(),
        )
        .unwrap();

        let check = |window: &mut IaKeyspacePolicies, region: &metapb::Region, target| {
            let keyspace = IaKeyspace::for_region(region).unwrap();
            assert!(
                rt.block_on(window.allows_return(&ctl, &*pd, keyspace, region.id, target))
                    .unwrap()
            );
        };
        let mut window = IaKeyspacePolicies::default();
        check(&mut window, &first, 1);
        check(&mut window, &second, 2);
        check(&mut window, &third, 2);
        check(&mut window, &first, 2);
        let mut next_window = IaKeyspacePolicies::default();
        check(&mut next_window, &second, 1);
        check(&mut next_window, &first, 2);

        let placement_path = |id| {
            let prefix = Key::from_raw(&ApiV2::get_txn_keyspace_prefix(id));
            format!(
                "/pd/api/v1/config/rules/key/{}",
                hex::encode(prefix.as_encoded())
            )
        };
        assert_eq!(
            *pd.control_request_paths.read().unwrap(),
            [
                "/pd/api/v1/region/id/101/labels".to_string(),
                placement_path(9),
                "/pd/api/v1/region/id/103/labels".to_string(),
                placement_path(10),
                "/pd/api/v1/region/id/102/labels".to_string(),
                placement_path(9),
            ]
        );
    }

    #[test]
    fn test_schedule_deny_rule_is_visible_to_test_pd_client() {
        let runtime = Runtime::new().unwrap();
        let pd_client = Arc::new(TestPdClient::new(1, false));
        let rule = pd_client::pd_control::LabelRule {
            id: "deny".to_string(),
            labels: vec![pd_client::pd_control::RegionLabel {
                key: "schedule".to_string(),
                value: "DeNy".to_string(),
                ttl: "1m".to_string(),
            }],
            rule_type: "key-range".to_string(),
            data: vec![pd_client::pd_control::KeyRangeRule {
                start_key: hex::encode(b"a"),
                end_key: hex::encode(b"c"),
            }],
        };
        let mut document = serde_json::to_value(&rule).unwrap();
        document["index"] = 7.into();
        let request = Request::post("/pd/api/v1/config/region-label/rule")
            .body(Body::from(document.to_string()))
            .unwrap();
        let keyspace_lookup: Arc<KeyspaceLookup> = Arc::new(|_| None);
        let response = runtime
            .block_on(handle_request(
                request,
                pd_client.clone(),
                keyspace_lookup,
                Arc::new(Mutex::new(())),
                Arc::new(Vec::new()),
            ))
            .unwrap();

        let mut region = metapb::Region::default();
        region.set_start_key(b"b".to_vec());
        region.set_end_key(b"d".to_vec());
        assert_eq!(response.status(), StatusCode::OK);
        assert!(pd_client.is_scheduling_denied(&region));
        assert_eq!(pd_client.list_active_label_rules(), [document]);
        assert!(pd_client.region_labels(&region).is_empty());
    }
}
