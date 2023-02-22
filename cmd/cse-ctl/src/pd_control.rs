// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt, str::FromStr, sync::Arc};

use async_trait::async_trait;
use bstr::ByteSlice;
use bytes::Bytes;
use http::{Request, StatusCode, Uri};
use hyper::Body;
use serde::Deserialize;
use slog_global::{debug, error, warn};
use tikv_util::{box_err, codec::bytes::encode_bytes};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Sync + Send>>;

const TIFLASH_RULE_GROUP_NAME: &str = "tiflash";
const TIFLASH_MASKING_RULE_GROUP_NAME: &str = "cse-ctl";
const TIFLASH_MASKING_RULE_INDEX: i64 = 1000;
const TIFLASH_MASKING_RULE_ID_PREFIX: &str = "masking-keyspace-id-";

/// PdControl provides access to Restful APIs of PD, which are not included in gRPC interface.
/// It's also expected to act like the tool `pd-ctl`.
#[async_trait]
pub trait PdControl {
    async fn get_keyspace_by_name(&self, keyspace_name: &str) -> Result<Option<KeyspaceMeta>>;

    async fn get_placement_rule_group(&self, group_name: &str) -> Result<Option<RuleGroup>>;

    async fn set_placement_rule_group(&self, group: &RuleGroup) -> Result<()>;

    async fn get_placement_rule_by_id(
        &self,
        group_name: &str,
        rule_id: &str,
    ) -> Result<Option<Rule>>;

    async fn set_placement_rules(&self, rule_ops: &[RuleOp]) -> Result<()>;

    async fn remove_placement_rule_by_id(&self, group_name: &str, rule_id: &str) -> Result<()>;
}

#[derive(Clone)]
pub struct TiFlashReplicasControl {
    pd_control: Arc<dyn PdControl>,
}

impl TiFlashReplicasControl {
    pub fn new(pd_control: Arc<dyn PdControl>) -> Self {
        Self { pd_control }
    }

    pub async fn mask_tiflash_replicas_for_keyspace(&self, keyspace_id: u32) -> Result<()> {
        let tiflash_group = self
            .pd_control
            .get_placement_rule_group(TIFLASH_RULE_GROUP_NAME)
            .await?;
        if tiflash_group.is_some()
            && tiflash_group.as_ref().unwrap().index >= TIFLASH_MASKING_RULE_INDEX
        {
            return Err(box_err!(
                "unexpected rule index of tiflash group: {:?}",
                tiflash_group
            ));
        }

        let masking_group = self
            .pd_control
            .get_placement_rule_group(TIFLASH_MASKING_RULE_GROUP_NAME)
            .await?;
        let masking_group_existed = match masking_group {
            Some(masking_group) => {
                if masking_group.index >= TIFLASH_MASKING_RULE_INDEX {
                    true
                } else {
                    warn!(
                        "unexpected index of masking rule group: {:?}",
                        masking_group
                    );
                    false
                }
            }
            None => false,
        };
        if !masking_group_existed {
            let masking_group = RuleGroup {
                id: TIFLASH_MASKING_RULE_GROUP_NAME.to_string(),
                index: TIFLASH_MASKING_RULE_INDEX,
                is_override: true,
            };
            self.pd_control
                .set_placement_rule_group(&masking_group)
                .await?;
        }

        let (start_key, end_key) = get_keyspace_range(keyspace_id);
        let masking_rule_id = format!("{TIFLASH_MASKING_RULE_ID_PREFIX}{}", keyspace_id);
        let masking_rule = Rule {
            group_id: TIFLASH_MASKING_RULE_GROUP_NAME.to_string(),
            id: masking_rule_id,
            index: TIFLASH_MASKING_RULE_INDEX,
            is_override: false,
            start_key: hex::encode(encode_bytes(&start_key)),
            end_key: hex::encode(encode_bytes(&end_key)),
            role: "learner".to_string(),
            count: 0,
            label_constraints: vec![new_tiflash_label_constraint()],
            ..Default::default()
        };
        let rule_op = RuleOp {
            rule: masking_rule,
            action: "add".to_string(),
            delete_by_id_prefix: false,
        };
        self.pd_control.set_placement_rules(&[rule_op]).await?;

        Ok(())
    }
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct KeyspaceMeta {
    pub id: u32,
    pub name: String,
    pub state: String,
    pub created_at: u64,
    pub state_changed_at: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct RuleGroup {
    pub id: String,
    pub index: i64,
    #[serde(rename = "override")]
    pub is_override: bool,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct Rule {
    pub group_id: String,
    pub id: String,
    pub index: i64,
    #[serde(rename = "override")]
    pub is_override: bool,
    pub start_key: String,
    pub end_key: String,
    pub role: String,
    // TODO: is_witness
    pub count: u32,
    pub label_constraints: Vec<RuleLabelConstraint>,
    // TODO: location_labels
    // TODO: isolation_level
    pub version: u64,
    pub create_timestamp: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct RuleLabelConstraint {
    pub key: String,
    pub op: String,
    pub values: Vec<String>,
}

pub fn new_tiflash_label_constraint() -> RuleLabelConstraint {
    RuleLabelConstraint {
        key: "engine".to_string(),
        op: "in".to_string(),
        values: vec!["tiflash".to_string()],
    }
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct RuleOp {
    #[serde(flatten)]
    pub rule: Rule,
    pub action: String,            // add,del
    pub delete_by_id_prefix: bool, // if action == delete, delete by the prefix of id
}

const PD_KEYSPACE_PATH: &str = "/pd/api/v2/keyspaces";
const PD_PLACEMENT_RULE_GROUP_PATH: &str = "/pd/api/v1/config/rule_group";
const PD_PLACEMENT_RULE_PATH: &str = "/pd/api/v1/config/rule";
const PD_PLACEMENT_RULES_BATCH_PATH: &str = "/pd/api/v1/config/rules/batch";

#[derive(Clone)]
pub struct RestfulPdControl {
    config: pd_client::Config,
    // TODO: support TLS
    _security_config: security::SecurityConfig,
}

enum RestfulRequest {
    Get,
    Post(Vec<u8>),
    Delete,
}

impl RestfulPdControl {
    pub fn new(config: pd_client::Config, security_config: security::SecurityConfig) -> Self {
        Self {
            config,
            _security_config: security_config,
        }
    }

    async fn http_request(&self, path: &str, restful_req: RestfulRequest) -> Result<Option<Bytes>> {
        let client = hyper::Client::new();
        let mut err = None;
        for endpoint in &self.config.endpoints {
            let uri = if !endpoint.starts_with("http") {
                format!("http://{endpoint}{path}")
            } else {
                format!("{endpoint}/{path}")
            };
            let uri = Uri::from_str(&uri).unwrap();
            let resp = match restful_req {
                RestfulRequest::Get => client.get(uri).await,
                RestfulRequest::Post(ref post_data) => {
                    let req = Request::post(uri)
                        .body(Body::from(post_data.to_vec()))
                        .unwrap();
                    client.request(req).await
                }
                RestfulRequest::Delete => {
                    let req = Request::delete(uri).body(Body::default()).unwrap();
                    client.request(req).await
                }
            };
            match resp {
                Err(e) => err = Some(box_err!(e)),
                Ok(resp) => {
                    let status = resp.status();
                    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
                    if status.is_success() {
                        return Ok(Some(body));
                    } else if status == StatusCode::NOT_FOUND {
                        return Ok(None);
                    } else {
                        err = Some(box_err!(
                            "PD({endpoint}) return error: {status}: {}",
                            body.to_str_lossy()
                        ));
                    }
                }
            }
        }
        Err(err.expect("there must be error"))
    }

    async fn get<Resp>(&self, path: &str) -> Result<Option<Resp>>
    where
        Resp: for<'a> serde::Deserialize<'a> + fmt::Debug,
    {
        match self.http_request(path, RestfulRequest::Get).await {
            Ok(Some(resp)) => {
                let resp_obj: Resp = serde_json::from_slice(resp.as_ref())?;
                debug!(
                    "RestfulPdControl::get: path: {}, resp: {:?}",
                    path, resp_obj
                );
                Ok(Some(resp_obj))
            }
            Ok(None) => Ok(None),
            Err(err) => {
                error!("RestfulPdControl::get: path: {}, err: {:?}", path, err);
                Err(box_err!("{:?}", err))
            }
        }
    }

    async fn post<Req>(&self, path: &str, post_obj: &Req) -> Result<()>
    where
        Req: ?Sized + serde::Serialize + fmt::Debug,
    {
        let post_data = serde_json::to_vec(post_obj)?;
        debug!(
            "RestfulPdControl::before_post: path: {}, post_data: {}",
            path,
            post_data.to_str_lossy()
        );
        match self
            .http_request(path, RestfulRequest::Post(post_data))
            .await
        {
            Ok(Some(resp)) => {
                debug!(
                    "RestfulPdControl::post: path: {}, req: {:?}, resp: {:?}",
                    path,
                    post_obj,
                    resp.to_str_lossy()
                );
                Ok(())
            }
            Ok(None) => Err(box_err!("not found")),
            Err(err) => {
                error!(
                    "RestfulPdControl::post: path: {}, req: {:?}, err: {:?}",
                    path, post_obj, err
                );
                Err(box_err!("{:?}", err))
            }
        }
    }

    async fn delete(&self, path: &str) -> Result<()> {
        match self.http_request(path, RestfulRequest::Delete).await {
            Ok(Some(resp)) => {
                debug!(
                    "RestfulPdControl::delete: path: {}, resp: {:?}",
                    path,
                    resp.to_str_lossy()
                );
                Ok(())
            }
            Ok(None) => Err(box_err!("not found")),
            Err(err) => {
                error!("RestfulPdControl::delete: path: {}, err: {:?}", path, err);
                Err(box_err!("{:?}", err))
            }
        }
    }
}

#[async_trait]
impl PdControl for RestfulPdControl {
    // Note: PD will return 500 for not found now.
    async fn get_keyspace_by_name(&self, keyspace_name: &str) -> Result<Option<KeyspaceMeta>> {
        let path = format!("{PD_KEYSPACE_PATH}/{}", keyspace_name);
        self.get(&path).await
    }

    async fn get_placement_rule_group(&self, group_name: &str) -> Result<Option<RuleGroup>> {
        let path = format!("{PD_PLACEMENT_RULE_GROUP_PATH}/{}", group_name);
        self.get(&path).await
    }

    async fn set_placement_rule_group(&self, group: &RuleGroup) -> Result<()> {
        self.post(PD_PLACEMENT_RULE_GROUP_PATH, group).await
    }

    async fn get_placement_rule_by_id(
        &self,
        group_name: &str,
        rule_id: &str,
    ) -> Result<Option<Rule>> {
        let path = format!("{PD_PLACEMENT_RULE_PATH}/{}/{}", group_name, rule_id);
        self.get(&path).await
    }

    async fn set_placement_rules(&self, rule_ops: &[RuleOp]) -> Result<()> {
        self.post(PD_PLACEMENT_RULES_BATCH_PATH, rule_ops).await
    }

    async fn remove_placement_rule_by_id(&self, group_name: &str, rule_id: &str) -> Result<()> {
        let path = format!("{PD_PLACEMENT_RULE_PATH}/{}/{}", group_name, rule_id);
        self.delete(&path).await
    }
}

pub fn get_keyspace_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start_key = keyspace_id.to_be_bytes();
    start_key[0] = b'x';

    let mut end_key = (keyspace_id + 1).to_be_bytes();
    end_key[0] = b'x';

    (start_key.to_vec(), end_key.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_tiflash_replicas_control() {
        test_util::init_log_for_test();

        let config = pd_client::Config {
            endpoints: vec!["172.16.5.32:44379".to_string()],
            ..Default::default()
        };
        let pd_ctl = Arc::new(RestfulPdControl::new(
            config,
            security::SecurityConfig::default(),
        ));
        let keyspace = pd_ctl.get_keyspace_by_name("test1").await.unwrap().unwrap();

        let tiflash_ctl = TiFlashReplicasControl::new(pd_ctl);
        tiflash_ctl
            .mask_tiflash_replicas_for_keyspace(keyspace.id)
            .await
            .unwrap();
    }
}
