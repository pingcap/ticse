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
    collections::{HashMap, HashSet, hash_map::Entry},
    future::Future,
};

use api_version::{ApiV2, api_v2::TXN_KEY_PREFIX};
use http::StatusCode;
use kvproto::metapb;
use security::HttpClientError;
use serde::{Deserialize, Deserializer};
use txn_types::Key;

use super::{Error, PD_REGION_PATH, PdControl, RegionLabel, Result, from_hex};
use crate::PdClient;

/// Transaction keyspace of an IA Region. Legacy keys and the API v2 prefix
/// for ID zero have distinct ranges.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct IaKeyspace(Option<u32>);

impl IaKeyspace {
    /// A Region spanning a keyspace boundary has no single return policy.
    pub fn for_region(region: &metapb::Region) -> Option<Self> {
        let start = region.get_start_key();
        let end = region.get_end_key();
        if end.is_empty() || end <= start {
            return None;
        }
        let keyspace = Self(ApiV2::get_u32_keyspace_id_by_key(start));
        if keyspace.0.is_some() && keyspace.0 == ApiV2::get_u32_keyspace_id_by_key(end) {
            return Some(keyspace);
        }
        // The exclusive end may equal the following keyspace's prefix.
        // An empty Region start is the unbounded lower end of legacy data.
        let range = keyspace.range();
        ((start.is_empty() || start >= range.start_key.as_slice())
            && end <= range.end_key.as_slice())
        .then_some(keyspace)
    }

    fn range(self) -> KeyRange {
        let encoded = |start: &[u8], end: &[u8]| KeyRange {
            start_key: Key::from_raw(start).into_encoded(),
            end_key: Key::from_raw(end).into_encoded(),
        };
        if let Some(id) = self.0 {
            // Increment the full prefix so the last 24-bit ID carries into the mode byte.
            let prefix = (u32::from(TXN_KEY_PREFIX) << 24) | id;
            encoded(&prefix.to_be_bytes(), &(prefix + 1).to_be_bytes())
        } else {
            let (start, end) = ApiV2::get_keyspace_range_by_id(0);
            encoded(&start, &end)
        }
    }
}

#[derive(Debug, Deserialize)]
struct KeyRange {
    #[serde(default, deserialize_with = "from_hex")]
    start_key: Vec<u8>,
    #[serde(default, deserialize_with = "from_hex")]
    end_key: Vec<u8>,
}

impl KeyRange {
    fn covers_end(&self, end: &[u8]) -> bool {
        self.end_key.is_empty() || self.end_key.as_slice() >= end
    }

    fn covers(&self, other: &KeyRange) -> bool {
        self.start_key <= other.start_key && self.covers_end(&other.end_key)
    }
}

#[derive(Debug, Deserialize)]
struct ScheduleRule {
    #[serde(default)]
    index: i64,
    #[serde(rename = "labels", deserialize_with = "schedule_decision")]
    deny: Option<bool>,
    data: Vec<KeyRange>,
}

fn schedule_decision<'de, D: Deserializer<'de>>(
    labels: D,
) -> std::result::Result<Option<bool>, D::Error> {
    // A temporary allow can expire inside the snapshot, exposing a lower-priority
    // deny.
    Ok(Vec::<RegionLabel>::deserialize(labels)?
        .into_iter()
        .filter(|l| l.key == "schedule")
        .filter_map(|l| {
            let deny = l.value.eq_ignore_ascii_case("deny");
            (deny || l.ttl.is_empty()).then_some(deny)
        })
        .max())
}

impl ScheduleRule {
    // PD label rules can cover a keyspace with adjacent ranges.
    fn covers(&self, range: &KeyRange) -> bool {
        let mut next = range.start_key.as_slice();
        for part in &self.data {
            if part.start_key.as_slice() > next {
                break;
            }
            if part.covers_end(&range.end_key) {
                return true;
            }
            next = next.max(&part.end_key);
        }
        false
    }
}

#[derive(Debug, Deserialize)]
struct PlacementRule {
    group_id: String,
    #[serde(flatten)]
    range: KeyRange,
    #[serde(default, rename = "override")]
    overrides: bool,
    role: String,
    #[serde(default)]
    is_witness: bool,
    #[serde(default)]
    label_constraints: Vec<Constraint>,
}

#[derive(Debug, Deserialize)]
struct Constraint {
    key: String,
    op: String,
    #[serde(default)]
    values: Vec<String>,
}

fn matches_store(constraints: &[Constraint], store: &metapb::Store) -> bool {
    let labels = store.get_labels();
    // PD reserves these Store labels for rules that explicitly mention them.
    if labels.iter().any(|l| {
        (matches!(l.key.as_str(), "engine" | "exclusive") || l.key.starts_with('$'))
            && !constraints.iter().any(|c| c.key == l.key)
    }) {
        return false;
    }
    constraints.iter().all(|c| {
        let value = labels
            .iter()
            .find(|l| l.key.eq_ignore_ascii_case(&c.key))
            .map(|l| &l.value)
            .filter(|v| !v.is_empty());
        match c.op.as_str() {
            "in" => value.is_some_and(|v| c.values.contains(v)),
            "notIn" => value.is_none_or(|v| !c.values.contains(v)),
            "exists" => value.is_some(),
            "notExists" => value.is_none(),
            _ => false,
        }
    })
}

enum Placement {
    Disabled,
    Deny,
    Voters(Vec<Vec<Constraint>>),
}

impl Placement {
    /// PD orders rules by group then rule priority. Walk backwards so each
    /// override can discard the remaining lower-priority rules or groups.
    fn from_rules(mut rules: Vec<PlacementRule>, overriding_groups: &HashSet<String>) -> Self {
        let mut voters = Vec::new();
        for group in rules.chunk_by_mut(|a, b| a.group_id == b.group_id).rev() {
            for rule in group.iter_mut().rev() {
                match rule.role.as_str() {
                    "voter" if !rule.is_witness => {
                        voters.push(std::mem::take(&mut rule.label_constraints))
                    }
                    "voter" | "learner" => {}
                    _ => return Self::Deny,
                }
                if rule.overrides {
                    break;
                }
            }
            if overriding_groups.contains(&group[0].group_id) {
                break;
            }
        }
        if voters.is_empty() {
            Self::Deny
        } else {
            voters.reverse(); // Preserve PD order for the per-Region short-circuit check.
            Self::Voters(voters)
        }
    }
}

#[derive(Debug, Deserialize)]
struct RuleGroupOverride {
    id: String,
    #[serde(default, rename = "override")]
    overrides: bool,
}

/// On-demand snapshot shared by the return worker for one Store heartbeat.
/// A failed lookup suppresses retries for that keyspace until the next window.
#[derive(Default)]
pub struct IaKeyspacePolicies {
    placements: HashMap<IaKeyspace, Placement>,
    schedules: Option<Result<Vec<ScheduleRule>>>,
    overriding_groups: Option<Result<HashSet<String>>>,
    stores: HashMap<u64, Option<metapb::Store>>,
}

/// Remember catalog failures as well as successes. All tenants in the window
/// share one attempt even if PD immediately returns an error.
async fn load_once<T>(
    slot: &mut Option<Result<T>>,
    query: impl Future<Output = Result<T>>,
) -> Result<&T> {
    let result = match slot {
        Some(result) => result,
        None => slot.insert(query.await),
    };
    result
        .as_ref()
        .map_err(|e| Error::PdOtherError(e.to_string()))
}

impl IaKeyspacePolicies {
    /// Checks whole-keyspace policy and the preferred Store's labels. Peer
    /// membership, cache readiness and eviction are checked by rfstore.
    pub async fn allows_return(
        &mut self,
        ctl: &PdControl,
        pd: &dyn PdClient,
        keyspace: IaKeyspace,
        region: u64,
        target_store: u64,
    ) -> Result<bool> {
        if !self.placements.contains_key(&keyspace) {
            // Suppress repeated requests on a PD error until the next window.
            self.placements.insert(keyspace, Placement::Deny);
            let policy = self.load(ctl, keyspace, region).await?;
            self.placements.insert(keyspace, policy);
        }
        let voters = match &self.placements[&keyspace] {
            Placement::Disabled => return Ok(true),
            Placement::Deny => return Ok(false),
            Placement::Voters(voters) => voters,
        };
        if let Entry::Vacant(entry) = self.stores.entry(target_store) {
            let store = entry.insert(None);
            *store = Some(
                pd.get_store_async(target_store)
                    .await
                    .map_err(|err| Error::PdOtherError(err.to_string()))?,
            );
        }
        Ok(self.stores[&target_store].as_ref().is_some_and(|store| {
            voters
                .iter()
                .any(|constraints| matches_store(constraints, store))
        }))
    }

    async fn load(
        &mut self,
        ctl: &PdControl,
        keyspace: IaKeyspace,
        region: u64,
    ) -> Result<Placement> {
        let range = keyspace.range();
        if self
            .scheduling_denied(ctl, keyspace, &range, region)
            .await?
        {
            return Ok(Placement::Deny);
        }
        let path = format!(
            "pd/api/v1/config/rules/key/{}",
            hex::encode(&range.start_key)
        );
        let mut rules = match ctl.get_ia_policy::<Vec<PlacementRule>>(path).await {
            Ok(rules) => rules,
            Err(HttpClientError::Http(StatusCode::PRECONDITION_FAILED, reason))
                if reason
                    .trim_start_matches('"')
                    .starts_with("[PD:placement:ErrPlacementDisabled]") =>
            {
                return Ok(Placement::Disabled);
            }
            Err(err) => return Err(err.into()),
        };
        rules.retain(|r| r.range.covers(&range));
        let empty = HashSet::new();
        let groups = if rules.windows(2).any(|p| p[0].group_id != p[1].group_id) {
            load_once(&mut self.overriding_groups, async {
                let groups: Vec<RuleGroupOverride> =
                    ctl.client.get("pd/api/v1/config/rule_groups").await?;
                Ok(groups
                    .into_iter()
                    .filter_map(|g| g.overrides.then_some(g.id))
                    .collect())
            })
            .await?
        } else {
            &empty
        };
        Ok(Placement::from_rules(rules, groups))
    }

    async fn scheduling_denied(
        &mut self,
        ctl: &PdControl,
        keyspace: IaKeyspace,
        range: &KeyRange,
        region: u64,
    ) -> Result<bool> {
        if !matches!(self.schedules, Some(Ok(_))) {
            // A split-pending Region can have no effective labels at all. A
            // matching keyspace ID proves PD did resolve the labels for it.
            let labels: Vec<RegionLabel> = ctl
                .client
                .get(format!("{PD_REGION_PATH}/id/{region}/labels"))
                .await?;
            if labels.iter().any(|l| {
                l.key == "id" && l.value.parse::<u32>().ok() == Some(keyspace.0.unwrap_or_default())
            }) && !labels.iter().any(|l| l.key == "schedule")
            {
                return Ok(false);
            }
        }
        // Includes BR's randomly named rules. PD omits expired labels.
        let rules = load_once(&mut self.schedules, async {
            let mut rules: Vec<ScheduleRule> = ctl
                .client
                .get("pd/api/v1/config/region-label/rules")
                .await?;
            rules.retain(|rule| rule.deny.is_some());
            for rule in &mut rules {
                rule.data
                    .sort_unstable_by(|a, b| a.start_key.cmp(&b.start_key));
            }
            Ok(rules)
        })
        .await?;
        Ok(schedule_denied(rules, range))
    }
}

fn schedule_denied(rules: &[ScheduleRule], range: &KeyRange) -> bool {
    rules
        .iter()
        .filter(|r| r.covers(range))
        .filter_map(|r| r.deny.map(|deny| (r.index, deny)))
        .max()
        .is_some_and(|(_, deny)| deny)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_failed_catalog_read_is_shared_until_refresh() {
        futures::executor::block_on(async {
            let mut slot = None;
            let fail = async { Err::<(), _>(Error::NotFound("catalog".into())) };
            load_once(&mut slot, fail).await.unwrap_err();
            load_once(&mut slot, async { panic!("retried in same window") })
                .await
                .unwrap_err();
            let mut fresh = None;
            load_once(&mut fresh, async { Ok(()) }).await.unwrap();
        });
    }

    #[test]
    fn test_region_must_be_inside_one_keyspace() {
        let region_keyspace = |start: &[u8], end: &[u8]| {
            let mut region = metapb::Region::default();
            region.set_start_key(start.to_vec());
            region.set_end_key(end.to_vec());
            IaKeyspace::for_region(&region)
        };
        let legacy = IaKeyspace(None).range();
        let zero = IaKeyspace(Some(0)).range();
        assert_eq!(legacy.start_key, Key::from_raw(b"").into_encoded());
        assert_eq!(legacy.end_key, zero.start_key);
        assert_eq!(
            region_keyspace(&[], &legacy.end_key),
            Some(IaKeyspace(None))
        );
        assert_eq!(
            region_keyspace(&zero.start_key, &zero.end_key),
            Some(IaKeyspace(Some(0)))
        );
        assert_eq!(region_keyspace(&[], &zero.end_key), None);
        assert_eq!(region_keyspace(&zero.start_key, &[]), None);
    }

    #[test]
    fn test_schedule_label_must_cover_the_whole_keyspace() {
        let range: KeyRange =
            serde_json::from_value(json!({"start_key":"10","end_key":"20"})).unwrap();
        let rule = |index, value, ttl, ranges: &[(&str, &str)]| {
            let data: Vec<_> = ranges
                .iter()
                .map(|(start, end)| json!({"start_key":start, "end_key":end}))
                .collect();
            serde_json::from_value::<ScheduleRule>(json!({"index":index, "labels":[{"key":"schedule","value":value,"ttl":ttl}], "data":data})).unwrap()
        };
        let mut rules = Vec::new();
        for (next, denied) in [
            (rule(8, "DENY", "1m", &[("10", "12"), ("13", "20")]), false),
            (
                rule(1, "DeNy", "", &[("00", "15"), ("14", "18"), ("18", "20")]),
                true,
            ),
            (rule(2, "allow", "1ms", &[("", "")]), true),
            (rule(2, "allow", "", &[("10", "20")]), false),
            (rule(2, "deny", "", &[("10", "20")]), true),
        ] {
            rules.push(next);
            assert_eq!(schedule_denied(&rules, &range), denied);
        }
    }

    #[test]
    fn test_keyspace_voters_follow_placement_overrides_and_store_constraints() {
        let range: KeyRange =
            serde_json::from_value(json!({"start_key":"10","end_key":"20"})).unwrap();
        let filtered = || {
            let mut set: Vec<PlacementRule> = serde_json::from_value(json!([
                {"group_id":"base","role":"leader"},
                {"group_id":"tenant","role":"follower"},
                {"group_id":"tenant","role":"voter","override":true,"label_constraints":[
                    {"key":"zone","op":"in","values":["east"]}, {"key":"engine","op":"exists"}
                ]},
                {"group_id":"other","role":"leader","override":true,"end_key":"18"}
            ]))
            .unwrap();
            set.retain(|r| r.range.covers(&range));
            set
        };
        assert!(matches!(
            Placement::from_rules(filtered(), &HashSet::new()),
            Placement::Deny
        ));
        let groups = HashSet::from(["tenant".to_owned()]);
        let Placement::Voters(voters) = Placement::from_rules(filtered(), &groups) else {
            panic!("missing tenant voter")
        };
        assert_eq!(voters.len(), 1);
        let mut store = metapb::Store::default();
        let add_label = |store: &mut metapb::Store, key: &str, value: &str| {
            store.mut_labels().push(metapb::StoreLabel {
                key: key.into(),
                value: value.into(),
                ..Default::default()
            });
        };
        add_label(&mut store, "ZONE", "east");
        assert!(!matches_store(&voters[0], &store));
        add_label(&mut store, "engine", "tikv");
        assert!(matches_store(&voters[0], &store));
        add_label(&mut store, "$isolated", "yes");
        assert!(!matches_store(&voters[0], &store));
    }
}
