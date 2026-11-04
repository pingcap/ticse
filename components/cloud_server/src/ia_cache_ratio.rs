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

//! Reads per-keyspace IA cache ratios from PD keyspace meta and publishes them
//! to the IA manager when keyspace isolation is enabled.

use std::{collections::HashMap, sync::Arc, time::Duration};

use kvengine::ia::manager::{IaManager, validate_cache_capacity_ratio};
use pd_client::PdClient;

/// Keyspace meta config key written by the control plane.
pub const KEYSPACE_CONFIG_IA_CACHE_RATIO: &str = "ia_cache_ratio";
pub const IA_CACHE_RATIO_FETCH_INTERVAL: Duration = Duration::from_secs(60);

/// Result of reading one keyspace: the raw config value, or an error.
type KeyspaceRatioResult = Result<Option<String>, String>;

pub struct IaCacheRatioFetcher {
    pd_client: Arc<dyn PdClient>,
    ia_mgr: IaManager,
    /// Last valid ratio of each keyspace that sets one.
    ratios: HashMap<u32, f64>,
    /// Whether a round has been published to the IA manager.
    published: bool,
}

impl IaCacheRatioFetcher {
    pub fn new(pd_client: Arc<dyn PdClient>, ia_mgr: IaManager) -> Self {
        Self {
            pd_client,
            ia_mgr,
            ratios: HashMap::new(),
            published: false,
        }
    }

    /// Read the ratios of the keyspaces with local IA data and publish them.
    /// Waits for the first data-size report, which lists those keyspaces.
    pub fn fetch(&mut self) {
        let Some(keyspace_ids) = self.ia_mgr.ia_keyspace_ids() else {
            return;
        };
        let results = keyspace_ids
            .into_iter()
            .map(|keyspace_id| {
                let result = match self.pd_client.load_keyspace_by_id(keyspace_id) {
                    Ok(meta) => Ok(meta
                        .get_config()
                        .get(KEYSPACE_CONFIG_IA_CACHE_RATIO)
                        .cloned()),
                    // A keyspace without meta has no ratio of its own.
                    Err(err) if err.is_keyspace_not_found() => Ok(None),
                    Err(err) => Err(format!("{err:?}")),
                };
                (keyspace_id, result)
            })
            .collect();
        let Some(ratios) = next_ratios(&self.ratios, self.published, results) else {
            return;
        };
        self.ratios = ratios.clone();
        match self.ia_mgr.set_keyspace_cache_ratios(ratios) {
            Ok(()) => self.published = true,
            Err(err) => warn!("publish IA keyspace cache ratios failed"; "err" => ?err),
        }
    }
}

/// Build the ratios of one round. A keyspace without the key inherits the
/// global ratio. A failed read or an invalid value keeps the last valid ratio.
/// Returns `None` before the first round that reads every keyspace without a
/// last valid ratio, so a PD outage at startup cannot apply global ratios.
fn next_ratios(
    last: &HashMap<u32, f64>,
    published: bool,
    results: Vec<(u32, KeyspaceRatioResult)>,
) -> Option<HashMap<u32, f64>> {
    let mut ratios = HashMap::new();
    let mut unknown = false;
    for (keyspace_id, result) in results {
        let ratio = match result {
            Ok(None) => continue,
            Ok(Some(value)) => match parse_ratio(&value) {
                Ok(ratio) => Some(ratio),
                Err(err) => {
                    warn!("invalid IA keyspace cache ratio";
                        "keyspace_id" => keyspace_id, "value" => value, "err" => err);
                    last.get(&keyspace_id).copied()
                }
            },
            Err(err) => {
                warn!("load IA keyspace cache ratio failed";
                    "keyspace_id" => keyspace_id, "err" => err);
                unknown |= !last.contains_key(&keyspace_id);
                last.get(&keyspace_id).copied()
            }
        };
        if let Some(ratio) = ratio {
            ratios.insert(keyspace_id, ratio);
        }
    }
    (published || !unknown).then_some(ratios)
}

fn parse_ratio(value: &str) -> Result<f64, String> {
    let ratio = value.trim().parse::<f64>().map_err(|err| err.to_string())?;
    validate_cache_capacity_ratio(ratio).map_err(|err| err.to_string())?;
    Ok(ratio)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_next_ratios_inherits_missing_and_keeps_last_valid() {
        let last = HashMap::from([(2, 0.4), (3, 0.6)]);
        let results = vec![
            (1, Ok(Some("0.5".to_string()))),
            (2, Ok(Some("-1".to_string()))),
            (3, Err("timeout".to_string())),
            (4, Ok(None)),
            (5, Ok(Some("abc".to_string()))),
        ];
        let ratios = next_ratios(&last, true, results).unwrap();
        assert_eq!(ratios, HashMap::from([(1, 0.5), (2, 0.4), (3, 0.6)]));
    }

    #[test]
    fn test_next_ratios_waits_for_first_complete_round() {
        let results = || vec![(1, Ok(Some("0.5".to_string()))), (2, Err("down".into()))];
        assert!(next_ratios(&HashMap::new(), false, results()).is_none());

        // A failed keyspace with a last valid ratio does not block publishing.
        let last = HashMap::from([(2, 0.3)]);
        let ratios = next_ratios(&last, false, results()).unwrap();
        assert_eq!(ratios, HashMap::from([(1, 0.5), (2, 0.3)]));

        // After the first publish, an unread new keyspace uses the global ratio.
        let ratios = next_ratios(&HashMap::new(), true, results()).unwrap();
        assert_eq!(ratios, HashMap::from([(1, 0.5)]));
    }
}
