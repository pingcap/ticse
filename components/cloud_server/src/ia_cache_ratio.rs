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

//! Reads per-keyspace IA cache ratios from keyspace config synced from PD.

use std::sync::Arc;

use kvengine::ia::manager::{KeyspaceCacheRatios, validate_cache_capacity_ratio};
use pd_client::keyspace_config::KeyspaceConfigProvider;

/// Keyspace meta config key written by the control plane.
pub const KEYSPACE_CONFIG_IA_CACHE_RATIO: &str = "ia_cache_ratio";

/// IA cache ratios read from the `ia_cache_ratio` keyspace config. Without a
/// keyspace config provider (`pd.watch-keyspace-config` is off), no keyspace
/// sets a ratio, so every keyspace uses the global ratio.
pub struct KeyspaceConfigCacheRatios(pub Option<Arc<KeyspaceConfigProvider>>);

impl KeyspaceCacheRatios for KeyspaceConfigCacheRatios {
    fn is_synced(&self) -> bool {
        self.0.as_ref().is_none_or(|provider| provider.is_synced())
    }

    /// An invalid value is logged and treated as unset.
    fn cache_ratio(&self, keyspace_id: u32) -> Option<f64> {
        let value = self
            .0
            .as_ref()?
            .get(keyspace_id, KEYSPACE_CONFIG_IA_CACHE_RATIO)?;
        match parse_ratio(&value) {
            Ok(ratio) => Some(ratio),
            Err(err) => {
                warn!("invalid IA keyspace cache ratio, using the global ratio";
                    "keyspace_id" => keyspace_id, "value" => value, "err" => err);
                None
            }
        }
    }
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
    fn test_parse_ratio_rejects_invalid_values() {
        assert_eq!(parse_ratio(" 0.5 "), Ok(0.5));
        assert_eq!(parse_ratio("0"), Ok(0.0));
        for value in ["-1", "abc", "NaN", "inf", ""] {
            assert!(parse_ratio(value).is_err(), "{}", value);
        }
    }

    #[test]
    fn test_cache_ratios_use_global_ratio_without_provider() {
        let ratios = KeyspaceConfigCacheRatios(None);
        assert!(ratios.is_synced());
        assert_eq!(ratios.cache_ratio(1), None);

        // A provider that has not received the keyspace list is not synced.
        let provider = Arc::new(KeyspaceConfigProvider::default());
        assert!(!KeyspaceConfigCacheRatios(Some(provider)).is_synced());
    }
}
