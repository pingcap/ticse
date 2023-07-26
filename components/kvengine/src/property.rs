// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use enum_dispatch::enum_dispatch;

use crate::Properties;

// Note: add to `PROPERTY_KEYS` if add new property.
const PROPERTY_KEYS: &[&str] = &[INGEST_ID_KEY];
pub const INGEST_ID_KEY: &str = "_ingest_id";

#[enum_dispatch]
pub trait ShardPropertyTrait {
    /// Return `None` to indicate that the property can be removed from
    /// properties.
    fn marshall(&self) -> Option<Vec<u8>>;

    fn on_region_merge(&mut self, source: &ShardProperty);

    // TODO: on_region_split, on_apply (check duplicated)
}

#[enum_dispatch(ShardPropertyTrait)]
pub enum ShardProperty {
    Ingest(IngestProperty),
}

/// `data` is `None` means the property is not existed in properties.
pub fn unmarshall_property(key: &str, data: Option<&[u8]>) -> ShardProperty {
    match key {
        INGEST_ID_KEY => ShardProperty::Ingest(IngestProperty::unmarshall(data)),
        _ => unreachable!(),
    }
}

pub fn on_region_merge(target_properties: &mut Properties, source_properties: &Properties) {
    for &key in PROPERTY_KEYS {
        let target_data = target_properties.get(key);
        let source_data = source_properties.get(key);
        if target_data.is_none() && source_data.is_none() {
            continue;
        }

        let mut target = unmarshall_property(key, target_data.as_ref().map(|x| x.as_ref()));
        let source = unmarshall_property(key, source_data.as_ref().map(|x| x.as_ref()));
        target.on_region_merge(&source);
        if let Some(data) = target.marshall() {
            target_properties.set(key, &data);
        } else {
            target_properties.remove(key);
        }
    }
}

pub struct IngestProperty(Vec<u8>);

impl IngestProperty {
    pub fn unmarshall(data: Option<&[u8]>) -> Self {
        Self(data.unwrap_or_default().to_vec())
    }
}

impl ShardPropertyTrait for IngestProperty {
    fn marshall(&self) -> Option<Vec<u8>> {
        (!self.0.is_empty()).then(|| self.0.clone())
    }

    fn on_region_merge(&mut self, source: &ShardProperty) {
        let ShardProperty::Ingest(source) = source;

        // Keep the ingest_id only when it is the same as the source.
        // Otherwise part of the region can not be ingested because of duplicated
        // checking by ingest_id.
        // On the other hand, as ingest is idempotent, it is safe to clear the ingest_id
        // for the part had been ingested.
        if self.0 != source.0 {
            self.0.clear();
        }
    }
}
