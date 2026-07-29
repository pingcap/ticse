// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::convert::TryFrom;

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{Error, Result};

/// Maximum encoded bytes retained by one catalog record.
pub const MAX_CATALOG_RECORD_BYTES: usize = 1024 * 1024;
const PUBLIC_MANIFEST_FORMAT: &[u8] = b"cse-tpcc-public-manifest-v1";

/// A strict versioned catalog record.
///
/// Implementations must use `#[serde(deny_unknown_fields)]`, sorted vectors
/// instead of unordered maps, and validate all domain invariants after decode.
pub trait CatalogRecord: Serialize + DeserializeOwned {
    const FORMAT_VERSION: u16;

    fn format_version(&self) -> u16;

    /// Validates record-specific identities, bounds, ordering, and state.
    fn validate(&self) -> Result<()>;
}

/// Encodes one canonical, recursively key-sorted JSON digest input.
pub fn encode_catalog_record<T: CatalogRecord>(record: &T) -> Result<Vec<u8>> {
    if record.format_version() != T::FORMAT_VERSION {
        return Err(Error::CatalogVersionMismatch);
    }
    record.validate()?;
    let mut value = serde_json::to_value(record).map_err(|_| Error::CatalogJson)?;
    canonicalize(&mut value);
    let encoded = serde_json::to_vec(&value).map_err(|_| Error::CatalogJson)?;
    if encoded.len() > MAX_CATALOG_RECORD_BYTES {
        return Err(Error::ValueTooLong);
    }
    Ok(encoded)
}

/// Decodes one complete strict record and requires its canonical byte form.
pub fn decode_catalog_record<T: CatalogRecord>(encoded: &[u8]) -> Result<T> {
    if encoded.len() > MAX_CATALOG_RECORD_BYTES {
        return Err(Error::ValueTooLong);
    }
    let record: T = serde_json::from_slice(encoded).map_err(|_| Error::CatalogJson)?;
    if record.format_version() != T::FORMAT_VERSION {
        return Err(Error::CatalogVersionMismatch);
    }
    record.validate()?;
    if encode_catalog_record(&record)?.as_slice() != encoded {
        return Err(Error::NonCanonicalValue);
    }
    Ok(record)
}

/// Digests canonical PUBLIC database and table records using the version-one
/// catalog manifest framing.
pub fn public_catalog_manifest_digest(
    database_record: &[u8],
    table_records: &[Vec<u8>],
) -> Result<[u8; 32]> {
    if database_record.is_empty() || database_record.len() > MAX_CATALOG_RECORD_BYTES {
        return Err(Error::NonCanonicalValue);
    }
    let mut digest = Sha256::new();
    digest.update(PUBLIC_MANIFEST_FORMAT);
    update_manifest_record(&mut digest, 1, database_record)?;
    for table_record in table_records {
        if table_record.is_empty() || table_record.len() > MAX_CATALOG_RECORD_BYTES {
            return Err(Error::NonCanonicalValue);
        }
        update_manifest_record(&mut digest, 2, table_record)?;
    }
    Ok(digest.finalize().into())
}

fn update_manifest_record(digest: &mut Sha256, record_type: u8, encoded: &[u8]) -> Result<()> {
    let len = u32::try_from(encoded.len()).map_err(|_| Error::EncodedLengthOverflow)?;
    digest.update([record_type]);
    digest.update(len.to_be_bytes());
    digest.update(encoded);
    Ok(())
}

fn canonicalize(value: &mut Value) {
    match value {
        Value::Array(values) => {
            for value in values {
                canonicalize(value);
            }
        }
        Value::Object(fields) => {
            for value in fields.values_mut() {
                canonicalize(value);
            }
            fields.sort_keys();
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
    #[serde(deny_unknown_fields)]
    struct TestRecord {
        format_version: u16,
        z_value: u64,
        a_values: Vec<u64>,
    }

    #[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
    #[serde(deny_unknown_fields)]
    struct LargeRecord {
        format_version: u16,
        payload: String,
    }

    impl CatalogRecord for TestRecord {
        const FORMAT_VERSION: u16 = 1;

        fn format_version(&self) -> u16 {
            self.format_version
        }

        fn validate(&self) -> Result<()> {
            if self.a_values.windows(2).all(|pair| pair[0] < pair[1]) {
                Ok(())
            } else {
                Err(Error::NonCanonicalValue)
            }
        }
    }

    impl CatalogRecord for LargeRecord {
        const FORMAT_VERSION: u16 = 1;

        fn format_version(&self) -> u16 {
            self.format_version
        }

        fn validate(&self) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn catalog_json_is_strict_versioned_and_canonical() {
        let record = TestRecord {
            format_version: 1,
            z_value: 9,
            a_values: vec![1, 2],
        };
        let encoded = encode_catalog_record(&record).unwrap();
        assert_eq!(
            encoded,
            br#"{"a_values":[1,2],"format_version":1,"z_value":9}"#
        );
        assert_eq!(
            decode_catalog_record::<TestRecord>(&encoded).unwrap(),
            record
        );

        assert_eq!(
            decode_catalog_record::<TestRecord>(
                br#"{"format_version":1,"z_value":9,"a_values":[1,2]}"#,
            ),
            Err(Error::NonCanonicalValue)
        );
        assert_eq!(
            decode_catalog_record::<TestRecord>(
                br#"{"a_values":[1,2],"extra":0,"format_version":1,"z_value":9}"#,
            ),
            Err(Error::CatalogJson)
        );
        assert_eq!(
            decode_catalog_record::<TestRecord>(
                br#"{"a_values":[1,2],"format_version":2,"z_value":9}"#,
            ),
            Err(Error::CatalogVersionMismatch)
        );
        assert_eq!(
            decode_catalog_record::<TestRecord>(
                br#"{"a_values":[2,1],"format_version":1,"z_value":9}"#,
            ),
            Err(Error::NonCanonicalValue)
        );
    }

    #[test]
    fn catalog_json_enforces_predecode_and_postencode_size_limits() {
        let record = LargeRecord {
            format_version: 1,
            payload: "x".repeat(MAX_CATALOG_RECORD_BYTES),
        };
        assert_eq!(encode_catalog_record(&record), Err(Error::ValueTooLong));
        assert_eq!(
            decode_catalog_record::<LargeRecord>(&vec![b' '; MAX_CATALOG_RECORD_BYTES + 1]),
            Err(Error::ValueTooLong)
        );
    }

    #[test]
    fn public_manifest_digest_is_ordered_and_framed() {
        let database = br#"{\"database\":1}"#;
        let tables = vec![br#"{\"table\":1}"#.to_vec(), br#"{\"table\":2}"#.to_vec()];
        let digest = public_catalog_manifest_digest(database, &tables).unwrap();

        assert_ne!(
            digest,
            public_catalog_manifest_digest(database, &[tables[1].clone(), tables[0].clone()])
                .unwrap()
        );
        assert_eq!(
            public_catalog_manifest_digest(database, &tables).unwrap(),
            digest
        );
        assert_eq!(
            public_catalog_manifest_digest(&[], &tables),
            Err(Error::NonCanonicalValue)
        );
    }
}
