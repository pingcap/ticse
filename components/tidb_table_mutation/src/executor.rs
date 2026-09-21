// Copyright 2026 PingCAP, Inc.

use std::collections::{BTreeMap, HashMap};

use tidb_query_datatype::codec::table;

use crate::{
    Error, Result, TableOutcome, UpdateOptions, UpdateOutcome, UpdateTarget, index, invalid,
    row::Row,
    schema::{load_tables, next_page, prefix_end},
    storage::{Mutation, UpdateSession, UpdateStorage},
};

/// Applies all targets atomically, transforming each column from its old value.
///
/// For this independent API, guarantee unchanged schema from before this call
/// until the transaction outcome is determined, and exclude other writes to
/// these tables. This function does not coordinate with TiDB DDL; a fixed
/// snapshot and atomic commit do not provide schema protection. See the
/// [crate-level contract](crate) for permitted usage. New-collation encoding
/// must be enabled. The transform must be deterministic and free of external
/// side effects. This function does not retry transactions or
/// refresh SQL privilege caches. Cancellation during commit has an unknown
/// outcome, just like `Error::CommitUnknown`, and must not trigger replay.
pub async fn update_columns<S, F>(
    store: &mut S,
    keyspace_id: u32,
    targets: &[UpdateTarget],
    transform: F,
    options: &UpdateOptions,
) -> Result<UpdateOutcome>
where
    S: UpdateStorage,
    F: Fn(&str) -> Result<String> + Send + Sync,
{
    if targets.is_empty()
        || targets.iter().any(|target| target.column_names.is_empty())
        || options.scan_batch_size == 0
        || options.max_bytes == 0
    {
        return Err(invalid("empty targets or zero resource limit"));
    }
    let mut session = store.begin(keyspace_id).await?;
    let result = prepare(&mut session, targets, &transform, options).await;
    let (mut outcome, mutations) = match result {
        Ok(plan) => plan,
        Err(error) => return Err(rollback_error(&mut session, error).await),
    };
    if mutations.is_empty() {
        session.rollback().await?;
        return Ok(outcome);
    }
    match session.execute(mutations).await {
        Ok(timestamp) => {
            outcome.commit_ts = Some(timestamp);
            Ok(outcome)
        }
        Err(Error::CommitUnknown) => Err(Error::CommitUnknown),
        Err(error) => Err(rollback_error(&mut session, error).await),
    }
}

async fn rollback_error<S: UpdateSession>(session: &mut S, error: Error) -> Error {
    match session.rollback().await {
        Ok(()) => error,
        Err(rollback) => Error::Rollback {
            original: Box::new(error),
            rollback: Box::new(rollback),
        },
    }
}

pub struct Reader<'a, S> {
    session: &'a mut S,
    options: &'a UpdateOptions,
    accounted_bytes: usize,
}

impl<S: UpdateSession> Reader<'_, S> {
    pub fn charge(&mut self, bytes: usize) -> Result<()> {
        self.accounted_bytes = self
            .accounted_bytes
            .checked_add(bytes)
            .ok_or(Error::TooLarge)?;
        if self.accounted_bytes > self.options.max_bytes {
            return Err(Error::TooLarge);
        }
        Ok(())
    }

    pub async fn scan(&mut self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let pairs = self
            .session
            .scan(start, end, self.options.scan_batch_size)
            .await?;
        if pairs.len() > self.options.scan_batch_size as usize {
            return Err(invalid("storage scan exceeded its limit"));
        }
        let mut previous: Option<&[u8]> = None;
        for (key, value) in &pairs {
            if key.as_slice() < start
                || key.as_slice() >= end
                || previous.is_some_and(|previous| key.as_slice() <= previous)
            {
                return Err(invalid("unordered or out-of-range scan"));
            }
            previous = Some(key);
            // Include the client's read cache and per-entry allocation overhead.
            self.charge(key.len() + value.len() + 256)?;
        }
        Ok(pairs)
    }

    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value = self.session.get(key).await?;
        self.charge(key.len() + value.as_ref().map_or(0, Vec::len) + 256)?;
        Ok(value)
    }
}

async fn prepare<S, F>(
    session: &mut S,
    targets: &[UpdateTarget],
    transform: &F,
    options: &UpdateOptions,
) -> Result<(UpdateOutcome, Vec<Mutation>)>
where
    S: UpdateSession,
    F: Fn(&str) -> Result<String>,
{
    let mut reader = Reader {
        session,
        options,
        accounted_bytes: 0,
    };
    let tables = load_tables(&mut reader, targets).await?;
    let mut mutations = BTreeMap::new();
    let mut unique_keys = HashMap::new();
    let mut summaries = Vec::with_capacity(tables.len());
    for table in tables {
        let mut summary = TableOutcome {
            table_id: table.info.id,
            ..Default::default()
        };
        let prefix = table::encode_row_key_prefix(table.info.id);
        let end = prefix_end(&prefix)?;
        let mut start = prefix;
        loop {
            let pairs = reader.scan(&start, &end).await?;
            if pairs.is_empty() {
                break;
            }
            start = next_page(&pairs);
            for (key, value) in pairs {
                summary.scanned_rows += 1;
                if key.len() != table::RECORD_ROW_KEY_LEN {
                    return Err(invalid("record key is not an integer handle"));
                }
                let handle = table::decode_int_handle(&key).map_err(|_| invalid("record key"))?;
                let mut row = Row::decode(&value)?;
                let old_entries = table
                    .indexes
                    .iter()
                    .map(|index| index::entry(&table, index, &row, handle))
                    .collect::<Result<Vec<_>>>()?;
                let mut changed = false;
                for &offset in &table.targets {
                    let column = &table.columns()[offset];
                    let old = index::string_value(column, row.get(column.id)?)?;
                    let output = transform(old)?;
                    let new = index::string_value(column, output.as_bytes())?;
                    if old != new {
                        row.set(column.id, new.as_bytes().to_vec())?;
                        changed = true;
                    }
                }
                if !changed {
                    continue;
                }
                summary.changed_rows += 1;
                for (index, (old_key, old_value)) in table.indexes.iter().zip(old_entries) {
                    let (new_key, new_value) = index::entry(&table, index, &row, handle)?;
                    if index.is_unique {
                        let conflict = || Error::DuplicateKey {
                            table_id: table.info.id,
                            index_id: index.id,
                        };
                        if let Some(owner) = unique_keys.get(&new_key) {
                            if *owner != handle {
                                return Err(conflict());
                            }
                        } else {
                            reader.charge(new_key.len() + 128)?;
                            unique_keys.insert(new_key.clone(), handle);
                        }
                        if let Some(value) = reader.get(&new_key).await? {
                            if index::unique_handle(&value)? != handle {
                                return Err(conflict());
                            }
                        }
                    }
                    let key_changed = old_key != new_key;
                    if key_changed {
                        reader.charge(old_key.len() + 128)?;
                        mutations.insert(old_key, None);
                        summary.index_deletes += 1;
                    }
                    if key_changed || old_value != new_value {
                        // A changed key always needs a Put, even if its value is
                        // identical (the common integer-handle case).
                        reader.charge(new_key.len() + new_value.len() + 128)?;
                        mutations.insert(new_key, Some(new_value));
                        summary.index_puts += 1;
                    }
                }
                let encoded = row.encode(&key)?;
                reader.charge(key.len() + encoded.len() + 128)?;
                mutations.insert(key, Some(encoded));
            }
        }
        summaries.push(summary);
    }
    let mutation_bytes = mutations
        .iter()
        .map(|(key, value)| key.len() + value.as_ref().map_or(0, Vec::len))
        .sum();
    let mutations = mutations
        .into_iter()
        .map(|(key, value)| match value {
            Some(value) => Mutation::Put(key, value),
            None => Mutation::Delete(key),
        })
        .collect();
    Ok((
        UpdateOutcome {
            commit_ts: None,
            tables: summaries,
            mutation_bytes,
        },
        mutations,
    ))
}
