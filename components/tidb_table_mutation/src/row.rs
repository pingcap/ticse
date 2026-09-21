// Copyright 2026 PingCAP, Inc.

use std::{borrow::Cow, collections::BTreeMap};

use tidb_query_datatype::codec::row::v2::RowSlice;

use crate::{Result, invalid, unsupported};

/// Keeps unrelated encoded cells, including NULL and absent columns, intact.
pub struct Row<'a> {
    pub cells: BTreeMap<u32, Option<Cow<'a, [u8]>>>,
    checksum: Option<u8>,
}

impl<'a> Row<'a> {
    pub fn decode(data: &'a [u8]) -> Result<Self> {
        if data.first() != Some(&128) {
            return Err(unsupported("only row v2 is supported"));
        }
        if data.len() < 6 || data[1] & !3 != 0 {
            return Err(invalid("row v2 header"));
        }
        let big = data[1] & 1 != 0;
        let non_null = u16::from_le_bytes([data[2], data[3]]) as usize;
        let null = u16::from_le_bytes([data[4], data[5]]) as usize;
        let id_width = if big { 4 } else { 1 };
        let offset_width = if big { 4 } else { 2 };
        let mut cursor = 6;
        let mut ids = Vec::with_capacity(non_null + null);
        for _ in 0..non_null + null {
            ids.push(read_number(data, &mut cursor, id_width)?);
        }
        for part in [&ids[..non_null], &ids[non_null..]] {
            if part.first() == Some(&0) || part.windows(2).any(|pair| pair[0] >= pair[1]) {
                return Err(invalid("row v2 column ID order"));
            }
        }
        let mut previous = 0;
        for _ in 0..non_null {
            let offset = read_number(data, &mut cursor, offset_width)?;
            if offset < previous {
                return Err(invalid("row v2 offset order"));
            }
            previous = offset;
        }
        let values_end = cursor
            .checked_add(previous as usize)
            .filter(|end| *end <= data.len())
            .ok_or_else(|| invalid("row v2 values exceed row size"))?;
        let checksum = if data[1] & 2 != 0 {
            let tail = &data[values_end..];
            if tail.len() != 5 || !matches!(tail[0], 1 | 2) {
                return Err(unsupported("row checksum version or extra checksum"));
            }
            Some(tail[0])
        } else {
            if values_end != data.len() {
                return Err(invalid("unexpected row v2 suffix"));
            }
            None
        };
        // Boundaries and flags are checked before entering the shared decoder.
        let slice = RowSlice::from_bytes(data).map_err(|_| invalid("row v2 layout"))?;
        let mut cells = BTreeMap::new();
        for (position, id) in ids.into_iter().enumerate() {
            let value = if position < non_null {
                let (start, end) = slice
                    .search_in_non_null_ids(i64::from(id))
                    .map_err(|_| invalid("row v2 cell"))?
                    .ok_or_else(|| invalid("missing row v2 cell"))?;
                Some(Cow::Borrowed(&data[cursor + start..cursor + end]))
            } else {
                None
            };
            if cells.insert(id, value).is_some() {
                return Err(invalid("duplicate row v2 column ID"));
            }
        }
        Ok(Self { cells, checksum })
    }

    pub fn get(&self, id: i64) -> Result<&[u8]> {
        let id = u32::try_from(id).map_err(|_| invalid("column ID out of range"))?;
        self.cells
            .get(&id)
            .and_then(Option::as_deref)
            .ok_or_else(|| invalid(format!("required column {id} is NULL or absent")))
    }

    pub fn set(&mut self, id: i64, value: Vec<u8>) -> Result<()> {
        let id = u32::try_from(id).map_err(|_| invalid("column ID out of range"))?;
        self.cells.insert(id, Some(Cow::Owned(value)));
        Ok(())
    }

    pub fn encode(&self, record_key: &[u8]) -> Result<Vec<u8>> {
        let mut encoded = encode_cells(&self.cells)?;
        if let Some(version) = self.checksum {
            encoded[1] |= 2;
            encoded.push(version);
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&encoded);
            let suffix = match version {
                1 => record_key,
                2 => record_key
                    .get(record_key.len().saturating_sub(8)..)
                    .filter(|key| key.len() == 8)
                    .ok_or_else(|| invalid("checksum requires integer handle"))?,
                _ => unreachable!(),
            };
            hasher.update(suffix);
            encoded.extend_from_slice(&hasher.finalize().to_le_bytes());
        }
        Ok(encoded)
    }
}

/// Encodes raw cells without checksum, also used by nonclustered index restored
/// data.
pub fn encode_cells(cells: &BTreeMap<u32, Option<Cow<'_, [u8]>>>) -> Result<Vec<u8>> {
    let non_null = cells.values().filter(|value| value.is_some()).count();
    let null = cells.len() - non_null;
    let non_null_count = u16::try_from(non_null).map_err(|_| invalid("too many columns"))?;
    let null_count = u16::try_from(null).map_err(|_| invalid("too many NULL columns"))?;
    let value_size = cells.values().flatten().try_fold(0usize, |size, value| {
        size.checked_add(value.len())
            .ok_or_else(|| invalid("row too large"))
    })?;
    let big = value_size > usize::from(u16::MAX)
        || cells.last_key_value().is_some_and(|(id, _)| *id > 255);
    let mut result = vec![128, u8::from(big)];
    result.extend_from_slice(&non_null_count.to_le_bytes());
    result.extend_from_slice(&null_count.to_le_bytes());
    for want_null in [false, true] {
        for (&id, value) in cells {
            if value.is_none() == want_null {
                if id == 0 {
                    return Err(invalid("zero column ID"));
                }
                if big {
                    result.extend_from_slice(&id.to_le_bytes());
                } else {
                    result.push(id as u8);
                }
            }
        }
    }
    let mut offset = 0usize;
    for value in cells.values().flatten() {
        offset += value.len();
        if big {
            let offset = u32::try_from(offset).map_err(|_| invalid("row too large"))?;
            result.extend_from_slice(&offset.to_le_bytes());
        } else {
            result.extend_from_slice(&(offset as u16).to_le_bytes());
        }
    }
    for value in cells.values().flatten() {
        result.extend_from_slice(value);
    }
    Ok(result)
}

fn read_number(data: &[u8], cursor: &mut usize, width: usize) -> Result<u32> {
    let value = data
        .get(*cursor..*cursor + width)
        .ok_or_else(|| invalid("truncated row v2 header"))?;
    *cursor += width;
    let mut bytes = [0; 4];
    bytes[..width].copy_from_slice(value);
    Ok(u32::from_le_bytes(bytes))
}
