// Copyright 2026 PingCAP, Inc.

use std::{borrow::Cow, collections::BTreeMap};

use tidb_query_datatype::codec::{
    datum::{self, COMPACT_BYTES_FLAG, DATUM_DATA_NULL, NIL_FLAG, VAR_INT_FLAG, VAR_UINT_FLAG},
    row::v2::decode_v2_u64,
};
use tikv_util::codec::number::{self, NumberEncoder};

use crate::{Result, invalid, unsupported};

const ROW_V2_VERSION: u8 = 128;

/// Keeps unrelated encoded cells, including NULL and absent columns, intact,
/// and re-encodes the row in its original format.
pub struct Row<'a> {
    /// Cells by column ID, `None` for NULL: raw cell values for row v2, and
    /// value datums for row v1.
    cells: BTreeMap<u32, Option<Cow<'a, [u8]>>>,
    format: Format,
}

enum Format {
    /// TiDB's datum-pair format, still written by bootstrap sessions. Column
    /// IDs keep their encoded order.
    V1 {
        column_ids: Vec<u32>,
    },
    V2 {
        checksum: Option<u8>,
    },
}

impl<'a> Row<'a> {
    pub fn decode(data: &'a [u8]) -> Result<Self> {
        match data.first() {
            Some(&ROW_V2_VERSION) => Self::decode_v2(data),
            Some(&VAR_INT_FLAG | &NIL_FLAG) => Self::decode_v1(data),
            _ => Err(unsupported("unknown row format")),
        }
    }

    fn decode_v1(data: &'a [u8]) -> Result<Self> {
        let mut cells = BTreeMap::new();
        let mut column_ids = Vec::new();
        // An empty row v1 is a single NULL datum.
        let mut rest = if data == DATUM_DATA_NULL {
            &[][..]
        } else {
            data
        };
        while !rest.is_empty() {
            let (id, value_and_rest) =
                datum::split_datum(rest, false).map_err(|_| invalid("row v1 column ID"))?;
            let (value, next) =
                datum::split_datum(value_and_rest, false).map_err(|_| invalid("row v1 value"))?;
            rest = next;
            let id = match id.split_first() {
                Some((&VAR_INT_FLAG, mut id)) => number::decode_var_i64(&mut id)
                    .ok()
                    .and_then(|id| u32::try_from(id).ok())
                    .filter(|id| *id != 0),
                _ => None,
            }
            .ok_or_else(|| invalid("row v1 column ID"))?;
            let value = (value != DATUM_DATA_NULL).then_some(Cow::Borrowed(value));
            if cells.insert(id, value).is_some() {
                return Err(invalid("duplicate row v1 column ID"));
            }
            column_ids.push(id);
        }
        Ok(Self {
            cells,
            format: Format::V1 { column_ids },
        })
    }

    fn decode_v2(data: &'a [u8]) -> Result<Self> {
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
        let mut ends = Vec::with_capacity(non_null);
        for _ in 0..non_null {
            let end = read_number(data, &mut cursor, offset_width)? as usize;
            if ends.last().is_some_and(|previous| end < *previous) {
                return Err(invalid("row v2 offset order"));
            }
            ends.push(end);
        }
        let values_start = cursor;
        let values_end = values_start
            .checked_add(ends.last().copied().unwrap_or(0))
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
        let mut cells = BTreeMap::new();
        let mut start = values_start;
        for (position, id) in ids.into_iter().enumerate() {
            let value = ends.get(position).map(|end| {
                let value = &data[start..values_start + end];
                start = values_start + end;
                Cow::Borrowed(value)
            });
            if cells.insert(id, value).is_some() {
                return Err(invalid("duplicate row v2 column ID"));
            }
        }
        Ok(Self {
            cells,
            format: Format::V2 { checksum },
        })
    }

    /// Returns a non-NULL string cell's bytes.
    pub fn get_bytes(&self, id: i64) -> Result<&[u8]> {
        let cell = self.get(id)?;
        match self.format {
            Format::V1 { .. } => match cell.split_first() {
                Some((&COMPACT_BYTES_FLAG, mut bytes)) => number::decode_var_i64(&mut bytes)
                    .ok()
                    .filter(|len| usize::try_from(*len) == Ok(bytes.len()))
                    .map(|_| bytes),
                _ => None,
            }
            .ok_or_else(|| invalid(format!("column {id} is not a row v1 string"))),
            Format::V2 { .. } => Ok(cell),
        }
    }

    /// Returns a non-NULL unsigned cell, such as a packed TIMESTAMP.
    pub fn get_u64(&self, id: i64) -> Result<u64> {
        let cell = self.get(id)?;
        match self.format {
            Format::V1 { .. } => match cell.split_first() {
                Some((&VAR_UINT_FLAG, mut value)) => number::decode_var_u64(&mut value).ok(),
                _ => None,
            }
            .ok_or_else(|| invalid(format!("column {id} is not a row v1 unsigned value"))),
            Format::V2 { .. } => {
                decode_v2_u64(cell).map_err(|_| invalid(format!("column {id} unsigned value")))
            }
        }
    }

    pub fn set_bytes(&mut self, id: i64, value: Vec<u8>) -> Result<()> {
        let id = u32::try_from(id).map_err(|_| invalid("column ID out of range"))?;
        let cell = match &mut self.format {
            Format::V1 { column_ids } => {
                if !self.cells.contains_key(&id) {
                    column_ids.push(id);
                }
                let mut datum = vec![COMPACT_BYTES_FLAG];
                datum
                    .encode_var_i64(value.len() as i64)
                    .map_err(|_| invalid("row v1 string"))?;
                datum.extend_from_slice(&value);
                datum
            }
            Format::V2 { .. } => value,
        };
        self.cells.insert(id, Some(Cow::Owned(cell)));
        Ok(())
    }

    pub fn encode(&self, record_key: &[u8]) -> Result<Vec<u8>> {
        match &self.format {
            Format::V1 { column_ids } => self.encode_v1(column_ids),
            Format::V2 { checksum } => self.encode_v2(*checksum, record_key),
        }
    }

    fn get(&self, id: i64) -> Result<&[u8]> {
        let id = u32::try_from(id).map_err(|_| invalid("column ID out of range"))?;
        self.cells
            .get(&id)
            .and_then(Option::as_deref)
            .ok_or_else(|| invalid(format!("required column {id} is NULL or absent")))
    }

    fn encode_v1(&self, column_ids: &[u32]) -> Result<Vec<u8>> {
        if column_ids.is_empty() {
            return Ok(DATUM_DATA_NULL.to_vec());
        }
        let mut encoded = Vec::new();
        for id in column_ids {
            encoded.push(VAR_INT_FLAG);
            encoded
                .encode_var_i64(i64::from(*id))
                .map_err(|_| invalid("row v1 column ID"))?;
            encoded.extend_from_slice(self.cells[id].as_deref().unwrap_or(DATUM_DATA_NULL));
        }
        Ok(encoded)
    }

    fn encode_v2(&self, checksum: Option<u8>, record_key: &[u8]) -> Result<Vec<u8>> {
        let mut encoded = encode_cells(&self.cells)?;
        if let Some(version) = checksum {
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

/// Encodes an unsigned row v2 cell with TiDB's minimal width.
pub fn encode_v2_u64(value: u64) -> Vec<u8> {
    if let Ok(value) = u8::try_from(value) {
        vec![value]
    } else if let Ok(value) = u16::try_from(value) {
        value.to_le_bytes().to_vec()
    } else if let Ok(value) = u32::try_from(value) {
        value.to_le_bytes().to_vec()
    } else {
        value.to_le_bytes().to_vec()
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
    let mut result = vec![ROW_V2_VERSION, u8::from(big)];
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
