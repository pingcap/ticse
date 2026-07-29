// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2021 Datafuse Labs.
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

// Modified by TiKV Project Authors: prepared parameters are decoded through a
// fallible API; the compatibility iterator truncates malformed input instead
// of panicking the server process.

use std::{collections::HashMap, io};

use crate::{PendingLongDataError, StatementData, Value, myc};

/// A `ParamParser` decodes query parameters included in a client's `EXECUTE`
/// command given type information for the expected parameters.
///
/// Users should invoke [`iter`](struct.ParamParser.html#method.iter) method to
/// iterate over the provided parameters.
pub struct ParamParser<'a> {
    pub(crate) params: u16,
    pub(crate) bytes: &'a [u8],
    pub(crate) long_data: &'a HashMap<u16, Vec<u8>>,
    pub(crate) long_data_error: Option<PendingLongDataError>,
    pub(crate) bound_types: &'a mut Vec<(myc::constants::ColumnType, bool)>,
}

impl<'a> ParamParser<'a> {
    pub(crate) fn new(input: &'a [u8], stmt: &'a mut StatementData) -> Self {
        ParamParser {
            params: stmt.params,
            bytes: input,
            long_data: &stmt.long_data,
            long_data_error: stmt.long_data_error,
            bound_types: &mut stmt.bound_types,
        }
    }

    /// Decodes every parameter without panicking on malformed client input.
    pub fn try_into_values(self) -> io::Result<Vec<ParamValue<'a>>> {
        let parameter_count = usize::from(self.params);
        let mut parser = self.into_iter();
        let mut values = Vec::with_capacity(parameter_count);
        for _ in 0..parameter_count {
            let value = parser.try_next()?.ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "missing prepared parameter")
            })?;
            values.push(value);
        }
        parser.finish()?;
        Ok(values)
    }
}

impl<'a> IntoIterator for ParamParser<'a> {
    type IntoIter = Params<'a>;
    type Item = ParamValue<'a>;
    fn into_iter(self) -> Params<'a> {
        Params {
            params: self.params,
            input: self.bytes,
            nullmap: None,
            col: 0,
            failed: false,
            long_data: self.long_data,
            long_data_error: self.long_data_error,
            bound_types: self.bound_types,
        }
    }
}

/// An iterator over parameters provided by a client in an `EXECUTE` command.
pub struct Params<'a> {
    params: u16,
    input: &'a [u8],
    nullmap: Option<&'a [u8]>,
    col: u16,
    failed: bool,
    long_data: &'a HashMap<u16, Vec<u8>>,
    long_data_error: Option<PendingLongDataError>,
    bound_types: &'a mut Vec<(myc::constants::ColumnType, bool)>,
}

/// A single parameter value provided by a client when issuing an `EXECUTE`
/// command.
pub struct ParamValue<'a> {
    /// The value provided for this parameter.
    pub value: Value<'a>,
    /// The column type assigned to this parameter.
    pub coltype: myc::constants::ColumnType,
}

impl<'a> Iterator for Params<'a> {
    type Item = ParamValue<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        match self.try_next() {
            Ok(value) => value,
            Err(_) => {
                self.failed = true;
                None
            }
        }
    }
}

impl<'a> Params<'a> {
    fn try_next(&mut self) -> io::Result<Option<ParamValue<'a>>> {
        if self.nullmap.is_none() {
            if let Some(error) = self.long_data_error {
                let kind = match error {
                    PendingLongDataError::InvalidParameter => io::ErrorKind::InvalidData,
                    PendingLongDataError::ResourceLimit => io::ErrorKind::OutOfMemory,
                };
                return Err(io::Error::new(kind, "pending long data was rejected"));
            }
            let nullmap_len = (self.params as usize).div_ceil(8);
            let (nullmap, rest) = take_prefix(self.input, nullmap_len)?;
            self.nullmap = Some(nullmap);
            let (new_parameter_types, rest) = rest.split_first().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "missing prepared parameter type flag",
                )
            })?;
            self.input = rest;

            if *new_parameter_types != 0x00 {
                let type_bytes = 2 * self.params as usize;
                let (typemap, rest) = take_prefix(self.input, type_bytes)?;
                self.bound_types.clear();
                for i in 0..self.params as usize {
                    let column_type = myc::constants::ColumnType::try_from(typemap[2 * i])
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "invalid prepared parameter type",
                            )
                        })?;
                    self.bound_types
                        .push((column_type, (typemap[2 * i + 1] & 128) != 0));
                }
                self.input = rest;
            } else if self.bound_types.len() != usize::from(self.params) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "prepared parameter types are unavailable",
                ));
            }
        }

        if self.col >= self.params {
            return Ok(None);
        }
        let parameter_type = *self.bound_types.get(self.col as usize).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "prepared parameter type is unavailable",
            )
        })?;

        // https://web.archive.org/web/20170404144156/https://dev.mysql.com/doc/internals/en/null-bitmap.html
        // NULL-bitmap-byte = ((field-pos + offset) / 8)
        // NULL-bitmap-bit  = ((field-pos + offset) % 8)
        if let Some(nullmap) = self.nullmap {
            let byte = self.col as usize / 8;
            if byte >= nullmap.len() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "prepared parameter null bitmap is truncated",
                ));
            }
            if (nullmap[byte] & 1u8 << (self.col % 8)) != 0 {
                self.col += 1;
                return Ok(Some(ParamValue {
                    value: Value::null(),
                    coltype: parameter_type.0,
                }));
            }
        }

        let v = if let Some(data) = self.long_data.get(&self.col) {
            Value::bytes(&data[..])
        } else {
            Value::parse_from(&mut self.input, parameter_type.0, parameter_type.1)?
        };
        self.col += 1;
        Ok(Some(ParamValue {
            value: v,
            coltype: parameter_type.0,
        }))
    }

    fn finish(&self) -> io::Result<()> {
        if self.col != self.params || !self.input.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "prepared parameter payload has trailing or missing bytes",
            ));
        }
        Ok(())
    }
}

fn take_prefix(input: &[u8], length: usize) -> io::Result<(&[u8], &[u8])> {
    if input.len() < length {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "prepared parameter payload is truncated",
        ));
    }
    Ok(input.split_at(length))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ValueInner, myc::constants::ColumnType};

    fn one_string_payload(value: &[u8], new_types: bool) -> Vec<u8> {
        let mut payload = vec![0, u8::from(new_types)];
        if new_types {
            payload.extend_from_slice(&[ColumnType::MYSQL_TYPE_VAR_STRING as u8, 0]);
        }
        payload.push(value.len() as u8);
        payload.extend_from_slice(value);
        payload
    }

    #[test]
    fn fallible_decoder_handles_new_and_reused_types() {
        let mut statement = StatementData {
            params: 1,
            ..StatementData::default()
        };
        let first_payload = one_string_payload(b"first", true);
        let first = ParamParser::new(&first_payload, &mut statement)
            .try_into_values()
            .unwrap();
        assert!(matches!(
            first[0].value.into_inner(),
            ValueInner::Bytes(b"first")
        ));
        drop(first);

        let second_payload = one_string_payload(b"second", false);
        let second = ParamParser::new(&second_payload, &mut statement)
            .try_into_values()
            .unwrap();
        assert!(matches!(
            second[0].value.into_inner(),
            ValueInner::Bytes(b"second")
        ));
    }

    #[test]
    fn fallible_decoder_rejects_truncation_unknown_types_and_trailing_bytes() {
        for payload in [
            vec![],
            vec![0],
            vec![0, 1],
            vec![0, 1, 0xff, 0],
            vec![0, 1, ColumnType::MYSQL_TYPE_VAR_STRING as u8, 0, 4, b'x'],
            vec![
                0,
                1,
                ColumnType::MYSQL_TYPE_VAR_STRING as u8,
                0,
                1,
                b'x',
                b'y',
            ],
        ] {
            let mut statement = StatementData {
                params: 1,
                ..StatementData::default()
            };
            assert!(
                ParamParser::new(&payload, &mut statement)
                    .try_into_values()
                    .is_err()
            );
        }
    }

    #[test]
    fn fallible_decoder_reports_pending_long_data_failures() {
        for (error, kind) in [
            (
                PendingLongDataError::InvalidParameter,
                io::ErrorKind::InvalidData,
            ),
            (
                PendingLongDataError::ResourceLimit,
                io::ErrorKind::OutOfMemory,
            ),
        ] {
            let mut statement = StatementData {
                params: 1,
                long_data_error: Some(error),
                ..StatementData::default()
            };
            let error = match ParamParser::new(&[], &mut statement).try_into_values() {
                Err(error) => error,
                Ok(_) => panic!("expected pending long data rejection"),
            };
            assert_eq!(error.kind(), kind);
        }
    }
}
