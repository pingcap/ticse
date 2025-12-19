// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::borrow::Cow;

use tidb_query_datatype::{
    codec::collation::{encoding::*, Encoding},
    Collation, FieldTypeAccessor,
};
use tipb::ColumnInfo;

use crate::table::{Error, Result};

pub type StringifyFn = Box<dyn Fn(&[u8]) -> Result<Cow<'_, str>> + Send>;

fn decode<E: Encoding>(input: &[u8]) -> Result<Vec<u8>> {
    E::decode(input).map_err(|e| Error::Other(e.to_string()))
}

pub fn build_stringify_fn(col_info: &ColumnInfo) -> Result<StringifyFn> {
    let collation = col_info
        .as_accessor()
        .collation()
        .map_err(|e| Error::Other(e.to_string()))?;
    let func: StringifyFn = match collation {
        Collation::Utf8Mb4Bin
        | Collation::Utf8Mb4BinNoPadding
        | Collation::Utf8Mb4GeneralCi
        | Collation::Utf8Mb4UnicodeCi
        | Collation::Utf8Mb40900AiCi
        | Collation::Utf8Mb40900Bin
        | Collation::Latin1Bin => Box::new(|a| {
            std::str::from_utf8(a)
                .map(Cow::Borrowed)
                .map_err(|e| Error::Other(e.to_string()))
        }),

        Collation::Binary => Box::new(|a| {
            decode::<EncodingBinary>(a).and_then(|decoded_bytes| {
                String::from_utf8(decoded_bytes)
                    .map(Cow::Owned)
                    .map_err(|e| Error::Other(e.to_string()))
            })
        }),

        Collation::GbkBin | Collation::GbkChineseCi => Box::new(|a| {
            decode::<EncodingGbk>(a).and_then(|decoded_bytes| {
                String::from_utf8(decoded_bytes)
                    .map(Cow::Owned)
                    .map_err(|e| Error::Other(e.to_string()))
            })
        }),

        Collation::Gb18030Bin | Collation::Gb18030ChineseCi => Box::new(|a| {
            decode::<EncodingGb18030>(a).and_then(|decoded_bytes| {
                String::from_utf8(decoded_bytes)
                    .map(Cow::Owned)
                    .map_err(|e| Error::Other(e.to_string()))
            })
        }),
    };
    Ok(func)
}
