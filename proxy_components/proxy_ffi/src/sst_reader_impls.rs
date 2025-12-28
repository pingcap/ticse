// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use std::{cell::RefCell, convert::TryInto, sync::Arc};

use encryption::DataKeyManager;
use engine_rocks::{get_env, RocksSstIterator, RocksSstReader};
use engine_traits::{IterOptions, Iterator, RefIterable, SstReader};
use kvengine::{CloudColumnarReaders, TableCtx, LOCK_CF, WRITE_CF};
use protobuf::{parse_from_bytes, Message};

use super::{
    interfaces_ffi::{
        BaseBuffView, ColumnFamilyType, ColumnarReaderErrorType, RaftStoreProxyPtr, RawVoidPtr,
        RustStrWithViewVec, SSTReaderInterfaces, SSTReaderPtr, SSTView,
    },
    CloudSstReader,
};
use crate::{
    build_from_string, build_from_vec_string,
    interfaces_ffi::{
        ColumnarReaderPtr, EngineIteratorSeekType, RawRustPtr, RustStrWithView, SSTFormatKind,
    },
    RawRustPtrType,
};

#[allow(clippy::clone_on_copy)]
impl Clone for SSTReaderInterfaces {
    fn clone(&self) -> SSTReaderInterfaces {
        SSTReaderInterfaces {
            fn_get_sst_reader: self.fn_get_sst_reader.clone(),
            fn_remained: self.fn_remained.clone(),
            fn_key: self.fn_key.clone(),
            fn_value: self.fn_value.clone(),
            fn_next: self.fn_next.clone(),
            fn_gc: self.fn_gc.clone(),
            fn_kind: self.fn_kind.clone(),
            fn_seek: self.fn_seek.clone(),
            fn_get_split_keys: self.fn_get_split_keys.clone(),
            fn_approx_size: self.fn_approx_size.clone(),
        }
    }
}

impl SSTReaderPtr {
    unsafe fn as_mut(&mut self) -> &mut CloudSstReader {
        &mut *(self.inner as *mut CloudSstReader)
    }
}

impl From<RawVoidPtr> for SSTReaderPtr {
    fn from(pre: RawVoidPtr) -> Self {
        Self {
            inner: pre,
            kind: SSTFormatKind::KIND_SST,
        }
    }
}

#[allow(clippy::clone_on_copy)]
impl Clone for SSTReaderPtr {
    fn clone(&self) -> SSTReaderPtr {
        SSTReaderPtr {
            inner: self.inner.clone(),
            kind: self.kind.clone(),
        }
    }
}

#[allow(clippy::clone_on_copy)]
impl Clone for SSTView {
    fn clone(&self) -> SSTView {
        SSTView {
            type_: self.type_.clone(),
            path: self.path.clone(),
        }
    }
}

impl ColumnarReaderPtr {
    unsafe fn as_mut(&mut self) -> &mut CloudColumnarReaders {
        &mut *(self.inner.ptr as *mut CloudColumnarReaders)
    }
}

impl From<RawVoidPtr> for ColumnarReaderPtr {
    fn from(pre: RawVoidPtr) -> Self {
        let inner = RawRustPtr {
            ptr: pre,
            type_: RawRustPtrType::ColumnarReader.into(),
        };
        Self {
            inner,
            error: Default::default(),
            error_type: ColumnarReaderErrorType::OK,
        }
    }
}

impl From<crate::Error> for ColumnarReaderPtr {
    fn from(error: crate::Error) -> Self {
        let inner = RawRustPtr {
            ptr: std::ptr::null_mut() as RawVoidPtr,
            type_: RawRustPtrType::None.into(),
        };
        match error {
            crate::Error::RegionError(err) => Self {
                inner,
                error: build_from_string(err.write_to_bytes().unwrap()),
                error_type: ColumnarReaderErrorType::RegionError,
            },
            crate::Error::KeyIsLocked(lock_info) => Self {
                inner,
                error: build_from_string(lock_info.write_to_bytes().unwrap()),
                error_type: ColumnarReaderErrorType::LockedError,
            },
            crate::Error::PdClientError(pd_error) => Self {
                inner,
                error: build_from_string(pd_error.to_string().as_bytes().to_vec()),
                error_type: ColumnarReaderErrorType::PdClientError,
            },
            crate::Error::Other(err) => Self {
                inner,
                error: build_from_string(err.as_bytes().to_vec()),
                error_type: ColumnarReaderErrorType::Other,
            },
        }
    }
}

// #[allow(clippy::clone_on_copy)]
// impl Clone for ColumnarReaderPtr {
//     fn clone(&self) -> ColumnarReaderPtr {
//         ColumnarReaderPtr {
//             inner: self.inner.clone(),
//             error: self.error.clone(),
//             error_type: self.error_type.clone(),
//         }
//     }
// }

pub unsafe extern "C" fn ffi_make_columnar_reader(
    shard_id: u64,
    shard_ver: u64,
    start_ts: u64,
    tables_range_view: BaseBuffView,
    columns: BaseBuffView, // columns is a serialized TableInfo message
    table_scan: BaseBuffView,
    filter_conditions: BaseBuffView,
    ann_query_info: BaseBuffView,
    fts_query_info: BaseBuffView,
    proxy_ptr: RaftStoreProxyPtr,
) -> ColumnarReaderPtr {
    let cols = columns.to_slice();
    let mut cols_pb = tipb::TableInfo::default();
    cols_pb.merge_from_bytes(cols).unwrap();
    let columns = cols_pb.take_columns();
    let mut table_scan_pb = tipb::Executor::default();
    table_scan_pb
        .merge_from_bytes(table_scan.to_slice())
        .unwrap();
    let filter_conditions_bytes = filter_conditions.to_slice();
    let mut filter_conditions_pb = vec![];
    let mut offset = 0;
    while offset < filter_conditions_bytes.len() {
        let data_len = u32::from_le_bytes(
            filter_conditions_bytes[offset..offset + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        offset += 4;
        let expr =
            parse_from_bytes::<tipb::Expr>(&filter_conditions_bytes[offset..offset + data_len])
                .expect(&format!(
                    "Failed to parse tipb::Expr, offset: {}, len: {}",
                    offset,
                    filter_conditions_bytes.len()
                ));
        offset += data_len;
        filter_conditions_pb.push(expr);
    }

    let parse_table_ranges = |ranges_bytes: &[u8]| -> Vec<tipb::KeyRange> {
        let mut ranges_pb = vec![];
        let mut offset = 0;
        while offset < ranges_bytes.len() {
            let data_len =
                u32::from_le_bytes(ranges_bytes[offset..offset + 4].try_into().unwrap()) as usize;
            offset += 4;
            let range =
                parse_from_bytes::<tipb::KeyRange>(&ranges_bytes[offset..offset + data_len])
                    .expect(&format!(
                        "Failed to parse tipb::KeyRange, offset: {}, len: {}",
                        offset,
                        ranges_bytes.len()
                    ));
            offset += data_len;
            ranges_pb.push(range);
        }
        ranges_pb.sort_by(|a, b| a.get_low().cmp(&b.get_low()));
        ranges_pb
    };

    let mut tables = vec![];
    offset = 0;
    while offset < tables_range_view.to_slice().len() {
        let table_id = i64::from_le_bytes(
            tables_range_view.to_slice()[offset..offset + 8]
                .try_into()
                .unwrap(),
        );
        offset += 8;
        let ranges_data_len = u32::from_le_bytes(
            tables_range_view.to_slice()[offset..offset + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        offset += 4;
        let ranges_bytes = &tables_range_view.to_slice()[offset..offset + ranges_data_len];
        offset += ranges_data_len;
        let ranges_pb = parse_table_ranges(ranges_bytes);
        tables.push(TableCtx {
            table_id,
            ranges: ranges_pb,
        });
    }
    tables.sort_by(|a, b| a.table_id.cmp(&b.table_id));

    let mut ann_query_info_pb = tipb::AnnQueryInfo::default();
    ann_query_info_pb
        .merge_from_bytes(ann_query_info.to_slice())
        .unwrap();

    let mut fts_query_info_pb = tipb::FtsQueryInfo::default();
    fts_query_info_pb
        .merge_from_bytes(fts_query_info.to_slice())
        .unwrap();

    let cloud_helper = &proxy_ptr.as_ref().cloud_helper;
    let master_key = proxy_ptr.as_ref().master_key.clone();
    let reader = cloud_helper.make_columnar_reader(
        shard_id,
        shard_ver,
        start_ts,
        tables,
        &columns,
        table_scan_pb,
        filter_conditions_pb,
        if ann_query_info_pb.get_query_type() == tipb::AnnQueryType::InvalidQueryType {
            None
        } else {
            Some(ann_query_info_pb)
        },
        if fts_query_info_pb.get_query_type() == tipb::FtsQueryType::FtsQueryTypeInvalid {
            None
        } else {
            Some(fts_query_info_pb)
        },
        master_key,
    );

    let ptr = match reader {
        Ok(reader) => Box::into_raw(Box::new(reader)) as RawVoidPtr,
        Err(err) => return err.into(),
    };
    ptr.into()
}

pub unsafe extern "C" fn ffi_read_block(mut reader: ColumnarReaderPtr, limit: u64) -> u64 {
    reader.as_mut().ffi_read_block(limit as usize).unwrap() as u64
}

pub unsafe extern "C" fn ffi_read_handle(mut reader: ColumnarReaderPtr) -> RustStrWithView {
    let buf = reader.as_mut().ffi_read_handle();
    build_from_string(buf)
}

pub unsafe extern "C" fn ffi_read_version(mut reader: ColumnarReaderPtr) -> RustStrWithView {
    let buf = reader.as_mut().ffi_read_version();
    build_from_string(buf)
}

pub unsafe extern "C" fn ffi_read_column(
    mut reader: ColumnarReaderPtr,
    col_id: i64,
) -> RustStrWithView {
    let buf = reader.as_mut().ffi_read_column(col_id);
    build_from_string(buf)
}

pub unsafe extern "C" fn ffi_physical_table_id(mut reader: ColumnarReaderPtr) -> i64 {
    reader.as_mut().ffi_physical_table_id()
}

pub unsafe extern "C" fn ffi_make_sst_reader(
    view: SSTView,
    proxy_ptr: RaftStoreProxyPtr,
) -> SSTReaderPtr {
    let cs_bin = view.path.to_slice();
    let mut cs_pb = kvenginepb::ChangeSet::default();
    cs_pb.merge_from_bytes(cs_bin).unwrap();
    let cloud_helper = &proxy_ptr.as_ref().cloud_helper;
    let master_key = proxy_ptr.as_ref().master_key.clone();
    let kv_engine = proxy_ptr.as_ref().kv_engine();
    let ptr = if view.type_ == ColumnFamilyType::Lock {
        let lock_sst_reader = cloud_helper.make_lock_sst_reader(cs_pb, kv_engine, master_key);
        Box::into_raw(Box::new(lock_sst_reader)) as RawVoidPtr
    } else {
        let sst_reader = cloud_helper.make_sst_reader(cs_pb, kv_engine, master_key);
        Box::into_raw(Box::new(sst_reader)) as RawVoidPtr
    };
    ptr.into()
}

pub unsafe extern "C" fn ffi_sst_reader_remained(
    mut reader: SSTReaderPtr,
    _type_: ColumnFamilyType,
) -> u8 {
    reader.as_mut().ffi_remained()
}

pub unsafe extern "C" fn ffi_sst_reader_key(
    mut reader: SSTReaderPtr,
    _type_: ColumnFamilyType,
) -> BaseBuffView {
    reader.as_mut().ffi_key()
}

pub unsafe extern "C" fn ffi_sst_reader_val(
    mut reader: SSTReaderPtr,
    _type_: ColumnFamilyType,
) -> BaseBuffView {
    reader.as_mut().ffi_val()
}

pub unsafe extern "C" fn ffi_sst_reader_next(mut reader: SSTReaderPtr, _type_: ColumnFamilyType) {
    reader.as_mut().ffi_next()
}

pub unsafe extern "C" fn ffi_gc_sst_reader(reader: SSTReaderPtr, _type_: ColumnFamilyType) {
    drop(Box::from_raw(reader.inner as *mut CloudSstReader))
}

pub unsafe extern "C" fn ffi_sst_reader_format_kind(
    _reader: SSTReaderPtr,
    _: ColumnFamilyType,
) -> SSTFormatKind {
    // Only support KIND_SST
    SSTFormatKind::KIND_SST
}

pub unsafe extern "C" fn ffi_sst_reader_seek(
    mut reader: SSTReaderPtr,
    type_: ColumnFamilyType,
    seek_type: EngineIteratorSeekType,
    key: BaseBuffView,
) {
    reader.as_mut().ffi_seek(seek_type, key.to_slice());
}

pub unsafe extern "C" fn ffi_approx_size(mut reader: SSTReaderPtr, type_: ColumnFamilyType) -> u64 {
    match reader.kind {
        SSTFormatKind::KIND_SST => {
            if type_ == ColumnFamilyType::Write {
                reader.as_mut().ffi_approx_size(WRITE_CF)
            } else {
                reader.as_mut().ffi_approx_size(LOCK_CF)
            }
        }
        SSTFormatKind::KIND_TABLET => unreachable!(),
    }
}

// It will generate `splits_count-1` keys to make `splits_count` parts.
pub unsafe extern "C" fn ffi_get_split_keys(
    mut reader: SSTReaderPtr,
    splits_count: u64,
) -> RustStrWithViewVec {
    match reader.kind {
        SSTFormatKind::KIND_SST => {
            let split_keys = reader.as_mut().ffi_get_split_keys(splits_count);
            build_from_vec_string(split_keys)
        }
        SSTFormatKind::KIND_TABLET => unreachable!(),
    }
}

pub struct SSTFileReader<'a> {
    iter: RefCell<Option<RocksSstIterator<'a>>>,
    remained: RefCell<bool>,
    inner: RocksSstReader,
}

impl<'a> SSTFileReader<'a> {
    fn ffi_get_cf_file_reader(path: &str, key_manager: Option<Arc<DataKeyManager>>) -> RawVoidPtr {
        let env = get_env(key_manager, None).unwrap();
        let sst_reader_res = RocksSstReader::open_with_env(path, Some(env));
        if let Err(ref e) = sst_reader_res {
            tikv_util::error!("Can not open sst file {:?}", e);
        }
        let sst_reader = sst_reader_res.unwrap();
        sst_reader.verify_checksum().unwrap();
        if let Err(e) = sst_reader.verify_checksum() {
            tikv_util::error!("verify_checksum sst file error {:?}", e);
            panic!("verify_checksum sst file error {:?}", e);
        }
        let b = Box::new(SSTFileReader {
            iter: RefCell::new(None),
            remained: RefCell::new(false),
            inner: sst_reader,
        });
        // Can't call `create_iter` due to self-referencing.
        Box::into_raw(b) as *mut _
    }

    pub fn create_iter(&'a self) {
        let _ = self.iter.borrow_mut().insert(
            self.inner
                .iter(IterOptions::default())
                .expect("fail gen iter"),
        );
        *self.remained.borrow_mut() = self
            .iter
            .borrow_mut()
            .as_mut()
            .expect("fail get iter")
            .seek_to_first()
            .unwrap();
    }

    pub fn ffi_remained(&'a self) -> u8 {
        if self.iter.borrow().is_none() {
            self.create_iter();
        }
        *self.remained.borrow() as u8
    }

    pub fn ffi_key(&'a self) -> BaseBuffView {
        if self.iter.borrow().is_none() {
            self.create_iter();
        }
        let b = self.iter.borrow();
        let iter = b.as_ref().unwrap();
        let ori_key = keys::origin_key(iter.key());
        ori_key.into()
    }

    pub fn ffi_val(&'a self) -> BaseBuffView {
        if self.iter.borrow().is_none() {
            self.create_iter();
        }
        let b = self.iter.borrow();
        let iter = b.as_ref().unwrap();
        let val = iter.value();
        val.into()
    }

    pub fn ffi_next(&'a mut self) {
        if self.iter.borrow().is_none() {
            self.create_iter();
        }
        let mut b = self.iter.borrow_mut();
        let iter = b.as_mut().unwrap();
        *self.remained.borrow_mut() = iter.next().unwrap();
    }
}
