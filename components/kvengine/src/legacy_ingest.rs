// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use bytes::{BufMut, Bytes};
use cloud_encryption::EncryptionKey;

use crate::{
    Error, NUM_CFS, Result,
    table::{
        self, ChecksumType, DataBound, InnerKey, SnapVersion, ZSTD_COMPRESSION,
        sstable::MAGIC_NUMBER,
    },
};

/// Explicit format inputs for building CSE SSTs from a legacy restore entry
/// stream.
pub struct LegacyIngestFileBuildOptions {
    block_size: usize,
    max_table_size: usize,
    compression_level: i32,
    checksum_type: ChecksumType,
    encryption_key: Option<EncryptionKey>,
}

impl LegacyIngestFileBuildOptions {
    /// Creates build options without reading a live [`crate::Engine`].
    pub fn new(
        block_size: usize,
        max_table_size: usize,
        compression_level: i32,
        checksum_type: ChecksumType,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self {
            block_size,
            max_table_size,
            compression_level,
            checksum_type,
            encryption_key,
        }
    }
}

/// Physical CSE file layout selected by the caller for one completed SST range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CseSstKind {
    /// A WRITE_CF-only L0 file with the supplied shard snapshot version.
    L0 { snap_version: SnapVersion },
    /// A regular WRITE_CF SST installed at the supplied L1+ level.
    Table { level: u32 },
}

/// One completed CSE file emitted by [`build_legacy_ingest_files`].
pub struct BuiltCseSst {
    /// Target-cluster file identity used to encode and publish this file.
    pub id: u64,
    /// Complete physical file bytes, including the L0 footer when applicable.
    pub data: Bytes,
    /// Inclusive smallest inner key in this file.
    pub smallest: Vec<u8>,
    /// Inclusive biggest inner key in this file.
    pub biggest: Vec<u8>,
    /// SST metadata offset used by regular table descriptors.
    pub meta_offset: u32,
    /// Maximum value version encoded in this file.
    pub max_ts: u64,
    /// Physical layout and target level selected for this file.
    pub kind: CseSstKind,
}

/// One completed regular CSE SST produced by [`LegacyIngestTableStream`].
///
/// `data` contains only the regular table. In particular, it does not contain
/// an L0 footer and does not imply an ingest level. The caller owns publication
/// and any target-layout decision made after the table range is known.
pub struct BuiltRegularCseSst {
    /// Target-cluster file identity used to encode this table.
    pub id: u64,
    /// Complete regular-table bytes without an L0 footer.
    pub data: Vec<u8>,
    /// Inclusive smallest inner key in this table.
    pub smallest: Vec<u8>,
    /// Inclusive biggest inner key in this table.
    pub biggest: Vec<u8>,
    /// SST metadata offset used by regular table descriptors.
    pub meta_offset: u32,
    /// Maximum value version encoded in this table.
    pub max_ts: u64,
}

/// Pull-based builder for regular CSE SSTs from one legacy restore entry
/// stream.
///
/// Construction rewinds `entries` exactly once. Call [`Self::has_next`] before
/// allocating a file ID, then pass that ID to [`Self::build_next`] to build one
/// complete regular table. The stream retains the source position between
/// calls, allowing callers to publish each table before building the next one.
pub struct LegacyIngestTableStream<'a> {
    entries: &'a mut dyn table::Iterator,
    builder: table::sstable::Builder,
    max_table_size: usize,
    #[cfg(debug_assertions)]
    prev_file_biggest: Option<Vec<u8>>,
}

impl<'a> LegacyIngestTableStream<'a> {
    /// Creates a regular-table stream and rewinds `entries` exactly once.
    pub fn new(
        entries: &'a mut dyn table::Iterator,
        options: &LegacyIngestFileBuildOptions,
    ) -> Self {
        let builder = table::sstable::Builder::new(
            0,
            options.block_size,
            ZSTD_COMPRESSION,
            options.compression_level,
            options.checksum_type,
            options.encryption_key.clone(),
        );
        entries.rewind();
        Self {
            entries,
            builder,
            max_table_size: options.max_table_size,
            #[cfg(debug_assertions)]
            prev_file_biggest: None,
        }
    }

    /// Returns whether at least one source entry remains to be built.
    pub fn has_next(&self) -> bool {
        self.entries.valid()
    }

    /// Builds exactly one regular CSE SST using `file_id`.
    ///
    /// The caller must check [`Self::has_next`] before allocating and supplying
    /// `file_id`. Calling this method at EOF is rejected without modifying the
    /// stream.
    pub fn build_next(&mut self, file_id: u64) -> Result<BuiltRegularCseSst> {
        if !self.has_next() {
            return Err(Error::IngestFiles(
                "cannot build a legacy ingest table at EOF".to_owned(),
            ));
        }

        self.builder.reset(file_id);
        loop {
            self.builder
                .add(self.entries.key(), &self.entries.value(), None)?;
            self.entries.next();
            // A size cut is safe because the legacy restore source contains one
            // visible version per key. File-level GC compaction relies on one key
            // not spanning two same-level output files.
            if self.builder.estimated_size() > self.max_table_size || !self.entries.valid() {
                info!("builder estimated_size {}", self.builder.estimated_size());
                let mut data = Vec::with_capacity(self.builder.estimated_size());
                let result = self.builder.finish(0, &mut data)?;
                #[cfg(debug_assertions)]
                {
                    debug_assert!(
                        self.prev_file_biggest.as_deref() != Some(result.smallest.as_slice()),
                        "a user key's versions must not span two output SSTs"
                    );
                    self.prev_file_biggest = Some(result.biggest.clone());
                }
                return Ok(BuiltRegularCseSst {
                    id: file_id,
                    data,
                    smallest: result.smallest,
                    biggest: result.biggest,
                    meta_offset: result.meta_offset,
                    max_ts: result.max_ts,
                });
            }
        }
    }
}

fn finish_file_kind(file: BuiltRegularCseSst, kind: CseSstKind) -> BuiltCseSst {
    let BuiltRegularCseSst {
        id,
        mut data,
        smallest,
        biggest,
        meta_offset,
        max_ts,
    } = file;
    if let CseSstKind::L0 { snap_version } = kind {
        let mut offsets = vec![data.len() as u32; NUM_CFS];
        offsets[0] = 0;
        for offset in offsets {
            data.put_u32_le(offset);
        }
        data.put_u64_le(snap_version.into_inner());
        data.put_u32_le(NUM_CFS as u32);
        data.put_u32_le(MAGIC_NUMBER);
    }
    BuiltCseSst {
        id,
        data: data.into(),
        smallest,
        biggest,
        meta_offset,
        max_ts,
        kind,
    }
}

/// Builds CSE files from a sorted, single-version legacy restore entry stream.
///
/// File identity, target layout, and output ownership are supplied by callbacks
/// so this format boundary does not depend on a live CSE engine or a particular
/// DFS publisher. Each completed file is emitted before the next file is built.
pub fn build_legacy_ingest_files<AllocateFileId, SelectFileKind, EmitFile>(
    entries: &mut dyn table::Iterator,
    options: &LegacyIngestFileBuildOptions,
    mut allocate_file_id: AllocateFileId,
    mut select_file_kind: SelectFileKind,
    mut emit_file: EmitFile,
) -> Result<()>
where
    AllocateFileId: FnMut() -> Result<u64>,
    SelectFileKind: FnMut(DataBound<'_>) -> CseSstKind,
    EmitFile: FnMut(BuiltCseSst) -> Result<()>,
{
    let mut stream = LegacyIngestTableStream::new(entries, options);
    while stream.has_next() {
        let id = allocate_file_id()?;
        let file = stream.build_next(id)?;
        let kind = select_file_kind(DataBound::new(
            InnerKey::from_inner_buf(&file.smallest),
            InnerKey::from_inner_buf(&file.biggest),
            true,
        ));
        emit_file(finish_file_kind(file, kind))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::{
        EncryptionState, WRITE_CF,
        table::{
            Value,
            file::InMemFile,
            sstable::{BlockCache, L0Table, SsTable},
        },
    };

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        Rewind,
        Allocate(u64),
        Next(Vec<u8>),
        Select { smallest: Vec<u8>, biggest: Vec<u8> },
        Emit(u64),
    }

    struct TestIterator {
        entries: Vec<(Vec<u8>, Vec<u8>, u64)>,
        index: usize,
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl TestIterator {
        fn new(entries: &[(&[u8], &[u8], u64)], events: Arc<Mutex<Vec<Event>>>) -> Self {
            Self {
                entries: entries
                    .iter()
                    .map(|(key, value, version)| (key.to_vec(), value.to_vec(), *version))
                    .collect(),
                index: 0,
                events,
            }
        }
    }

    impl table::Iterator for TestIterator {
        fn next(&mut self) {
            self.events
                .lock()
                .unwrap()
                .push(Event::Next(self.entries[self.index].0.clone()));
            self.index += 1;
        }

        fn next_version(&mut self) -> bool {
            unreachable!()
        }

        fn rewind(&mut self) {
            self.events.lock().unwrap().push(Event::Rewind);
            self.index = 0;
        }

        fn seek(&mut self, _: InnerKey<'_>) {
            unreachable!()
        }

        fn key(&self) -> InnerKey<'_> {
            InnerKey::from_inner_buf(&self.entries[self.index].0)
        }

        fn value(&self) -> Value {
            Value::new_with_version(&self.entries[self.index].1, self.entries[self.index].2)
        }

        fn valid(&self) -> bool {
            self.index < self.entries.len()
        }
    }

    fn build_options(max_table_size: usize) -> LegacyIngestFileBuildOptions {
        LegacyIngestFileBuildOptions::new(4 * 1024, max_table_size, 1, ChecksumType::Crc32c, None)
    }

    fn collect_table_rows(table: &SsTable) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
        let mut iter = table.new_iterator(false, false);
        table::Iterator::rewind(&mut *iter);
        let mut rows = Vec::new();
        while table::Iterator::valid(&*iter) {
            let value = table::Iterator::value(&*iter);
            rows.push((
                table::Iterator::key(&*iter).to_vec(),
                value.get_value().to_vec(),
                value.version,
            ));
            table::Iterator::next(&mut *iter);
        }
        rows
    }

    fn read_table_rows(id: u64, data: Bytes) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
        let table = SsTable::new(
            Arc::new(InMemFile::new(id, data)),
            BlockCache::None,
            EncryptionState::Disabled,
        )
        .unwrap();
        collect_table_rows(&table)
    }

    fn read_built_rows(file: &BuiltCseSst) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
        match file.kind {
            CseSstKind::L0 { .. } => {
                let l0 = L0Table::new(
                    Arc::new(InMemFile::new(file.id, file.data.clone())),
                    BlockCache::None,
                    false,
                    EncryptionState::Disabled,
                )
                .unwrap()
                .unwrap();
                collect_table_rows(l0.get_cf(WRITE_CF).as_ref().unwrap())
            }
            CseSstKind::Table { .. } => read_table_rows(file.id, file.data.clone()),
        }
    }

    #[test]
    fn test_regular_stream_matches_table_wrapper_layout_and_contents() {
        let entries = [
            (b"key-1".as_slice(), b"value-1".as_slice(), 90),
            (b"key-2".as_slice(), b"value-2".as_slice(), 20),
            (b"key-3".as_slice(), b"value-3".as_slice(), 60),
        ];
        let file_ids = [101, 102, 103];
        let options = build_options(0);

        let stream_events = Arc::new(Mutex::new(Vec::new()));
        let mut stream_iter = TestIterator::new(&entries, stream_events.clone());
        let mut regular_files = Vec::new();
        {
            let mut stream = LegacyIngestTableStream::new(&mut stream_iter, &options);
            for file_id in file_ids.iter().copied() {
                assert!(stream.has_next());
                regular_files.push(stream.build_next(file_id).unwrap());
            }
            assert!(!stream.has_next());
        }

        let wrapper_events = Arc::new(Mutex::new(Vec::new()));
        let mut wrapper_iter = TestIterator::new(&entries, wrapper_events.clone());
        let mut next_file_id = file_ids.iter().copied();
        let mut wrapped_files = Vec::new();
        build_legacy_ingest_files(
            &mut wrapper_iter,
            &options,
            || Ok(next_file_id.next().unwrap()),
            |_| CseSstKind::Table { level: 3 },
            |file| {
                wrapped_files.push(file);
                Ok(())
            },
        )
        .unwrap();

        assert!(next_file_id.next().is_none());
        assert_eq!(regular_files.len(), wrapped_files.len());
        for (regular, wrapped) in regular_files.iter().zip(&wrapped_files) {
            assert_eq!(regular.id, wrapped.id);
            assert_eq!(regular.smallest, wrapped.smallest);
            assert_eq!(regular.biggest, wrapped.biggest);
            assert_eq!(regular.meta_offset, wrapped.meta_offset);
            assert_eq!(regular.max_ts, wrapped.max_ts);
            assert_eq!(
                wrapped.max_ts,
                read_built_rows(wrapped)
                    .iter()
                    .map(|(_, _, version)| *version)
                    .max()
                    .unwrap()
            );
            assert_eq!(wrapped.kind, CseSstKind::Table { level: 3 });
            // BinaryFuse8 chooses a randomized seed during each independent
            // build, so physical bytes are not a valid cross-build golden.
            assert_eq!(
                read_table_rows(regular.id, Bytes::from(regular.data.clone())),
                read_table_rows(wrapped.id, wrapped.data.clone())
            );
        }
        assert_eq!(
            wrapped_files
                .iter()
                .map(|file| file.max_ts)
                .collect::<Vec<_>>(),
            [90, 20, 60]
        );
        assert_eq!(
            *stream_events.lock().unwrap(),
            [
                Event::Rewind,
                Event::Next(b"key-1".to_vec()),
                Event::Next(b"key-2".to_vec()),
                Event::Next(b"key-3".to_vec()),
            ]
        );
        assert_eq!(
            *wrapper_events.lock().unwrap(),
            [
                Event::Rewind,
                Event::Next(b"key-1".to_vec()),
                Event::Next(b"key-2".to_vec()),
                Event::Next(b"key-3".to_vec()),
            ]
        );
    }

    #[test]
    fn test_wrapper_preserves_callback_order_and_l0_footer() {
        let input = [
            (b"key-1".as_slice(), b"value-1".as_slice(), 42),
            (b"key-2".as_slice(), b"value-2".as_slice(), 42),
        ];
        let options = build_options(0);
        let baseline_events = Arc::new(Mutex::new(Vec::new()));
        let mut baseline_entries = TestIterator::new(&input, baseline_events);
        let (l0_regular_data, table_regular_data, finished_files) = {
            let mut stream = LegacyIngestTableStream::new(&mut baseline_entries, &options);
            let l0_regular = stream.build_next(201).unwrap();
            let l0_regular_data = l0_regular.data.clone();
            let l0 = finish_file_kind(
                l0_regular,
                CseSstKind::L0 {
                    snap_version: SnapVersion::from(77),
                },
            );
            let table_regular = stream.build_next(202).unwrap();
            let table_regular_data = table_regular.data.clone();
            let table = finish_file_kind(table_regular, CseSstKind::Table { level: 2 });
            (l0_regular_data, table_regular_data, vec![l0, table])
        };

        let events = Arc::new(Mutex::new(Vec::new()));
        let mut entries = TestIterator::new(&input, events.clone());
        let file_ids = [201, 202];
        let mut ids = file_ids.iter().copied();
        let mut selected = 0;
        let mut outputs = Vec::new();

        let allocate_events = events.clone();
        let select_events = events.clone();
        let emit_events = events.clone();
        build_legacy_ingest_files(
            &mut entries,
            &options,
            || {
                let id = ids.next().unwrap();
                allocate_events.lock().unwrap().push(Event::Allocate(id));
                Ok(id)
            },
            |bound| {
                select_events.lock().unwrap().push(Event::Select {
                    smallest: bound.lower_bound.to_vec(),
                    biggest: bound.upper_bound.to_vec(),
                });
                selected += 1;
                if selected == 1 {
                    CseSstKind::L0 {
                        snap_version: SnapVersion::from(77),
                    }
                } else {
                    CseSstKind::Table { level: 2 }
                }
            },
            |file| {
                emit_events.lock().unwrap().push(Event::Emit(file.id));
                outputs.push(file);
                Ok(())
            },
        )
        .unwrap();

        assert!(ids.next().is_none());
        assert_eq!(selected, 2);
        assert_eq!(outputs.len(), 2);
        assert!(matches!(
            outputs[0].kind,
            CseSstKind::L0 { snap_version } if snap_version == SnapVersion::from(77)
        ));
        assert_eq!(outputs[1].kind, CseSstKind::Table { level: 2 });
        assert_eq!(
            *events.lock().unwrap(),
            [
                Event::Rewind,
                Event::Allocate(201),
                Event::Next(b"key-1".to_vec()),
                Event::Select {
                    smallest: b"key-1".to_vec(),
                    biggest: b"key-1".to_vec(),
                },
                Event::Emit(201),
                Event::Allocate(202),
                Event::Next(b"key-2".to_vec()),
                Event::Select {
                    smallest: b"key-2".to_vec(),
                    biggest: b"key-2".to_vec(),
                },
                Event::Emit(202),
            ]
        );

        let footer_size = NUM_CFS * std::mem::size_of::<u32>()
            + std::mem::size_of::<u64>()
            + std::mem::size_of::<u32>()
            + std::mem::size_of::<u32>();
        let regular_table_size = l0_regular_data.len();
        assert_eq!(
            finished_files[0].data.len(),
            regular_table_size + footer_size
        );
        assert_eq!(
            &finished_files[0].data[..regular_table_size],
            l0_regular_data.as_slice()
        );
        let mut expected_footer = Vec::new();
        let mut offsets = vec![regular_table_size as u32; NUM_CFS];
        offsets[0] = 0;
        for offset in offsets {
            expected_footer.put_u32_le(offset);
        }
        expected_footer.put_u64_le(77);
        expected_footer.put_u32_le(NUM_CFS as u32);
        expected_footer.put_u32_le(MAGIC_NUMBER);
        assert_eq!(
            &finished_files[0].data[regular_table_size..],
            expected_footer.as_slice()
        );
        assert_eq!(
            finished_files[1].data.as_ref(),
            table_regular_data.as_slice()
        );
        for (output, finished) in outputs.iter().zip(&finished_files) {
            assert_eq!(output.id, finished.id);
            assert_eq!(output.smallest, finished.smallest);
            assert_eq!(output.biggest, finished.biggest);
            assert_eq!(output.meta_offset, finished.meta_offset);
            assert_eq!(output.max_ts, finished.max_ts);
            assert_eq!(read_built_rows(output), read_built_rows(finished));
        }
    }

    #[test]
    fn test_empty_stream_rewinds_once_without_allocating_or_emitting() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut entries = TestIterator::new(&[], events.clone());
        let mut allocations = 0;
        let mut selections = 0;
        let mut emissions = 0;

        build_legacy_ingest_files(
            &mut entries,
            &build_options(0),
            || {
                allocations += 1;
                Ok(1)
            },
            |_| {
                selections += 1;
                CseSstKind::Table { level: 1 }
            },
            |_| {
                emissions += 1;
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(allocations, 0);
        assert_eq!(selections, 0);
        assert_eq!(emissions, 0);
        assert_eq!(*events.lock().unwrap(), [Event::Rewind]);
    }

    #[test]
    fn test_build_next_rejects_eof_without_advancing_stream() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut entries = TestIterator::new(
            &[(b"key".as_slice(), b"value".as_slice(), 42)],
            events.clone(),
        );
        let mut stream = LegacyIngestTableStream::new(&mut entries, &build_options(0));
        stream.build_next(301).unwrap();
        assert!(!stream.has_next());
        let event_count_at_eof = events.lock().unwrap().len();

        match stream.build_next(302) {
            Err(Error::IngestFiles(message)) => {
                assert_eq!(message, "cannot build a legacy ingest table at EOF");
            }
            Err(err) => panic!("unexpected EOF error: {:?}", err),
            Ok(_) => panic!("building at EOF unexpectedly succeeded"),
        }

        assert!(!stream.has_next());
        assert_eq!(events.lock().unwrap().len(), event_count_at_eof);
    }
}
