// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use kvengine::{
    BuiltCseSst, CseSstKind, LegacyIngestFileBuildOptions, LegacyIngestTableStream,
    build_legacy_ingest_files, table::DataBound,
};
use kvproto::import_sstpb::SstMeta;
use rfstore::store::legacy_sst_converter::LegacyEntryConverter;
use sst_importer::SstImporter;

/// Local legacy SSTs after download, range cropping, and key rewriting.
pub struct RewrittenLegacySsts {
    /// Rewritten Write CF SSTs. The converter accepts these in any order.
    pub write_ssts: Vec<SstMeta>,
    /// Rewritten Default CF SSTs. The converter accepts these in any order.
    pub default_ssts: Vec<SstMeta>,
}

/// Validated, execution-local ownership of a rewritten Legacy SST converter.
///
/// Empty input is represented without constructing a converter. Non-empty
/// input keeps the converter on the caller's stack so a pull-based table stream
/// can borrow it temporarily and [`Self::into_result`] can consume it after EOF
/// to surface the converter's sticky result.
pub(super) struct RewrittenLegacyEntries {
    entries: Option<LegacyEntryConverter>,
    stream_opened: bool,
}

impl RewrittenLegacyEntries {
    /// Validates the CF combination and creates the converter when needed.
    pub(super) fn new(
        importer: Arc<SstImporter>,
        source: RewrittenLegacySsts,
    ) -> rfstore::Result<Self> {
        if source.write_ssts.is_empty() {
            if source.default_ssts.is_empty() {
                return Ok(Self {
                    entries: None,
                    stream_opened: false,
                });
            }
            return Err(rfstore::Error::Other(tikv_util::box_err!(
                "rewritten legacy source has Default SSTs but no Write SSTs"
            )));
        }

        Ok(Self {
            entries: Some(LegacyEntryConverter::new(
                importer,
                source.write_ssts,
                source.default_ssts,
            )),
            stream_opened: false,
        })
    }

    /// Borrows the converter as a pull-based regular-table stream.
    ///
    /// One owner can open this stream exactly once. Dropping the returned stream
    /// releases the borrow so the owner can be consumed by [`Self::into_result`].
    pub(super) fn table_stream<'a>(
        &'a mut self,
        options: &LegacyIngestFileBuildOptions,
    ) -> rfstore::Result<Option<LegacyIngestTableStream<'a>>> {
        if self.stream_opened {
            return Err(rfstore::Error::Other(tikv_util::box_err!(
                "rewritten legacy table stream has already been opened"
            )));
        }
        self.stream_opened = true;
        Ok(self
            .entries
            .as_mut()
            .map(|entries| LegacyIngestTableStream::new(entries, options)))
    }

    fn entries_mut(&mut self) -> Option<&mut LegacyEntryConverter> {
        self.entries.as_mut()
    }

    /// Consumes the owner and returns the converter's sticky result.
    pub(super) fn into_result(self) -> rfstore::Result<()> {
        match self.entries {
            Some(entries) => entries.into_result(),
            None => Ok(()),
        }
    }
}

/// Builds CSE SSTs from local legacy SSTs that have already been rewritten.
///
/// This is a data-format boundary only. The caller owns file IDs, output kind
/// selection, and publication. Each completed CSE SST is emitted before the
/// next one is built. An empty source emits nothing; Default SSTs without any
/// Write SST are rejected as malformed input.
pub fn build_cse_ssts_from_rewritten_legacy<AllocateFileId, SelectFileKind, EmitFile>(
    importer: Arc<SstImporter>,
    source: RewrittenLegacySsts,
    options: &LegacyIngestFileBuildOptions,
    allocate_file_id: AllocateFileId,
    select_file_kind: SelectFileKind,
    emit_file: EmitFile,
) -> rfstore::Result<()>
where
    AllocateFileId: FnMut() -> kvengine::Result<u64>,
    SelectFileKind: FnMut(DataBound<'_>) -> CseSstKind,
    EmitFile: FnMut(BuiltCseSst) -> kvengine::Result<()>,
{
    let mut input = RewrittenLegacyEntries::new(importer, source)?;
    let build_result = match input.entries_mut() {
        Some(entries) => build_legacy_ingest_files(
            entries,
            options,
            allocate_file_id,
            select_file_kind,
            emit_file,
        ),
        None => Ok(()),
    };
    let conversion_result = input.into_result();

    build_result?;
    conversion_result
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvengine::{
        EncryptionState, UserMeta, WRITE_CF_BOTTOM_LEVEL,
        table::{
            self, ChecksumType,
            file::InMemFile,
            sstable::{BlockCache, SsTable},
        },
    };

    use super::*;
    use crate::classic_restore::fixture::{ExpectedRow, LegacySstFixture};

    fn build_options() -> LegacyIngestFileBuildOptions {
        LegacyIngestFileBuildOptions::new(4 * 1024, 0, 1, ChecksumType::Crc32c, None)
    }

    #[test]
    fn test_builds_readable_cse_ssts_from_rewritten_legacy_files() {
        let fixture = LegacySstFixture::new();
        let (source, expected_rows) = fixture.rewritten_ssts();
        let expected_ids = vec![9001, 9002, 9003, 9004];
        let mut file_ids = expected_ids.iter().copied();
        let mut outputs = Vec::new();

        build_cse_ssts_from_rewritten_legacy(
            fixture.importer.clone(),
            source,
            &build_options(),
            || Ok(file_ids.next().unwrap()),
            |_| CseSstKind::Table {
                level: WRITE_CF_BOTTOM_LEVEL,
            },
            |file| {
                outputs.push(file);
                Ok(())
            },
        )
        .unwrap();

        assert!(file_ids.next().is_none());
        assert_eq!(outputs.len(), expected_rows.len());
        assert_eq!(
            outputs.iter().map(|file| file.id).collect::<Vec<_>>(),
            expected_ids
        );

        let mut actual_rows = Vec::new();
        for (file, expected_row) in outputs.iter().zip(&expected_rows) {
            assert_eq!(file.smallest.as_slice(), expected_row.key.as_slice());
            assert_eq!(file.biggest.as_slice(), expected_row.key.as_slice());
            assert!(file.meta_offset > 0);
            assert_eq!(
                file.kind,
                CseSstKind::Table {
                    level: WRITE_CF_BOTTOM_LEVEL,
                }
            );

            let table = SsTable::new(
                Arc::new(InMemFile::new(file.id, file.data.clone())),
                BlockCache::None,
                EncryptionState::Disabled,
            )
            .unwrap();
            assert_eq!(table.id(), file.id);
            let mut iter = table.new_iterator(false, false);
            table::Iterator::rewind(&mut *iter);
            assert!(table::Iterator::valid(&*iter));
            let value = table::Iterator::value(&*iter);
            let user_meta = UserMeta::from_slice(value.user_meta());
            actual_rows.push(ExpectedRow {
                key: table::Iterator::key(&*iter).to_vec(),
                value: value.get_value().to_vec(),
                version: value.version,
                start_ts: user_meta.start_ts,
                commit_ts: user_meta.commit_ts,
            });
            table::Iterator::next(&mut *iter);
            assert!(!table::Iterator::valid(&*iter));
        }

        assert_eq!(actual_rows, expected_rows);
    }

    #[test]
    fn test_empty_rewritten_legacy_files_emit_nothing() {
        let fixture = LegacySstFixture::new();

        build_cse_ssts_from_rewritten_legacy(
            fixture.importer.clone(),
            RewrittenLegacySsts {
                write_ssts: Vec::new(),
                default_ssts: Vec::new(),
            },
            &build_options(),
            || -> kvengine::Result<u64> { panic!("empty input allocated a file ID") },
            |_| -> CseSstKind { panic!("empty input selected an output kind") },
            |_| -> kvengine::Result<()> { panic!("empty input emitted a file") },
        )
        .unwrap();
    }

    #[test]
    fn test_rejects_default_ssts_without_write_ssts() {
        let fixture = LegacySstFixture::new();

        let error = build_cse_ssts_from_rewritten_legacy(
            fixture.importer.clone(),
            RewrittenLegacySsts {
                write_ssts: Vec::new(),
                default_ssts: vec![SstMeta::default()],
            },
            &build_options(),
            || -> kvengine::Result<u64> { panic!("invalid input allocated a file ID") },
            |_| -> CseSstKind { panic!("invalid input selected an output kind") },
            |_| -> kvengine::Result<()> { panic!("invalid input emitted a file") },
        )
        .unwrap_err();

        assert!(error.to_string().contains("Default SSTs but no Write SSTs"));
    }

    #[test]
    fn test_reports_converter_sticky_error_after_partial_output() {
        let fixture = LegacySstFixture::new();
        let source = fixture.ssts_with_missing_default();
        let mut allocated = 0;
        let mut emitted = 0;

        let error = build_cse_ssts_from_rewritten_legacy(
            fixture.importer.clone(),
            source,
            &build_options(),
            || {
                allocated += 1;
                Ok(9000 + allocated)
            },
            |_| CseSstKind::Table {
                level: WRITE_CF_BOTTOM_LEVEL,
            },
            |_| {
                emitted += 1;
                Ok(())
            },
        )
        .unwrap_err();

        assert!(error.to_string().contains("default not found for key"));
        assert_eq!(allocated, 1);
        assert_eq!(emitted, 1);
    }

    #[test]
    fn test_emit_error_precedes_converter_sticky_error() {
        let fixture = LegacySstFixture::new();
        let mut emitted = 0;

        let error = build_cse_ssts_from_rewritten_legacy(
            fixture.importer.clone(),
            fixture.ssts_with_missing_default(),
            &build_options(),
            || Ok(9001),
            |_| CseSstKind::Table {
                level: WRITE_CF_BOTTOM_LEVEL,
            },
            |_| {
                emitted += 1;
                Err(kvengine::Error::IngestFiles(
                    "injected emit failure".to_owned(),
                ))
            },
        )
        .unwrap_err();

        assert_eq!(emitted, 1);
        assert!(error.to_string().contains("injected emit failure"));
        assert!(!error.to_string().contains("default not found for key"));
    }

    #[test]
    fn test_entry_owner_opens_pull_stream_once() {
        let fixture = LegacySstFixture::new();
        let (source, _) = fixture.rewritten_ssts();
        let options = build_options();
        let mut entries =
            RewrittenLegacyEntries::new(fixture.importer.clone(), source).unwrap();
        {
            let _stream = entries.table_stream(&options).unwrap().unwrap();
        }
        match entries.table_stream(&options) {
            Err(error) => assert!(error.to_string().contains("already been opened")),
            Ok(_) => panic!("opening the same pull stream twice unexpectedly succeeded"),
        }
        entries.into_result().unwrap();

        let mut empty = RewrittenLegacyEntries::new(
            fixture.importer.clone(),
            RewrittenLegacySsts {
                write_ssts: Vec::new(),
                default_ssts: Vec::new(),
            },
        )
        .unwrap();
        assert!(empty.table_stream(&options).unwrap().is_none());
        match empty.table_stream(&options) {
            Err(error) => assert!(error.to_string().contains("already been opened")),
            Ok(_) => panic!("opening the same empty pull stream twice unexpectedly succeeded"),
        }
        empty.into_result().unwrap();
    }

    #[test]
    fn test_entry_owner_reports_sticky_error_after_pull_stream_eof() {
        let fixture = LegacySstFixture::new();
        let mut entries = RewrittenLegacyEntries::new(
            fixture.importer.clone(),
            fixture.ssts_with_missing_default(),
        )
        .unwrap();
        let mut outputs = Vec::new();
        {
            let mut stream = entries
                .table_stream(&build_options())
                .unwrap()
                .unwrap();
            let mut file_id = 9100;
            while stream.has_next() {
                outputs.push(stream.build_next(file_id).unwrap());
                file_id += 1;
            }
        }

        assert_eq!(outputs.len(), 1);
        let error = entries.into_result().unwrap_err();
        assert!(error.to_string().contains("default not found for key"));
    }
}
