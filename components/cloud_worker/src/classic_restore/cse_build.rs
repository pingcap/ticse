// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use kvengine::{LegacyIngestFileBuildOptions, LegacyIngestTableStream};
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
    /// One owner can open this stream exactly once. Dropping the returned
    /// stream releases the borrow so the owner can be consumed by
    /// [`Self::into_result`].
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

    /// Consumes the owner and returns the converter's sticky result.
    pub(super) fn into_result(self) -> rfstore::Result<()> {
        match self.entries {
            Some(entries) => entries.into_result(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use kvengine::table::ChecksumType;

    use super::*;
    use crate::classic_restore::fixture::{LegacySstFixture, read_regular_cse_rows};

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

        let mut entries = RewrittenLegacyEntries::new(fixture.importer.clone(), source).unwrap();
        {
            let mut stream = entries.table_stream(&build_options()).unwrap().unwrap();
            while stream.has_next() {
                outputs.push(stream.build_next(file_ids.next().unwrap()).unwrap());
            }
        }
        entries.into_result().unwrap();

        assert!(file_ids.next().is_none());
        assert_eq!(outputs.len(), expected_rows.len());
        assert_eq!(
            outputs.iter().map(|file| file.id).collect::<Vec<_>>(),
            expected_ids
        );

        for (file, expected_row) in outputs.iter().zip(&expected_rows) {
            assert_eq!(file.smallest, expected_row.key);
            assert_eq!(file.biggest, expected_row.key);
            assert!(file.meta_offset > 0);
        }
        let files = outputs
            .into_iter()
            .map(|file| (file.id, file.data.into()))
            .collect::<Vec<_>>();
        assert_eq!(read_regular_cse_rows(&files), expected_rows);
    }

    #[test]
    fn test_rejects_default_ssts_without_write_ssts() {
        let fixture = LegacySstFixture::new();
        let error = RewrittenLegacyEntries::new(
            fixture.importer.clone(),
            RewrittenLegacySsts {
                write_ssts: Vec::new(),
                default_ssts: vec![SstMeta::default()],
            },
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains("Default SSTs but no Write SSTs"));
    }

    #[test]
    fn test_entry_owner_opens_pull_stream_once() {
        let fixture = LegacySstFixture::new();
        let (source, _) = fixture.rewritten_ssts();
        let options = build_options();
        let mut entries = RewrittenLegacyEntries::new(fixture.importer.clone(), source).unwrap();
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
            let mut stream = entries.table_stream(&build_options()).unwrap().unwrap();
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
