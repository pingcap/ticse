// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::fmt;

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvproto::{
    brpb::{CipherInfo, Local, S3, StorageBackend},
    encryptionpb::EncryptionMethod,
    import_sstpb::{DownloadRequestType, Range, RewriteRule, SstMeta},
    kvrpcpb::ApiVersion,
    metapb::RegionEpoch,
};
use rfstore::store::classic_restore::worker_protocol::{
    ApiVersion as ProtocolApiVersion, Cipher, CipherType, PrepareTaskRequest, RuntimeAccess,
    S3Credentials, SourceBackend, SourceCf, SourceSst, TaskSpec,
};
use uuid::Uuid;

use super::{
    DfsWriteHint, LegacySourceContext, LegacySstDownloadInput, LegacySstDownloadPlan,
    PrepareExecutionError,
};

const INVALID_ADAPTER_INPUT: &str = "validated prepare request cannot be adapted";

/// Pure input consumed by the Worker-side Prepare pipeline.
///
/// This value owns no importer, PD, or DFS handle. Its custom `Debug`
/// implementation reveals only bounded counts and non-secret routing metadata.
pub struct ValidatedPrepareTask {
    target_cluster_id: u64,
    api_version: ApiVersion,
    download_plan: LegacySstDownloadPlan,
    dfs_write_hint: DfsWriteHint,
}

impl fmt::Debug for ValidatedPrepareTask {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedPrepareTask")
            .field("target_cluster_id", &self.target_cluster_id)
            .field("api_version", &self.api_version)
            .field("source_count", &self.download_plan.ssts.len())
            .finish_non_exhaustive()
    }
}

impl ValidatedPrepareTask {
    /// Returns the target cluster selected by the Store.
    pub fn target_cluster_id(&self) -> u64 {
        self.target_cluster_id
    }

    /// Returns the transactional key codec required by the importer.
    pub fn api_version(&self) -> ApiVersion {
        self.api_version
    }

    /// Returns the source download plan consumed by the existing importer.
    pub fn download_plan(&self) -> &LegacySstDownloadPlan {
        &self.download_plan
    }

    /// Returns the Region hint used when allocating target DFS file IDs.
    pub fn dfs_write_hint(&self) -> DfsWriteHint {
        self.dfs_write_hint
    }
}

/// Adapts a request already decoded and validated by the shared JSON protocol.
///
/// This function performs no external IO and deliberately does not repeat wire
/// validation. It only translates the shared DTOs into the protobuf-backed
/// types consumed by `SstImporter::download_ext` and the target DFS adapter.
pub fn adapt_prepare_task_request(
    request: PrepareTaskRequest,
) -> Result<ValidatedPrepareTask, PrepareExecutionError> {
    let PrepareTaskRequest {
        task_spec,
        runtime_access,
    } = request;
    let TaskSpec {
        target_cluster_id,
        region_id,
        region_epoch,
        api_version,
        source_backend,
        source_ssts,
    } = task_spec;
    let RuntimeAccess {
        source_credentials,
        cipher,
    } = runtime_access;

    // The shared decoder has already rejected zero Region fields. Keep the
    // checked constructor as the final defensive conversion at this boundary.
    let dfs_write_hint =
        DfsWriteHint::new(region_id, region_epoch.version).map_err(|_| invalid_adapter_input())?;
    let api_version = adapt_api_version(api_version);
    let source = LegacySourceContext {
        backend: adapt_source_backend(source_backend, source_credentials)?,
        cipher: cipher.map(adapt_cipher),
        request_type: DownloadRequestType::Keyspace,
    };
    let region_epoch = adapt_region_epoch(region_epoch);
    let ssts = source_ssts
        .into_iter()
        .map(|source| adapt_source_sst(source, region_id, &region_epoch, api_version))
        .collect();

    Ok(ValidatedPrepareTask {
        target_cluster_id,
        api_version,
        download_plan: LegacySstDownloadPlan { source, ssts },
        dfs_write_hint,
    })
}

fn invalid_adapter_input() -> PrepareExecutionError {
    PrepareExecutionError::InvalidInput {
        reason: INVALID_ADAPTER_INPUT,
    }
}

fn adapt_api_version(api_version: ProtocolApiVersion) -> ApiVersion {
    match api_version {
        ProtocolApiVersion::V1 => ApiVersion::V1,
        ProtocolApiVersion::V2 => ApiVersion::V2,
    }
}

fn adapt_region_epoch(
    epoch: rfstore::store::classic_restore::worker_protocol::RegionEpoch,
) -> RegionEpoch {
    let mut adapted = RegionEpoch::new();
    adapted.set_conf_ver(epoch.conf_ver);
    adapted.set_version(epoch.version);
    adapted
}

fn adapt_source_backend(
    backend: SourceBackend,
    credentials: Option<S3Credentials>,
) -> Result<StorageBackend, PrepareExecutionError> {
    let mut adapted = StorageBackend::new();
    match backend {
        SourceBackend::S3 {
            endpoint,
            region,
            bucket,
            prefix,
            force_path_style,
        } => {
            let mut s3 = S3::new();
            if let Some(endpoint) = endpoint {
                s3.set_endpoint(endpoint);
            }
            if let Some(region) = region {
                s3.set_region(region);
            }
            s3.set_bucket(bucket);
            if let Some(prefix) = prefix {
                s3.set_prefix(prefix);
            }
            s3.set_force_path_style(force_path_style.unwrap_or(false));
            if let Some(credentials) = credentials {
                s3.set_access_key(credentials.access_key);
                s3.set_secret_access_key(credentials.secret_access_key);
                if let Some(session_token) = credentials.session_token {
                    s3.set_session_token(session_token);
                }
            }
            adapted.set_s3(s3);
        }
        SourceBackend::Local { path } => {
            // A credential-bearing Local request cannot be represented by the
            // importer backend. The shared decoder normally rejects it first.
            if credentials.is_some() {
                return Err(invalid_adapter_input());
            }
            let mut local = Local::new();
            local.set_path(path);
            adapted.set_local(local);
        }
    }
    Ok(adapted)
}

fn adapt_cipher(cipher: Cipher) -> CipherInfo {
    let method = match cipher.cipher_type {
        CipherType::Aes128Ctr => EncryptionMethod::Aes128Ctr,
        CipherType::Aes192Ctr => EncryptionMethod::Aes192Ctr,
        CipherType::Aes256Ctr => EncryptionMethod::Aes256Ctr,
        CipherType::Sm4Ctr => EncryptionMethod::Sm4Ctr,
    };
    let mut adapted = CipherInfo::new();
    adapted.set_cipher_type(method);
    adapted.set_cipher_key(cipher.key);
    adapted
}

fn adapt_source_sst(
    source: SourceSst,
    region_id: u64,
    region_epoch: &RegionEpoch,
    api_version: ApiVersion,
) -> LegacySstDownloadInput {
    let SourceSst {
        name,
        length,
        cf,
        range,
        cipher_iv,
        rewrite_rule,
    } = source;
    let end_key_exclusive = range.end.as_ref().is_some_and(|end| !end.is_empty());
    let mut importer_range = Range::new();
    importer_range.set_start(range.start.unwrap_or_default());
    importer_range.set_end(range.end.unwrap_or_default());

    let mut importer_meta = SstMeta::new();
    importer_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
    importer_meta.set_range(importer_range);
    importer_meta.set_length(length);
    importer_meta.set_cf_name(match cf {
        SourceCf::Write => CF_WRITE.to_owned(),
        SourceCf::Default => CF_DEFAULT.to_owned(),
    });
    importer_meta.set_region_id(region_id);
    importer_meta.set_region_epoch(region_epoch.clone());
    importer_meta.set_end_key_exclusive(end_key_exclusive);
    importer_meta.set_api_version(api_version);
    importer_meta.set_cipher_iv(cipher_iv.unwrap_or_default());

    let mut importer_rewrite_rule = RewriteRule::new();
    importer_rewrite_rule.set_old_key_prefix(rewrite_rule.old_key_prefix);
    importer_rewrite_rule.set_new_key_prefix(rewrite_rule.new_key_prefix);
    importer_rewrite_rule.set_new_timestamp(rewrite_rule.new_timestamp);

    LegacySstDownloadInput {
        importer_meta,
        object_name: name,
        rewrite_rule: importer_rewrite_rule,
    }
}

#[cfg(test)]
mod tests {
    use rfstore::store::classic_restore::worker_protocol::{
        Cipher as ProtocolCipher, KeyRange, RegionEpoch as ProtocolRegionEpoch,
        RewriteRule as ProtocolRewriteRule, RuntimeAccess, SourceSst,
    };

    use super::*;

    const CLUSTER_ID: u64 = 42;
    const REGION_ID: u64 = 81;

    fn source_sst(cf: SourceCf, length: u64, encrypted: bool) -> SourceSst {
        SourceSst {
            name: match cf {
                SourceCf::Write => "data/write.sst",
                SourceCf::Default => "data/default.sst",
            }
            .to_owned(),
            length,
            cf,
            range: KeyRange {
                start: Some(b"new/a".to_vec()),
                end: Some(b"new/z".to_vec()),
            },
            cipher_iv: encrypted.then(|| vec![0x55; 16]),
            rewrite_rule: ProtocolRewriteRule {
                old_key_prefix: b"old/".to_vec(),
                new_key_prefix: b"new/".to_vec(),
                new_timestamp: 99,
            },
        }
    }

    fn s3_request(
        api_version: ProtocolApiVersion,
        credentials: Option<S3Credentials>,
        cipher: Option<ProtocolCipher>,
    ) -> PrepareTaskRequest {
        let encrypted = cipher.is_some();
        PrepareTaskRequest {
            task_spec: TaskSpec {
                target_cluster_id: CLUSTER_ID,
                region_id: REGION_ID,
                region_epoch: ProtocolRegionEpoch {
                    conf_ver: 7,
                    version: 9,
                },
                api_version,
                source_backend: SourceBackend::S3 {
                    endpoint: Some("https://s3.example.test".to_owned()),
                    region: Some("test-1".to_owned()),
                    bucket: "backup-bucket".to_owned(),
                    prefix: Some("restore/source".to_owned()),
                    force_path_style: Some(true),
                },
                source_ssts: vec![
                    source_sst(SourceCf::Write, 101, encrypted),
                    source_sst(SourceCf::Default, 202, encrypted),
                ],
            },
            runtime_access: RuntimeAccess {
                source_credentials: credentials,
                cipher,
            },
        }
    }

    fn credentials() -> S3Credentials {
        S3Credentials {
            access_key: "temporary-access".to_owned(),
            secret_access_key: "temporary-secret".to_owned(),
            session_token: Some("temporary-session".to_owned()),
        }
    }

    #[test]
    fn adapts_s3_credentials_cipher_and_source_metadata() {
        for (protocol_api, expected_api) in [
            (ProtocolApiVersion::V1, ApiVersion::V1),
            (ProtocolApiVersion::V2, ApiVersion::V2),
        ] {
            let request = s3_request(
                protocol_api,
                Some(credentials()),
                Some(ProtocolCipher {
                    cipher_type: CipherType::Aes256Ctr,
                    key: vec![0x44; 32],
                }),
            );
            let adapted = adapt_prepare_task_request(request).unwrap();

            assert_eq!(adapted.target_cluster_id(), CLUSTER_ID);
            assert_eq!(adapted.api_version(), expected_api);
            assert_eq!(adapted.dfs_write_hint().region_id(), REGION_ID);
            assert_eq!(adapted.dfs_write_hint().region_version(), 9);

            let plan = adapted.download_plan();
            assert_eq!(plan.source.request_type, DownloadRequestType::Keyspace);
            let s3 = plan.source.backend.get_s3();
            assert_eq!(s3.get_endpoint(), "https://s3.example.test");
            assert_eq!(s3.get_region(), "test-1");
            assert_eq!(s3.get_bucket(), "backup-bucket");
            assert_eq!(s3.get_prefix(), "restore/source");
            assert!(s3.get_force_path_style());
            assert_eq!(s3.get_access_key(), "temporary-access");
            assert_eq!(s3.get_secret_access_key(), "temporary-secret");
            assert_eq!(s3.get_session_token(), "temporary-session");
            let cipher = plan.source.cipher.as_ref().unwrap();
            assert_eq!(cipher.get_cipher_type(), EncryptionMethod::Aes256Ctr);
            assert_eq!(cipher.get_cipher_key(), &[0x44; 32]);

            assert_eq!(plan.ssts.len(), 2);
            assert_ne!(
                plan.ssts[0].importer_meta.get_uuid(),
                plan.ssts[1].importer_meta.get_uuid()
            );
            for input in &plan.ssts {
                let meta = &input.importer_meta;
                assert_eq!(meta.get_uuid().len(), 16);
                assert_eq!(meta.get_region_id(), REGION_ID);
                assert_eq!(meta.get_region_epoch().get_conf_ver(), 7);
                assert_eq!(meta.get_region_epoch().get_version(), 9);
                assert_eq!(meta.get_api_version(), expected_api);
                assert!(meta.get_end_key_exclusive());
                assert_eq!(meta.get_range().get_start(), b"new/a");
                assert_eq!(meta.get_range().get_end(), b"new/z");
                assert_eq!(meta.get_cipher_iv(), &[0x55; 16]);
                assert_eq!(input.rewrite_rule.get_old_key_prefix(), b"old/");
                assert_eq!(input.rewrite_rule.get_new_key_prefix(), b"new/");
                assert_eq!(input.rewrite_rule.get_new_timestamp(), 99);
            }
            assert_eq!(plan.ssts[0].object_name, "data/write.sst");
            assert_eq!(plan.ssts[0].importer_meta.get_cf_name(), CF_WRITE);
            assert_eq!(plan.ssts[0].importer_meta.get_length(), 101);
            assert_eq!(plan.ssts[1].object_name, "data/default.sst");
            assert_eq!(plan.ssts[1].importer_meta.get_cf_name(), CF_DEFAULT);
            assert_eq!(plan.ssts[1].importer_meta.get_length(), 202);
        }
    }

    #[test]
    fn adapts_credential_free_s3() {
        let adapted =
            adapt_prepare_task_request(s3_request(ProtocolApiVersion::V1, None, None)).unwrap();
        let s3 = adapted.download_plan().source.backend.get_s3();
        assert!(s3.get_access_key().is_empty());
        assert!(s3.get_secret_access_key().is_empty());
        assert!(s3.get_session_token().is_empty());
        assert!(adapted.download_plan().source.cipher.is_none());
    }

    #[test]
    fn adapts_local_source_and_unbounded_range() {
        let mut request = s3_request(ProtocolApiVersion::V2, None, None);
        request.task_spec.source_backend = SourceBackend::Local {
            path: "/tmp/classic-restore-source".to_owned(),
        };
        request.task_spec.source_ssts.truncate(1);
        request.task_spec.source_ssts[0].range = KeyRange {
            start: None,
            end: None,
        };

        let adapted = adapt_prepare_task_request(request).unwrap();
        let plan = adapted.download_plan();
        assert_eq!(
            plan.source.backend.get_local().get_path(),
            "/tmp/classic-restore-source"
        );
        assert!(plan.source.cipher.is_none());
        let meta = &plan.ssts[0].importer_meta;
        assert!(meta.get_range().get_start().is_empty());
        assert!(meta.get_range().get_end().is_empty());
        assert!(!meta.get_end_key_exclusive());
        assert!(meta.get_cipher_iv().is_empty());
    }

    #[test]
    fn rejects_unrepresentable_input_with_a_redacted_error() {
        let mut request = s3_request(ProtocolApiVersion::V1, Some(credentials()), None);
        request.task_spec.source_backend = SourceBackend::Local {
            path: "/tmp/secret-local-source".to_owned(),
        };

        let error = adapt_prepare_task_request(request).unwrap_err();
        assert!(matches!(
            error,
            PrepareExecutionError::InvalidInput {
                reason: INVALID_ADAPTER_INPUT
            }
        ));
        let error = format!("{error:?} {error}");
        assert!(!error.contains("temporary-secret"));
        assert!(!error.contains("secret-local-source"));
    }
}
