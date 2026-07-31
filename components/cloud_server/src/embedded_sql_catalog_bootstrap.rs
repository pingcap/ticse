// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt, sync::Arc};

use futures::future::BoxFuture;
use security::SecurityConfig;
use tikv::embedded_sql::{
    CatalogBootstrapError, CatalogBootstrapErrorKind, CatalogBootstrapReader,
    CatalogBootstrapRequest, CatalogBootstrapRow,
};
use tikv_client::{Config, TransactionClient, TransactionOptions};
use tokio::sync::OnceCell;

const MAX_CATALOG_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

struct CatalogScanError;

impl fmt::Debug for CatalogScanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogScanError(<redacted>)")
    }
}

trait CatalogScanClient: Send + Sync {
    fn scan(
        &self,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: u32,
    ) -> BoxFuture<'_, Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogScanError>>;
}

struct LazyCatalogScanClient {
    client: OnceCell<TransactionClient>,
    pd_endpoints: Vec<String>,
    config: Config,
}

impl LazyCatalogScanClient {
    async fn client(&self) -> Result<TransactionClient, CatalogScanError> {
        let pd_endpoints = self.pd_endpoints.clone();
        let config = self.config.clone();
        self.client
            .get_or_try_init(move || async move {
                TransactionClient::new_with_config_api_v2_no_prefix(pd_endpoints, config)
                    .await
                    .map_err(|_| CatalogScanError)
            })
            .await
            .cloned()
    }
}

impl CatalogScanClient for LazyCatalogScanClient {
    fn scan(
        &self,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: u32,
    ) -> BoxFuture<'_, Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogScanError>> {
        Box::pin(async move {
            let client = self.client().await?;
            let timestamp = client
                .current_timestamp()
                .await
                .map_err(|_| CatalogScanError)?;
            let options = TransactionOptions::new_optimistic()
                .read_only()
                .no_resolve_locks();
            let mut snapshot = client.snapshot(timestamp, options);
            let rows = snapshot
                .scan(start_key..end_key, limit)
                .await
                .map_err(|_| CatalogScanError)?
                .map(|pair| {
                    let (key, value) = pair.into();
                    (Vec::<u8>::from(key), value)
                })
                .collect::<Vec<_>>();
            Ok(rows)
        })
    }
}

/// TiKV-client adapter used only while a non-zero fragment listener starts.
pub(crate) struct TikvCatalogBootstrapReader {
    client: Arc<dyn CatalogScanClient>,
}

impl TikvCatalogBootstrapReader {
    pub(crate) fn new(pd_endpoints: Vec<String>, security_config: SecurityConfig) -> Self {
        let mut config =
            Config::default().with_grpc_max_decoding_message_size(MAX_CATALOG_RESPONSE_BYTES);
        if !security_config.ca_path.is_empty()
            || !security_config.cert_path.is_empty()
            || !security_config.key_path.is_empty()
        {
            let SecurityConfig {
                ca_path,
                cert_path,
                key_path,
                ..
            } = security_config;
            config = config.with_security(ca_path, cert_path, key_path);
        }
        Self {
            client: Arc::new(LazyCatalogScanClient {
                client: OnceCell::new(),
                pd_endpoints,
                config,
            }),
        }
    }

    #[cfg(test)]
    fn with_client(client: Arc<dyn CatalogScanClient>) -> Self {
        Self { client }
    }
}

impl CatalogBootstrapReader for TikvCatalogBootstrapReader {
    fn read(
        &self,
        request: CatalogBootstrapRequest,
    ) -> BoxFuture<'_, Result<Vec<CatalogBootstrapRow>, CatalogBootstrapError>> {
        let start_key = request.start_key().to_vec();
        let end_key = request.end_key().to_vec();
        let limit = request.limit();
        Box::pin(async move {
            let rows = self
                .client
                .scan(start_key, end_key, limit)
                .await
                .map_err(|_| CatalogBootstrapError::new(CatalogBootstrapErrorKind::Retryable))?;
            if rows.len() > limit as usize {
                return Err(CatalogBootstrapError::new(
                    CatalogBootstrapErrorKind::InvalidResponse,
                ));
            }
            let decoded_bytes = rows.iter().try_fold(0_usize, |total, (key, value)| {
                total.checked_add(key.len())?.checked_add(value.len())
            });
            if !matches!(decoded_bytes, Some(total) if total <= MAX_CATALOG_RESPONSE_BYTES) {
                return Err(CatalogBootstrapError::new(
                    CatalogBootstrapErrorKind::InvalidResponse,
                ));
            }
            Ok(rows
                .into_iter()
                .map(|(key, value)| CatalogBootstrapRow::new(key, value))
                .collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::executor::block_on;

    use super::*;

    struct FakeCatalogScanClient {
        request: Mutex<Option<(Vec<u8>, Vec<u8>, u32)>>,
        rows: Mutex<Option<Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogScanError>>>,
    }

    impl CatalogScanClient for FakeCatalogScanClient {
        fn scan(
            &self,
            start_key: Vec<u8>,
            end_key: Vec<u8>,
            limit: u32,
        ) -> BoxFuture<'_, Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogScanError>> {
            *self.request.lock().unwrap() = Some((start_key, end_key, limit));
            Box::pin(futures::future::ready(
                self.rows.lock().unwrap().take().unwrap(),
            ))
        }
    }

    #[test]
    fn adapter_forwards_one_bounded_read() {
        let client = Arc::new(FakeCatalogScanClient {
            request: Mutex::new(None),
            rows: Mutex::new(Some(Ok(vec![(vec![2], vec![3])]))),
        });
        let reader = TikvCatalogBootstrapReader::with_client(client.clone());
        let rows =
            block_on(reader.read(CatalogBootstrapRequest::new(vec![1], vec![4], 2).unwrap()))
                .unwrap();

        assert_eq!(*client.request.lock().unwrap(), Some((vec![1], vec![4], 2)));
        assert_eq!(rows.len(), 1);
        assert!(!format!("{:?}", rows[0]).contains("[2]"));
    }

    #[test]
    fn adapter_classifies_transport_and_oversized_results() {
        let failed = Arc::new(FakeCatalogScanClient {
            request: Mutex::new(None),
            rows: Mutex::new(Some(Err(CatalogScanError))),
        });
        let reader = TikvCatalogBootstrapReader::with_client(failed);
        let error =
            block_on(reader.read(CatalogBootstrapRequest::new(vec![1], vec![4], 1).unwrap()))
                .unwrap_err();
        assert_eq!(error.kind(), CatalogBootstrapErrorKind::Retryable);

        let oversized = Arc::new(FakeCatalogScanClient {
            request: Mutex::new(None),
            rows: Mutex::new(Some(Ok(vec![(vec![2], vec![]), (vec![3], vec![])]))),
        });
        let reader = TikvCatalogBootstrapReader::with_client(oversized);
        let error =
            block_on(reader.read(CatalogBootstrapRequest::new(vec![1], vec![4], 1).unwrap()))
                .unwrap_err();
        assert_eq!(error.kind(), CatalogBootstrapErrorKind::InvalidResponse);

        let oversized = Arc::new(FakeCatalogScanClient {
            request: Mutex::new(None),
            rows: Mutex::new(Some(Ok(vec![(
                vec![2],
                vec![0; MAX_CATALOG_RESPONSE_BYTES],
            )]))),
        });
        let reader = TikvCatalogBootstrapReader::with_client(oversized);
        let error =
            block_on(reader.read(CatalogBootstrapRequest::new(vec![1], vec![4], 1).unwrap()))
                .unwrap_err();
        assert_eq!(error.kind(), CatalogBootstrapErrorKind::InvalidResponse);
    }
}
