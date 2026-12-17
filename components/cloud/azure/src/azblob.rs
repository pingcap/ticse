// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{env, io, num::NonZero, sync::Arc};

use async_trait::async_trait;
use azure_core::credentials::Secret;
use azure_identity::ClientSecretCredential;
use azure_storage_blob::{
    BlobContainerClient, BlobServiceClient, BlobServiceClientOptions,
    models::{AccessTier, BlockBlobClientUploadOptions},
};
use cloud::blob::{
    BlobConfig, BlobStorage, BucketConf, PutResource, StringNonEmpty, none_to_empty,
};
use futures_util::{
    StreamExt, TryStreamExt,
    io::{AsyncRead, AsyncReadExt},
    stream,
};
pub use kvproto::brpb::{AzureBlobStorage as InputConfig, CloudDynamic};
use tikv_util::{
    debug,
    stream::{RetryError, retry},
};
use tokio::time::{Duration, timeout};

use crate::token_credentials::default_credentials::DefaultAzureCredential;

const ENV_CLIENT_ID: &str = "AZURE_CLIENT_ID";
const ENV_TENANT_ID: &str = "AZURE_TENANT_ID";
const ENV_CLIENT_SECRET: &str = "AZURE_CLIENT_SECRET";
const ENV_ACCOUNT_NAME: &str = "AZURE_STORAGE_ACCOUNT";
const ENV_SHARED_KEY: &str = "AZURE_STORAGE_KEY";

/// CredentialInfo saves the credential variables from the environment:
/// client_id:      $AZURE_CLIENT_ID,
/// tenant_id:      $AZURE_TENANT_ID,
/// client_secret:  $AZURE_CLIENT_SECRET,
#[derive(Clone, Debug)]
struct CredentialInfo {
    client_id: String,
    tenant_id: String,
    client_secret: Secret,
}

#[derive(Clone)]
pub struct Config {
    bucket: BucketConf,

    account_name: Option<StringNonEmpty>,
    shared_key: Option<StringNonEmpty>,
    credential_info: Option<CredentialInfo>,
    env_account_name: Option<StringNonEmpty>,
    env_shared_key: Option<StringNonEmpty>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("bucket", &self.bucket)
            .field("account_name", &self.account_name)
            .field("shared_key", &"?")
            .field("credential_info", &self.credential_info)
            .field("env_account_name", &self.env_account_name)
            .field("env_shared_key", &"?")
            .finish()
    }
}

impl Config {
    #[cfg(test)]
    pub fn default(bucket: BucketConf) -> Self {
        Self {
            bucket,
            account_name: None,
            shared_key: None,
            credential_info: Self::load_credential_info(),
            env_account_name: Self::load_env_account_name(),
            env_shared_key: Self::load_env_shared_key(),
        }
    }

    fn load_credential_info() -> Option<CredentialInfo> {
        if let (Some(client_id), Some(tenant_id), Some(client_secret)) = (
            env::var(ENV_CLIENT_ID).ok(),
            env::var(ENV_TENANT_ID).ok(),
            env::var(ENV_CLIENT_SECRET).ok(),
        ) {
            if !(client_id.is_empty() || tenant_id.is_empty() || client_secret.is_empty()) {
                let client_secret = Secret::new(client_secret);
                return Some(CredentialInfo {
                    client_id,
                    tenant_id,
                    client_secret,
                });
            }
        }
        None
    }

    fn load_env_account_name() -> Option<StringNonEmpty> {
        env::var(ENV_ACCOUNT_NAME)
            .ok()
            .and_then(StringNonEmpty::opt)
    }

    fn load_env_shared_key() -> Option<StringNonEmpty> {
        env::var(ENV_SHARED_KEY).ok().and_then(StringNonEmpty::opt)
    }

    pub fn from_cloud_dynamic(cloud_dynamic: &CloudDynamic) -> io::Result<Config> {
        let bucket = BucketConf::from_cloud_dynamic(cloud_dynamic)?;
        let attrs = &cloud_dynamic.attrs;
        let def = &String::new();

        Ok(Config {
            bucket,
            account_name: StringNonEmpty::opt(attrs.get("account_name").unwrap_or(def).clone()),
            shared_key: StringNonEmpty::opt(attrs.get("shared_key").unwrap_or(def).clone()),
            credential_info: Self::load_credential_info(),
            env_account_name: Self::load_env_account_name(),
            env_shared_key: Self::load_env_shared_key(),
        })
    }

    pub fn from_input(input: InputConfig) -> io::Result<Config> {
        let bucket = BucketConf {
            endpoint: StringNonEmpty::opt(input.endpoint),
            bucket: StringNonEmpty::required_field(input.bucket, "bucket")?,
            prefix: StringNonEmpty::opt(input.prefix),
            storage_class: StringNonEmpty::opt(input.storage_class),
            region: None,
        };

        Ok(Config {
            bucket,
            account_name: StringNonEmpty::opt(input.account_name),
            shared_key: StringNonEmpty::opt(input.shared_key),
            credential_info: Self::load_credential_info(),
            env_account_name: Self::load_env_account_name(),
            env_shared_key: Self::load_env_shared_key(),
        })
    }

    pub fn get_account_name(&self) -> io::Result<String> {
        if let Some(account_name) = self.account_name.as_ref() {
            Ok(account_name.to_string())
        } else if let Some(account_name) = self.env_account_name.as_ref() {
            Ok(account_name.to_string())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "account name cannot be empty to access azure blob storage",
            ))
        }
    }

    // Backup requests supply both fields. Only send the process credential to
    // the public Blob endpoint derived from a valid storage account name.
    fn identity_endpoint(&self) -> io::Result<url::Url> {
        let account = self.get_account_name()?;
        if !(3..=24).contains(&account.len())
            || !account
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Azure storage account name",
            ));
        }
        let endpoint = url::Url::parse(&format!("https://{account}.blob.core.windows.net"))
            .map_err(io::Error::other)?;
        if self
            .bucket
            .endpoint
            .as_ref()
            .is_some_and(|requested| url::Url::parse(requested).as_ref() != Ok(&endpoint))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected the account's Azure Blob endpoint",
            ));
        }
        Ok(endpoint)
    }
}

impl BlobConfig for Config {
    fn name(&self) -> &'static str {
        STORAGE_NAME
    }

    fn url(&self) -> io::Result<url::Url> {
        self.bucket
            .url("azure")
            .map_err(|s| io::Error::other(format!("error creating bucket url: {}", s)))
    }
}

enum RequestError {
    InvalidInput(Box<dyn std::error::Error + Send + Sync>, String),
    TimeOut(String),
}

impl From<RequestError> for io::Error {
    fn from(err: RequestError) -> Self {
        match err {
            RequestError::InvalidInput(e, tag) => {
                Self::new(io::ErrorKind::InvalidInput, format!("{}: {}", tag, &e))
            }
            RequestError::TimeOut(msg) => Self::new(io::ErrorKind::TimedOut, msg),
        }
    }
}

impl RetryError for RequestError {
    fn is_retryable(&self) -> bool {
        matches!(self, Self::TimeOut(_))
    }
}

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(900);
// Match restore's read budget (2 MiB at 8 KiB/s), independent of slow uploads.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(256);

/// A helper for uploading a large file to Azure storage.
struct AzureUploader {
    container_client: Arc<BlobContainerClient>,
    name: String,

    storage_class: AccessTier,
}

impl AzureUploader {
    /// Creates a new uploader with a given target location and upload
    /// configuration.
    fn new(container_client: Arc<BlobContainerClient>, config: &Config, name: String) -> Self {
        AzureUploader {
            container_client,
            name,

            storage_class: Self::parse_storage_class(none_to_empty(
                config.bucket.storage_class.clone(),
            )),
        }
    }

    fn parse_storage_class(storage_class: String) -> AccessTier {
        match storage_class.as_str() {
            "Cool" => AccessTier::Cool,
            "Archive" => AccessTier::Archive,
            _ => AccessTier::Hot,
        }
    }

    /// Executes the upload process.
    async fn run(
        self,
        reader: &mut (dyn AsyncRead + Unpin + Send),
        est_len: u64,
    ) -> io::Result<()> {
        // upload the entire data.
        let mut data = Vec::with_capacity(est_len as usize);
        reader.read_to_end(&mut data).await?;
        let data = azure_core::Bytes::from(data);
        retry(|| self.upload(&data)).await?;
        Ok(())
    }

    /// Uploads a file atomically.
    ///
    /// This should be used only when the data is known to be short, and thus
    /// relatively cheap to retry the entire upload.
    async fn upload(&self, data: &azure_core::Bytes) -> Result<(), RequestError> {
        let timeout_res = timeout(Self::get_timeout(), async {
            let blob = crate::blob_client(&self.container_client, &self.name).block_blob_client();
            let options = BlockBlobClientUploadOptions {
                tier: Some(self.storage_class.clone()),
                // Preserve a single Put Blob request rather than SDK-managed block uploads.
                parallel: NonZero::new(1),
                partition_size: NonZero::new((data.len() as u64).max(1)),
                ..Default::default()
            };
            blob.upload(data.clone().into(), Some(options)).await?;
            Ok(())
        })
        .await;
        match timeout_res {
            Ok(res) => match res {
                Ok(_) => Ok(()),
                Err(err) => {
                    let err_info = ToString::to_string(&err);
                    if err_info.contains("busy") {
                        // server is busy, retry later
                        Err(RequestError::TimeOut(format!(
                            "the resource is busy: {}, retry later",
                            err_info
                        )))
                    } else {
                        Err(RequestError::InvalidInput(
                            err,
                            "upload block failed".to_owned(),
                        ))
                    }
                }
            },
            Err(_) => Err(RequestError::TimeOut(
                "timeout after 15mins for complete in azure storage".to_owned(),
            )),
        }
    }

    fn get_timeout() -> Duration {
        CONNECTION_TIMEOUT
    }
}

const STORAGE_NAME: &str = "azure";

#[derive(Clone)]
pub struct AzureStorage {
    config: Config,
    container_client: Arc<BlobContainerClient>,
}

impl AzureStorage {
    pub fn from_input(input: InputConfig) -> io::Result<Self> {
        Self::new(Config::from_input(input)?)
    }

    pub fn from_cloud_dynamic(cloud_dynamic: &CloudDynamic) -> io::Result<Self> {
        Self::new(Config::from_cloud_dynamic(cloud_dynamic)?)
    }

    pub fn new(config: Config) -> io::Result<AzureStorage> {
        // An explicit key used to take precedence over identity credentials;
        // an environment key did not take precedence over a client secret.
        if config.shared_key.is_some()
            || (config.credential_info.is_none() && config.env_shared_key.is_some())
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Azure SharedKey authentication is unsupported; remove shared_key/AZURE_STORAGE_KEY and configure Azure identity credentials",
            ));
        }
        let info = config.credential_info.as_ref().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "credential info not found")
        })?;
        let endpoint = config.identity_endpoint()?;
        let credential = ClientSecretCredential::new(
            &info.tenant_id,
            info.client_id.clone(),
            info.client_secret.clone(),
            None,
        )
        .map_err(io::Error::other)?;
        let client = BlobServiceClient::new(
            endpoint,
            Some(DefaultAzureCredential::environment_only(credential)),
            Some(BlobServiceClientOptions {
                client_options: crate::blob_client_options()?,
                ..Default::default()
            }),
        )
        .map_err(io::Error::other)?
        .blob_container_client(&config.bucket.bucket);
        Ok(AzureStorage {
            config,
            container_client: Arc::new(client),
        })
    }

    fn maybe_prefix_key(&self, key: &str) -> String {
        if let Some(prefix) = &self.config.bucket.prefix {
            return format!("{}/{}", prefix.trim_end_matches('/'), key);
        }
        key.to_owned()
    }

    fn get_range(
        &self,
        name: &str,
        range: Option<std::ops::Range<u64>>,
    ) -> cloud::blob::BlobStream<'_> {
        let name = self.maybe_prefix_key(name);
        debug!("read file from Azure storage"; "key" => %name);
        let t = async move {
            let blob_client = crate::blob_client(&self.container_client, &name);
            let options =
                crate::download_options(range.map(Into::into), DOWNLOAD_TIMEOUT, DOWNLOAD_TIMEOUT);
            let response = blob_client
                .download(Some(options))
                .await
                .map_err(io::Error::other)?;
            response.body.collect().await.map_err(io::Error::other)
        };
        let k = stream::once(t);
        let t = k.boxed().into_async_read();
        Box::new(t)
    }
}

#[async_trait]
impl BlobStorage for AzureStorage {
    fn config(&self) -> Box<dyn BlobConfig> {
        Box::new(self.config.clone()) as Box<dyn BlobConfig>
    }

    async fn put(
        &self,
        name: &str,
        mut reader: PutResource,
        content_length: u64,
    ) -> io::Result<()> {
        let name = self.maybe_prefix_key(name);
        debug!("save file to Azure storage"; "key" => %name);

        let uploader = AzureUploader::new(self.container_client.clone(), &self.config, name);

        uploader.run(&mut reader, content_length).await
    }

    fn get(&self, name: &str) -> cloud::blob::BlobStream<'_> {
        self.get_range(name, None)
    }

    fn get_part(&self, name: &str, off: u64, len: u64) -> cloud::blob::BlobStream<'_> {
        self.get_range(name, Some(off..off + len))
    }
}

#[cfg(test)]
mod tests {
    use azure_core::http::ClientOptions;

    use super::*;
    use crate::connection_string::container_client_from_connection_string;

    #[tokio::test]
    async fn test_upload_preserves_single_put_and_sas_for_large_and_empty_objects() {
        use std::sync::Mutex;

        use azure_core::http::{
            AsyncRawResponse, Body, HttpClient, Method, Request, Transport, headers::Headers,
        };

        #[derive(Debug, Default)]
        struct RecordingTransport(Mutex<Vec<Request>>);

        #[async_trait]
        impl HttpClient for RecordingTransport {
            async fn execute_request(
                &self,
                request: &Request,
            ) -> azure_core::Result<AsyncRawResponse> {
                self.0.lock().unwrap().push(request.clone());
                Ok(AsyncRawResponse::from_bytes(201.into(), Headers::new(), ""))
            }
        }

        for size in [0, 4 * 1024 * 1024 + 1, 17 * 1024 * 1024] {
            let transport = Arc::new(RecordingTransport::default());
            let container = container_client_from_connection_string(
                "AccountName=account;SharedAccessSignature=sv=1&sig=test;BlobEndpoint=https://storage.example",
                "container",
                ClientOptions {
                    transport: Some(Transport::new(transport.clone())),
                    ..Default::default()
                },
            )
            .unwrap();
            let uploader = AzureUploader {
                container_client: Arc::new(container),
                name: "nested path/数据+?#%/blob".to_owned(),
                storage_class: AccessTier::Hot,
            };
            let data = vec![42; size];
            // An inaccurate estimate must not trigger multipart uploads.
            uploader.run(&mut data.as_slice(), 0).await.unwrap();
            let requests = transport.0.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(request.method(), Method::Put);
            assert!(request.url().query_pairs().all(|(name, _)| name != "comp"));
            assert_eq!(
                request.headers().get_optional_str(&"x-ms-blob-type".into()),
                Some("BlockBlob")
            );
            assert!(
                request
                    .headers()
                    .get_optional_str(&"authorization".into())
                    .is_none()
            );
            assert!(
                request
                    .url()
                    .query_pairs()
                    .any(|(name, value)| name == "sig" && value == "test")
            );
            match request.body() {
                Body::Bytes(body) => assert_eq!(body.as_ref(), data.as_slice()),
                Body::SeekableStream(_) => panic!("expected buffered upload"),
            }
        }
    }

    #[test]
    fn test_shared_key_credentials_are_rejected() {
        for (from_env, with_identity) in [(false, false), (false, true), (true, false)] {
            let mut config = identity_config();
            if !with_identity {
                config.credential_info = None;
            }
            if from_env {
                config.env_shared_key = Some(StringNonEmpty::static_str("secret-key"));
            } else {
                config.shared_key = Some(StringNonEmpty::static_str("secret-key"));
            }
            let error = AzureStorage::new(config).err().unwrap();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert!(!error.to_string().contains("secret-key"));
        }
    }

    fn identity_config() -> Config {
        Config {
            bucket: BucketConf::default(StringNonEmpty::static_str("container")),
            account_name: Some(StringNonEmpty::static_str("account")),
            shared_key: None,
            credential_info: Some(CredentialInfo {
                client_id: "client-id".to_owned(),
                tenant_id: "tenant-id".to_owned(),
                client_secret: "client-secret".into(),
            }),
            env_account_name: None,
            env_shared_key: None,
        }
    }

    #[test]
    fn test_backup_identity_is_bound_to_the_account_endpoint() {
        for (account, endpoint, allowed) in [
            ("acct1", "https://acct1.blob.core.windows.net/", true),
            ("acct1", "https://other.blob.core.windows.net", false),
            (
                "acct1",
                "https://acct1.blob.core.windows.net.example.org",
                false,
            ),
            ("acct1", "http://acct1.blob.core.windows.net", false),
            ("acct1", "https://acct1.blob.core.windows.net:8443", false),
            ("example.org/path", "", false),
        ] {
            let mut input = InputConfig::default();
            input.set_bucket("container".into());
            input.set_account_name(account.into());
            input.set_endpoint(endpoint.into());
            for mut config in [
                Config::from_input(input.clone()).unwrap(),
                Config::from_cloud_dynamic(&cloud_dynamic_from_input(input)).unwrap(),
            ] {
                config.credential_info = identity_config().credential_info;
                let result = AzureStorage::new(config);
                if allowed {
                    result.unwrap();
                } else {
                    assert_eq!(result.err().unwrap().kind(), io::ErrorKind::InvalidInput);
                }
            }
        }
    }

    #[test]
    fn test_client_secret_takes_precedence_over_environment_key() {
        let mut config = identity_config();
        config.env_shared_key = Some(StringNonEmpty::static_str("unused-secret-key"));
        let storage = AzureStorage::new(config).unwrap();
        assert_eq!(
            storage.container_client.url().as_str(),
            "https://account.blob.core.windows.net/container",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_dropped_backup_reader_releases_stalled_range_worker() {
        use std::sync::Mutex;

        use azure_core::http::{
            AsyncRawResponse, HttpClient, Request, Transport, headers::Headers,
        };
        use tokio::sync::oneshot;

        #[derive(Debug)]
        struct StalledBody(Mutex<Option<oneshot::Sender<()>>>);

        #[async_trait]
        impl HttpClient for StalledBody {
            async fn execute_request(
                &self,
                request: &Request,
            ) -> azure_core::Result<AsyncRawResponse> {
                assert_eq!(request.url().path(), "/container/backup%2Fdir%2F%2Ffile");
                let mut headers = Headers::new();
                // One byte beyond the first range forces an SDK background worker.
                headers.insert("content-range", "bytes 0-16777215/16777217");
                let guard = self.0.lock().unwrap().take().unwrap();
                let body = stream::once(async move {
                    let _guard = guard;
                    std::future::pending().await
                });
                Ok(AsyncRawResponse::new(206.into(), headers, Box::pin(body)))
            }
        }

        let (guard, dropped) = oneshot::channel();
        let transport = StalledBody(Mutex::new(Some(guard)));
        let mut options = crate::blob_client_options().unwrap();
        options.transport = Some(Transport::new(Arc::new(transport)));
        let container = container_client_from_connection_string(
            "AccountName=account;SharedAccessSignature=sv=1&sig=test",
            "container",
            options,
        )
        .unwrap();
        let mut config = identity_config();
        config.bucket.prefix = Some(StringNonEmpty::static_str("/backup/"));
        let storage = AzureStorage {
            config,
            container_client: Arc::new(container),
        };
        let mut reader = storage.get("dir//file/");
        timeout(Duration::from_secs(1), reader.read(&mut [0]))
            .await
            .expect_err("the stalled read should hit the outer timeout");
        drop(reader);
        timeout(DOWNLOAD_TIMEOUT, dropped)
            .await
            .expect("range worker retained the response")
            .unwrap_err();
    }

    #[tokio::test]
    async fn test_upload_survives_sdk_read_timeout_and_obeys_operation_deadline() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
            sync::oneshot,
        };

        for elapsed in [
            Duration::from_secs(61),
            CONNECTION_TIMEOUT + Duration::from_secs(1),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (received_tx, received_rx) = oneshot::channel();
            let (respond_tx, respond_rx) = oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                loop {
                    let mut buffer = [0; 1024];
                    let count = socket.read(&mut buffer).await.unwrap();
                    assert_ne!(count, 0);
                    request.extend_from_slice(&buffer[..count]);
                    if request.ends_with(b"\r\n\r\ndata") {
                        break;
                    }
                }
                received_tx.send(()).unwrap();
                if respond_rx.await.unwrap() {
                    socket.write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                }
            });
            let container = container_client_from_connection_string(
                &format!("BlobEndpoint=http://{address};SharedAccessSignature=sv=1&sig=test"),
                "container",
                crate::blob_client_options().unwrap(),
            )
            .unwrap();
            let uploader = AzureUploader {
                container_client: Arc::new(container),
                name: "file".to_owned(),
                storage_class: AccessTier::Hot,
            };
            let upload = tokio::spawn(async move {
                uploader
                    .upload(&azure_core::Bytes::from_static(b"data"))
                    .await
                    .map_err(io::Error::from)
            });

            // Wait for a real HTTP request before advancing only Tokio's clock.
            timeout(Duration::from_secs(5), received_rx)
                .await
                .unwrap()
                .unwrap();
            tokio::time::pause();
            tokio::time::advance(elapsed).await;
            tokio::task::yield_now().await;
            tokio::time::resume();
            let should_succeed = elapsed < CONNECTION_TIMEOUT;
            respond_tx.send(should_succeed).unwrap();
            let result = timeout(Duration::from_secs(5), upload)
                .await
                .unwrap()
                .unwrap();
            if should_succeed {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
            }
            server.await.unwrap();
        }
    }

    #[test]
    fn test_url_of_backend() {
        let container_name = StringNonEmpty::static_str("container");
        let mut bucket = BucketConf::default(container_name);
        bucket.prefix = Some(StringNonEmpty::static_str("backup 01/prefix/"));
        let config = Config::default(bucket.clone());

        assert_eq!(
            config.url().unwrap().to_string(),
            "azure://container/backup%2001/prefix/"
        );
        bucket.endpoint = Some(StringNonEmpty::static_str("http://endpoint.com"));
        let config = Config::default(bucket);
        assert_eq!(
            config.url().unwrap().to_string(),
            "http://endpoint.com/container/backup%2001/prefix/"
        );
    }

    #[test]
    fn test_azblob_config() {
        let container_name = StringNonEmpty::static_str("container");
        let mut bucket = BucketConf::default(container_name);
        bucket.endpoint = Some(StringNonEmpty::static_str("http://127.0.0.1:10000/user"));
        bucket.prefix = Some(StringNonEmpty::static_str("backup 02/prefix"));
        env::remove_var(ENV_ACCOUNT_NAME);
        env::remove_var(ENV_SHARED_KEY);
        env::remove_var(ENV_CLIENT_ID);
        env::remove_var(ENV_TENANT_ID);
        env::remove_var(ENV_CLIENT_SECRET);
        let config = Config::default(bucket.clone());

        assert_eq!(config.account_name.is_none(), true);
        assert_eq!(config.shared_key.is_none(), true);
        assert_eq!(config.credential_info.is_none(), true);
        assert_eq!(config.env_account_name.is_none(), true);
        assert_eq!(config.env_shared_key.is_none(), true);

        env::set_var(ENV_ACCOUNT_NAME, "user1");
        env::set_var(ENV_SHARED_KEY, "cGFzc3dk");
        env::set_var(ENV_CLIENT_ID, "<client_id>");
        env::set_var(ENV_TENANT_ID, "<tenant_id>");
        env::set_var(ENV_CLIENT_SECRET, "<client_secret>");

        let config = Config::default(bucket);

        assert_eq!(
            config.env_account_name.as_ref().unwrap().to_string(),
            "user1"
        );
        assert_eq!(
            config.env_shared_key.as_ref().unwrap().to_string(),
            "cGFzc3dk"
        );

        let cred = config.credential_info.as_ref().unwrap();
        let cred_str = format!(
            "{}, {}, {}",
            cred.client_id.as_str(),
            &cred.tenant_id,
            cred.client_secret.secret()
        );
        assert_eq!(cred_str, "<client_id>, <tenant_id>, <client_secret>");

        let debug_str = format!("{:?}", config);
        assert_eq!(debug_str.contains("<client_secret>"), false);
        assert_eq!(debug_str.contains("cGFzc3dk"), false);

        env::remove_var(ENV_ACCOUNT_NAME);
        env::remove_var(ENV_SHARED_KEY);
        env::remove_var(ENV_CLIENT_ID);
        env::remove_var(ENV_TENANT_ID);
        env::remove_var(ENV_CLIENT_SECRET);
    }

    #[tokio::test]
    #[ignore = "test in Azurite emulator"]
    async fn test_azblob_storage() {
        use futures_util::stream;
        let mut input = InputConfig::default();
        input.set_account_name("devstoreaccount1".to_owned());
        input.set_bucket("test".to_owned());
        input.set_endpoint("http://127.0.0.1:10000/devstoreaccount1".to_owned());
        input.set_prefix("backup 01/prefix/".to_owned());

        let connection = env::var("AZURITE_CONNECTION_STRING")
            .expect("set AZURITE_CONNECTION_STRING to a SAS connection string");
        let storage = AzureStorage {
            config: Config::from_input(input).unwrap(),
            container_client: Arc::new(
                container_client_from_connection_string(
                    &connection,
                    "test",
                    crate::blob_client_options().unwrap(),
                )
                .unwrap(),
            ),
        };
        assert_eq!(storage.maybe_prefix_key("t"), "backup 01/prefix/t");
        // Exercise empty objects, the SDK's former 4 MiB upload boundary, and
        // downloads spanning multiple 16 MiB ranges. Reuse the key to check overwrite.
        for size in [0, 4, 4 * 1024 * 1024 + 1, 32 * 1024 * 1024 + 1] {
            let contents: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let upload = contents.clone();
            let stream = stream::once(async move { Ok(upload) })
                .boxed()
                .into_async_read();
            let name = "nested path/数据+?#%/blob";
            storage
                .put(name, PutResource(Box::new(stream)), size as u64)
                .await
                .unwrap();
            let mut actual = Vec::new();
            storage.get(name).read_to_end(&mut actual).await.unwrap();
            assert_eq!(actual, contents);
            if size > 4 {
                actual.clear();
                let offset = size - 4;
                storage
                    .get_part(name, offset as u64, 4)
                    .read_to_end(&mut actual)
                    .await
                    .unwrap();
                assert_eq!(actual, contents[offset..]);
            }
        }
    }

    #[test]
    fn test_config_round_trip() {
        let mut input = InputConfig::default();
        input.set_bucket("bucket".to_owned());
        input.set_prefix("backup 02/prefix/".to_owned());
        input.set_account_name("user".to_owned());
        let c1 = Config::from_input(input.clone()).unwrap();
        let c2 = Config::from_cloud_dynamic(&cloud_dynamic_from_input(input)).unwrap();
        assert_eq!(c1.bucket.bucket, c2.bucket.bucket);
        assert_eq!(c1.bucket.prefix, c2.bucket.prefix);
        assert_eq!(c1.account_name, c2.account_name);
    }

    fn cloud_dynamic_from_input(mut azure: InputConfig) -> CloudDynamic {
        let mut bucket = kvproto::brpb::Bucket::default();
        if !azure.endpoint.is_empty() {
            bucket.endpoint = azure.take_endpoint();
        }
        if !azure.prefix.is_empty() {
            bucket.prefix = azure.take_prefix();
        }
        if !azure.storage_class.is_empty() {
            bucket.storage_class = azure.take_storage_class();
        }
        if !azure.bucket.is_empty() {
            bucket.bucket = azure.take_bucket();
        }
        let mut attrs = std::collections::HashMap::new();
        if !azure.account_name.is_empty() {
            attrs.insert("account_name".to_owned(), azure.take_account_name());
        }
        if !azure.shared_key.is_empty() {
            attrs.insert("shared_key".to_owned(), azure.take_shared_key());
        }
        let mut cd = CloudDynamic::default();
        cd.set_provider_name("azure".to_owned());
        cd.set_attrs(attrs);
        cd.set_bucket(bucket);
        cd
    }
}
