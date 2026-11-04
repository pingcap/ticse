// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{collections::BTreeMap, ops::Deref};

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_credential_types::provider::{ProvideCredentials, error::CredentialsError};
use aws_sdk_kms::{
    Client,
    config::endpoint::ResolveEndpoint,
    operation::{
        decrypt::DecryptError, encrypt::EncryptError, generate_data_key::GenerateDataKeyError,
    },
    primitives::Blob,
    types::DataKeySpec,
};
use aws_sdk_s3::config::HttpClient;
use cloud::{
    error::{Error, KmsError, Result},
    kms::{Config, DataKeyPair, EncryptedKey, KeyId, KmsProvider, PlainKey},
};
use futures::executor::block_on;

use crate::util::{self, SdkError, is_retryable};

const AWS_KMS_DATA_KEY_SPEC: DataKeySpec = DataKeySpec::Aes256;
pub const ENCRYPTION_VENDOR_NAME_AWS_KMS: &str = "AWS";

pub struct AwsKms {
    client: Client,
    current_key_id: KeyId,
    region: String,
    endpoint: String,
    encryption_context: BTreeMap<String, String>,
}

impl std::fmt::Debug for AwsKms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kms_client = KmsClientDebug {
            region: self.region.clone(),
            endpoint: self.endpoint.clone(),
        };
        f.debug_struct("AwsKms")
            .field("client", &kms_client)
            .field("current_key_id", &self.current_key_id)
            .finish()
    }
}

impl AwsKms {
    /// Resolves the standard KMS endpoint without loading credentials or using
    /// endpoint overrides from the environment or shared AWS configuration.
    /// Returns the effective region and endpoint so callers can pin both.
    pub async fn default_endpoint(region: &str) -> Result<(String, String)> {
        let loader = aws_config::defaults(BehaviorVersion::latest()).no_credentials();
        let config = util::configure_region(loader, region)?.load().await;
        let region = config.region().unwrap().as_ref().to_owned();
        // The SDK interpolates the region into the URL without host-label
        // validation. Reject URL delimiters before invoking its resolver.
        if !cloud::kms::is_valid_region(&region) {
            return Err(cloud::Error::Other(
                format!("invalid AWS KMS region: {region}").into(),
            ));
        }
        let params = aws_sdk_kms::config::endpoint::Params::builder()
            .region(region.clone())
            .use_fips(config.use_fips().unwrap_or(false))
            .use_dual_stack(config.use_dual_stack().unwrap_or(false))
            .build()
            .map_err(|e| cloud::Error::Other(Box::new(e)))?;
        let endpoint = aws_sdk_kms::config::endpoint::DefaultResolver::new()
            .resolve_endpoint(&params)
            .await
            .map_err(cloud::Error::Other)?;
        Ok((region, endpoint.url().to_owned()))
    }

    fn new_with_creds_client<Creds, Http>(
        config: Config,
        client: Http,
        credentials_provider: Creds,
    ) -> Result<AwsKms>
    where
        Http: HttpClient + 'static,
        Creds: ProvideCredentials + 'static,
    {
        let mut loader = aws_config::defaults(BehaviorVersion::latest())
            .credentials_provider(credentials_provider)
            .http_client(client);

        loader = util::configure_region(loader, &config.location.region)?;

        loader = util::configure_endpoint(loader, &config.location.endpoint);

        let sdk_config = block_on(loader.load());
        let client = Client::from_conf(kms_client_config(
            aws_sdk_kms::config::Builder::from(&sdk_config),
            &config.location.endpoint,
        ));

        Ok(AwsKms {
            client,
            current_key_id: config.key_id,
            region: config.location.region,
            endpoint: config.location.endpoint,
            encryption_context: config.encryption_context,
        })
    }

    pub fn new(config: Config) -> Result<AwsKms> {
        let client = util::new_http_client();
        let creds = util::new_credentials_provider(client.clone());
        Self::new_with_creds_client(config, client, creds)
    }
}

// An explicit endpoint is a complete URL, including any FIPS/dual-stack host
// selected by default_endpoint. Pin it at the service level as well, so shared
// configuration cannot replace a target that the caller has already checked.
fn kms_client_config(builder: aws_sdk_kms::config::Builder, endpoint: &str) -> aws_sdk_kms::Config {
    if endpoint.is_empty() {
        builder.build()
    } else {
        builder
            .endpoint_url(endpoint)
            .use_fips(false)
            .use_dual_stack(false)
            .build()
    }
}

#[async_trait]
impl KmsProvider for AwsKms {
    fn name(&self) -> &str {
        ENCRYPTION_VENDOR_NAME_AWS_KMS
    }

    // On decrypt failure, the rule is to return WrongMasterKey error in case it is
    // possible that a wrong master key has been used, or other error otherwise.
    async fn decrypt_data_key(&self, data_key: &EncryptedKey) -> Result<Vec<u8>> {
        let mut request = self
            .client
            .decrypt()
            .ciphertext_blob(Blob::new(data_key.clone().into_inner()))
            .key_id(self.current_key_id.deref().clone());
        for (key, value) in &self.encryption_context {
            request = request.encryption_context(key.as_str(), value.as_str());
        }
        request
            .send()
            .await
            .map_err(classify_decrypt_error)
            .map(|response| response.plaintext().unwrap().as_ref().to_vec())
    }

    async fn generate_data_key(&self) -> Result<DataKeyPair> {
        let mut request = self
            .client
            .generate_data_key()
            .key_id(self.current_key_id.deref().clone())
            .key_spec(AWS_KMS_DATA_KEY_SPEC);
        for (key, value) in &self.encryption_context {
            request = request.encryption_context(key.as_str(), value.as_str());
        }
        request
            .send()
            .await
            .map_err(classify_generate_data_key_error)
            .and_then(|response| {
                let ciphertext_key = response.ciphertext_blob().unwrap().as_ref().to_vec();
                let plaintext_key = response.plaintext().unwrap().as_ref().to_vec();
                Ok(DataKeyPair {
                    encrypted: EncryptedKey::new(ciphertext_key)?,
                    plaintext: PlainKey::new(plaintext_key)?,
                })
            })
    }

    async fn encrypt_data_key(&self, plaintext: &[u8]) -> Result<EncryptedKey> {
        let mut request = self
            .client
            .encrypt()
            .key_id(self.current_key_id.deref().clone())
            .plaintext(Blob::new(plaintext.to_vec()));
        for (key, value) in &self.encryption_context {
            request = request.encryption_context(key.as_str(), value.as_str());
        }
        request
            .send()
            .await
            .map_err(classify_encrypt_error)
            .and_then(|response| {
                let ciphertext_key = response.ciphertext_blob().unwrap().as_ref().to_vec();
                EncryptedKey::new(ciphertext_key)
            })
    }
}

fn classify_generate_data_key_error(err: SdkError<GenerateDataKeyError>) -> Error {
    if let SdkError::ServiceError(service_err) = &err {
        match &service_err.err() {
            GenerateDataKeyError::NotFoundException(_) => Error::ApiNotFound(verbose(err)),
            GenerateDataKeyError::InvalidKeyUsageException(_) => {
                Error::KmsError(KmsError::Other(verbose(err)))
            }
            GenerateDataKeyError::DependencyTimeoutException(_) => Error::ApiTimeout(verbose(err)),
            GenerateDataKeyError::KmsInternalException(_) => Error::ApiInternal(verbose(err)),
            _ => Error::KmsError(KmsError::Other(verbose(err))),
        }
    } else {
        classify_error(err)
    }
}

fn classify_decrypt_error(err: SdkError<DecryptError>) -> Error {
    if let SdkError::ServiceError(service_err) = &err {
        match &service_err.err() {
            DecryptError::IncorrectKeyException(_) | DecryptError::NotFoundException(_) => {
                Error::KmsError(KmsError::WrongMasterKey(verbose(err)))
            }
            DecryptError::DependencyTimeoutException(_) => Error::ApiTimeout(verbose(err)),
            DecryptError::KmsInternalException(_) => Error::ApiInternal(verbose(err)),
            _ => Error::KmsError(KmsError::Other(verbose(err))),
        }
    } else {
        classify_error(err)
    }
}

fn classify_encrypt_error(err: SdkError<EncryptError>) -> Error {
    if let SdkError::ServiceError(service_err) = &err {
        match &service_err.err() {
            EncryptError::NotFoundException(_) => Error::ApiNotFound(verbose(err)),
            EncryptError::InvalidKeyUsageException(_) => {
                Error::KmsError(KmsError::Other(verbose(err)))
            }
            EncryptError::DependencyTimeoutException(_) => Error::ApiTimeout(verbose(err)),
            EncryptError::KmsInternalException(_) => Error::ApiInternal(verbose(err)),
            _ => Error::KmsError(KmsError::Other(verbose(err))),
        }
    } else {
        classify_error(err)
    }
}

fn classify_error<E: std::error::Error + Send + Sync + 'static>(err: SdkError<E>) -> Error {
    match &err {
        SdkError::DispatchFailure(dispatch_failure) => {
            let maybe_credentials_err = dispatch_failure
                .as_connector_error()
                .and_then(|connector_err| std::error::Error::source(connector_err))
                .filter(|src_err| src_err.is::<CredentialsError>());
            if maybe_credentials_err.is_some() {
                Error::ApiAuthentication(verbose(err))
            } else {
                Error::ApiTimeout(verbose(err))
            }
        }
        e if is_retryable(e) => Error::ApiInternal(verbose(err)),
        _ => Error::KmsError(KmsError::Other(verbose(err))),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{report}")]
pub struct VerboseSdkError {
    report: String,

    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl VerboseSdkError {
    pub fn new<E>(err: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        Self {
            report: aws_sdk_kms::error::DisplayErrorContext(&err).to_string(),
            source: Box::new(err),
        }
    }
}

fn verbose<E>(err: SdkError<E>) -> aws_sdk_kms::error::BoxError
where
    E: std::error::Error + Send + Sync + 'static,
{
    Box::new(VerboseSdkError::new(err))
}

struct KmsClientDebug {
    region: String,
    endpoint: String,
}

impl std::fmt::Debug for KmsClientDebug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KmsClient")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_kms::config::Credentials;
    use aws_smithy_runtime::client::http::test_util::{ReplayEvent, StaticReplayClient};
    use aws_smithy_types::body::SdkBody;
    use cloud::kms::Location;
    use http::Uri;

    use super::*;

    #[tokio::test]
    async fn test_aws_kms() {
        let magic_contents = b"5678" as &[u8];
        let key_contents = vec![1u8; 32];
        let config = Config {
            key_id: KeyId::new("test_key_id".to_string()).unwrap(),
            vendor: String::new(),
            location: Location {
                region: "cn-north-1".to_string(),
                endpoint: String::new(),
            },
            encryption_context: BTreeMap::new(),
        };

        let resp = format!(
            "{{\"KeyId\": \"test_key_id\", \"Plaintext\": \"{}\", \"CiphertextBlob\": \"{}\" }}",
            base64::encode(key_contents.clone()),
            base64::encode(magic_contents)
        );

        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .method("POST")
                .uri(Uri::from_static("https://kms.cn-north-1.amazonaws.com.cn/"))
                .body(SdkBody::from(
                    "{\"KeyId\":\"test_key_id\",\"KeySpec\":\"AES_256\"}",
                ))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(resp))
                .unwrap(),
        )]);

        let creds = Credentials::from_keys("abc", "xyz", None);

        let aws_kms =
            AwsKms::new_with_creds_client(config.clone(), client.clone(), creds.clone()).unwrap();

        let data_key = aws_kms.generate_data_key().await.unwrap();

        assert_eq!(
            data_key.encrypted,
            EncryptedKey::new(magic_contents.to_vec()).unwrap()
        );
        assert_eq!(*data_key.plaintext, key_contents);

        client.assert_requests_match(&[]);

        let req = format!(
            "{{\"KeyId\":\"test_key_id\",\"CiphertextBlob\":\"{}\"}}",
            base64::encode(data_key.encrypted.clone().into_inner())
        );

        let resp = format!(
            "{{\"KeyId\": \"test_key_id\", \"Plaintext\": \"{}\", \"EncryptionAlgorithm\": \"SYMMETRIC_DEFAULT\" }}",
            base64::encode(key_contents.clone()),
        );

        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .uri(Uri::from_static("https://kms.cn-north-1.amazonaws.com.cn/"))
                .body(SdkBody::from(req))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(resp))
                .unwrap(),
        )]);

        let aws_kms = AwsKms::new_with_creds_client(config, client.clone(), creds).unwrap();

        let plaintext = aws_kms.decrypt_data_key(&data_key.encrypted).await.unwrap();
        assert_eq!(plaintext, key_contents);

        client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn test_aws_kms_encrypt_data_key() {
        let plaintext = vec![9u8; 32];
        let ciphertext = b"ciphertext-blob";
        let encryption_context =
            BTreeMap::from([("ExternalId".to_string(), "customer-84".to_string())]);
        let config = Config {
            key_id: KeyId::new("test_key_id".to_string()).unwrap(),
            vendor: String::new(),
            location: Location {
                region: "cn-north-1".to_string(),
                endpoint: "https://kms.cn-north-1.amazonaws.com.cn".to_owned(),
            },
            encryption_context,
        };

        let req = format!(
            "{{\"EncryptionContext\":{{\"ExternalId\":\"customer-84\"}},\"KeyId\":\"test_key_id\",\"Plaintext\":\"{}\"}}",
            base64::encode(plaintext.clone())
        );
        let resp = format!(
            "{{\"KeyId\":\"test_key_id\",\"CiphertextBlob\":\"{}\",\"EncryptionAlgorithm\":\"SYMMETRIC_DEFAULT\"}}",
            base64::encode(ciphertext)
        );

        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .method("POST")
                .uri(Uri::from_static("https://kms.cn-north-1.amazonaws.com.cn/"))
                .body(SdkBody::from(req))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(resp))
                .unwrap(),
        )]);

        let creds = Credentials::from_keys("abc", "xyz", None);
        let aws_kms = AwsKms::new_with_creds_client(config, client.clone(), creds).unwrap();

        let encrypted = aws_kms.encrypt_data_key(&plaintext).await.unwrap();
        assert_eq!(encrypted, EncryptedKey::new(ciphertext.to_vec()).unwrap());

        client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn test_explicit_kms_endpoint_is_pinned_after_sdk_configuration() {
        let replay = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .method("POST")
                .uri(Uri::from_static("http://127.0.0.1:4566/"))
                .body(SdkBody::from(r#"{"KeyId":"key","Plaintext":"Bwc="}"#))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(r#"{"CiphertextBlob":"AQI="}"#))
                .unwrap(),
        )]);
        let builder = aws_sdk_kms::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"))
            .credentials_provider(Credentials::from_keys("abc", "xyz", None))
            .http_client(replay.clone())
            .endpoint_url("https://untrusted.example")
            .use_fips(true)
            .use_dual_stack(true);
        let config = kms_client_config(builder, "http://127.0.0.1:4566");
        let response = Client::from_conf(config)
            .encrypt()
            .key_id("key")
            .plaintext(Blob::new(vec![7, 7]))
            .send()
            .await
            .unwrap();
        assert_eq!(response.ciphertext_blob().unwrap().as_ref(), &[1, 2]);
        replay.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn test_aws_kms_encrypts_to_local_http_endpoint() {
        use std::convert::Infallible;

        use hyper::{
            Body, Response, Server,
            service::{make_service_fn, service_fn},
        };

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let service = make_service_fn(|_| async {
            Ok::<_, Infallible>(service_fn(|request: hyper::Request<Body>| async {
                assert_eq!(request.headers()["x-amz-target"], "TrentService.Encrypt");
                let body = hyper::body::to_bytes(request.into_body()).await.unwrap();
                assert_eq!(body.as_ref(), br#"{"KeyId":"key","Plaintext":"Bwc="}"#);
                Ok::<_, Infallible>(Response::new(Body::from(r#"{"CiphertextBlob":"AQI="}"#)))
            }))
        });
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let server = Server::from_tcp(listener)
            .unwrap()
            .serve(service)
            .with_graceful_shutdown(async {
                let _ = stop_rx.await;
            });
        let task = tokio::spawn(server);
        let config = Config {
            key_id: KeyId::new("key".to_owned()).unwrap(),
            vendor: "aws".to_owned(),
            location: Location {
                region: "us-east-1".to_owned(),
                endpoint,
            },
            encryption_context: BTreeMap::new(),
        };
        let kms = AwsKms::new_with_creds_client(
            config,
            util::new_http_client(),
            Credentials::from_keys("test", "test", None),
        )
        .unwrap();
        assert_eq!(
            kms.encrypt_data_key(&[7, 7]).await.unwrap().as_slice(),
            &[1, 2]
        );
        drop(kms);
        stop_tx.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_kms_wrong_key_id() {
        let config = Config {
            key_id: KeyId::new("test_key_id".to_string()).unwrap(),
            vendor: String::new(),
            location: Location {
                region: "cn-north-1".to_string(),
                endpoint: String::new(),
            },
            encryption_context: BTreeMap::new(),
        };

        let enc_key = EncryptedKey::new(b"invalid".to_vec()).unwrap();

        let req = format!(
            "{{\"KeyId\":\"test_key_id\",\"CiphertextBlob\":\"{}\"}}",
            base64::encode(enc_key.clone().into_inner())
        );

        // IncorrectKeyException
        //
        // HTTP Status Code: 400
        // Json, see:
        // https://docs.aws.amazon.com/kms/latest/APIReference/API_Decrypt.html#API_Decrypt_Errors
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .uri(Uri::from_static("https://kms.cn-north-1.amazonaws.com.cn/"))
                .body(SdkBody::from(req))
                .unwrap(),
            http::Response::builder()
                .status(400)
                .body(SdkBody::from(
                    r#"{
                        "__type": "IncorrectKeyException",
                        "Message": "mock"
                    }"#,
                ))
                .unwrap(),
        )]);

        let creds = Credentials::from_keys("abc", "xyz", None);

        let aws_kms = AwsKms::new_with_creds_client(config, client.clone(), creds).unwrap();
        let fut = aws_kms.decrypt_data_key(&enc_key);

        match fut.await {
            Err(Error::KmsError(KmsError::WrongMasterKey(_))) => (),
            other => panic!("{:?}", other),
        }

        client.assert_requests_match(&[]);
    }

    #[tokio::test]
    async fn test_aws_kms_with_encryption_context() {
        let magic_contents = b"5678" as &[u8];
        let key_contents = vec![1u8; 32];
        let mut encryption_context = BTreeMap::new();
        encryption_context.insert("ExternalId".to_string(), "customer-42".to_string());
        let config = Config {
            key_id: KeyId::new("test_key_id".to_string()).unwrap(),
            vendor: String::new(),
            location: Location {
                region: "cn-north-1".to_string(),
                endpoint: String::new(),
            },
            encryption_context,
        };

        let resp = format!(
            "{{\"KeyId\": \"test_key_id\", \"Plaintext\": \"{}\", \"CiphertextBlob\": \"{}\" }}",
            base64::encode(key_contents.clone()),
            base64::encode(magic_contents)
        );

        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .method("POST")
                .uri(Uri::from_static("https://kms.cn-north-1.amazonaws.com.cn/"))
                .body(SdkBody::from(
                    "{\"KeyId\":\"test_key_id\",\"EncryptionContext\":{\"ExternalId\":\"customer-42\"},\"KeySpec\":\"AES_256\"}",
                ))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(resp))
                .unwrap(),
        )]);

        let creds = Credentials::from_keys("abc", "xyz", None);
        let aws_kms =
            AwsKms::new_with_creds_client(config.clone(), client.clone(), creds.clone()).unwrap();

        let data_key = aws_kms.generate_data_key().await.unwrap();
        assert_eq!(
            data_key.encrypted,
            EncryptedKey::new(magic_contents.to_vec()).unwrap()
        );
        assert_eq!(*data_key.plaintext, key_contents);

        client.assert_requests_match(&[]);

        let req = format!(
            "{{\"CiphertextBlob\":\"{}\",\"EncryptionContext\":{{\"ExternalId\":\"customer-42\"}},\"KeyId\":\"test_key_id\"}}",
            base64::encode(data_key.encrypted.clone().into_inner())
        );

        let resp = format!(
            "{{\"KeyId\": \"test_key_id\", \"Plaintext\": \"{}\", \"EncryptionAlgorithm\": \"SYMMETRIC_DEFAULT\" }}",
            base64::encode(key_contents.clone()),
        );

        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder()
                .uri(Uri::from_static("https://kms.cn-north-1.amazonaws.com.cn/"))
                .body(SdkBody::from(req))
                .unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::from(resp))
                .unwrap(),
        )]);

        let aws_kms = AwsKms::new_with_creds_client(config, client.clone(), creds).unwrap();
        let plaintext = aws_kms.decrypt_data_key(&data_key.encrypted).await.unwrap();
        assert_eq!(plaintext, key_contents);

        client.assert_requests_match(&[]);
    }

    #[tokio::test]
    #[ignore = "FIXME: enable this (or move this to an integration test)"]
    async fn test_aws_kms_localstack() {
        let config = Config {
            key_id: KeyId::new("cbf4ef24-982d-4fd3-a75b-b95aaec84860".to_string()).unwrap(),
            vendor: String::new(),
            location: Location {
                region: "us-east-1".to_string(),
                endpoint: "http://localhost:4566".to_string(),
            },
            encryption_context: BTreeMap::new(),
        };

        let creds =
            Credentials::from_keys("testUser".to_string(), "testAccessKey".to_string(), None);
        let aws_kms =
            AwsKms::new_with_creds_client(config, util::new_http_client(), creds).unwrap();

        let data_key = aws_kms.generate_data_key().await.unwrap();
        let plaintext = aws_kms.decrypt_data_key(&data_key.encrypted).await.unwrap();

        assert_eq!(plaintext, data_key.plaintext.clone());
    }
}
