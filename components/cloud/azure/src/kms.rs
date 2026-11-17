// Copyright 2026 PingCAP, Inc.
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

//! Azure Key Vault wrapping of CSE master keys with RSA-OAEP-256.
//!
//! The opaque ciphertext stores the resolved key version as well as the wrapped
//! bytes. A versionless configured key can advance to a new primary version
//! without making previously wrapped master keys unreadable.

use std::{sync::Arc, time::Duration};

use azure_core::{
    HttpClient, Method, Request,
    auth::TokenCredential,
    headers::{AUTHORIZATION, CONTENT_TYPE},
};
use azure_identity::DefaultAzureCredential;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use url::Url;

const API_VERSION: &str = "2025-07-01";
const ALGORITHM: &str = "RSA-OAEP-256";
const TOKEN_SCOPE: &str = "https://vault.azure.net/.default";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Errors from Azure Key Vault configuration, authentication and key
/// operations.
#[derive(Debug, thiserror::Error)]
pub enum AzureKmsError {
    #[error("invalid Azure KMS configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid Azure KMS response: {0}")]
    InvalidResponse(String),
    #[error("Azure KMS request failed: {0}")]
    Azure(#[from] azure_core::Error),
    #[error("Azure KMS HTTP client: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Azure KMS JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Azure KMS base64: {0}")]
    Base64(#[from] base64::DecodeError),
    #[error("Azure KMS request timed out")]
    Timeout,
    #[error("Azure Key Vault HTTP {status}: {code}")]
    Service { status: u16, code: String },
}

#[derive(Clone)]
struct KeyId {
    url: Url,
    name: String,
    version: Option<String>,
}

impl KeyId {
    fn parse(value: &str) -> Result<Self, AzureKmsError> {
        let url = Url::parse(value)
            .map_err(|_| AzureKmsError::InvalidConfig("invalid key ID URL".to_owned()))?;
        let host = url.host_str().unwrap_or_default();
        let vault = host.strip_suffix(".vault.azure.net").unwrap_or_default();
        // Key IDs are also destinations when no endpoint override is supplied.
        // Restrict them to Azure vaults before obtaining an access token. An
        // explicit HTTPS endpoint override is governed by CSE's target allowlist.
        if url.scheme() != "https"
            || url.port().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || !(3..=24).contains(&vault.len())
            || !valid_segment(vault)
            || value.contains(['%', '\\'])
            || value.split('/').any(|part| part == "." || part == "..")
        {
            return Err(AzureKmsError::InvalidConfig(
                "key ID must be https://<vault>.vault.azure.net/keys/<name>[/<version>]".to_owned(),
            ));
        }
        let parts: Vec<_> = url
            .path()
            .strip_prefix('/')
            .unwrap_or_default()
            .split('/')
            .collect();
        if !(parts.len() == 2 || parts.len() == 3)
            || !parts[0].eq_ignore_ascii_case("keys")
            || parts[1].len() > 127
            || !parts[1..].iter().all(|part| valid_segment(part))
        {
            return Err(AzureKmsError::InvalidConfig(
                "key ID must contain a key name and an optional version".to_owned(),
            ));
        }
        let name = parts[1].to_owned();
        let version = parts.get(2).map(|part| (*part).to_owned());
        Ok(Self { url, name, version })
    }

    fn check_resolved(&self, resolved: &Self) -> Result<(), AzureKmsError> {
        if self.url.origin() != resolved.url.origin()
            || !self.name.eq_ignore_ascii_case(&resolved.name)
            || resolved.version.is_none()
            || self.version.as_ref().is_some_and(|v| {
                !resolved
                    .version
                    .as_ref()
                    .is_some_and(|r| v.eq_ignore_ascii_case(r))
            })
        {
            return Err(AzureKmsError::InvalidResponse(
                "wrapped key does not belong to the configured vault, key and version".to_owned(),
            ));
        }
        Ok(())
    }
}

fn valid_segment(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

// Format 1 always uses RSA-OAEP-256. Never reinterpret it when adding
// algorithms.
#[derive(Serialize, Deserialize)]
struct WrappedMasterKey {
    version: u8,
    key_id: String,
    ciphertext: String,
}

#[derive(Serialize)]
struct KeyOperation<'a> {
    alg: &'a str,
    value: &'a str,
}

#[derive(Deserialize)]
struct KeyOperationResult {
    kid: String,
    value: String,
}

#[derive(Deserialize)]
struct KeyBundle {
    key: KeyReference,
}

#[derive(Deserialize)]
struct KeyReference {
    kid: String,
}

struct KeyVaultClient {
    key: KeyId,
    endpoint: Option<Url>,
    http: Arc<dyn HttpClient>,
    credential: Arc<dyn TokenCredential>,
}

impl KeyVaultClient {
    fn new(key_id: &str, endpoint: &str) -> Result<Self, AzureKmsError> {
        Self::with_client(
            key_id,
            endpoint,
            Arc::new(
                reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(REQUEST_TIMEOUT)
                    .build()?,
            ),
            Arc::new(DefaultAzureCredential::default()),
        )
    }

    fn with_client(
        key_id: &str,
        endpoint: &str,
        http: Arc<dyn HttpClient>,
        credential: Arc<dyn TokenCredential>,
    ) -> Result<Self, AzureKmsError> {
        let key = KeyId::parse(key_id)?;
        let endpoint = if endpoint.is_empty() {
            None
        } else {
            let url = Url::parse(endpoint)
                .map_err(|_| AzureKmsError::InvalidConfig("invalid endpoint URL".to_owned()))?;
            if url.scheme() != "https"
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
            {
                return Err(AzureKmsError::InvalidConfig(
                    "endpoint must be an HTTPS origin without credentials, path, query or fragment"
                        .to_owned(),
                ));
            }
            Some(url)
        };
        Ok(Self {
            key,
            endpoint,
            http,
            credential,
        })
    }

    async fn send<T: DeserializeOwned>(
        &self,
        key: &KeyId,
        operation: Option<&str>,
        value: &str,
    ) -> Result<T, AzureKmsError> {
        let mut url = self.endpoint.as_ref().unwrap_or(&key.url).clone();
        let mut path = key.url.path().to_owned();
        if let Some(operation) = operation {
            path.push('/');
            path.push_str(operation);
        }
        url.set_path(&path);
        url.set_query(Some(&format!("api-version={API_VERSION}")));
        let mut request = Request::new(
            url,
            if operation.is_some() {
                Method::Post
            } else {
                Method::Get
            },
        );
        if operation.is_some() {
            request.insert_header(CONTENT_TYPE, "application/json");
            request.set_json(&KeyOperation {
                alg: ALGORITHM,
                value,
            })?;
        }
        let token = self.credential.get_token(&[TOKEN_SCOPE]).await?;
        request.insert_header(AUTHORIZATION, format!("Bearer {}", token.token.secret()));
        let response = self.http.execute_request(&request).await?;
        let status = response.status();
        let body = response.into_body().collect().await?;
        if !status.is_success() {
            // Error bodies can be supplied by proxies. Do not log arbitrary
            // response content, which could echo the submitted plaintext.
            let code = serde_json::from_slice::<serde_json::Value>(&body)
                .ok()
                .and_then(|v| v.get("error")?.get("code")?.as_str().map(str::to_owned))
                .unwrap_or_else(|| "unknown Key Vault error".to_owned());
            return Err(AzureKmsError::Service {
                status: status.into(),
                code,
            });
        }
        Ok(serde_json::from_slice(&body)?)
    }

    async fn wrap(&self, plaintext: &[u8]) -> Result<Vec<u8>, AzureKmsError> {
        if plaintext.len() != 32 {
            return Err(AzureKmsError::InvalidConfig(
                "master key must be 32 bytes".to_owned(),
            ));
        }
        let key = if self.key.version.is_some() {
            self.key.clone()
        } else {
            let bundle: KeyBundle = self.send(&self.key, None, "").await?;
            let resolved = KeyId::parse(&bundle.key.kid)?;
            self.key.check_resolved(&resolved)?;
            resolved
        };
        let value = base64::encode_config(plaintext, base64::URL_SAFE_NO_PAD);
        let result: KeyOperationResult = self.send(&key, Some("wrapkey"), &value).await?;
        let resolved = KeyId::parse(&result.kid)?;
        key.check_resolved(&resolved)?;
        if base64::decode_config(&result.value, base64::URL_SAFE_NO_PAD)?.is_empty() {
            return Err(AzureKmsError::InvalidResponse(
                "empty wrapped master key".to_owned(),
            ));
        }
        Ok(serde_json::to_vec(&WrappedMasterKey {
            version: 1,
            key_id: resolved.url.to_string(),
            ciphertext: result.value,
        })?)
    }

    async fn unwrap(&self, ciphertext: &[u8]) -> Result<Vec<u8>, AzureKmsError> {
        let wrapped: WrappedMasterKey = serde_json::from_slice(ciphertext)?;
        if wrapped.version != 1 {
            return Err(AzureKmsError::InvalidConfig(
                "unsupported wrapped key format".to_owned(),
            ));
        }
        let key = KeyId::parse(&wrapped.key_id)?;
        self.key.check_resolved(&key)?;
        if base64::decode_config(&wrapped.ciphertext, base64::URL_SAFE_NO_PAD)?.is_empty() {
            return Err(AzureKmsError::InvalidConfig(
                "empty wrapped master key".to_owned(),
            ));
        }
        let result: KeyOperationResult = self
            .send(&key, Some("unwrapkey"), &wrapped.ciphertext)
            .await?;
        key.check_resolved(&KeyId::parse(&result.kid)?)?;
        let plaintext = base64::decode_config(&result.value, base64::URL_SAFE_NO_PAD)?;
        if plaintext.len() != 32 {
            return Err(AzureKmsError::InvalidResponse(
                "master key must be 32 bytes".to_owned(),
            ));
        }
        Ok(plaintext)
    }
}

/// Wraps a 32-byte CSE master key using an RSA or RSA-HSM Azure Key Vault key.
/// The key ID is a Key Vault URL, optionally versioned. Versionless IDs require
/// keys/get in addition to keys/wrapKey. The result persists the resolved
/// version. Credentials follow the Azure SDK's environment/workload identity,
/// managed identity and Azure CLI chain. An endpoint override must be an HTTPS
/// origin.
pub async fn encrypt_master_key(
    plaintext: &[u8],
    key_id: &str,
    endpoint: &str,
) -> Result<Vec<u8>, AzureKmsError> {
    let client = KeyVaultClient::new(key_id, endpoint)?;
    tokio::time::timeout(REQUEST_TIMEOUT, client.wrap(plaintext))
        .await
        .map_err(|_| AzureKmsError::Timeout)?
}

/// Unwraps the base64-encoded opaque ciphertext returned by encrypt_master_key.
/// Uses its persisted key version, and rejects a different vault/key before
/// obtaining credentials. Requires keys/unwrapKey on that version.
pub async fn decrypt_master_key(
    ciphertext: &str,
    key_id: &str,
    endpoint: &str,
) -> Result<Vec<u8>, AzureKmsError> {
    let client = KeyVaultClient::new(key_id, endpoint)?;
    let ciphertext = base64::decode(ciphertext)?;
    tokio::time::timeout(REQUEST_TIMEOUT, client.unwrap(&ciphertext))
        .await
        .map_err(|_| AzureKmsError::Timeout)?
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use azure_core::{Body, Response, StatusCode, auth::AccessToken, headers::Headers};
    use serde_json::{Value, json};

    use super::*;

    const KEY: &str = "https://cse-test.vault.azure.net/keys/customer-key";
    const V1: &str = "https://cse-test.vault.azure.net/keys/customer-key/version1";
    const V2: &str = "https://cse-test.vault.azure.net/keys/customer-key/version2";

    #[derive(Debug, Default)]
    struct TestCredential {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl TokenCredential for TestCredential {
        async fn get_token(&self, scopes: &[&str]) -> azure_core::Result<AccessToken> {
            assert_eq!(scopes, [TOKEN_SCOPE]);
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(AccessToken::new(
                "test-token",
                azure_core::date::parse_rfc3339("2030-01-01T00:00:00Z").unwrap(),
            ))
        }

        async fn clear_cache(&self) -> azure_core::Result<()> {
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct TestHttp {
        requests: Mutex<Vec<Request>>,
        responses: Mutex<VecDeque<(StatusCode, Value)>>,
    }

    #[async_trait::async_trait]
    impl HttpClient for TestHttp {
        async fn execute_request(&self, request: &Request) -> azure_core::Result<Response> {
            assert_eq!(
                request.headers().get_str(&AUTHORIZATION).unwrap(),
                "Bearer test-token"
            );
            self.requests.lock().unwrap().push(request.clone());
            let (status, body) = self.responses.lock().unwrap().pop_front().unwrap();
            let body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
            Ok(Response::new(
                status,
                Headers::new(),
                Box::pin(futures::stream::once(async move { Ok(body) })),
            ))
        }
    }

    fn client(
        key_id: &str,
        responses: Vec<(StatusCode, Value)>,
    ) -> (KeyVaultClient, Arc<TestHttp>, Arc<TestCredential>) {
        let http = Arc::new(TestHttp::default());
        *http.responses.lock().unwrap() = responses.into();
        let credential = Arc::new(TestCredential::default());
        let client =
            KeyVaultClient::with_client(key_id, "", http.clone(), credential.clone()).unwrap();
        (client, http, credential)
    }

    fn operation_result(key: &str, value: &[u8]) -> (StatusCode, Value) {
        (
            StatusCode::Ok,
            json!({
                "kid": key,
                "value": base64::encode_config(value, base64::URL_SAFE_NO_PAD),
            }),
        )
    }

    #[tokio::test]
    async fn test_old_master_key_uses_persisted_version_after_rotation() {
        let (client, http, _) = client(
            KEY,
            vec![
                (StatusCode::Ok, json!({"key": {"kid": V1}})),
                operation_result(V1, &[0xa1; 256]),
                (StatusCode::Ok, json!({"key": {"kid": V2}})),
                operation_result(V2, &[0xa2; 256]),
                operation_result(V1, &[7; 32]),
            ],
        );

        // Wrap before and after the customer's latest key version changes.
        let original = client.wrap(&[7; 32]).await.unwrap();
        let rotated = client.wrap(&[9; 32]).await.unwrap();
        let first: WrappedMasterKey = serde_json::from_slice(&original).unwrap();
        let second: WrappedMasterKey = serde_json::from_slice(&rotated).unwrap();
        assert_eq!(first.key_id, V1);
        assert_eq!(second.key_id, V2);

        // Recovery must unwrap with the original version, without resolving latest.
        assert_eq!(client.unwrap(&original).await.unwrap(), [7; 32]);
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[0].method(), &Method::Get);
        assert_eq!(
            requests[1].url().path(),
            "/keys/customer-key/version1/wrapkey"
        );
        assert_eq!(
            requests[3].url().path(),
            "/keys/customer-key/version2/wrapkey"
        );
        assert_eq!(
            requests[4].url().path(),
            "/keys/customer-key/version1/unwrapkey"
        );
        let Body::Bytes(body) = requests[1].body() else {
            panic!("expected JSON body")
        };
        let payload: Value = serde_json::from_slice(body).unwrap();
        assert_eq!(payload["alg"], "RSA-OAEP-256");
        assert_eq!(
            payload["value"],
            base64::encode_config([7; 32], base64::URL_SAFE_NO_PAD)
        );
        assert!(http.responses.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_versioned_key_wrap_does_not_require_get_permission() {
        let (client, http, _) = client(V1, vec![operation_result(V1, &[3; 256])]);
        client.wrap(&[7; 32]).await.unwrap();
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method(), &Method::Post);
    }

    #[tokio::test]
    async fn test_unwrap_rejects_wrong_key_and_unknown_format_before_authentication() {
        let (client, http, credential) = client(V1, vec![]);
        for (version, key_id) in [
            (2, V1),
            (1, KEY),
            (1, V2),
            (
                1,
                "https://other-vault.vault.azure.net/keys/customer-key/version1",
            ),
            (
                1,
                "https://cse-test.vault.azure.net/keys/other-key/version1",
            ),
            (1, "https://attacker.example/keys/customer-key/version1"),
        ] {
            let wrapped = serde_json::to_vec(&WrappedMasterKey {
                version,
                key_id: key_id.to_owned(),
                ciphertext: base64::encode_config([3; 256], base64::URL_SAFE_NO_PAD),
            })
            .unwrap();
            client.unwrap(&wrapped).await.unwrap_err();
        }
        assert_eq!(credential.calls.load(Ordering::SeqCst), 0);
        assert!(http.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_wrap_propagates_permission_failure_without_response_body() {
        let (client, ..) = client(
            V1,
            vec![(
                StatusCode::Forbidden,
                json!({"error": {"code": "Forbidden", "message": "do not expose submitted plaintext"}}),
            )],
        );
        let error = client.wrap(&[7; 32]).await.unwrap_err();
        assert!(matches!(error, AzureKmsError::Service { status: 403, .. }));
        assert!(error.to_string().contains("Forbidden"));
        assert!(!error.to_string().contains("submitted plaintext"));
    }

    #[tokio::test]
    async fn test_wrap_rejects_wrong_response_key_and_empty_ciphertext() {
        for response in [
            operation_result(V2, &[3; 256]),
            operation_result(V1, &[]),
            (StatusCode::Ok, json!({"kid": V1})),
        ] {
            let (client, ..) = client(V1, vec![response]);
            client.wrap(&[7; 32]).await.unwrap_err();
        }
    }

    #[tokio::test]
    async fn test_unwrap_rejects_disabled_key_and_invalid_plaintext() {
        let wrapped = serde_json::to_vec(&WrappedMasterKey {
            version: 1,
            key_id: V1.to_owned(),
            ciphertext: base64::encode_config([3; 256], base64::URL_SAFE_NO_PAD),
        })
        .unwrap();
        for response in [
            (
                StatusCode::Forbidden,
                json!({"error": {"code": "KeyDisabled"}}),
            ),
            operation_result(V1, &[]),
            operation_result(V1, &[7; 31]),
        ] {
            let (client, ..) = client(KEY, vec![response]);
            client.unwrap(&wrapped).await.unwrap_err();
        }
    }

    #[test]
    fn test_key_id_and_endpoint_reject_untrusted_destinations() {
        for key in [
            "http://cse-test.vault.azure.net/keys/key",
            "https://127.0.0.1/keys/key",
            "https://cse-test.vault.azure.net.attacker.example/keys/key",
            "https://nested.cse-test.vault.azure.net/keys/key",
            "https://user@cse-test.vault.azure.net/keys/key",
            "https://cse-test.vault.azure.net/keys/key?extra=value",
            "https://cse-test.vault.azure.net/keys/key#fragment",
            "https://cse-test.vault.azure.net/keys/key%2fother",
            "https://cse-test.vault.azure.net/keys/../keys/key",
            "https://cse-test.vault.azure.net/secrets/key",
        ] {
            assert!(KeyId::parse(key).is_err(), "accepted {}", key);
        }
        for endpoint in [
            "http://localhost",
            "https://user@example.com",
            "https://example.com/path",
        ] {
            assert!(
                KeyVaultClient::with_client(
                    KEY,
                    endpoint,
                    Arc::new(TestHttp::default()),
                    Arc::new(TestCredential::default())
                )
                .is_err()
            );
        }
    }

    #[test]
    fn test_key_identifiers_are_case_insensitive() {
        let configured = KeyId::parse(&V1.to_ascii_uppercase()).unwrap();
        let returned = KeyId::parse(V1).unwrap();
        configured.check_resolved(&returned).unwrap();
        KeyId::parse(&KEY.to_ascii_uppercase())
            .unwrap()
            .check_resolved(&returned)
            .unwrap();
    }
}
