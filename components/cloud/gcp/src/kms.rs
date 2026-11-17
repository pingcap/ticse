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

//! Cloud KMS wrapping of CSE master keys.
//!
//! Cloud KMS encrypts locally generated master keys and decrypts persisted
//! ciphertext. The engine uses CryptoKey names, so Google selects the primary
//! version when encrypting and recovers the original version when decrypting.
//! Nonempty encryption contexts are encoded as sorted-key JSON and
//! authenticated as additional data. Empty contexts retain the legacy
//! ciphertext format.

use std::{collections::BTreeMap, convert::TryInto, time::Duration};

use hyper::{Body, Client, Request, client::HttpConnector};
use hyper_tls::HttpsConnector;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tame_oauth::gcp::{TokenOrRequest, TokenProvider, TokenProviderWrapper};

use crate::gcs::{to_hyper_request, to_oauth_response};

const DEFAULT_KMS_ENDPOINT: &str = "https://cloudkms.googleapis.com";
const CLOUD_PLATFORM_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const KMS_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, thiserror::Error)]
pub enum GcpKmsError {
    #[error("http error: {0}")]
    Http(#[from] hyper::Error),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("invalid response: {0}")]
    InvalidResponse(String),
    #[error("credentials error: {0}")]
    Credentials(String),
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("base64 error: {0}")]
    Base64(#[from] base64::DecodeError),
    #[error("Cloud KMS request timed out")]
    Timeout,
    #[error("Cloud KMS HTTP {status}: {code}")]
    Service { status: u16, code: String },
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EncryptRequest {
    plaintext: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    additional_authenticated_data: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DecryptRequest<'a> {
    ciphertext: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    additional_authenticated_data: Option<String>,
}

#[derive(Deserialize)]
struct EncryptResponse {
    ciphertext: String,
}

#[derive(Deserialize)]
struct DecryptResponse {
    plaintext: String,
}

fn authenticated_data(context: &BTreeMap<String, String>) -> Result<Option<String>, GcpKmsError> {
    if context.is_empty() {
        Ok(None)
    } else {
        Ok(Some(base64::encode(serde_json::to_vec(context)?)))
    }
}

/// Wraps a 32-byte master key with a Cloud KMS CryptoKey's primary version.
/// The returned bytes are Google's opaque ciphertext, compatible with legacy
/// externally generated ciphertext. A nonempty context must also be supplied
/// when decrypting the key.
pub async fn encrypt_master_key(
    plaintext: &[u8],
    key_id: &str,
    endpoint: &str,
    encryption_context: &BTreeMap<String, String>,
) -> Result<Vec<u8>, GcpKmsError> {
    if plaintext.len() != 32 {
        return Err(GcpKmsError::InvalidRequest(
            "master key must be 32 bytes".to_owned(),
        ));
    }
    let response: EncryptResponse = request(
        "encrypt",
        &EncryptRequest {
            plaintext: base64::encode(plaintext),
            additional_authenticated_data: authenticated_data(encryption_context)?,
        },
        key_id,
        endpoint,
    )
    .await?;
    let ciphertext = base64::decode(response.ciphertext)?;
    if ciphertext.is_empty() {
        return Err(GcpKmsError::InvalidResponse(
            "empty master key ciphertext".to_owned(),
        ));
    }
    Ok(ciphertext)
}

/// Unwraps a master key using a full CryptoKey resource name:
/// `projects/*/locations/*/keyRings/*/cryptoKeys/*`.
/// Google selects the original key version from the ciphertext. Empty endpoint
/// selects the global Cloud KMS API; overrides must use HTTPS.
pub async fn decrypt_master_key(
    cipher_text: &str,
    key_id: &str,
    endpoint: &str,
    encryption_context: &BTreeMap<String, String>,
) -> Result<Vec<u8>, GcpKmsError> {
    let response: DecryptResponse = request(
        "decrypt",
        &DecryptRequest {
            ciphertext: cipher_text,
            additional_authenticated_data: authenticated_data(encryption_context)?,
        },
        key_id,
        endpoint,
    )
    .await?;
    let plaintext = base64::decode(response.plaintext)?;
    if plaintext.len() != 32 {
        return Err(GcpKmsError::InvalidResponse(
            "master key must be 32 bytes".to_owned(),
        ));
    }
    Ok(plaintext)
}

async fn request<T: DeserializeOwned>(
    operation: &str,
    payload: &impl Serialize,
    key_id: &str,
    endpoint: &str,
) -> Result<T, GcpKmsError> {
    validate_key_name(key_id)?;
    let endpoint = if endpoint.is_empty() {
        DEFAULT_KMS_ENDPOINT
    } else {
        endpoint
    };
    // Validate before fetching credentials or sending plaintext to an override.
    require_https(endpoint)?;
    let uri = format!(
        "{}/v1/{}:{}",
        endpoint.trim_end_matches('/'),
        key_id,
        operation
    );
    let client = Client::builder().build(HttpsConnector::new());
    tokio::time::timeout(KMS_REQUEST_TIMEOUT, async {
        let auth = access_token(&client).await?;
        send_request(&client, &uri, auth, payload).await
    })
    .await
    .map_err(|_| GcpKmsError::Timeout)?
}

async fn send_request<T: DeserializeOwned>(
    client: &Client<HttpsConnector<HttpConnector>, Body>,
    uri: &str,
    auth: hyper::header::HeaderValue,
    payload: &impl Serialize,
) -> Result<T, GcpKmsError> {
    let req = Request::post(uri)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .header(hyper::header::AUTHORIZATION, auth)
        .body(Body::from(serde_json::to_vec(payload)?))
        .map_err(|e| GcpKmsError::InvalidRequest(e.to_string()))?;
    let resp = client.request(req).await?;
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body()).await?;
    if !status.is_success() {
        // Keep the structured error code without logging an arbitrary body
        // that might echo plaintext submitted by the encrypt operation.
        let code = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v.get("error")?.get("status")?.as_str().map(str::to_owned))
            .unwrap_or_else(|| "unknown Cloud KMS error".to_owned());
        return Err(GcpKmsError::Service {
            status: status.as_u16(),
            code,
        });
    }
    Ok(serde_json::from_slice(&body)?)
}

fn require_https(endpoint: &str) -> Result<(), GcpKmsError> {
    let url = url::Url::parse(endpoint)
        .map_err(|e| GcpKmsError::InvalidRequest(format!("invalid kms endpoint: {e}")))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(GcpKmsError::InvalidRequest(
            "kms endpoint must be an HTTPS origin without credentials, path, query or fragment"
                .to_owned(),
        ));
    }
    Ok(())
}

fn validate_key_name(key_id: &str) -> Result<(), GcpKmsError> {
    let parts: Vec<&str> = key_id.split('/').collect();
    let shaped = parts.len() == 8
        && parts[0] == "projects"
        && parts[2] == "locations"
        && parts[4] == "keyRings"
        && parts[6] == "cryptoKeys"
        && parts.iter().all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        });
    if !shaped {
        return Err(GcpKmsError::InvalidRequest(
            "master key id must be a Cloud KMS CryptoKey resource name (projects/*/locations/*/keyRings/*/cryptoKeys/*)".to_owned()
        ));
    }
    Ok(())
}

/// Builds the Authorization header from Application Default Credentials.
///
/// `get_default_provider` walks the standard chain -
/// GOOGLE_APPLICATION_CREDENTIALS, then gcloud's
/// application_default_credentials.json, then the GCE metadata server - which
/// is what makes this work under Workload Identity on GKE: there is no service
/// account key to mount, and the metadata server hands out a token for the
/// Google service account the Kubernetes service account is bound to.
async fn access_token(
    client: &Client<HttpsConnector<HttpConnector>, Body>,
) -> Result<hyper::header::HeaderValue, GcpKmsError> {
    let provider = TokenProviderWrapper::get_default_provider()
        .map_err(|e| GcpKmsError::Credentials(format!("load default credentials failed: {}", e)))?
        .ok_or_else(|| {
            GcpKmsError::Credentials(
                "no GCP credentials found: set GOOGLE_APPLICATION_CREDENTIALS, run \
                 `gcloud auth application-default login`, or run on GCE/GKE with a \
                 service account attached"
                    .to_owned(),
            )
        })?;

    let token = match provider
        .get_token(&[CLOUD_PLATFORM_SCOPE])
        .map_err(|e| GcpKmsError::Credentials(format!("get token failed: {}", e)))?
    {
        TokenOrRequest::Token(token) => token,
        // The metadata-server and end-user providers hand back a request to
        // run rather than a token, and expect the response fed back so they
        // can cache it.
        TokenOrRequest::Request {
            request,
            scope_hash,
            ..
        } => {
            let request = to_hyper_request(request).map_err(|e| {
                GcpKmsError::InvalidRequest(format!(
                    "build token request: {}",
                    std::io::Error::from(e)
                ))
            })?;
            let resp = client.request(request).await?;
            let (parts, body) = resp.into_parts();
            let body = hyper::body::to_bytes(body).await?;
            let status = parts.status;
            if !status.is_success() {
                return Err(GcpKmsError::Credentials(format!(
                    "token endpoint returned {}: {}",
                    status,
                    String::from_utf8_lossy(&body)
                )));
            }
            provider
                .parse_token_response(
                    scope_hash,
                    to_oauth_response(parts, body).map_err(|e| {
                        GcpKmsError::InvalidResponse(format!(
                            "build token response: {}",
                            std::io::Error::from(e)
                        ))
                    })?,
                )
                .map_err(|e| GcpKmsError::Credentials(format!("parse token failed: {}", e)))?
        }
    };

    let value: http1::HeaderValue = token
        .try_into()
        .map_err(|e| GcpKmsError::Credentials(format!("build auth header failed: {}", e)))?;
    hyper::header::HeaderValue::from_bytes(value.as_bytes())
        .map_err(|e| GcpKmsError::Credentials(format!("invalid auth header: {}", e)))
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        sync::{Arc, Mutex},
    };

    use hyper::{
        Response, Server, StatusCode,
        service::{make_service_fn, service_fn},
    };
    use serde_json::json;

    use super::*;

    const KEY: &str = "projects/p/locations/us-east4/keyRings/serverless/cryptoKeys/k";

    #[test]
    fn test_validate_key_name_accepts_crypto_key() {
        validate_key_name(KEY).unwrap();
    }

    #[test]
    fn test_validate_key_name_rejects_other_shapes() {
        // An AWS alias, which is what a config copied from an EKS stack has.
        assert!(validate_key_name("alias/prod-us-east-1-f01-key").is_err());
        // A CryptoKeyVersion. Symmetric decrypt takes the key itself.
        assert!(validate_key_name(&format!("{}/cryptoKeyVersions/1", KEY)).is_err());
        // A key ring, one level short.
        assert!(validate_key_name("projects/p/locations/us-east4/keyRings/serverless").is_err());
        // Right shape, empty component.
        assert!(
            validate_key_name("projects//locations/us-east4/keyRings/serverless/cryptoKeys/k")
                .is_err()
        );
        assert!(validate_key_name("").is_err());
    }

    #[test]
    fn test_decrypt_request_is_camel_case_json() {
        let payload = serde_json::to_string(&DecryptRequest {
            ciphertext: "Zm9v",
            additional_authenticated_data: None,
        })
        .unwrap();
        assert_eq!(payload, r#"{"ciphertext":"Zm9v"}"#);
    }

    #[test]
    fn test_decrypt_response_parses_plaintext() {
        let resp: DecryptResponse =
            serde_json::from_str(r#"{"plaintext":"Zm9v","plaintextCrc32c":"1"}"#).unwrap();
        assert_eq!(resp.plaintext, "Zm9v");
        assert!(serde_json::from_str::<DecryptResponse>(r#"{"usedPrimary":true}"#).is_err());
    }

    #[test]
    fn test_kms_endpoint_must_be_https() {
        // HttpsConnector serves plain http too, so nothing below this check
        // would stop a bearer token going out in clear text.
        require_https("https://us-east4-cloudkms.googleapis.com").unwrap();
        require_https(DEFAULT_KMS_ENDPOINT).unwrap();

        for rejected in [
            "http://cloudkms.googleapis.com",
            "cloudkms.googleapis.com",
            "",
            "https://user:password@cloudkms.googleapis.com",
            "https://cloudkms.googleapis.com?redirect=elsewhere",
            "https://cloudkms.googleapis.com/other-api",
            "https://cloudkms.googleapis.com#fragment",
        ] {
            let err = require_https(rejected).unwrap_err().to_string();
            assert!(err.contains("kms endpoint"), "unexpected error: {}", err);
        }
    }

    #[tokio::test]
    async fn test_encrypt_decrypt_protocol_preserves_authenticated_context() {
        let plaintext = [7; 32];
        let ciphertext = [9; 64];
        let context = BTreeMap::from([
            ("keyspace".to_owned(), "42".to_owned()),
            ("tenant".to_owned(), "customer".to_owned()),
        ]);
        let aad = authenticated_data(&context).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let received = calls.clone();
        let service = make_service_fn(move |_| {
            let received = received.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                    let received = received.clone();
                    async move {
                        assert_eq!(request.headers()["authorization"], "Bearer test-token");
                        let path = request.uri().path().to_owned();
                        let body = hyper::body::to_bytes(request.into_body()).await.unwrap();
                        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        received.lock().unwrap().push((path.clone(), payload));
                        let result = if path.ends_with(":encrypt") {
                            json!({"ciphertext": base64::encode(ciphertext)})
                        } else {
                            json!({"plaintext": base64::encode(plaintext)})
                        };
                        Ok::<_, Infallible>(Response::new(Body::from(result.to_string())))
                    }
                }))
            }
        });
        let server = Server::bind(&([127, 0, 0, 1], 0).into()).serve(service);
        let endpoint = format!("http://{}", server.local_addr());
        let task = tokio::spawn(server);
        let client = Client::builder().build(HttpsConnector::new());
        let auth = hyper::header::HeaderValue::from_static("Bearer test-token");

        // Exercise the transport without fetching real cloud credentials.
        let encrypted: EncryptResponse = send_request(
            &client,
            &format!("{endpoint}/v1/{KEY}:encrypt"),
            auth.clone(),
            &EncryptRequest {
                plaintext: base64::encode(plaintext),
                additional_authenticated_data: aad.clone(),
            },
        )
        .await
        .unwrap();
        let decrypted: DecryptResponse = send_request(
            &client,
            &format!("{endpoint}/v1/{KEY}:decrypt"),
            auth,
            &DecryptRequest {
                ciphertext: &encrypted.ciphertext,
                additional_authenticated_data: aad.clone(),
            },
        )
        .await
        .unwrap();
        assert_eq!(base64::decode(decrypted.plaintext).unwrap(), plaintext);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, format!("/v1/{KEY}:encrypt"));
        assert_eq!(calls[0].1["plaintext"], base64::encode(plaintext));
        assert_eq!(calls[1].1["ciphertext"], base64::encode(ciphertext));
        for (_, payload) in calls.iter() {
            assert_eq!(
                payload["additionalAuthenticatedData"],
                aad.as_ref().unwrap().as_str()
            );
        }
        let encoded_context = base64::decode(aad.unwrap()).unwrap();
        assert_eq!(
            serde_json::from_slice::<BTreeMap<String, String>>(&encoded_context).unwrap(),
            context
        );
        task.abort();
    }

    #[tokio::test]
    async fn test_kms_permission_failure_is_not_treated_as_key_material() {
        let server = Server::bind(&([127, 0, 0, 1], 0).into()).serve(make_service_fn(|_| async {
            Ok::<_, Infallible>(service_fn(|_| async {
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(StatusCode::FORBIDDEN)
                        .body(Body::from(r#"{"error":{"status":"PERMISSION_DENIED"}}"#))
                        .unwrap(),
                )
            }))
        }));
        let uri = format!("http://{}/v1/{KEY}:encrypt", server.local_addr());
        let task = tokio::spawn(server);
        let client = Client::builder().build(HttpsConnector::new());
        let result: Result<EncryptResponse, _> = send_request(
            &client,
            &uri,
            hyper::header::HeaderValue::from_static("Bearer test-token"),
            &EncryptRequest {
                plaintext: base64::encode([7; 32]),
                additional_authenticated_data: None,
            },
        )
        .await;
        let Err(error) = result else {
            panic!("accepted a permission error")
        };
        assert!(error.to_string().contains("PERMISSION_DENIED"));
        task.abort();
    }

    #[tokio::test]
    async fn test_invalid_key_name_fails_before_loading_credentials() {
        for key in [
            format!("{KEY}?alt=media"),
            format!("{KEY}#fragment"),
            format!("{KEY}%2fother"),
            "projects/p/locations/global/keyRings/r/cryptoKeys/..".to_owned(),
        ] {
            let error = encrypt_master_key(&[7; 32], &key, "", &BTreeMap::new())
                .await
                .unwrap_err();
            assert!(matches!(error, GcpKmsError::InvalidRequest(_)));
        }
        assert!(authenticated_data(&BTreeMap::new()).unwrap().is_none());
    }
}
