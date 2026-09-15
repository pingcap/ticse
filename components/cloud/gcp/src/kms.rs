// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Cloud KMS master key decryption.
//!
//! Decrypt only, matching the tencentcloud and volcengine crates. The master
//! key ciphertext is minted out of band and handed to the process in
//! configuration; at runtime the only KMS operation the storage engine needs is
//! `Decrypt`, so nothing here generates a key and `cloud_encryption` reports
//! `UnsupportedVendor` if something asks it to.
//!
//! That split buys a narrower grant on GCP than the equivalent AWS deployment
//! has: the workload identity only needs `roles/cloudkms.cryptoKeyDecrypter`,
//! while whoever mints the ciphertext holds the encrypter role separately.
//!
//! Cloud KMS has no `GenerateDataKeyWithoutPlaintext`, so minting is two steps
//! out of band - obtain 32 random bytes, then `Encrypt` them - and the wrapped
//! key does pass through the minting process in plaintext, which the AWS flow
//! avoids. That is a deliberate, documented tradeoff made when the key is
//! created, and it does not affect this path.

use std::convert::TryInto;

use hyper::{Body, Client, Request, body::Bytes, client::HttpConnector};
use hyper_tls::HttpsConnector;
use serde::{Deserialize, Serialize};
use tame_oauth::gcp::{TokenOrRequest, TokenProvider, TokenProviderWrapper};

/// Cloud KMS is a global service with regional endpoints; the key's own
/// resource name carries its location, so the default needs no region.
const DEFAULT_KMS_ENDPOINT: &str = "https://cloudkms.googleapis.com";

/// `cloudkms.cryptoKeyDecrypter` is granted on the key, not through a scope,
/// but the access token still has to carry a scope wide enough to reach the
/// API. cloud-platform is the only one Cloud KMS accepts.
const CLOUD_PLATFORM_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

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
}

#[derive(Serialize)]
struct DecryptRequest<'a> {
    /// Base64 of the wrapped key. `MasterKeyConfig::cipher_text` is already
    /// base64 and Cloud KMS wants base64 in JSON, so it passes straight
    /// through rather than being decoded and re-encoded.
    ciphertext: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DecryptResponse {
    plaintext: Option<String>,
}

/// Decrypts a master key with Cloud KMS.
///
/// `key_id` is the full CryptoKey resource name,
/// Rejects a KMS endpoint that is not https.
fn require_https(endpoint: &str) -> Result<(), GcpKmsError> {
    let uri: http::Uri = endpoint.parse().map_err(|e| {
        GcpKmsError::InvalidRequest(format!("invalid kms endpoint {endpoint}: {e}"))
    })?;
    match uri.scheme_str() {
        Some("https") => Ok(()),
        _ => Err(GcpKmsError::InvalidRequest(format!(
            "kms endpoint must be https, got {endpoint}"
        ))),
    }
}

/// `projects/*/locations/*/keyRings/*/cryptoKeys/*`. Unlike AWS there is no
/// alias indirection - the resource path is the identity - and unlike the
/// other vendors here there is no separate region argument, because the
/// location is part of that path.
///
/// `endpoint` overrides the API host; empty means the global endpoint. A
/// regional one (`https://us-east4-cloudkms.googleapis.com`) is the reason this
/// is configurable at all.
pub async fn decrypt_master_key(
    cipher_text: &str,
    key_id: &str,
    endpoint: &str,
) -> Result<Vec<u8>, GcpKmsError> {
    validate_key_name(key_id)?;

    let endpoint = if endpoint.is_empty() {
        DEFAULT_KMS_ENDPOINT
    } else {
        endpoint.trim_end_matches('/')
    };
    // Before a token is fetched, not after: HttpsConnector serves plain HTTP
    // too, so an http:// override would put the bearer token on the wire in
    // clear text. This covers the KMS API host only - the GCE metadata server
    // the token itself comes from is http by design.
    require_https(endpoint)?;
    let uri = format!("{}/v1/{}:decrypt", endpoint, key_id);

    let client = Client::builder().build(HttpsConnector::new());
    let auth = access_token(&client).await?;

    let payload = serde_json::to_vec(&DecryptRequest {
        ciphertext: cipher_text,
    })?;
    let req = Request::post(&uri)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .header(hyper::header::AUTHORIZATION, auth)
        .body(Body::from(payload))
        .map_err(|e| GcpKmsError::InvalidRequest(e.to_string()))?;

    let resp = client.request(req).await?;
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body()).await?;
    if !status.is_success() {
        // The body carries Google's structured error, which distinguishes the
        // cases an operator has to tell apart: PERMISSION_DENIED on the key,
        // the key not existing, and a ciphertext that was wrapped by a
        // different key. Passing it through verbatim is worth more than any
        // classification this function could invent.
        return Err(GcpKmsError::InvalidResponse(format!(
            "kms http error {}: {}",
            status,
            String::from_utf8_lossy(&body)
        )));
    }

    let resp: DecryptResponse = serde_json::from_slice(&body)?;
    // Cloud KMS omits `plaintext` rather than returning an empty string when
    // the wrapped key was empty, so an absent field is a real error and not a
    // zero-length key.
    let plaintext = resp
        .plaintext
        .ok_or_else(|| GcpKmsError::InvalidResponse("kms response missing plaintext".to_owned()))?;
    Ok(base64::decode(plaintext)?)
}

/// Fails fast on anything that is not a CryptoKey resource name.
///
/// Without this an AWS-style `alias/...` key id, or a CryptoKeyVersion path
/// copied from the console, produces a 404 from a URL the operator never sees.
/// Symmetric decrypt takes the key, not the version: Cloud KMS picks the
/// version from the ciphertext itself.
fn validate_key_name(key_id: &str) -> Result<(), GcpKmsError> {
    let parts: Vec<&str> = key_id.split('/').collect();
    let shaped = parts.len() == 8
        && parts[0] == "projects"
        && parts[2] == "locations"
        && parts[4] == "keyRings"
        && parts[6] == "cryptoKeys"
        && !parts[1].is_empty()
        && !parts[3].is_empty()
        && !parts[5].is_empty()
        && !parts[7].is_empty();
    if !shaped {
        return Err(GcpKmsError::InvalidRequest(format!(
            "master key id must be a Cloud KMS CryptoKey resource name \
             (projects/*/locations/*/keyRings/*/cryptoKeys/*), got {:?}",
            key_id
        )));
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
            let resp = client.request(to_hyper_request(request)?).await?;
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
                .parse_token_response(scope_hash, to_oauth_response(parts, body)?)
                .map_err(|e| GcpKmsError::Credentials(format!("parse token failed: {}", e)))?
        }
    };

    let value: http1::HeaderValue = token
        .try_into()
        .map_err(|e| GcpKmsError::Credentials(format!("build auth header failed: {}", e)))?;
    hyper::header::HeaderValue::from_bytes(value.as_bytes())
        .map_err(|e| GcpKmsError::Credentials(format!("invalid auth header: {}", e)))
}

// tame-oauth speaks http 1.x while hyper 0.14 speaks http 0.2, so requests and
// responses have to be rebuilt across the two. gcs.rs carries equivalent
// helpers; they are not shared because they are written against that module's
// RequestError, and widening that error type to serve both would touch the GCS
// path for no benefit to it. Worth unifying if a third caller appears.
fn to_hyper_request(request: http1::Request<Vec<u8>>) -> Result<Request<Body>, GcpKmsError> {
    let (parts, body) = request.into_parts();
    let mut builder = Request::builder()
        .method(parts.method.as_str())
        .uri(parts.uri.to_string());
    for (name, value) in &parts.headers {
        builder = builder.header(name.as_str(), value.as_bytes());
    }
    builder
        .body(Body::from(body))
        .map_err(|e| GcpKmsError::InvalidRequest(format!("build token request: {}", e)))
}

fn to_oauth_response(
    parts: http::response::Parts,
    body: Bytes,
) -> Result<http1::Response<Bytes>, GcpKmsError> {
    let mut builder = http1::Response::builder().status(parts.status.as_u16());
    for (name, value) in &parts.headers {
        builder = builder.header(name.as_str(), value.as_bytes());
    }
    builder
        .body(body)
        .map_err(|e| GcpKmsError::InvalidResponse(format!("build token response: {}", e)))
}

#[cfg(test)]
mod tests {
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
        let payload = serde_json::to_string(&DecryptRequest { ciphertext: "Zm9v" }).unwrap();
        assert_eq!(payload, r#"{"ciphertext":"Zm9v"}"#);
    }

    #[test]
    fn test_decrypt_response_parses_plaintext() {
        let resp: DecryptResponse =
            serde_json::from_str(r#"{"plaintext":"Zm9v","plaintextCrc32c":"1"}"#).unwrap();
        assert_eq!(resp.plaintext.as_deref(), Some("Zm9v"));
        let resp: DecryptResponse = serde_json::from_str(r#"{"usedPrimary":true}"#).unwrap();
        assert!(resp.plaintext.is_none());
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
        ] {
            let err = require_https(rejected).unwrap_err().to_string();
            assert!(err.contains("kms endpoint"), "unexpected error: {}", err);
        }
    }
}
