// Copyright 2026 PingCAP, Inc.

//! Azure Key Vault master key decryption.
//!
//! Decrypt only, matching the tencentcloud, volcengine and gcp crates. The
//! master key ciphertext is minted out of band and handed to the process in
//! configuration; at runtime the only Key Vault operation the storage engine
//! needs is unwrapping it, so nothing here wraps a key and `cloud_encryption`
//! reports `UnsupportedVendor` if something asks it to.
//!
//! This uses `unwrapKey` rather than `decrypt`, even though for an RSA key the
//! two are the same RSA-OAEP operation on the wire. They are separate
//! permissions: Azure RBAC grants the `keys/unwrap/action` data action
//! independently of `keys/decrypt/action`, and a key can be created with its
//! `keyOps` limited to `wrapKey`/`unwrapKey`. Picking unwrap is what lets the
//! workload identity hold unwrap alone - the same narrowing the gcp crate gets
//! from `roles/cloudkms.cryptoKeyDecrypter` - and it is the operation the other
//! Azure CMK integrations (Storage, Disk Encryption, SQL TDE) use to protect a
//! data encryption key with a customer key. The minting side has to match: it
//! must call `wrapKey` with the same algorithm, on a key whose `keyOps` include
//! `wrapKey`.
//!
//! Key Vault has no `GenerateDataKeyWithoutPlaintext`, so minting is two steps
//! out of band - obtain 32 random bytes, then `wrapKey` them - and the master
//! key does pass through the minting process in plaintext, which the AWS flow
//! avoids. That is a deliberate, documented tradeoff made when the key is
//! created, and it does not affect this path.

use azure_core::auth::TokenCredential;
use azure_identity::DefaultAzureCredential;
use hyper::{Body, Client, Request};
use hyper_tls::HttpsConnector;
use serde::{Deserialize, Serialize};
use url::Url;

/// Data-plane API version. 7.4 is generally available on both Key Vault and
/// Managed HSM, and the crypto operations used here have not changed shape
/// since 7.0, so this is pinned rather than tracking the newest version.
const API_VERSION: &str = "7.4";

/// A Key Vault (as opposed to a Managed HSM) only holds RSA and EC keys, and
/// EC keys cannot wrap, so an RSA key is the only thing a master key can be
/// wrapped with here. Of the RSA wrap algorithms Key Vault offers, RSA1_5 and
/// RSA-OAEP (SHA-1) are deprecated, which leaves exactly one - so there is
/// nothing to configure. A Managed HSM AES key encryption key would need an
/// algorithm threaded through `MasterKeyConfig`; that is not supported.
const WRAP_ALGORITHM: &str = "RSA-OAEP-256";

/// The token audience is the Key Vault *service*, not the individual vault,
/// which is why this is a constant and not derived from the vault name.
const VAULT_SCOPE: &str = "https://vault.azure.net/.default";

/// Managed HSM serves the same crypto REST surface from a different host under
/// a different audience. Asking for a `vault.azure.net` token and presenting it
/// to a Managed HSM yields a 401 that reads like an RBAC misconfiguration, so
/// derive the audience from the host the key id already names.
const MANAGED_HSM_SCOPE: &str = "https://managedhsm.azure.net/.default";
const MANAGED_HSM_HOST_SUFFIX: &str = ".managedhsm.azure.net";

#[derive(Debug, thiserror::Error)]
pub enum AzureKmsError {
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
struct UnwrapKeyRequest<'a> {
    alg: &'a str,
    /// Base64url of the wrapped key. Key Vault's crypto payloads are
    /// JWE-flavoured, so unlike every other vendor here the ciphertext cannot
    /// be passed through from config verbatim.
    value: &'a str,
}

#[derive(Deserialize)]
struct UnwrapKeyResponse {
    value: Option<String>,
}

/// Decrypts a master key with Azure Key Vault.
///
/// `key_id` is the versioned Key Vault key identifier,
/// `https://<vault>.vault.azure.net/keys/<name>/<version>`. That is the `kid`
/// Key Vault stamps on every response, so it is the form an operator already
/// has; it carries the vault host, which is per-vault rather than per-region,
/// so there is no service endpoint to default to and no separate region
/// argument.
///
/// The version is required. Cloud KMS picks the key version out of the
/// ciphertext, but a Key Vault wrapped key carries no key identity at all: a
/// versionless identifier resolves to whatever the current version is, so it
/// would keep working until the key is rotated and then fail to unwrap. The
/// version that wrapped the key is part of the configuration, and this fails
/// fast when it is missing rather than after someone rotates.
///
/// `endpoint` overrides the vault host from `key_id`, leaving its key path
/// alone; empty means use the host in `key_id`. It exists so a deployment can
/// be pointed at a different vault - a staging one, or a Managed HSM - without
/// rewriting the key path, and to keep the field doing the same job it does for
/// the other vendors.
pub async fn decrypt_master_key(
    cipher_text: &str,
    key_id: &str,
    endpoint: &str,
) -> Result<Vec<u8>, AzureKmsError> {
    // Resolving the URL is also what validates that it is https. That happens
    // before the token is fetched, not after: HttpsConnector serves plain HTTP
    // too, so an http:// key id or endpoint override would put the bearer token
    // on the wire in clear text.
    let url = resolve_unwrap_url(key_id, endpoint)?;

    let wrapped = decode_base64(cipher_text)?;
    let value = base64::encode_config(&wrapped, base64::URL_SAFE_NO_PAD);
    let payload = serde_json::to_vec(&UnwrapKeyRequest {
        alg: WRAP_ALGORITHM,
        value: &value,
    })?;

    let auth = access_token(token_scope(&url)).await?;

    let client = Client::builder().build(HttpsConnector::new());
    let req = Request::post(url.as_str())
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .header(hyper::header::AUTHORIZATION, auth)
        .body(Body::from(payload))
        .map_err(|e| AzureKmsError::InvalidRequest(e.to_string()))?;

    let resp = client.request(req).await?;
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body()).await?;
    if !status.is_success() {
        // The body carries Key Vault's structured error, which distinguishes
        // the cases an operator has to tell apart: Forbidden because the
        // identity lacks unwrap, KeyNotFound for a wrong name or version, and
        // BadParameter for a ciphertext that was wrapped by a different key or
        // with a different algorithm. Passing it through verbatim is worth more
        // than any classification this function could invent.
        return Err(AzureKmsError::InvalidResponse(format!(
            "kms http error {}: {}",
            status,
            String::from_utf8_lossy(&body)
        )));
    }

    let resp: UnwrapKeyResponse = serde_json::from_slice(&body)?;
    // Key Vault omits `value` rather than returning an empty string when there
    // is nothing to return, so an absent field is a real error and not a
    // zero-length key.
    let value = resp
        .value
        .ok_or_else(|| AzureKmsError::InvalidResponse("kms response missing value".to_owned()))?;
    decode_base64(&value)
}

/// Builds the `unwrapKey` URL from the configured key id and endpoint.
fn resolve_unwrap_url(key_id: &str, endpoint: &str) -> Result<Url, AzureKmsError> {
    let key_id_url = parse_https(key_id, "master key id")?;
    let (name, version) = parse_key_path(&key_id_url)?;

    let mut url = if endpoint.is_empty() {
        key_id_url
    } else {
        parse_https(endpoint, "kms endpoint")?
    };
    url.set_path(&format!("/keys/{}/{}/unwrapkey", name, version));
    url.set_query(Some(&format!("api-version={}", API_VERSION)));
    Ok(url)
}

/// Parses a URL and rejects anything that is not https.
fn parse_https(raw: &str, what: &str) -> Result<Url, AzureKmsError> {
    let url: Url = raw
        .parse()
        .map_err(|e| AzureKmsError::InvalidRequest(format!("invalid {} {:?}: {}", what, raw, e)))?;
    if url.scheme() != "https" {
        return Err(AzureKmsError::InvalidRequest(format!(
            "{} must be an https URL, got {:?}",
            what, raw
        )));
    }
    Ok(url)
}

/// Fails fast on anything that is not a versioned Key Vault key identifier.
///
/// Without this a secret or certificate identifier, or the versionless key id
/// the portal shows on the key's overview page, produces a 404 or - worse - an
/// unwrap against the wrong key version, from a URL the operator never sees.
fn parse_key_path(url: &Url) -> Result<(String, String), AzureKmsError> {
    let segments: Vec<&str> = match url.path_segments() {
        Some(segments) => segments.filter(|s| !s.is_empty()).collect(),
        None => Vec::new(),
    };
    match segments.as_slice() {
        ["keys", name, version] => Ok(((*name).to_owned(), (*version).to_owned())),
        _ => Err(AzureKmsError::InvalidRequest(format!(
            "master key id must be a versioned Key Vault key identifier \
             (https://<vault>.vault.azure.net/keys/<name>/<version>), got {:?}",
            url.as_str()
        ))),
    }
}

/// Picks the token audience for the host the key lives on.
fn token_scope(url: &Url) -> &'static str {
    match url.host_str() {
        Some(host) if host.ends_with(MANAGED_HSM_HOST_SUFFIX) => MANAGED_HSM_SCOPE,
        _ => VAULT_SCOPE,
    }
}

/// Decodes base64 in either alphabet, padded or not.
///
/// `MasterKeyConfig::cipher_text` is documented as base64 and the AWS and GCP
/// paths read it as the standard alphabet, but Key Vault hands the wrapped key
/// back as unpadded base64url, so a value copied straight out of the minting
/// step carries `-` and `_` where standard base64 has `+` and `/`. Both
/// spellings describe the same bytes and the alphabets disagree only on those
/// two characters, so normalize instead of rejecting: a master key that fails
/// to decode here keeps the whole store from starting.
fn decode_base64(encoded: &str) -> Result<Vec<u8>, AzureKmsError> {
    let mut normalized: String = encoded
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    let remainder = normalized.len() % 4;
    if remainder != 0 {
        normalized.push_str(&"=".repeat(4 - remainder));
    }
    Ok(base64::decode(normalized)?)
}

/// Builds the Authorization header from the default Azure credential chain.
///
/// `DefaultAzureCredential` tries, in order, the environment, the instance
/// metadata service, and the Azure CLI. On AKS it is the first of those that
/// applies: under Workload Identity the admission webhook injects
/// `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` and `AZURE_FEDERATED_TOKEN_FILE`, and
/// `EnvironmentCredential` exchanges that projected service account token for
/// an Azure AD token. There is no client secret to mount - which is the whole
/// point - and the fact that workload identity arrives through the environment
/// source rather than a source of its own is not obvious from the crate's name
/// for it.
async fn access_token(scope: &str) -> Result<String, AzureKmsError> {
    let credential = DefaultAzureCredential::default();
    let token = credential.get_token(&[scope]).await.map_err(|e| {
        AzureKmsError::Credentials(format!(
            "no Azure credentials for {}: {}. Run on AKS with Workload Identity, \
             set AZURE_CLIENT_ID/AZURE_TENANT_ID/AZURE_CLIENT_SECRET, or run \
             `az login`",
            scope, e
        ))
    })?;
    Ok(format!("Bearer {}", token.token.secret()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "https://kv-serverless.vault.azure.net/keys/cse-master/1a2b3c";

    #[test]
    fn test_resolve_unwrap_url_from_key_identifier() {
        let url = resolve_unwrap_url(KEY, "").unwrap();
        assert_eq!(
            url.as_str(),
            "https://kv-serverless.vault.azure.net/keys/cse-master/1a2b3c/unwrapkey\
             ?api-version=7.4"
        );
    }

    #[test]
    fn test_resolve_unwrap_url_endpoint_overrides_vault_host() {
        let url = resolve_unwrap_url(KEY, "https://hsm-serverless.managedhsm.azure.net").unwrap();
        assert_eq!(
            url.as_str(),
            "https://hsm-serverless.managedhsm.azure.net/keys/cse-master/1a2b3c/unwrapkey\
             ?api-version=7.4"
        );
        // A trailing slash on the endpoint is not an extra path segment.
        let url = resolve_unwrap_url(KEY, "https://other.vault.azure.net/").unwrap();
        assert_eq!(
            url.as_str(),
            "https://other.vault.azure.net/keys/cse-master/1a2b3c/unwrapkey?api-version=7.4"
        );
    }

    #[test]
    fn test_resolve_unwrap_url_rejects_plain_http() {
        // The bearer token would otherwise go out in clear text.
        assert!(resolve_unwrap_url("http://kv.vault.azure.net/keys/k/1", "").is_err());
        assert!(resolve_unwrap_url(KEY, "http://kv.vault.azure.net").is_err());
    }

    #[test]
    fn test_resolve_unwrap_url_rejects_other_key_id_shapes() {
        // Versionless: it would follow the current version and break on
        // rotation.
        assert!(resolve_unwrap_url("https://kv.vault.azure.net/keys/cse-master", "").is_err());
        // A secret, not a key.
        assert!(resolve_unwrap_url("https://kv.vault.azure.net/secrets/cse-master/1", "").is_err());
        // A Cloud KMS resource name, which is what a config copied from a GKE
        // stack has.
        assert!(resolve_unwrap_url("projects/p/locations/l/keyRings/r/cryptoKeys/k", "").is_err());
        // The vault itself, with no key path at all.
        assert!(resolve_unwrap_url("https://kv.vault.azure.net", "").is_err());
        assert!(resolve_unwrap_url("", "").is_err());
    }

    #[test]
    fn test_token_scope_follows_the_host() {
        let vault = resolve_unwrap_url(KEY, "").unwrap();
        assert_eq!(token_scope(&vault), VAULT_SCOPE);
        let hsm = resolve_unwrap_url(KEY, "https://hsm.managedhsm.azure.net").unwrap();
        assert_eq!(token_scope(&hsm), MANAGED_HSM_SCOPE);
    }

    #[test]
    fn test_unwrap_key_request_is_json_with_base64url_value() {
        let payload = serde_json::to_string(&UnwrapKeyRequest {
            alg: WRAP_ALGORITHM,
            value: "-_8",
        })
        .unwrap();
        assert_eq!(payload, r#"{"alg":"RSA-OAEP-256","value":"-_8"}"#);
    }

    #[test]
    fn test_unwrap_key_response_parses_value() {
        let resp: UnwrapKeyResponse =
            serde_json::from_str(r#"{"kid":"https://kv/keys/k/1","value":"Zm9v"}"#).unwrap();
        assert_eq!(resp.value.as_deref(), Some("Zm9v"));
        let resp: UnwrapKeyResponse =
            serde_json::from_str(r#"{"kid":"https://kv/keys/k/1"}"#).unwrap();
        assert!(resp.value.is_none());
    }

    #[test]
    fn test_decode_base64_accepts_both_alphabets_and_missing_padding() {
        // The two bytes 0xFB 0xFF are `+/8=` in standard base64 and `-_8` in
        // unpadded base64url; both have to reach the same wrapped key.
        let expected = vec![0xfb_u8, 0xff];
        assert_eq!(decode_base64("+/8=").unwrap(), expected);
        assert_eq!(decode_base64("-_8").unwrap(), expected);
        assert_eq!(decode_base64("-_8=").unwrap(), expected);
        assert_eq!(decode_base64("").unwrap(), Vec::<u8>::new());
        assert!(decode_base64("not base64!").is_err());
    }
}
