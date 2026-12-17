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

use std::{collections::HashMap, io};

use azure_core::http::ClientOptions;
use azure_storage_blob::{BlobContainerClient, BlobServiceClient, BlobServiceClientOptions};

/// Builds a Blob client from a SAS connection string. Account-key and
/// development-storage authentication are unsupported. Errors omit credentials.
pub fn container_client_from_connection_string(
    connection_string: &str,
    container: &str,
    options: ClientOptions,
) -> io::Result<BlobContainerClient> {
    let mut fields = HashMap::new();
    for field in connection_string
        .split(';')
        .filter(|s| !s.trim().is_empty())
    {
        let (name, value) = field.split_once('=').ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Azure connection string field",
            )
        })?;
        fields.insert(name.trim(), value.trim());
    }
    match fields.get("UseDevelopmentStorage") {
        Some(&"true") => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Azure SharedKey authentication is unsupported; use a SAS connection string with an explicit BlobEndpoint for Azurite",
            ));
        }
        Some(&"false") | None => {}
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid UseDevelopmentStorage",
            ));
        }
    }
    // Preserve SAS precedence when both credential fields are present.
    let sas = fields.get("SharedAccessSignature").filter(|sas| !sas.is_empty())
        .ok_or_else(|| {
            if fields.contains_key("AccountKey") {
                io::Error::new(io::ErrorKind::Unsupported,
                    "Azure SharedKey authentication is unsupported; use SAS or Azure identity credentials")
            } else {
                io::Error::new(io::ErrorKind::InvalidInput, "Azure connection string missing SAS token")
            }
        })?;
    let endpoint = if let Some(endpoint) = fields.get("BlobEndpoint") {
        endpoint.to_string()
    } else {
        let account = fields
            .get("AccountName")
            .filter(|account| !account.is_empty())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Azure connection string missing account name",
                )
            })?;
        let protocol = fields
            .get("DefaultEndpointsProtocol")
            .copied()
            .unwrap_or("https");
        if !matches!(protocol, "http" | "https") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Azure endpoint protocol",
            ));
        }
        let suffix = fields
            .get("EndpointSuffix")
            .copied()
            .unwrap_or("core.windows.net");
        format!("{protocol}://{account}.blob.{suffix}")
    };
    let mut url = url::Url::parse(&endpoint).map_err(io::Error::other)?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Azure Blob endpoint",
        ));
    }
    url.query_pairs_mut()
        .extend_pairs(url::form_urlencoded::parse(
            sas.trim_start_matches('?').as_bytes(),
        ));
    let service = BlobServiceClient::new(
        url,
        None,
        Some(BlobServiceClientOptions {
            client_options: options,
            ..Default::default()
        }),
    )
    .map_err(io::Error::other)?;
    Ok(service.blob_container_client(container))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_connection_string_preserves_sas_and_endpoint() {
        for (connection, expected) in [
            (
                " DefaultEndpointsProtocol = https ;AccountName= acct ;SharedAccessSignature= sv=1&sig=a%2Bb%3D ",
                "https://acct.blob.core.windows.net/container?sv=1&sig=a%2Bb%3D",
            ),
            (
                "AccountName=acct;AccountKey=unused-secret;SharedAccessSignature=sv=1&sig=a%2Bb%3D",
                "https://acct.blob.core.windows.net/container?sv=1&sig=a%2Bb%3D",
            ),
            (
                "AccountName=acct;SharedAccessSignature=sv=1&sig=test;EndpointSuffix=core.chinacloudapi.cn",
                "https://acct.blob.core.chinacloudapi.cn/container?sv=1&sig=test",
            ),
            (
                "AccountName=acct;SharedAccessSignature=sv=1&sig=test;BlobEndpoint=http://localhost:10000/acct",
                "http://localhost:10000/acct/container?sv=1&sig=test",
            ),
            (
                "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=1&sig=a%2Bb%3D",
                "https://acct.blob.core.windows.net/container?sv=1&sig=a%2Bb%3D",
            ),
            (
                "BlobEndpoint=http://localhost:10000/acct;SharedAccessSignature=sv=1&sig=test",
                "http://localhost:10000/acct/container?sv=1&sig=test",
            ),
        ] {
            let client = container_client_from_connection_string(
                connection,
                "container",
                ClientOptions::default(),
            )
            .unwrap();
            assert_eq!(client.url().as_str(), expected);
        }
    }

    #[test]
    fn test_connection_string_requires_account_without_explicit_endpoint() {
        for connection in [
            "SharedAccessSignature=sv=1&sig=secret-signature",
            "AccountName=;SharedAccessSignature=sv=1&sig=secret-signature",
        ] {
            let error = container_client_from_connection_string(
                connection,
                "container",
                ClientOptions::default(),
            )
            .err()
            .unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(
                error.to_string(),
                "Azure connection string missing account name"
            );
        }
    }

    #[test]
    fn test_connection_string_rejects_shared_key_without_disclosing_credentials() {
        for connection in [
            "AccountName=acct;AccountKey=secret-key",
            "UseDevelopmentStorage=true",
        ] {
            let error = container_client_from_connection_string(
                connection,
                "container",
                ClientOptions::default(),
            )
            .err()
            .unwrap();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert!(!error.to_string().contains("secret-key"));
        }
    }
}
