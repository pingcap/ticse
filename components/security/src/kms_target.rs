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

use cloud_encryption::KmsVendor;
use url::Url;

use crate::SecurityConfig;

/// A custom KMS destination trusted by the deployment administrator.
/// Vendor, region, and canonical endpoint must all match the requested target.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct TrustedKmsEndpoint {
    pub vendor: String,
    pub region: String,
    pub endpoint: String,
}

impl TrustedKmsEndpoint {
    /// Rejects malformed targets during startup rather than on first use.
    pub fn validate(&self) -> Result<(), String> {
        parse_vendor(&self.vendor)?;
        validate_region(&self.region)?;
        canonical_endpoint(&self.endpoint)?;
        Ok(())
    }
}

impl SecurityConfig {
    /// Resolves and authorizes a gen-meta KMS destination before any key is
    /// decrypted or generated. Returns the region and endpoint to pass to KMS,
    /// pinning defaults so later SDK resolution cannot change the target.
    pub async fn resolve_kms_target(
        &self,
        vendor: &str,
        region: &str,
        endpoint: &str,
    ) -> Result<(String, String), String> {
        let vendor = parse_vendor(vendor)?;
        let (region, default_endpoint) = match vendor {
            KmsVendor::Aws => aws::AwsKms::default_endpoint(region)
                .await
                .map_err(|e| format!("failed to resolve AWS KMS target: {e}"))?,
            KmsVendor::Aliyun => {
                let region = if region.is_empty() {
                    std::env::var(aliyun::REGION_ID)
                        .map_err(|_| "Aliyun KMS region is required".to_owned())?
                } else {
                    region.to_owned()
                };
                validate_region(&region)?;
                let endpoint = format!("https://kms.{region}.aliyuncs.com");
                (region, endpoint)
            }
            _ => unreachable!(), // parse_vendor accepts only these network providers.
        };
        if endpoint.is_empty() {
            return Ok((region, canonical_endpoint(&default_endpoint)?));
        }
        let endpoint = canonical_endpoint(endpoint)?;
        if endpoint == canonical_endpoint(&default_endpoint)? {
            return Ok((region, endpoint));
        }
        for target in &self.trusted_kms_endpoints {
            if target.vendor.parse::<KmsVendor>().ok() == Some(vendor)
                && target.region == region
                && canonical_endpoint(&target.endpoint)? == endpoint
            {
                return Ok((region, endpoint));
            }
        }
        Err("KMS target is not listed in security.trusted-kms-endpoints".to_owned())
    }
}

fn parse_vendor(vendor: &str) -> Result<KmsVendor, String> {
    match vendor.parse::<KmsVendor>() {
        Ok(vendor @ (KmsVendor::Aws | KmsVendor::Aliyun)) => Ok(vendor),
        _ => Err(format!("unsupported KMS target vendor: {vendor}")),
    }
}

fn validate_region(region: &str) -> Result<(), String> {
    if !cloud::kms::is_valid_region(region) {
        return Err(format!("invalid KMS target region: {region}"));
    }
    Ok(())
}

fn canonical_endpoint(endpoint: &str) -> Result<String, String> {
    if endpoint.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err("KMS endpoint cannot contain whitespace".to_owned());
    }
    let url = Url::parse(endpoint).map_err(|e| format!("invalid KMS endpoint: {e}"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || url.host_str().is_some_and(|host| host.contains('*'))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("KMS endpoint must be an HTTP(S) URL without credentials, query, fragment, or wildcards".to_owned());
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_target() -> TrustedKmsEndpoint {
        TrustedKmsEndpoint {
            vendor: "aws".to_owned(),
            region: "us-east-1".to_owned(),
            endpoint: "http://localhost:4566".to_owned(),
        }
    }

    #[tokio::test]
    async fn test_kms_target_allows_official_defaults_and_pins_them() {
        let config = SecurityConfig::default();
        for (vendor, region, expected) in [
            ("AWS", "us-east-1", "https://kms.us-east-1.amazonaws.com"),
            (
                "aws",
                "cn-north-1",
                "https://kms.cn-north-1.amazonaws.com.cn",
            ),
            (
                "aliyun",
                "cn-hangzhou",
                "https://kms.cn-hangzhou.aliyuncs.com",
            ),
        ] {
            let (actual_region, endpoint) =
                config.resolve_kms_target(vendor, region, "").await.unwrap();
            assert_eq!(actual_region, region);
            assert_eq!(endpoint, expected);
            assert_eq!(
                config
                    .resolve_kms_target(vendor, region, &format!("{expected}/"))
                    .await
                    .unwrap()
                    .1,
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_kms_target_requires_matching_vendor_region_and_endpoint() {
        let config = SecurityConfig {
            trusted_kms_endpoints: vec![local_target()],
            ..Default::default()
        };
        let (_, endpoint) = config
            .resolve_kms_target("Aws", "us-east-1", "http://LOCALHOST:4566/")
            .await
            .unwrap();
        assert_eq!(endpoint, "http://localhost:4566");
        for (vendor, region, endpoint) in [
            ("aliyun", "us-east-1", "http://localhost:4566"),
            ("aws", "us-west-2", "http://localhost:4566"),
            ("aws", "us-east-1", "http://localhost:4567"),
            ("aws", "us-east-1", "https://localhost:4566"),
            ("aws", "us-east-1", "http://localhost.attacker.test:4566"),
            ("aws", "us-east-1", "http://localhost:4566/other-path"),
            ("aws", "us-east-1", "http://localhost:4566@attacker.test"),
        ] {
            config
                .resolve_kms_target(vendor, region, endpoint)
                .await
                .unwrap_err();
        }
        SecurityConfig::default()
            .resolve_kms_target("aws", "us-east-1", "http://localhost:4566")
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn test_kms_target_rejects_region_url_injection() {
        for region in [
            "",
            "evil.test/",
            "us-east-1@evil.test",
            "us-east-1?x",
            "us-east-1#x",
            "us-east-1:443",
            "us--east-1",
        ] {
            // Empty regions deliberately use the trusted deployment's default.
            if region.is_empty() {
                validate_region(region).unwrap_err();
                continue;
            }
            for vendor in ["aws", "aliyun"] {
                SecurityConfig::default()
                    .resolve_kms_target(vendor, region, "")
                    .await
                    .unwrap_err();
            }
        }
    }

    #[test]
    fn test_trusted_kms_target_rejects_unsafe_startup_configuration() {
        for endpoint in [
            "",
            "localhost:4566",
            "ftp://localhost",
            "http://user:pass@localhost",
            "http://localhost?x=1",
            "http://localhost/#fragment",
            "http://*.example.com",
            "http://localhost:65536",
            " http://localhost",
        ] {
            let mut target = local_target();
            target.endpoint = endpoint.to_owned();
            let config = SecurityConfig {
                trusted_kms_endpoints: vec![target],
                ..Default::default()
            };
            config.validate().unwrap_err();
        }
        for vendor in ["test", "unknown"] {
            let mut target = local_target();
            target.vendor = vendor.to_owned();
            target.validate().unwrap_err();
        }
        local_target().validate().unwrap();
    }
}
