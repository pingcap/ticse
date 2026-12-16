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

use std::io;

use kvengine::dfs::DFSConfig;
use url::Url;

use super::Result;

pub struct PackedSource {
    pub config: DFSConfig,
    pub metadata_key: String,
}

pub fn parse_source(raw: &str) -> Result<PackedSource> {
    let url = Url::parse(raw).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid packed backup metadata URL: {err}"),
        )
    })?;
    let mut config = DFSConfig::default();
    config.override_from_env();
    config.read_only = true;

    let metadata_key = match url.scheme() {
        "s3" => {
            config.s3_bucket = required_host(&url, "S3 bucket")?.to_owned();
            trimmed_path(&url)?
        }
        "http" | "https" => {
            config.s3_endpoint = format!(
                "{}://{}",
                url.scheme(),
                required_host_with_port(&url, "object-store endpoint")?
            );
            let path = trimmed_path(&url)?;
            let (bucket, key) = path.split_once('/').ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HTTP packed backup URL must include /<bucket>/<metadata-key>",
                )
            })?;
            config.s3_bucket = bucket.to_owned();
            key.to_owned()
        }
        scheme => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported packed backup URL scheme {scheme:?}"),
            )
            .into());
        }
    };

    if !url.username().is_empty() {
        config.s3_key_id = url.username().to_owned();
    }
    if let Some(password) = url.password() {
        config.s3_secret_key = password.to_owned();
    }
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "endpoint" => config.s3_endpoint = value.into_owned(),
            "access-key" => config.s3_key_id = value.into_owned(),
            "secret-access-key" => config.s3_secret_key = value.into_owned(),
            "region" => config.s3_region = value.into_owned(),
            // Accepted for compatibility with TiDB object-store URLs. CSE
            // infers path style from endpoints with an explicit port.
            "force-path-style" => {}
            _ => {}
        }
    }
    if config.s3_region.is_empty() {
        config.s3_region = "us-east-1".to_owned();
    }
    Ok(PackedSource {
        config,
        metadata_key,
    })
}

fn required_host<'a>(url: &'a Url, description: &str) -> Result<&'a str> {
    url.host_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("packed backup URL has no {description}"),
        )
        .into()
    })
}

fn required_host_with_port(url: &Url, description: &str) -> Result<String> {
    let host = required_host(url, description)?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn trimmed_path(url: &Url) -> Result<String> {
    let path = url.path().trim_matches('/');
    if path.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "packed backup URL does not name a metadata object",
        )
        .into());
    }
    Ok(path.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn metadata_urls_map_to_read_only_dfs_sources() {
        let cases = [
            (
                "s3://bucket/path/to/meta?endpoint=http%3A%2F%2Flocalhost%3A9000&access-key=user&secret-access-key=pass&region=test",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
            (
                "http://user:pass@localhost:9000/bucket/path/to/meta",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
        ];
        for (raw, bucket, key, endpoint, access_key, secret_key) in cases {
            let source = parse_source(raw).unwrap();
            assert!(source.config.read_only);
            assert_eq!(source.config.s3_bucket, bucket);
            assert_eq!(source.metadata_key, key);
            assert_eq!(source.config.s3_endpoint, endpoint);
            assert_eq!(source.config.s3_key_id, access_key);
            assert_eq!(source.config.s3_secret_key, secret_key);
        }
        assert!(parse_source("file:///tmp/packed.meta").is_err());
        assert!(parse_source("http://localhost:9000/bucket").is_err());
    }
}
