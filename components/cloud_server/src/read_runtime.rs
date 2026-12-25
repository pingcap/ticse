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

//! Selection of the RPC runtime served on the normal TiKV store port.
//!
//! This is a test-only gate for comparing grpcio with the tonic executors
//! without a local TCP proxy. The default remains grpcio. The plaintext gate
//! requires an explicit environment variable or selector file.

use std::{
    env, fs, io,
    net::SocketAddr,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadRuntime {
    Grpcio,
    Tokio,
    Goruntime,
}

impl ReadRuntime {
    pub fn parse(raw: &str) -> io::Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "grpcio" | "grpc" => Ok(Self::Grpcio),
            "tokio" | "tonic-tokio" => Ok(Self::Tokio),
            "goruntime" | "tidb-goruntime" | "tonic-tidb-goruntime" => Ok(Self::Goruntime),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "CSE_READ_RUNTIME must be grpcio, tokio or goruntime (got {other:?})"
                ),
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Grpcio => "grpcio",
            Self::Tokio => "tokio",
            Self::Goruntime => "goruntime",
        }
    }

    pub fn is_tonic_gate(self) -> bool {
        !matches!(self, Self::Grpcio)
    }

    pub fn is_go(self) -> bool {
        matches!(self, Self::Goruntime)
    }
}

/// Returns the configured normal-port runtime. A non-empty
/// `CSE_READ_RUNTIME` takes precedence over `CSE_READ_RUNTIME_FILE`.
/// Without either variable the normal grpcio server is used.
pub fn selected_runtime() -> io::Result<ReadRuntime> {
    if let Some(raw) = env::var_os("CSE_READ_RUNTIME") {
        let raw = raw.into_string().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "CSE_READ_RUNTIME must be valid UTF-8",
            )
        })?;
        if !raw.trim().is_empty() {
            return ReadRuntime::parse(&raw);
        }
    }
    if let Some(path) = env::var_os("CSE_READ_RUNTIME_FILE") {
        let path = path.into_string().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "CSE_READ_RUNTIME_FILE must be valid UTF-8",
            )
        })?;
        if !path.trim().is_empty() {
            let raw = fs::read_to_string(&path).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("failed to read CSE_READ_RUNTIME_FILE {path}: {e}"),
                )
            })?;
            return ReadRuntime::parse(&raw);
        }
    }
    Ok(ReadRuntime::Grpcio)
}

/// The internal grpcio listener is bound on the port immediately after the
/// advertised store port while the tonic gate owns the advertised port.
pub fn internal_grpcio_addr(addr: SocketAddr) -> io::Result<SocketAddr> {
    let port = addr.port();
    if port == 0 || port >= u16::MAX {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "normal store port must be in 1..=65534 when CSE_READ_RUNTIME selects a tonic runtime",
        ));
    }
    Ok(SocketAddr::new(addr.ip(), port + 1))
}

/// Rewrites a PD-advertised store address to the internal grpcio port.
/// Used by TiKV's own cluster traffic while user client traffic stays on the
/// advertised tonic port.
pub fn internal_grpcio_target(addr: &str) -> String {
    let Some((host, port)) = addr.rsplit_once(':') else {
        return addr.to_owned();
    };
    let Ok(port) = port.parse::<u16>() else {
        return addr.to_owned();
    };
    if port == 0 || port == u16::MAX {
        return addr.to_owned();
    }
    format!("{host}:{}", port + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_runtime_aliases() {
        assert_eq!(ReadRuntime::parse("grpcio").unwrap(), ReadRuntime::Grpcio);
        assert_eq!(ReadRuntime::parse(" Tokio ").unwrap(), ReadRuntime::Tokio);
        assert_eq!(
            ReadRuntime::parse("tonic-tidb-goruntime").unwrap(),
            ReadRuntime::Goruntime
        );
        assert!(ReadRuntime::parse("unknown").is_err());
    }

    #[test]
    fn rewrites_store_port_only() {
        assert_eq!(
            internal_grpcio_target("127.0.0.1:20160"),
            "127.0.0.1:20161"
        );
        assert_eq!(
            internal_grpcio_target("[::1]:20160"),
            "[::1]:20161"
        );
        assert_eq!(
            internal_grpcio_target("tikv-1-peer:20160"),
            "tikv-1-peer:20161"
        );
        assert_eq!(internal_grpcio_target("invalid"), "invalid");
    }
}
