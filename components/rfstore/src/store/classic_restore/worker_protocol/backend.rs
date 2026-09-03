// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Credential-free source storage locations.

use std::{fmt, path::Path};

use serde::{Serialize, Serializer, ser::SerializeStruct};

use super::{
    error::WorkerProtocolError,
    limits::MAX_STRING_COMPONENT_BYTES,
    validation::{validate_optional_component, validate_required_component, validate_s3_endpoint},
};

/// Validated S3-compatible source namespace without credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct S3SourceBackend {
    endpoint: Option<String>,
    region: Option<String>,
    bucket: String,
    prefix: Option<String>,
    force_path_style: bool,
    provider: Option<String>,
}

impl fmt::Debug for S3SourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3SourceBackend")
            .field("locator", &"<redacted>")
            .finish()
    }
}

impl S3SourceBackend {
    /// Creates a validated S3-compatible source namespace.
    pub fn new(
        endpoint: Option<String>,
        region: Option<String>,
        bucket: String,
        prefix: Option<String>,
        force_path_style: bool,
        provider: Option<String>,
    ) -> Result<Self, WorkerProtocolError> {
        validate_required_component(&bucket)?;
        validate_optional_component(endpoint.as_deref())?;
        validate_optional_component(region.as_deref())?;
        validate_optional_component(prefix.as_deref())?;
        validate_optional_component(provider.as_deref())?;
        if let Some(value) = endpoint.as_deref() {
            validate_s3_endpoint(value)?;
        }
        if provider.as_deref().is_some_and(|value| value != "aws") && endpoint.is_none() {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self {
            endpoint,
            region,
            bucket,
            prefix,
            force_path_style,
            provider,
        })
    }

    /// Returns the optional S3 endpoint.
    pub fn endpoint(&self) -> Option<&str> {
        self.endpoint.as_deref()
    }

    /// Returns the optional S3 region.
    pub fn region(&self) -> Option<&str> {
        self.region.as_deref()
    }

    /// Returns the S3 bucket.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Returns the optional object prefix.
    pub fn prefix(&self) -> Option<&str> {
        self.prefix.as_deref()
    }

    /// Returns whether path-style S3 requests are required.
    pub fn force_path_style(&self) -> bool {
        self.force_path_style
    }

    /// Returns the optional provider name.
    pub fn provider(&self) -> Option<&str> {
        self.provider.as_deref()
    }
}

/// Validated Local source path available only under a trusted test policy.
#[derive(Clone, PartialEq, Eq)]
pub struct LocalSourceBackend {
    path: String,
}

impl fmt::Debug for LocalSourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalSourceBackend")
            .field("path", &"<redacted>")
            .finish()
    }
}

impl LocalSourceBackend {
    /// Creates a validated absolute Local fixture path.
    pub fn new(path: String) -> Result<Self, WorkerProtocolError> {
        if path.is_empty() {
            return Err(WorkerProtocolError::malformed_request());
        }
        if path.len() > MAX_STRING_COMPONENT_BYTES {
            return Err(WorkerProtocolError::request_too_large());
        }
        if path.contains('\0') || !Path::new(&path).is_absolute() {
            return Err(WorkerProtocolError::malformed_request());
        }
        if path
            .split('/')
            .any(|component| component == "." || component == "..")
        {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self { path })
    }

    /// Returns the absolute fixture path.
    pub fn path(&self) -> &str {
        &self.path
    }
}

#[derive(Clone, PartialEq, Eq)]
enum SourceBackendKind {
    S3(S3SourceBackend),
    Local(LocalSourceBackend),
}

/// Validated credential-free source namespace.
#[derive(Clone, PartialEq, Eq)]
pub struct SourceBackend {
    kind: SourceBackendKind,
}

/// Borrowed view of a validated source backend.
pub enum SourceBackendRef<'a> {
    /// An S3-compatible namespace.
    S3(&'a S3SourceBackend),
    /// A debug/test Local namespace.
    Local(&'a LocalSourceBackend),
}

impl fmt::Debug for SourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SourceBackend")
            .field(
                "type",
                &match &self.kind {
                    SourceBackendKind::S3(_) => "s3",
                    SourceBackendKind::Local(_) => "local",
                },
            )
            .field("locator", &"<redacted>")
            .finish()
    }
}

impl SourceBackend {
    /// Wraps a validated S3-compatible namespace.
    pub fn s3(backend: S3SourceBackend) -> Self {
        Self {
            kind: SourceBackendKind::S3(backend),
        }
    }

    /// Wraps a validated debug/test Local namespace.
    pub fn local(backend: LocalSourceBackend) -> Self {
        Self {
            kind: SourceBackendKind::Local(backend),
        }
    }

    /// Returns a borrowed backend view.
    pub fn as_ref(&self) -> SourceBackendRef<'_> {
        match &self.kind {
            SourceBackendKind::S3(backend) => SourceBackendRef::S3(backend),
            SourceBackendKind::Local(backend) => SourceBackendRef::Local(backend),
        }
    }
}

impl Serialize for SourceBackend {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match &self.kind {
            SourceBackendKind::S3(backend) => {
                let mut field_count = 2;
                field_count += usize::from(backend.endpoint.is_some());
                field_count += usize::from(backend.region.is_some());
                field_count += usize::from(backend.prefix.is_some());
                field_count += usize::from(backend.force_path_style);
                field_count += usize::from(backend.provider.is_some());
                let mut state = serializer.serialize_struct("SourceBackend", field_count)?;
                state.serialize_field("type", "s3")?;
                if let Some(endpoint) = &backend.endpoint {
                    state.serialize_field("endpoint", endpoint)?;
                }
                if let Some(region) = &backend.region {
                    state.serialize_field("region", region)?;
                }
                state.serialize_field("bucket", &backend.bucket)?;
                if let Some(prefix) = &backend.prefix {
                    state.serialize_field("prefix", prefix)?;
                }
                if backend.force_path_style {
                    state.serialize_field("force_path_style", &true)?;
                }
                if let Some(provider) = &backend.provider {
                    state.serialize_field("provider", provider)?;
                }
                state.end()
            }
            SourceBackendKind::Local(backend) => {
                let mut state = serializer.serialize_struct("SourceBackend", 2)?;
                state.serialize_field("type", "local")?;
                state.serialize_field("path", &backend.path)?;
                state.end()
            }
        }
    }
}
