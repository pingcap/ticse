// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io, sync::Arc, time::Duration};

use azure_core::http::{ClientOptions, Transport};

mod azblob;
pub use azblob::{AzureStorage, Config};

pub mod connection_string;
pub mod token_credentials;

/// Builds the Blob transport with native TLS and a bounded connection setup.
///
/// Blob operations must enforce their own deadlines. The SDK's default
/// 60-second read timeout also covers sending a request body, cutting short
/// slow uploads before the backup or DFS operation deadline.
pub fn blob_client_options() -> io::Result<ClientOptions> {
    let client = reqwest::Client::builder()
        .tls_backend_native()
        .connect_timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(io::Error::other)?;
    Ok(ClientOptions {
        transport: Some(Transport::new(Arc::new(client))),
        ..Default::default()
    })
}
