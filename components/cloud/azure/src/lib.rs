// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

mod azblob;
mod kms;
pub use azblob::{AzureStorage, Config};
pub use kms::{AzureKmsError, decrypt_master_key, encrypt_master_key};
