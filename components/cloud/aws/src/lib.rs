// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#![feature(assert_matches)]

mod kms;
pub use kms::{AwsKms, ENCRYPTION_VENDOR_NAME_AWS_KMS};

mod s3;
pub use s3::{Config, S3Storage, STORAGE_NAME, STORAGE_VENDOR_NAME_AWS};

mod util;
pub use util::{
    ActiveRefreshingProvider, DefaultCredentialsProvider, new_credentials_provider_rusoto_wrapper,
};

#[cfg(feature = "io-capacity")]
mod io_capacity;
#[cfg(feature = "io-capacity")]
pub use io_capacity::AwsIoCapacityProvider;
