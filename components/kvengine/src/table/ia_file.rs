// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops, sync::Arc};

/// Infrequent Access File.
///
/// Used for the scene where the data is infrequently accessed. The files are
/// not always kept in local disk, but used some limited capacity through the
/// S3-FIFO algorithm to improve the efficiency of the capacity.
///
/// If the file is not exist in the local disk, it will be downloaded from the
/// remote storage.
///
/// It's a tradeoff between the latency and the cost of local disk.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1710 for more details.
pub struct IaFile {}

pub struct IaFileManager {
    core: Arc<IaFileManagerCore>,
}

impl ops::Deref for IaFileManager {
    type Target = IaFileManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct IaFileManagerCore {}
