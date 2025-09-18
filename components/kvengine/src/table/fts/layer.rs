// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use kvenginepb::FtsL0Create;

use super::packed_file::PackedFile;

/// The in-memory representation of a single FTS L0 file.
/// It is a light wrapper over PackedFile with some additional L0 metadata which
/// is not recorded in the file.
#[derive(Clone, Debug)]
pub struct L0Segment(PackedFile<FtsL0Create>);
