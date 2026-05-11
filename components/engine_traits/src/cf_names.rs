// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

pub trait CfNamesExt {
    fn cf_names(&self) -> Vec<&str>;
}
