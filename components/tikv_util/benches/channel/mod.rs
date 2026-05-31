// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod bench_channel;

fn main() {
    let mut c = criterion::Criterion::default().configure_from_args();
    bench_channel::bench(&mut c);
    c.final_summary();
}
