// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod bench_channel;
mod bench_multi_producer;

use std::time::Duration;

use criterion::{Criterion, criterion_group, criterion_main};

criterion_group! {
    name = channel_benches;
    config = Criterion::default().measurement_time(Duration::from_secs(10));
    targets = bench_channel::bench_channel
}
criterion_group! {
    name = receiver_stream_benches;
    config = Criterion::default().measurement_time(Duration::from_secs(10));
    targets = bench_channel::bench_receiver_stream
}
criterion_group!(
    multi_producer_benches,
    bench_multi_producer::bench_multi_producer
);
criterion_main!(
    channel_benches,
    receiver_stream_benches,
    multi_producer_benches,
);
