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

use std::time::Duration;

use concurrency_manager::{ActionOnInvalidMaxTs, ConcurrencyManager};
use criterion::{Criterion, black_box, criterion_group, criterion_main};
use txn_types::TimeStamp;

fn benchmark_update_max_ts(c: &mut Criterion) {
    let latest_ts = TimeStamp::new(1000);
    let limit_valid_time = Duration::from_secs(20);
    let cm = ConcurrencyManager::new_with_config(
        latest_ts,
        limit_valid_time,
        ActionOnInvalidMaxTs::Error,
        None,
        Duration::ZERO,
        false,
    );

    cm.set_max_ts_limit(TimeStamp::new(4000));

    let new_ts = TimeStamp::new(3000);

    c.bench_function("update_max_ts", |b| {
        b.iter(|| {
            cm.update_max_ts(black_box(new_ts), || format!("benchmark-{}", new_ts))
                .unwrap();
        })
    });
}

criterion_group!(benches, benchmark_update_max_ts);
criterion_main!(benches);
