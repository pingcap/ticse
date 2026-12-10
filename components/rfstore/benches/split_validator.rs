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

#![feature(test)]

extern crate test;

use rand::Rng;
use rfstore::store::worker::SplitValidator;
use test::{Bencher, black_box};

#[bench]
fn bench_1m_regions_mixed_ops(b: &mut Bencher) {
    const TOTAL_REGIONS: u64 = 1_000_000;

    let validator = SplitValidator::new();
    let mut rng = rand::thread_rng();

    for i in 0..=TOTAL_REGIONS {
        validator.disable(i);
    }
    b.iter(|| {
        let region_id = rng.gen_range(0..TOTAL_REGIONS);
        if rng.gen() {
            validator.disable(black_box(region_id));
        } else {
            validator.enable(black_box(region_id));
        }
    });
}
