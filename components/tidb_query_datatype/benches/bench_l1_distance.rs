// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use tidb_query_datatype::codec::mysql::VectorFloat32Ref;

fn criterion_benchmark_original(c: &mut Criterion) {
    // let va: Vec<f32> = vec![1.0; 784];
    // let vb: Vec<f32> = vec![1.0; 784];
    let va: Vec<f32> = vec![1.1, 2.2, 3.3];
    let vb: Vec<f32> = vec![1.1, 2.2, 3.3];
    let vec_va = VectorFloat32Ref::from_f32(va.as_slice()).unwrap();
    let vec_vb = VectorFloat32Ref::from_f32(vb.as_slice()).unwrap();

    c.bench_function("l1_distance_original", |b| {
        b.iter(|| {
            black_box(black_box(vec_va).l1_distance(black_box(vec_vb)).unwrap());
        });
    });
}
criterion_group!(benches, criterion_benchmark_original,);
criterion_main!(benches);
