// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use tidb_query_datatype::codec::mysql::VectorFloat32Ref;

fn bench_l1_distance(c: &mut Criterion) {
    // 添加更多测试维度
    let test_cases = vec![
        ("3d", vec![1.1, 2.2, 3.3]),
        ("10d", vec![1.0; 10]),
        ("100d", vec![1.0; 100]),
        ("200d", vec![1.0; 200]),
        ("400d", vec![1.0; 400]),
        ("784d", vec![1.0; 784]),
        ("1000d", vec![1.0; 1000]),
        ("2000d", vec![1.0; 2000]),
        ("4000d", vec![1.0; 4000]),
        ("8000d", vec![1.0; 8000]),
        ("10000d", vec![1.0; 10000]),
    ];

    for (label, va) in test_cases {
        let vb = va.clone();
        let vec_va = VectorFloat32Ref::from_f32(va.as_slice());
        let vec_vb = VectorFloat32Ref::from_f32(vb.as_slice());

        c.bench_function(&format!("l1_distance_{}", label), |b| {
            b.iter(|| {
                black_box(black_box(vec_va).l1_distance(black_box(vec_vb)).unwrap());
            });
        });
    }
}

fn bench_l2_squared_distance(c: &mut Criterion) {
    // 添加更多测试维度
    let test_cases = vec![
        ("3d", vec![1.1, 2.2, 3.3]),
        ("10d", vec![1.0; 10]),
        ("100d", vec![1.0; 100]),
        ("200d", vec![1.0; 200]),
        ("400d", vec![1.0; 400]),
        ("784d", vec![1.0; 784]),
        ("1000d", vec![1.0; 1000]),
        ("2000d", vec![1.0; 2000]),
        ("4000d", vec![1.0; 4000]),
        ("8000d", vec![1.0; 8000]),
        ("10000d", vec![1.0; 10000]),
    ];

    for (label, va) in test_cases {
        let vb = va.clone();
        let vec_va = VectorFloat32Ref::from_f32(va.as_slice());
        let vec_vb = VectorFloat32Ref::from_f32(vb.as_slice());

        c.bench_function(&format!("l2_squared_distance_{}", label), |b| {
            b.iter(|| {
                black_box(
                    black_box(vec_va)
                        .l2_squared_distance(black_box(vec_vb))
                        .unwrap(),
                );
            });
        });
    }
}

fn bench_l2_distance(c: &mut Criterion) {
    // 添加更多测试维度
    let test_cases = vec![
        ("3d", vec![1.1, 2.2, 3.3]),
        ("10d", vec![1.0; 10]),
        ("100d", vec![1.0; 100]),
        ("200d", vec![1.0; 200]),
        ("400d", vec![1.0; 400]),
        ("784d", vec![1.0; 784]),
        ("1000d", vec![1.0; 1000]),
        ("2000d", vec![1.0; 2000]),
        ("4000d", vec![1.0; 4000]),
        ("8000d", vec![1.0; 8000]),
        ("10000d", vec![1.0; 10000]),
    ];

    for (label, va) in test_cases {
        let vb = va.clone();
        let vec_va = VectorFloat32Ref::from_f32(va.as_slice());
        let vec_vb = VectorFloat32Ref::from_f32(vb.as_slice());

        c.bench_function(&format!("bench_l2_distance_{}", label), |b| {
            b.iter(|| {
                black_box(black_box(vec_va).l2_distance(black_box(vec_vb)).unwrap());
            });
        });
    }
}

fn bench_inner_product(c: &mut Criterion) {
    // 添加更多测试维度
    let test_cases = vec![
        ("3d", vec![1.1, 2.2, 3.3]),
        ("10d", vec![1.0; 10]),
        ("100d", vec![1.0; 100]),
        ("200d", vec![1.0; 200]),
        ("400d", vec![1.0; 400]),
        ("784d", vec![1.0; 784]),
        ("1000d", vec![1.0; 1000]),
        ("2000d", vec![1.0; 2000]),
        ("4000d", vec![1.0; 4000]),
        ("8000d", vec![1.0; 8000]),
        ("10000d", vec![1.0; 10000]),
    ];

    for (label, va) in test_cases {
        let vb = va.clone();
        let vec_va = VectorFloat32Ref::from_f32(va.as_slice());
        let vec_vb = VectorFloat32Ref::from_f32(vb.as_slice());

        c.bench_function(&format!("bench_inner_product_{}", label), |b| {
            b.iter(|| {
                black_box(black_box(vec_va).inner_product(black_box(vec_vb)).unwrap());
            });
        });
    }
}

fn bench_cosine_distance(c: &mut Criterion) {
    // 添加更多测试维度
    let test_cases = vec![
        ("3d", vec![1.1, 2.2, 3.3]),
        ("10d", vec![1.0; 10]),
        ("100d", vec![1.0; 100]),
        ("200d", vec![1.0; 200]),
        ("400d", vec![1.0; 400]),
        ("784d", vec![1.0; 784]),
        ("1000d", vec![1.0; 1000]),
        ("2000d", vec![1.0; 2000]),
        ("4000d", vec![1.0; 4000]),
        ("8000d", vec![1.0; 8000]),
        ("10000d", vec![1.0; 10000]),
    ];

    for (label, va) in test_cases {
        let vb = va.clone();
        let vec_va = VectorFloat32Ref::from_f32(va.as_slice());
        let vec_vb = VectorFloat32Ref::from_f32(vb.as_slice());

        c.bench_function(&format!("bench_cosine_distance_{}", label), |b| {
            b.iter(|| {
                black_box(
                    black_box(vec_va)
                        .cosine_distance(black_box(vec_vb))
                        .unwrap(),
                );
            });
        });
    }
}

fn bench_l2_norm(c: &mut Criterion) {
    // 添加更多测试维度
    let test_cases = vec![
        ("3d", vec![1.1, 2.2, 3.3]),
        ("10d", vec![1.0; 10]),
        ("100d", vec![1.0; 100]),
        ("200d", vec![1.0; 200]),
        ("400d", vec![1.0; 400]),
        ("784d", vec![1.0; 784]),
        ("1000d", vec![1.0; 1000]),
        ("2000d", vec![1.0; 2000]),
        ("4000d", vec![1.0; 4000]),
        ("8000d", vec![1.0; 8000]),
        ("10000d", vec![1.0; 10000]),
    ];

    for (label, va) in test_cases {
        let vec_va = VectorFloat32Ref::from_f32(va.as_slice());

        c.bench_function(&format!("bench_l2_norm_{}", label), |b| {
            b.iter(|| {
                let _ = black_box(black_box(vec_va).l2_norm());
            });
        });
    }
}

criterion_group!(
    benches,
    bench_l1_distance,
    bench_l2_squared_distance,
    bench_l2_distance,
    bench_inner_product,
    bench_cosine_distance,
    bench_l2_norm,
);
criterion_main!(benches);
