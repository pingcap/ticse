// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use criterion::{Criterion, black_box};
use tikv_util::codec::bytes::{decode_bytes, decode_bytes_in_place, encode_bytes, is_encoded_from};

fn bench_encode(c: &mut Criterion) {
    c.bench_function("bench_encode", |b| {
        let key = [b'x'; 20];
        b.iter(|| black_box(encode_bytes(&key)));
    });
}

fn bench_decode(c: &mut Criterion) {
    c.bench_function("bench_decode", |b| {
        let key = [b'x'; 10000];
        let encoded = encode_bytes(&key);
        b.iter(|| {
            let encoded = encoded.clone();
            black_box(decode_bytes(&mut encoded.as_slice(), false).unwrap());
        });
    });
}

fn bench_decode_inplace(c: &mut Criterion) {
    c.bench_function("bench_decode_inplace", |b| {
        let key = [b'x'; 10000];
        let encoded = encode_bytes(&key);
        b.iter(|| {
            let mut encoded = encoded.clone();
            decode_bytes_in_place(&mut encoded, false).unwrap();
            black_box(encoded);
        });
    });
}

fn bench_decode_small(c: &mut Criterion) {
    c.bench_function("bench_decode_small", |b| {
        let key = [b'x'; 30];
        let encoded = encode_bytes(&key);
        b.iter(|| {
            let encoded = encoded.clone();
            black_box(decode_bytes(&mut encoded.as_slice(), false).unwrap());
        });
    });
}

fn bench_decode_inplace_small(c: &mut Criterion) {
    c.bench_function("bench_decode_inplace_small", |b| {
        let key = [b'x'; 30];
        let encoded = encode_bytes(&key);
        b.iter(|| {
            let mut encoded = encoded.clone();
            decode_bytes_in_place(&mut encoded, false).unwrap();
            black_box(encoded);
        });
    });
}

fn bench_is_encoded_from(c: &mut Criterion) {
    c.bench_function("bench_is_encoded_from", |b| {
        let key = [b'x'; 10000];
        let encoded = encode_bytes(&key);
        b.iter(|| {
            assert!(black_box(is_encoded_from(&encoded, &key, false)));
        });
    });
}

fn bench_is_encoded_from_small(c: &mut Criterion) {
    c.bench_function("bench_is_encoded_from_small", |b| {
        let key = [b'x'; 30];
        let encoded = encode_bytes(&key);
        b.iter(|| {
            assert!(black_box(is_encoded_from(&encoded, &key, false)));
        });
    });
}

fn main() {
    let mut c = Criterion::default().configure_from_args();
    bench_encode(&mut c);
    bench_decode(&mut c);
    bench_decode_inplace(&mut c);
    bench_decode_small(&mut c);
    bench_decode_inplace_small(&mut c);
    bench_is_encoded_from(&mut c);
    bench_is_encoded_from_small(&mut c);
    c.final_summary();
}
