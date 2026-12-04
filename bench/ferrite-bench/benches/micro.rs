//! Criterion micro-benchmarks for engine building blocks.
//!
//! These establish baselines that later optimizations are measured against
//! (for example, the hardware CRC32C switch planned for Phase 5 must beat
//! `crc32c/4096` here). Macro workloads live in the `ferrite-bench` binary.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use ferrite_core::coding::{decode_varint64, put_varint64};
use ferrite_core::key::compare_internal_keys;
use ferrite_core::{InternalKey, SeqNo, ValueKind, checksum};

fn crc32c(c: &mut Criterion) {
    let mut group = c.benchmark_group("crc32c");
    for size in [64usize, 4096, 65536] {
        let data: Vec<u8> = (0..size).map(|i| (i * 31 % 251) as u8).collect();
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &data, |b, d| {
            b.iter(|| checksum::crc32c(black_box(d)))
        });
    }
    group.finish();
}

fn varint(c: &mut Criterion) {
    let values: Vec<u64> = (0..1024u64)
        .map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (i % 64))
        .collect();
    let mut encoded = Vec::new();
    for &v in &values {
        put_varint64(&mut encoded, v);
    }

    let mut group = c.benchmark_group("varint64");
    group.throughput(Throughput::Elements(values.len() as u64));
    group.bench_function("encode_1024", |b| {
        let mut buf = Vec::with_capacity(encoded.len());
        b.iter(|| {
            buf.clear();
            for &v in &values {
                put_varint64(&mut buf, black_box(v));
            }
            black_box(buf.len())
        })
    });
    group.bench_function("decode_1024", |b| {
        b.iter(|| {
            let mut pos = 0;
            let mut sum = 0u64;
            while pos < encoded.len() {
                let (v, n) = decode_varint64(&encoded[pos..]).unwrap();
                sum = sum.wrapping_add(v);
                pos += n;
            }
            black_box(sum)
        })
    });
    group.finish();
}

fn internal_key_compare(c: &mut Criterion) {
    let seq = |v| SeqNo::new(v).unwrap();
    // Shared 12-byte prefix, as with fixed-width numeric keys.
    let a = InternalKey::new(b"user00000000001234", seq(10), ValueKind::Put);
    let b = InternalKey::new(b"user00000000001235", seq(11), ValueKind::Put);
    let same = InternalKey::new(b"user00000000001234", seq(9), ValueKind::Put);
    c.bench_function("internal_key/compare_differ", |bn| {
        bn.iter(|| compare_internal_keys(black_box(a.as_bytes()), black_box(b.as_bytes())))
    });
    c.bench_function("internal_key/compare_same_user_key", |bn| {
        bn.iter(|| compare_internal_keys(black_box(a.as_bytes()), black_box(same.as_bytes())))
    });
}

criterion_group!(benches, crc32c, varint, internal_key_compare);
criterion_main!(benches);
