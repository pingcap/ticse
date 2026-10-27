#!/usr/bin/env python3
"""Reproducible compression probe for candidate CSE column value regions.

This is *not* a legal CSE data block or an end-to-end SST benchmark. It omits
keys, row records, column directory, block trailer, SST index, and any effect on
block boundaries. It compares value-region layouts with the same column state
bytes. The row-order values, bitmap/rank, fixed-width byte planes, variable
length checkpoints, and sorted dictionary mirror the current builder's shape.
The value-sorted stream plus row-to-sorted ordinal map is hypothetical.
The Constant value case is deliberately encoded as a regular value stream;
production Constant/inline encoding would be smaller.
Variable values follow the builder's Offset16/Offset32 shape: byte-planed value
lengths, with a cumulative end every 64th value, then concatenated bytes. This
probe cannot reproduce the production selector, Constant/inline mode, column
directory, surrounding rows/keys, or exact SST block boundaries.

Run: python3 scripts/bench_split_column_value_order.py [--tpce-data-dir DIR]
Only Python's standard library and system liblz4/libzstd are used.
The optional TPC-E files come from EGen and are not distributed with this repo.
"""
import argparse
import csv
import ctypes
import ctypes.util
import random
import struct
import sys
from pathlib import Path

SEED = 0xC5E6245
N = 1024

lz4 = ctypes.CDLL(ctypes.util.find_library('lz4'))
lz4.LZ4_compressBound.argtypes = [ctypes.c_int]
lz4.LZ4_compressBound.restype = ctypes.c_int
lz4.LZ4_compress_default.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int, ctypes.c_int]
lz4.LZ4_compress_default.restype = ctypes.c_int
zstd = ctypes.CDLL(ctypes.util.find_library('zstd'))
zstd.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
zstd.ZSTD_compressBound.restype = ctypes.c_size_t
zstd.ZSTD_compress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
zstd.ZSTD_compress.restype = ctypes.c_size_t
zstd.ZSTD_isError.argtypes = [ctypes.c_size_t]
zstd.ZSTD_isError.restype = ctypes.c_uint


def compress(data: bytes, codec: str) -> int:
    if codec == 'None':
        return len(data)
    src = ctypes.create_string_buffer(data)
    if codec == 'LZ4':
        cap = lz4.LZ4_compressBound(len(data))
        dst = ctypes.create_string_buffer(cap)
        n = lz4.LZ4_compress_default(src, dst, len(data), cap)
        if n <= 0:
            raise RuntimeError('LZ4 compression failed')
        return n
    cap = zstd.ZSTD_compressBound(len(data))
    dst = ctypes.create_string_buffer(cap)
    n = zstd.ZSTD_compress(dst, cap, src, len(data), 3)
    if zstd.ZSTD_isError(n):
        raise RuntimeError('Zstd compression failed')
    return n


def state_bytes(states: list[str]) -> bytes:
    if all(state == 'V' for state in states) or all(state == 'N' for state in states):
        return b''
    size = (len(states) + 7) // 8
    value_bits = bytearray(size)
    null_bits = bytearray(size)
    ranks = bytearray()
    value_count = 0
    for row, state in enumerate(states):
        if row % 64 == 0:
            ranks.extend(struct.pack('<I', value_count))
        if state == 'V':
            value_bits[row // 8] |= 1 << (row % 8)
            value_count += 1
        elif state == 'N':
            null_bits[row // 8] |= 1 << (row % 8)
    return bytes(value_bits + null_bits + ranks)


def byte_planes(values: list[bytes]) -> bytes:
    width = len(values[0])
    assert all(len(value) == width for value in values)
    return bytes(value[byte] for byte in range(width) for value in values)


def variable_values(values: list[bytes]) -> bytes:
    total = sum(map(len, values))
    width = 2 if total <= 65535 else 4
    assert all(len(value) < 2 ** (8 * width) for value in values)
    ends = []
    end = 0
    for i, value in enumerate(values):
        end += len(value)
        ends.append(end if (i + 1) % 64 == 0 else len(value))
    return bytes((x >> (8 * byte)) & 255 for byte in range(width) for x in ends) + b''.join(values)


def direct_values(values: list[bytes]) -> bytes:
    if not values:
        return b''
    if len({len(value) for value in values}) == 1:
        return byte_planes(values)
    return variable_values(values)


def sorted_values_with_map(values: list[bytes]) -> bytes:
    order = sorted(range(len(values)), key=lambda i: (values[i], i))
    if order == list(range(len(values))):
        # Sorting made no change; a real selector should simply keep row order.
        return direct_values(values)
    width = 1 if len(values) <= 256 else 2 if len(values) <= 65535 else 4
    ordinals = [0] * len(values)
    for ordinal, row in enumerate(order):
        ordinals[row] = ordinal
    # Proposed hypothetical format: byte-planed row -> sorted ordinal map.
    mapping = bytes((index >> (8 * byte)) & 255 for byte in range(width) for index in ordinals)
    return mapping + direct_values([values[i] for i in order])


def dictionary(values: list[bytes], sorted_distinct: bool) -> bytes:
    if sorted_distinct:
        distinct = sorted(set(values))
    else:
        distinct = list(dict.fromkeys(values))
    count = len(distinct)
    index_width = 1 if count <= 256 else 2
    total = sum(map(len, distinct))
    offset_width = 2 if total <= 65535 else 4
    headers = struct.pack('<HBB', count, offset_width, index_width)
    end = 0
    ends = bytearray()
    for value in distinct:
        end += len(value)
        ends.extend(end.to_bytes(offset_width, 'little'))
    ids = {value: i for i, value in enumerate(distinct)}
    indexes = b''.join(ids[value].to_bytes(index_width, 'little') for value in values)
    return headers + ends + b''.join(distinct) + indexes


def random_bytes(rng: random.Random, n: int) -> bytes:
    return rng.randbytes(n)


def fixed_ints(values: list[int]) -> list[bytes]:
    return [x.to_bytes(8, 'little') for x in values]


def generated_cases():
    rng = random.Random(SEED)
    yield 'u64_ascending', fixed_ints(list(range(N))), ['V'] * N
    yield 'lexical_sorted_text', [f'user.{i:04d}'.encode() for i in range(N)], ['V'] * N
    yield 'constant_value', [b'example_constant' for _ in range(N)], ['V'] * N
    ints = list(range(N))
    rng.shuffle(ints)
    yield 'u64_shuffled_unique', fixed_ints(ints), ['V'] * N
    pool = [random_bytes(rng, 16) for _ in range(16)]
    yield 'random_repeat_16', [pool[rng.randrange(len(pool))] for _ in range(N)], ['V'] * N
    pool = [random_bytes(rng, 16) for _ in range(256)]
    yield 'periodic_repeat_256', [pool[i % len(pool)] for i in range(N)], ['V'] * N
    yield 'random_unique_32B', [random_bytes(rng, 32) for _ in range(N)], ['V'] * N
    families = [f'customer.region.{j:02d}.'.encode() for j in range(16)]
    values = [families[j % 16] + f'account.{j // 16:04d}.suffix'.encode() for j in range(N)]
    rng.shuffle(values)
    yield 'prefix_family_shuffled', values, ['V'] * N
    sparse = ['V' if rng.random() < 0.10 else 'A' for _ in range(N)]
    yield 'sparse_absent_10pct', [random_bytes(rng, 16) for s in sparse if s == 'V'], sparse
    nulls = ['V' if rng.random() < 0.10 else 'N' for _ in range(N)]
    yield 'explicit_null_90pct', [random_bytes(rng, 16) for s in nulls if s == 'V'], nulls


def real_cases(data_dir: Path):
    sources = [
        ('Customer_last_name', 'Customer.txt', 3, 1000, False),
        ('Customer_email', 'Customer.txt', 22, 1000, False),
        ('Customer_ext3_nullable', 'Customer.txt', 21, 1000, True),
        ('Trade_symbol', 'Trade.txt', 5, N, False),
        ('Trade_exec_name', 'Trade.txt', 9, N, False),
    ]
    for name, filename, index, limit, empty_is_null in sources:
        values = []
        states = []
        with (data_dir / filename).open(encoding='utf-8') as f:
            for i, line in enumerate(f):
                if i == limit:
                    break
                fields = line.rstrip('\n').split('|')
                value = fields[index].encode()
                if empty_is_null and not value:
                    states.append('N')  # EGen empty nullable field: explicit SQL NULL.
                else:
                    states.append('V')
                    values.append(value)
        assert len(states) == limit
        yield name, values, states


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--tpce-data-dir',
        type=Path,
        help='directory containing EGen Customer.txt and Trade.txt',
    )
    args = parser.parse_args()
    if args.tpce_data_dir is not None:
        for filename in ('Customer.txt', 'Trade.txt'):
            if not (args.tpce_data_dir / filename).is_file():
                parser.error(f'missing {filename} in {args.tpce_data_dir}')

    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow((
        'case', 'rows', 'values', 'distinct', 'state_bytes', 'codec',
        'row_order', 'sorted_plus_map', 'dict_sorted', 'dict_insertion', 'best',
    ))
    cases = list(generated_cases())
    if args.tpce_data_dir is not None:
        cases.extend(real_cases(args.tpce_data_dir))
    for name, values, states in cases:
        assert len(values) == states.count('V'), name
        common = state_bytes(states)
        layouts = {
            'row_order': common + direct_values(values),
            'sorted_plus_map': common + sorted_values_with_map(values),
            'dict_sorted': common + dictionary(values, True),
            'dict_insertion': common + dictionary(values, False),
        }
        for codec in ('None', 'LZ4', 'Zstd'):
            sizes = {name: compress(payload, codec) for name, payload in layouts.items()}
            best = min(sizes, key=sizes.get)
            writer.writerow((
                name, len(states), len(values), len(set(values)), len(common),
                codec, *(sizes[name] for name in layouts), best,
            ))


if __name__ == '__main__':
    main()
