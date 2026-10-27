#!/usr/bin/env python3
"""State-region-only compression probe; no CSE block headers, values, or directory.

1024 and 8192 rows. Seed is 0xC5E6245 + row count. Python random.Random.
LZ4_compress_default and ZSTD_compress(level=3) from system libraries.
All encodings use separate state and rank byte regions, except exceptions/RLE.
No mode tags, counts, or directory metadata are included.
"""
import ctypes
import ctypes.util
import random
import struct


def random_three_state(rng):
    sample = rng.random()
    if sample < 0.70:
        return 'V'
    if sample < 0.90:
        return 'N'
    return 'A'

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


def compress(data, codec):
    src = ctypes.create_string_buffer(data)
    if codec == 'LZ4':
        cap = lz4.LZ4_compressBound(len(data))
        out = ctypes.create_string_buffer(cap)
        n = lz4.LZ4_compress_default(src, out, len(data), cap)
        if n <= 0:
            raise RuntimeError('LZ4 failed')
        return n
    cap = zstd.ZSTD_compressBound(len(data))
    out = ctypes.create_string_buffer(cap)
    n = zstd.ZSTD_compress(out, cap, src, len(data), 3)
    if zstd.ZSTD_isError(n):
        raise RuntimeError('Zstd failed')
    return n


def states_and_ranks(states):
    n = len(states)
    values = bytearray((n + 7) // 8)
    nulls = bytearray((n + 7) // 8)
    rank32_64 = bytearray()
    rank16_64 = bytearray()
    rank16_256 = bytearray()
    rank_two_level_base = bytearray()
    rank_two_level_local = bytearray()
    value_count = 0
    superblock_value_count = 0
    for row, state in enumerate(states):
        if row % 256 == 0:
            rank16_256.extend(struct.pack('<H', value_count))
            rank_two_level_base.extend(struct.pack('<H', value_count))
            superblock_value_count = value_count
        if row % 64 == 0:
            rank32_64.extend(struct.pack('<I', value_count))
            rank16_64.extend(struct.pack('<H', value_count))
            if row % 256:
                rank_two_level_local.append(value_count - superblock_value_count)
        if state == 'V':
            values[row // 8] |= 1 << (row % 8)
            value_count += 1
        elif state == 'N':
            nulls[row // 8] |= 1 << (row % 8)
    assert value_count <= 65535
    return bytes(values), bytes(nulls), bytes(rank32_64), bytes(rank16_64), bytes(rank16_256), bytes(rank_two_level_base + rank_two_level_local)


def exceptions(states, state):
    return b''.join(struct.pack('<H', row) for row, cell in enumerate(states) if cell == state)


def exception_runs(states, state):
    runs = []
    start = None
    for row, cell in enumerate(states):
        if cell == state and start is None:
            start = row
        elif cell != state and start is not None:
            runs.append((start, row-start))
            start = None
    if start is not None:
        runs.append((start, len(states)-start))
    return b''.join(struct.pack('<HH', start, length) for start, length in runs)


def encodings(states):
    v, z, r32, r16, r256, r2level = states_and_ranks(states)
    n = len(states)
    packed = bytearray((n+3)//4)
    for row, state in enumerate(states):
        packed[row//4] |= {'A': 0, 'N': 1, 'V': 2}[state] << (2 * (row%4))
    encoded = {
        '2bitmap+u32/64-current': v+z+r32,
        '2bitmap+u16/64': v+z+r16,
        '2bitmap+u16/256': v+z+r256,
        '2bitmap+2level/64': v+z+r2level,
        '2bitmap-no-rank': v+z,
        '2bit-packed+u16/256': bytes(packed)+r256,
        '2bit-packed-no-rank': bytes(packed),
        'u16-exception-list': exceptions(states,'A')+exceptions(states,'N'),
        'u16-exception-runs': exception_runs(states,'A')+exception_runs(states,'N'),
    }
    if 'N' not in states:
        encoded.update({
            '1bitmap+u32/64': v+r32,
            '1bitmap+u16/256': v+r256,
            '1bitmap+2level/64': v+r2level,
            '1bitmap-no-rank': v,
        })
    return encoded


def cases(n):
    rng = random.Random(0xC5E6245+n)
    exception_count = n*24//1024
    missing = set(rng.sample(range(n), exception_count))
    yield 'dense24-scattered', ['A' if i in missing else 'V' for i in range(n)]
    yield 'dense24-clustered', ['A' if n//2 <= i < n//2+exception_count else 'V' for i in range(n)]
    yield 'half-random', ['V' if rng.random()<0.5 else 'A' for _ in range(n)]
    yield 'tri-70v20n10a', [random_three_state(rng) for _ in range(n)]
    missing = set(rng.sample(range(n), exception_count))
    nulls = set(rng.sample([i for i in range(n) if i not in missing], n*20//1024))
    yield 'tri-sparse-exceptions', ['A' if i in missing else ('N' if i in nulls else 'V') for i in range(n)]


print('rows,case,V,N,A,encoding,raw,LZ4,Zstd3')
for n in (1024,8192):
    for name, states in cases(n):
        for encoding, data in encodings(states).items():
            print(f'{n},{name},{states.count("V")},{states.count("N")},{states.count("A")},{encoding},{len(data)},{compress(data,"LZ4")},{compress(data,"Zstd")}')
