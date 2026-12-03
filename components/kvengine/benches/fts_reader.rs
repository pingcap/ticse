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

//! Warm local FTS reader benchmark using actual on-disk index files.
//!
//! Run with `cargo bench -p kvengine --bench fts_reader -- dedicated shared 4`.
//! Select `packed-l0`, `packed-l1`, or `dedicated`, then `shared` or
//! `independent`. The last argument sets the number of clients. All arguments
//! are optional. FTS_BENCH_ROWS, FTS_BENCH_MILLIS, and
//! FTS_BENCH_HANDLE_BLOCK_BYTES tune the fixture. Use taskset on Linux to keep
//! the client threads on a fixed set of physical cores.

use std::{
    convert::TryFrom,
    env,
    fs::File,
    hint::black_box,
    path::Path,
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

use clara_fts::{
    index_for_test,
    test_util::{PlainFtsQueryInfo, make_scored_query},
};
use kvengine::table::{
    blobtable::BlobTables,
    columnar::{Block, ColumnarReader, new_int_handle_column_info, new_version_column_info},
    file::LocalFile,
    fts::{
        DedicatedFileBuilder, DedicatedFileBuilderOptions, EDedicatedFile, FtsCache, FtsDeltaCache,
        FtsIndexColumnarReader, FtsLevels, IntPk, PackedFile, PackedFileBuilder,
        PackedFileBuilderOptions, VIRTUAL_SCORE_COLUMN_ID, lp_key,
    },
    schema_file::{Schema, SchemaBuf},
};
use tidb_query_datatype::FieldTypeTp;
use tipb::ColumnInfo;

const BENCH_NAME: &str = "fts_reader";
const FILE_KINDS: [&str; 3] = ["packed-l0", "packed-l1", "dedicated"];
const TABLE_ID: i64 = 808;
const INDEX_ID: i64 = 9;
const TEXT_COL_ID: i64 = 133;
const WARMUP_QUERIES: usize = 12;

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name).map_or(default, |value| {
        let parsed = value.parse::<usize>().expect(name);
        assert!(parsed > 0, "{} must be positive", name);
        parsed
    })
}

fn build_file(path: &Path, kind: &str, rows: usize, handle_block_bytes: usize) {
    let texts: Vec<_> = (0..rows)
        .map(|i| {
            if i % 2 == 0 {
                "system diagnostic message"
            } else {
                "system log"
            }
        })
        .collect();
    let dir = index_for_test(&texts).unwrap().finalize_as_dir().unwrap();
    let file = File::create(path).unwrap();
    let key = lp_key(TABLE_ID, INDEX_ID);
    if kind == "dedicated" {
        let options = DedicatedFileBuilderOptions {
            handle_block_size: handle_block_bytes,
            ..Default::default()
        };
        let mut builder =
            DedicatedFileBuilder::<_, IntPk>::new(file, options, TABLE_ID, INDEX_ID, &key, 10)
                .unwrap();
        for pk in 0..rows {
            builder.add_pk(pk as i64, 10, false).unwrap();
        }
        builder.finish(&dir).unwrap();
    } else {
        let mut builder = PackedFileBuilder::new(file, PackedFileBuilderOptions::default());
        builder.start_lp(TABLE_ID, INDEX_ID, true, &key).unwrap();
        for pk in 0..rows {
            builder.add_pk_int(pk as i64, 10, false).unwrap();
        }
        builder.finish_lp(&dir).unwrap();
        builder.finish(10u64.into()).unwrap();
    }
}

fn open_file(path: &Path, kind: &str, id: u64, cache: &FtsCache) -> Arc<FtsLevels> {
    let file = Arc::new(LocalFile::open(id, path.to_path_buf()).unwrap());
    let mut levels = FtsLevels::default();
    if kind == "dedicated" {
        levels.insert_l2_file(EDedicatedFile::new(file, cache.clone()).unwrap());
    } else {
        let file = PackedFile::new(file, cache.clone()).unwrap();
        if kind == "packed-l0" {
            levels.mut_l0(|files| files.push(file));
        } else {
            levels.mut_l1(|files| files.push(file));
        }
    }
    Arc::new(levels)
}

fn schema() -> Schema {
    let mut text = ColumnInfo::new();
    text.set_column_id(TEXT_COL_ID);
    text.set_tp(FieldTypeTp::String as i32);
    let mut score = ColumnInfo::new();
    score.set_column_id(VIRTUAL_SCORE_COLUMN_ID);
    score.set_tp(FieldTypeTp::Float as i32);
    Schema::new(SchemaBuf::new(
        TABLE_ID,
        new_int_handle_column_info(),
        new_version_column_info(),
        vec![text, score],
        vec![],
        0,
        vec![],
        vec![],
        Default::default(),
        None,
    ))
}

async fn query(
    levels: &Arc<FtsLevels>,
    schema: &Schema,
    blobs: &Arc<BlobTables>,
    output: &mut Block,
    rows: usize,
) {
    // A fresh query recomputes the per-reader BM25 statistics.
    let query = make_scored_query(&PlainFtsQueryInfo {
        query: "system".into(),
        top_k: 0,
        column_id: TEXT_COL_ID,
        index_id: INDEX_ID,
        ..Default::default()
    });
    let mut reader = FtsIndexColumnarReader::new(
        schema.clone(),
        query,
        TABLE_ID,
        100,
        Arc::clone(levels),
        vec![],
        vec![],
        FtsDeltaCache::disabled(),
        Arc::clone(blobs),
        None,
        None,
        None,
    )
    .unwrap();
    output.reset();
    assert_eq!(reader.read(output, rows).await.unwrap(), rows);
    black_box(output);
}

fn thread_cpu_time() -> Duration {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: time is a valid writable timespec for the duration of the call.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        println!("{BENCH_NAME} [packed-l0|packed-l1|dedicated] [shared|independent] [clients]");
        println!("FTS_BENCH_ROWS, FTS_BENCH_MILLIS, FTS_BENCH_HANDLE_BLOCK_BYTES");
        return;
    }
    let list = args.iter().any(|arg| arg == "--list");
    let mut args = args
        .iter()
        .map(String::as_str)
        .filter(|arg| !matches!(*arg, "--bench" | "--list"))
        .peekable();
    // Cargo forwards the name filter to every harness. A file kind in the
    // first position selects a workload directly.
    if let Some(filter) = args.peek().copied().filter(|arg| !FILE_KINDS.contains(arg)) {
        if !BENCH_NAME.contains(filter) {
            return;
        }
        args.next();
    }
    if list {
        println!("{BENCH_NAME}: benchmark");
        return;
    }
    let kind = args.next().unwrap_or("dedicated");
    assert!(FILE_KINDS.contains(&kind));
    let mapping = args.next().unwrap_or("shared");
    assert!(matches!(mapping, "shared" | "independent"));
    let clients: usize = args.next().unwrap_or("1").parse().unwrap();
    assert!(clients > 0 && args.next().is_none());
    let rows = env_usize("FTS_BENCH_ROWS", 32_000);
    u32::try_from(rows).expect("too many rows for the FTS document ID");
    let millis = env_usize("FTS_BENCH_MILLIS", 1000);
    let handle_block_bytes = env_usize(
        "FTS_BENCH_HANDLE_BLOCK_BYTES",
        DedicatedFileBuilderOptions::default().handle_block_size,
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fts");
    build_file(&path, kind, rows, handle_block_bytes);

    // Only warmup drives the loader, so cache cleanup pauses during timing.
    let loader = runtime();
    let cache = FtsCache::new(Default::default(), loader.handle().clone());
    // LocalFile caches its mapping. Distinct IDs also give each mapping a
    // distinct parsed LP or handle block in FtsCache.
    let copies = if mapping == "shared" { 1 } else { clients };
    let levels: Vec<_> = (0..copies)
        .map(|id| open_file(&path, kind, id as u64 + 1, &cache))
        .collect();

    let schema = schema();
    let blobs = Arc::new(BlobTables::default());
    let mut output = Block::new(&schema);
    for levels in &levels {
        for _ in 0..WARMUP_QUERIES {
            loader.block_on(query(levels, &schema, &blobs, &mut output, rows));
        }
        assert_eq!(output.get_handle_buf().get_int_handle_value(0), 0);
        assert_eq!(
            output.get_handle_buf().get_int_handle_value(rows - 1),
            (rows - 1) as i64
        );
    }

    let start_gate = Arc::new(Barrier::new(clients));
    let mut workers = Vec::new();
    for client in 0..clients {
        let levels = Arc::clone(&levels[client % copies]);
        let start_gate = Arc::clone(&start_gate);
        let schema = schema.clone();
        let blobs = Arc::clone(&blobs);
        workers.push(thread::spawn(move || {
            let runtime = runtime();
            let mut output = Block::new(&schema);
            start_gate.wait();
            let start = Instant::now();
            let deadline = start + Duration::from_millis(millis as u64);
            let start_cpu = thread_cpu_time();
            let mut queries = 0;
            loop {
                runtime.block_on(query(&levels, &schema, &blobs, &mut output, rows));
                queries += 1;
                if Instant::now() >= deadline {
                    break;
                }
            }
            (
                queries,
                thread_cpu_time() - start_cpu,
                start,
                Instant::now(),
            )
        }));
    }

    let mut queries = 0;
    let mut cpu = Duration::ZERO;
    let mut first_start = None;
    let mut last_finish = None;
    for worker in workers {
        let (count, elapsed_cpu, start, finish) = worker.join().unwrap();
        queries += count;
        cpu += elapsed_cpu;
        first_start = Some(first_start.map_or(start, |first| start.min(first)));
        last_finish = Some(last_finish.map_or(finish, |last| finish.max(last)));
    }
    let wall = last_finish.unwrap() - first_start.unwrap();
    println!("file,mapping,clients,rows,handle_block_bytes,queries,qps,cpu_ms_per_query");
    println!(
        "{kind},{mapping},{clients},{rows},{handle_block_bytes},{queries},{:.2},{:.4}",
        queries as f64 / wall.as_secs_f64(),
        cpu.as_secs_f64() * 1000.0 / queries as f64,
    );
}
