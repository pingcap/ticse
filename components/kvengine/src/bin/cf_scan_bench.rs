// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(not(feature = "testexport"))]
compile_error!("cf_scan_bench requires `--features testexport` to use the local test engine.");

#[cfg(feature = "testexport")]
mod bench {
    use std::{
        env,
        error::Error,
        fmt::{self, Display, Formatter},
        hint::black_box,
        str::FromStr,
        time::{Duration, Instant},
    };

    use bytes::Bytes;
    use kvengine::{
        test_engine::{new_test_engine_opt, ApplyTask, DEF_BLOCK_SIZE},
        SnapAccess, UserMeta, WriteBatch, CF_NAMES, LOCK_CF, WRITE_CF,
    };
    use tikv_util::mpsc;
    use tokio::task::LocalSet;
    use txn_types::{Lock, LockType, TimeStamp, Write, WriteRef, WriteType};

    const DEFAULT_ROWS: usize = 100_000;
    const DEFAULT_DURATION_SECS: u64 = 30;
    const DEFAULT_TASKS_PER_CF: usize = 8;
    const DEFAULT_BATCH_SIZE: usize = 1_000;
    const DEFAULT_YIELD_EVERY: u64 = 1_024;
    const DEFAULT_VALUE_SIZE: usize = 32;
    const DEFAULT_START_TS: u64 = 42;
    const DEFAULT_COMMIT_TS: u64 = 100;
    const SHARD_ID: u64 = 1;

    type BenchResult<T> = Result<T, BenchError>;

    #[derive(Debug)]
    pub(crate) struct BenchError(String);

    impl BenchError {
        fn new(msg: impl Into<String>) -> Self {
            Self(msg.into())
        }
    }

    impl Display for BenchError {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl Error for BenchError {}

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum BenchMode {
        Both,
        Lock,
        Write,
    }

    impl BenchMode {
        fn cfs(self) -> &'static [usize] {
            match self {
                BenchMode::Both => &[WRITE_CF, LOCK_CF],
                BenchMode::Lock => &[LOCK_CF],
                BenchMode::Write => &[WRITE_CF],
            }
        }
    }

    impl FromStr for BenchMode {
        type Err = BenchError;

        fn from_str(s: &str) -> BenchResult<Self> {
            match s {
                "both" => Ok(Self::Both),
                "lock" | "lockcf" => Ok(Self::Lock),
                "write" | "writecf" => Ok(Self::Write),
                other => Err(BenchError::new(format!(
                    "unknown mode `{other}`, expected both|lock|write"
                ))),
            }
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum DecodeMode {
        None,
        CfRecord,
    }

    impl FromStr for DecodeMode {
        type Err = BenchError;

        fn from_str(s: &str) -> BenchResult<Self> {
            match s {
                "none" => Ok(Self::None),
                "cf-record" | "record" | "parse" => Ok(Self::CfRecord),
                other => Err(BenchError::new(format!(
                    "unknown decode mode `{other}`, expected none|cf-record"
                ))),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct Config {
        rows: usize,
        duration: Duration,
        tasks_per_cf: usize,
        batch_size: usize,
        yield_every: u64,
        value_size: usize,
        mode: BenchMode,
        decode: DecodeMode,
        fill_cache: bool,
        final_switch_memtable: bool,
        read_ts: u64,
    }

    impl Default for Config {
        fn default() -> Self {
            Self {
                rows: DEFAULT_ROWS,
                duration: Duration::from_secs(DEFAULT_DURATION_SECS),
                tasks_per_cf: DEFAULT_TASKS_PER_CF,
                batch_size: DEFAULT_BATCH_SIZE,
                yield_every: DEFAULT_YIELD_EVERY,
                value_size: DEFAULT_VALUE_SIZE,
                mode: BenchMode::Both,
                decode: DecodeMode::CfRecord,
                fill_cache: false,
                final_switch_memtable: true,
                read_ts: u64::MAX,
            }
        }
    }

    #[derive(Default, Debug)]
    struct WorkerStats {
        cf: usize,
        task_id: usize,
        scans: u64,
        rows: u64,
        bytes: u64,
        cpu_nanos: u64,
        wall_nanos: u64,
        checksum: u64,
        parse_errors: u64,
    }

    impl WorkerStats {
        fn merge(&mut self, other: &WorkerStats) {
            self.scans += other.scans;
            self.rows += other.rows;
            self.bytes += other.bytes;
            self.cpu_nanos += other.cpu_nanos;
            self.wall_nanos += other.wall_nanos;
            self.checksum ^= other.checksum;
            self.parse_errors += other.parse_errors;
        }
    }

    pub(crate) async fn main() -> BenchResult<()> {
        let config = Config::parse()?;
        if config.rows == 0 {
            return Err(BenchError::new("--rows must be greater than 0"));
        }
        if config.tasks_per_cf == 0 {
            return Err(BenchError::new("--tasks-per-cf must be greater than 0"));
        }
        if config.batch_size == 0 {
            return Err(BenchError::new("--batch-size must be greater than 0"));
        }
        if config.yield_every == 0 {
            return Err(BenchError::new("--yield-every must be greater than 0"));
        }

        println!("cf scan benchmark config: {config:?}");
        println!(
            "opening test kvengine and inserting {} rows per CF",
            config.rows
        );

        let (engine, applier_tx) = new_test_engine_opt(false, DEF_BLOCK_SIZE, "");
        load_rows(&applier_tx, &config)?;
        if config.final_switch_memtable {
            switch_memtable(&applier_tx)?;
        }

        let shard_stats = engine.get_shard_stat(SHARD_ID);
        println!(
            "loaded shard: mem_tables={}, l0_tables={}, compaction_score={:.3}",
            shard_stats.mem_table_count, shard_stats.l0_table_count, shard_stats.compaction_score
        );
        print_cf_layout(&shard_stats);

        let started = Instant::now();
        let cfs = config.mode.cfs();
        let mut stats = Vec::with_capacity(cfs.len() * config.tasks_per_cf);
        for (phase_idx, &cf) in cfs.iter().enumerate() {
            println!(
                "starting phase {}/{}: scan {} for {:.3}s",
                phase_idx + 1,
                cfs.len(),
                CF_NAMES[cf],
                config.duration.as_secs_f64()
            );
            stats.extend(run_scan_phase(engine.engine.clone(), &config, cf).await?);
        }

        let elapsed = started.elapsed();
        print_results(&config, elapsed, &stats);
        Ok(())
    }

    impl Config {
        fn parse() -> BenchResult<Self> {
            let mut config = Config::default();
            let mut args = env::args().skip(1);
            while let Some(arg) = args.next() {
                if arg == "-h" || arg == "--help" {
                    print_help();
                    std::process::exit(0);
                }
                if arg == "--fill-cache" {
                    config.fill_cache = true;
                    continue;
                }
                if arg == "--no-final-switch" {
                    config.final_switch_memtable = false;
                    continue;
                }

                let (name, value) = if let Some((name, value)) = arg.split_once('=') {
                    (name.to_owned(), value.to_owned())
                } else {
                    let value = args
                        .next()
                        .ok_or_else(|| BenchError::new(format!("missing value for `{arg}`")))?;
                    (arg, value)
                };

                match name.as_str() {
                    "--rows" | "-n" => config.rows = parse_value(&name, &value)?,
                    "--duration-secs" | "--duration" => {
                        config.duration = Duration::from_secs(parse_value(&name, &value)?)
                    }
                    "--tasks-per-cf" | "--tasks" => {
                        config.tasks_per_cf = parse_value(&name, &value)?
                    }
                    "--batch-size" => config.batch_size = parse_value(&name, &value)?,
                    "--yield-every" => config.yield_every = parse_value(&name, &value)?,
                    "--value-size" => config.value_size = parse_value(&name, &value)?,
                    "--mode" => config.mode = value.parse()?,
                    "--decode" => config.decode = value.parse()?,
                    "--read-ts" => config.read_ts = parse_value(&name, &value)?,
                    other => {
                        return Err(BenchError::new(format!(
                            "unknown option `{other}`; use --help for usage"
                        )));
                    }
                }
            }
            Ok(config)
        }
    }

    fn parse_value<T>(name: &str, value: &str) -> BenchResult<T>
    where
        T: FromStr,
        T::Err: Display,
    {
        value
            .parse()
            .map_err(|err| BenchError::new(format!("invalid value for {name}: {err}")))
    }

    fn print_help() {
        println!(
            "\
Usage:
  cargo run -p kvengine --features testexport --release --bin cf_scan_bench -- [options]

Options:
  -n, --rows <N>              Rows inserted into each CF. Default: {DEFAULT_ROWS}
      --duration-secs <N>     Benchmark duration. Default: {DEFAULT_DURATION_SECS}
      --tasks-per-cf <N>      Tokio local tasks per tested CF. Default: {DEFAULT_TASKS_PER_CF}
      --batch-size <N>        Rows per apply batch during loading. Default: {DEFAULT_BATCH_SIZE}
      --yield-every <N>       Rows scanned before a task yields. Default: {DEFAULT_YIELD_EVERY}
      --value-size <N>        Short value bytes stored in each lock/write record. Default: {DEFAULT_VALUE_SIZE}
      --mode <both|lock|write> both runs WRITE_CF first, then LOCK_CF, each for --duration-secs.
      --decode <cf-record|none>
      --read-ts <TS>          WRITE_CF read timestamp. Default: u64::MAX
      --fill-cache            Enable iterator fill_cache.
      --no-final-switch       Do not switch memtable after loading.
"
        );
    }

    fn load_rows(applier_tx: &mpsc::Sender<ApplyTask>, config: &Config) -> BenchResult<()> {
        let mut wb = new_write_batch();
        for i in 0..config.rows {
            let key = bench_key(i);
            let short_value = vec![b'v'; config.value_size];
            let lock_value = Lock::new(
                LockType::Put,
                key.clone(),
                TimeStamp::from(DEFAULT_START_TS),
                3_000,
                Some(short_value.clone()),
                TimeStamp::zero(),
                config.rows as u64,
                TimeStamp::zero(),
            )
            .to_bytes();
            let write_value = Write::new(
                WriteType::Put,
                TimeStamp::from(DEFAULT_START_TS),
                Some(short_value),
            )
            .as_ref()
            .to_bytes();
            let user_meta = UserMeta::new(DEFAULT_START_TS, DEFAULT_COMMIT_TS).to_array();

            wb.put(LOCK_CF, &key, &lock_value, 0, &[], 0);
            wb.put(
                WRITE_CF,
                &key,
                &write_value,
                0,
                &user_meta,
                DEFAULT_COMMIT_TS,
            );

            if (i + 1) % config.batch_size == 0 {
                apply_batch(std::mem::take(&mut wb), applier_tx)?;
                wb = new_write_batch();
            }
        }
        if wb.num_entries() > 0 {
            apply_batch(wb, applier_tx)?;
        }
        Ok(())
    }

    fn switch_memtable(applier_tx: &mpsc::Sender<ApplyTask>) -> BenchResult<()> {
        let mut wb = new_write_batch();
        wb.set_switch_mem_table();
        apply_batch(wb, applier_tx)?;
        Ok(())
    }

    fn new_write_batch() -> WriteBatch {
        let mut wb = WriteBatch::default();
        wb.reset(SHARD_ID);
        wb
    }

    fn apply_batch(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) -> BenchResult<u64> {
        let (result_tx, result_rx) = mpsc::bounded(1);
        applier_tx
            .send(ApplyTask::new_wb(wb, result_tx))
            .map_err(|err| BenchError::new(format!("failed to send apply task: {err:?}")))?;
        result_rx
            .recv()
            .map_err(|err| BenchError::new(format!("failed to receive apply result: {err:?}")))?
            .map_err(|err| BenchError::new(format!("failed to apply write batch: {err:?}")))
    }

    async fn run_scan_phase(
        engine: kvengine::Engine,
        config: &Config,
        cf: usize,
    ) -> BenchResult<Vec<WorkerStats>> {
        let stop_at = Instant::now() + config.duration;
        let local = LocalSet::new();
        let mut handles = Vec::with_capacity(config.tasks_per_cf);

        local
            .run_until(async {
                for task_id in 0..config.tasks_per_cf {
                    let engine = engine.clone();
                    let config = config.clone();
                    handles.push(tokio::task::spawn_local(async move {
                        scan_worker(engine, config, cf, task_id, stop_at).await
                    }));
                }

                let mut stats = Vec::with_capacity(handles.len());
                for handle in handles {
                    stats.push(
                        handle
                            .await
                            .map_err(|e| BenchError::new(format!("worker join error: {e}")))??,
                    );
                }
                Ok::<_, BenchError>(stats)
            })
            .await
    }

    async fn scan_worker(
        engine: kvengine::Engine,
        config: Config,
        cf: usize,
        task_id: usize,
        stop_at: Instant,
    ) -> BenchResult<WorkerStats> {
        let shard = engine
            .get_shard(SHARD_ID)
            .ok_or_else(|| BenchError::new(format!("shard {SHARD_ID} not found")))?;
        let snap = SnapAccess::new(&shard);
        let lower = Bytes::new();
        let upper = Bytes::new();
        let mut stats = WorkerStats {
            cf,
            task_id,
            ..WorkerStats::default()
        };

        while Instant::now() < stop_at {
            let wall_start = Instant::now();
            let mut cpu_mark = thread_cpu_nanos();
            let mut iter = snap.new_iterator(
                cf,
                false,
                false,
                (cf == WRITE_CF).then_some(config.read_ts),
                config.fill_cache,
            );
            iter.set_range(lower.clone(), upper.clone());

            let mut rows_since_yield = 0;
            while iter.valid() {
                let key_len = iter.key().len() as u64;
                let version = iter.version();
                let val = iter.val();
                let val_len = val.len() as u64;
                stats.bytes += key_len + val_len;
                stats.checksum ^= key_len
                    .wrapping_mul(31)
                    .wrapping_add(val_len)
                    .wrapping_add(version);
                match consume_value(cf, val, config.decode) {
                    Ok(parsed) => stats.checksum ^= parsed,
                    Err(_) => stats.parse_errors += 1,
                }

                stats.rows += 1;
                rows_since_yield += 1;
                iter.next();

                if rows_since_yield >= config.yield_every {
                    let now = thread_cpu_nanos();
                    stats.cpu_nanos += now.saturating_sub(cpu_mark);
                    rows_since_yield = 0;
                    tokio::task::yield_now().await;
                    cpu_mark = thread_cpu_nanos();
                }
            }

            let now = thread_cpu_nanos();
            stats.cpu_nanos += now.saturating_sub(cpu_mark);
            stats.wall_nanos += duration_to_nanos(wall_start.elapsed());
            stats.scans += 1;
            black_box(stats.checksum);
        }

        Ok(stats)
    }

    fn consume_value(cf: usize, value: &[u8], decode: DecodeMode) -> Result<u64, ()> {
        match decode {
            DecodeMode::None => Ok(value.len() as u64),
            DecodeMode::CfRecord if cf == LOCK_CF => Lock::parse(value)
                .map(|lock| lock.ts.into_inner())
                .map_err(|_| ()),
            DecodeMode::CfRecord if cf == WRITE_CF => WriteRef::parse(value)
                .map(|write| write.start_ts.into_inner())
                .map_err(|_| ()),
            DecodeMode::CfRecord => Ok(value.len() as u64),
        }
    }

    fn thread_cpu_nanos() -> u64 {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
        if rc != 0 {
            panic!(
                "clock_gettime(CLOCK_THREAD_CPUTIME_ID) failed: {}",
                std::io::Error::last_os_error()
            );
        }
        (ts.tv_sec as u64)
            .saturating_mul(1_000_000_000)
            .saturating_add(ts.tv_nsec as u64)
    }

    fn duration_to_nanos(duration: Duration) -> u64 {
        duration
            .as_secs()
            .saturating_mul(1_000_000_000)
            .saturating_add(duration.subsec_nanos() as u64)
    }

    fn bench_key(i: usize) -> Vec<u8> {
        format!("bench_key_{i:020}").into_bytes()
    }

    fn print_cf_layout(stats: &kvengine::ShardStats) {
        for &cf in &[LOCK_CF, WRITE_CF] {
            let levels = stats.cfs[cf]
                .levels
                .iter()
                .map(|level| {
                    format!(
                        "L{}:tables={},entries={},bytes={}",
                        level.level, level.num_tables, level.entries, level.data_size
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            println!(
                "{} layout: entries={}, old_entries={}, l0_bytes={}, levels=[{}]",
                CF_NAMES[cf],
                stats.cf_entries[cf],
                stats.cf_old_entries[cf],
                stats.l0_cf_table_size[cf],
                levels
            );
        }
    }

    fn print_results(config: &Config, elapsed: Duration, worker_stats: &[WorkerStats]) {
        println!();
        println!(
            "elapsed: {:.3}s, per_cf_duration={:.3}s, decode={:?}, tasks_per_cf={}",
            elapsed.as_secs_f64(),
            config.duration.as_secs_f64(),
            config.decode,
            config.tasks_per_cf
        );
        println!(
            "{:<8} {:>6} {:>10} {:>14} {:>14} {:>12} {:>12} {:>14} {:>10}",
            "cf", "tasks", "scans", "rows", "bytes", "cpu_ms", "ns/row", "rows/cpu_s", "errors"
        );

        for &cf in config.mode.cfs() {
            let mut total = WorkerStats {
                cf,
                ..WorkerStats::default()
            };
            let mut tasks = 0usize;
            for stats in worker_stats.iter().filter(|stats| stats.cf == cf) {
                tasks += 1;
                total.merge(stats);
            }

            let cpu_secs = total.cpu_nanos as f64 / 1_000_000_000.0;
            let ns_per_row = if total.rows == 0 {
                0.0
            } else {
                total.cpu_nanos as f64 / total.rows as f64
            };
            let rows_per_cpu_sec = if cpu_secs == 0.0 {
                0.0
            } else {
                total.rows as f64 / cpu_secs
            };

            println!(
                "{:<8} {:>6} {:>10} {:>14} {:>14} {:>12.3} {:>12.1} {:>14.0} {:>10}",
                CF_NAMES[cf],
                tasks,
                total.scans,
                total.rows,
                total.bytes,
                total.cpu_nanos as f64 / 1_000_000.0,
                ns_per_row,
                rows_per_cpu_sec,
                total.parse_errors
            );

            for stats in worker_stats.iter().filter(|stats| stats.cf == cf) {
                println!(
                    "  task {:<3} scans={:<8} rows={:<12} cpu_ms={:.3} checksum={}",
                    stats.task_id,
                    stats.scans,
                    stats.rows,
                    stats.cpu_nanos as f64 / 1_000_000.0,
                    stats.checksum
                );
            }
        }
    }
}

#[cfg(feature = "testexport")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    bench::main().await?;
    Ok(())
}

#[cfg(not(feature = "testexport"))]
fn main() {}
