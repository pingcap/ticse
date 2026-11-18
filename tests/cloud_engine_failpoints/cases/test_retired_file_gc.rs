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

use std::{
    fs,
    path::Path,
    sync::{
        Mutex,
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::{Duration, SystemTime},
};

use kvengine::{
    table::file::{FdCache, File, LocalFile},
    test_engine::{
        TestEngine, install_lock_cf_test_table, new_test_engine,
        new_test_engine_opt_with_custom_options,
    },
};
use rfstore::store::worker::{GcRunner, GcTask};
use tikv_util::worker::{LazyWorker, Runnable};

use super::FailpointGuard;

const FILE_ID: u64 = 9001;
const TIMEOUT: Duration = Duration::from_secs(1800);

fn modified(path: &Path) -> SystemTime {
    fs::metadata(path).unwrap().modified().unwrap()
}

fn age(path: &Path) {
    fs::File::open(path)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(SystemTime::UNIX_EPOCH))
        .unwrap();
}

// Pause only the first hit so follow-up GC tasks can finish normally.
fn pause_at(name: &'static str) -> (FailpointGuard, Receiver<()>, Sender<()>) {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(Some(resume_rx));
    let guard = FailpointGuard::new().cfg_callback(name, move || {
        if let Some(rx) = resume_rx.lock().unwrap().take() {
            entered_tx.send(()).unwrap();
            rx.recv_timeout(Duration::from_secs(30)).unwrap();
        }
    });
    (guard, entered_rx, resume_tx)
}

fn fixture() -> (TestEngine, std::path::PathBuf, LocalFile, FdCache) {
    let (engine, _) = new_test_engine();
    install_lock_cf_test_table(&engine, FILE_ID, &[(1, b"value".to_vec())]);
    let path = kvengine::table::get_local_dir(&engine.opts.local_dirs, FILE_ID)
        .join(kvengine::new_sst_filename(FILE_ID));
    // GC only needs the on-disk identity. The independent LocalFile models a
    // reader retaining the removed shard's file across FD-cache eviction.
    fs::write(&path, b"reader payload").unwrap();
    age(&path);
    let cache = FdCache::new(2);
    let reader =
        LocalFile::open_ext(FILE_ID, path.clone(), None, Some(cache.clone()), false).unwrap();
    assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
    (engine, path, reader, cache)
}

#[test]
fn test_retired_file_gc_grants_grace_after_shard_removal() {
    for remove_keyspace in [false, true] {
        let (engine, path, reader, cache) = fixture();
        let (refreshed_tx, refreshed_rx) = mpsc::channel();
        let guard =
            FailpointGuard::new().cfg_callback("after_retired_file_mtime_refresh", move || {
                let _ = refreshed_tx.send(());
            });
        let mut worker = LazyWorker::new("retired-file-refresh");
        let mut runner = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
        if !remove_keyspace {
            runner.attach_worker(&worker);
        }
        if remove_keyspace {
            let keyspace_id = engine.get_shard(1).unwrap().keyspace_id;
            assert_eq!(engine.remove_keyspace_shards(keyspace_id).unwrap(), vec![1]);
        } else {
            assert!(engine.remove_shard(1));
        }
        if remove_keyspace {
            // Startup retirements must also be drained when the worker attaches.
            runner.attach_worker(&worker);
        }
        worker.start(runner);
        // No periodic GC is scheduled: retirement alone wakes the background worker.
        refreshed_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        worker.stop_worker();
        drop(guard);
        let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
        let refreshed = modified(&path);
        assert!(refreshed.elapsed().unwrap() < TIMEOUT);
        gc.run(GcTask::Gc);
        assert_eq!(modified(&path), refreshed);
        cache.remove(FILE_ID);
        assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");

        // The retired file becomes collectible after its renewed grace expires.
        age(&path);
        gc.run(GcTask::Gc);
        assert!(!path.exists());
        cache.remove(FILE_ID);
        reader.read_all().unwrap_err();
    }
}

#[test]
fn test_retired_file_gc_serializes_refresh_and_keeps_concurrent_retirements() {
    for boundary in [
        "before_retired_file_mtime_refresh",
        "after_retired_file_mtime_attempts",
    ] {
        let (engine, path, reader, cache) = fixture();
        let shard = engine.get_shard(1).unwrap();
        let (guard, entered_rx, resume_tx) = pause_at(boundary);
        let (done_tx, done_rx) = mpsc::channel();
        let guard = guard
            .cfg("retired_file_mtime_error", "return")
            .cfg_callback("after_retired_file_mtime_refresh", move || {
                let _ = done_tx.send(());
            });
        let mut worker = LazyWorker::new("retired-file-refresh");
        worker.start(GcRunner::new(engine.engine.clone(), None, TIMEOUT));
        let scheduler = worker.scheduler();
        let refresh_scheduler = scheduler.clone();
        let (notify_tx, notify_rx) = mpsc::channel();
        engine.set_retired_file_notifier(move || {
            notify_tx.send(()).unwrap();
            refresh_scheduler
                .schedule(GcTask::RefreshRetiredFiles)
                .unwrap();
        });
        engine.remove_shard(1);
        entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        // GC queues behind the in-flight refresh. Repeated retirements of a shared
        // file must remain pending and coalesce into one more notification.
        let orphan = path.with_file_name(kvengine::new_sst_filename(FILE_ID + 1));
        fs::write(&orphan, b"orphan").unwrap();
        age(&orphan);
        scheduler.schedule(GcTask::Gc).unwrap();
        for _ in 0..100 {
            engine.insert_shard(shard.clone());
            engine.remove_shard(1);
        }
        assert_eq!(notify_rx.try_iter().count(), 2);
        assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
        resume_tx.send(()).unwrap();
        // Only the first refresh attempts the failed file. Full GC
        // still reclaims unrelated files and retains the failed retirement.
        for _ in 0..3 {
            done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        assert!(!orphan.exists());
        assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
        cache.remove(FILE_ID);
        assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
        fail::remove("retired_file_mtime_error");
        scheduler.schedule(GcTask::RetryRetiredFiles).unwrap();
        done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        worker.stop_worker();
        drop(guard);
        assert!(modified(&path).elapsed().unwrap() < TIMEOUT);
        assert!(done_rx.try_recv().is_err());
    }
}

#[test]
fn test_retired_file_gc_timer_retries_failed_refresh() {
    let (engine, path, ..) = fixture();
    let (tx, rx) = mpsc::channel();
    let _guard = FailpointGuard::new()
        .cfg("retired_file_mtime_error", "1*return")
        .cfg_callback("after_retired_file_mtime_refresh", move || {
            let _ = tx.send(std::time::Instant::now());
        });
    let mut worker = LazyWorker::new("gc-retry-timer");
    let mut runner = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
    runner.attach_worker(&worker);
    worker.start(runner);
    engine.remove_shard(1);
    // Compare worker-side event times: the test thread may wake after both events.
    let failed = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let refreshed = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(refreshed.duration_since(failed) >= Duration::from_secs(2));
    assert!(modified(&path).elapsed().unwrap() < TIMEOUT);
    worker.stop_worker();
}

#[test]
fn test_retired_file_gc_waits_for_registration_after_shard_removal() {
    let (engine, path, reader, cache) = fixture();
    let (guard, removed_rx, resume_tx) = pause_at("after_remove_shard_before_retire_files");
    let (collected_tx, collected_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    let guard = guard.cfg_callback("before_gc_refresh_retired_files", move || {
        collected_tx.send(()).unwrap();
    });
    let destroy_engine = engine.engine.clone();
    let destroy = thread::spawn(move || assert!(destroy_engine.remove_shard(1)));
    removed_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(engine.get_shard(1).is_none());

    // GC's live snapshot excludes the shard. It must wait for registration,
    // even though the file is old enough for immediate deletion.
    let gc_engine = engine.engine.clone();
    let gc = thread::spawn(move || {
        GcRunner::new(gc_engine, None, TIMEOUT).run(GcTask::Gc);
        finished_tx.send(()).unwrap();
    });
    collected_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let blocked = finished_rx.recv_timeout(Duration::from_millis(100));
    // Release the paused destroy before asserting, so a regression cannot
    // strand either background thread during test teardown.
    resume_tx.send(()).unwrap();
    destroy.join().unwrap();
    gc.join().unwrap();
    drop(guard);
    assert!(matches!(blocked, Err(mpsc::RecvTimeoutError::Timeout)));
    assert!(modified(&path).elapsed().unwrap() < TIMEOUT);
    cache.remove(FILE_ID);
    assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
}

#[test]
fn test_retired_file_gc_retries_touch_failure_without_blocking_orphan_gc() {
    let (engine, path, reader, cache) = fixture();
    let shard = engine.get_shard(1).unwrap();
    engine.remove_shard(1);
    let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
    let failure = FailpointGuard::new().cfg("retired_file_mtime_error", "1*return");
    gc.run(GcTask::RefreshRetiredFiles);
    drop(failure);
    assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
    // New retirements refresh immediately while the failed file waits for retry.
    // This runner has no timer; task ordering is controlled by the test.
    engine.insert_shard(shard);
    install_lock_cf_test_table(&engine, FILE_ID + 1, &[(1, b"second".to_vec())]);
    let successful = path.with_file_name(kvengine::new_sst_filename(FILE_ID + 1));
    fs::write(&successful, b"second").unwrap();
    age(&successful);
    engine.remove_shard(1);
    let orphan = path.with_file_name(kvengine::new_sst_filename(FILE_ID + 2));
    gc.run(GcTask::RefreshRetiredFiles);
    assert!(modified(&successful).elapsed().unwrap() < TIMEOUT);
    assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
    // The failed retirement remains protected on every cycle while
    // unrelated garbage continues to be reclaimed.
    for cycle in 0..3 {
        fs::write(&orphan, b"orphan").unwrap();
        age(&orphan);
        gc.run(GcTask::Gc);
        if cycle == 0 {
            assert!(modified(&successful).elapsed().unwrap() < TIMEOUT);
            age(&successful);
        } else {
            assert!(!successful.exists());
        }
        assert!(path.exists());
        assert!(!orphan.exists());
        assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
        cache.remove(FILE_ID);
        assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
    }
    gc.run(GcTask::RetryRetiredFiles);
    let refreshed = modified(&path);
    assert!(refreshed.elapsed().unwrap() < TIMEOUT);
    gc.run(GcTask::Gc);
    assert_eq!(modified(&path), refreshed);
    cache.remove(FILE_ID);
    assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
    age(&path);
    gc.run(GcTask::Gc);
    assert!(!path.exists());
}

#[test]
fn test_retired_file_gc_protects_ia_metadata_after_partial_refresh_failure() {
    let (engine, _) = new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
        opts.ia.mem_cap = 0_u64.into();
        opts.ia.disk_cap = (1_u64 << 20).into();
        opts.ia.dynamic_capacity = false;
    });
    install_lock_cf_test_table(&engine, FILE_ID, &[(1, b"value".to_vec())]);
    let kvengine::context::IaCtx::Enabled(_, meta_dirs) = engine.ia_ctx() else {
        panic!("IA must be enabled");
    };
    let meta_path = kvengine::ia::ia_file::table_meta_file_local_path(
        FILE_ID,
        kvengine::dfs::FileType::Sst,
        kvengine::table::get_local_dir(meta_dirs, FILE_ID),
    );
    let local_path = kvengine::table::get_local_dir(&engine.opts.local_dirs, FILE_ID)
        .join(kvengine::new_sst_filename(FILE_ID));
    for path in [&local_path, &meta_path] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, b"file").unwrap();
        age(path);
    }
    engine.remove_shard(1);
    let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
    // Refresh the full file, then fail on its IA metadata. Both share an ID
    // and must stay protected until the whole retirement entry succeeds.
    let failure = FailpointGuard::new().cfg("retired_file_mtime_error", "1*off->return");
    gc.run(GcTask::Gc);
    assert!(local_path.exists());
    assert_eq!(modified(&meta_path), SystemTime::UNIX_EPOCH);
    drop(failure);
    gc.run(GcTask::RetryRetiredFiles);
    gc.run(GcTask::Gc);
    assert!(local_path.exists() && meta_path.exists());
    for path in [&local_path, &meta_path] {
        assert!(modified(path).elapsed().unwrap() < TIMEOUT);
        age(path);
    }
    gc.run(GcTask::Gc);
    assert!(!local_path.exists() && !meta_path.exists());
}

#[test]
fn test_retired_file_gc_covers_removal_on_either_side_of_queue_drain() {
    for boundary in [
        "before_gc_refresh_retired_files",
        "after_gc_collect_kvengine_files",
    ] {
        let (engine, path, reader, cache) = fixture();
        let (guard, entered_rx, resume_tx) = pause_at(boundary);
        let worker_engine = engine.engine.clone();
        let worker = thread::spawn(move || {
            GcRunner::new(worker_engine, None, TIMEOUT).run(GcTask::Gc);
        });
        entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(engine.remove_shard(1));
        resume_tx.send(()).unwrap();
        worker.join().unwrap();
        drop(guard);
        assert!(path.exists());
        let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
        gc.run(GcTask::Gc);
        gc.run(GcTask::Gc);
        cache.remove(FILE_ID);
        assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
    }
}

#[test]
fn test_retired_file_gc_respects_txn_mtime_before_cache_eviction() {
    let (engine, _) = new_test_engine();
    let manager = engine.get_txn_chunk_manager();
    manager
        .write_local_chunk(FILE_ID, bytes::Bytes::from_static(b"chunk"))
        .unwrap();
    let path = kvengine::table::get_local_dir(&engine.opts.local_dirs, FILE_ID)
        .join("txn")
        .join(format!("{FILE_ID:016x}.txn"));
    let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
    // Even an uncached chunk must honor the mtime refreshed at retirement.
    gc.run(GcTask::Gc);
    assert_eq!(
        manager.read_local_chunk(FILE_ID, false).unwrap().as_ref(),
        b"chunk"
    );
    age(&path);
    gc.run(GcTask::Gc);
    assert!(!path.exists());
}
