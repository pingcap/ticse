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
        if remove_keyspace {
            let keyspace_id = engine.get_shard(1).unwrap().keyspace_id;
            assert_eq!(engine.remove_keyspace_shards(keyspace_id).unwrap(), vec![1]);
        } else {
            assert!(engine.remove_shard(1));
        }
        let orphan = path.with_file_name(kvengine::new_sst_filename(FILE_ID + 1));
        fs::write(&orphan, b"orphan").unwrap();
        age(&orphan);
        let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
        for _ in 0..2 {
            gc.run(GcTask::Gc);
            assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
            assert!(!orphan.exists());
            cache.remove(FILE_ID);
            assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
        }
    }
}

#[test]
fn test_retired_file_gc_waits_for_registration_after_shard_removal() {
    let (engine, path, reader, cache) = fixture();
    let (guard, removed_rx, resume_tx) = pause_at("after_remove_shard_before_retire_files");
    let (collected_tx, collected_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    let guard = guard.cfg_callback("before_gc_collect_retired_files", move || {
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
    assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
    cache.remove(FILE_ID);
    assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
}

#[test]
fn test_retired_file_gc_covers_removal_on_either_side_of_retirement_collection() {
    for boundary in [
        "before_gc_collect_retired_files",
        "after_gc_collect_kvengine_files",
    ] {
        let (engine, path, reader, cache) = fixture();
        let (guard, entered_rx, resume_tx) = pause_at(boundary);
        let worker_engine = engine.engine.clone();
        let worker = thread::spawn(move || {
            let mut gc = GcRunner::new(worker_engine, None, TIMEOUT);
            gc.run(GcTask::Gc);
            gc
        });
        entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(engine.remove_shard(1));
        resume_tx.send(()).unwrap();
        let mut gc = worker.join().unwrap();
        drop(guard);
        assert!(path.exists());
        gc.run(GcTask::Gc);
        gc.run(GcTask::Gc);
        cache.remove(FILE_ID);
        assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
    }
}

#[test]
fn test_retired_file_gc_protects_txn_and_ia_paths_by_file_id() {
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
    let manager = engine.get_txn_chunk_manager();
    // Deliberately share an ID to exercise each deleter's skip set independently
    // of file loading. An uncached txn chunk would otherwise be deleted
    // immediately.
    manager
        .write_local_chunk(FILE_ID, bytes::Bytes::from_static(b"chunk"))
        .unwrap();
    let txn_path = kvengine::table::get_local_dir(&engine.opts.local_dirs, FILE_ID)
        .join("txn")
        .join(format!("{FILE_ID:016x}.txn"));
    for path in [&local_path, &meta_path] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, b"file").unwrap();
    }
    for path in [&local_path, &meta_path, &txn_path] {
        age(path);
    }
    engine.remove_shard(1);
    let mut gc = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
    for _ in 0..2 {
        gc.run(GcTask::Gc);
        for path in [&local_path, &meta_path, &txn_path] {
            assert_eq!(modified(path), SystemTime::UNIX_EPOCH);
        }
    }
}

#[test]
fn test_retired_file_gc_enumeration_does_not_block_retirement() {
    let (engine, path, reader, cache) = fixture();
    let shard = engine.get_shard(1).unwrap();
    let (guard, entered_rx, resume_tx) = pause_at("before_enumerate_retired_shard");
    let (done_tx, done_rx) = mpsc::channel();
    let guard = guard.cfg_callback("after_collect_retired_file_ids", move || {
        let _ = done_tx.send(());
    });
    let mut worker = LazyWorker::new("retired-file-enumeration");
    let runner = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
    runner.attach_worker(&worker);
    worker.start(runner);
    assert!(engine.remove_shard(1));
    entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();

    // Full GC waits behind enumeration. New retirements must complete while
    // that enumeration remains paused, and must produce another notification.
    worker.scheduler().schedule(GcTask::Gc).unwrap();
    engine.insert_shard(shard.clone());
    install_lock_cf_test_table(&engine, FILE_ID + 1, &[(1, b"new".to_vec())]);
    let new_path = path.with_file_name(kvengine::new_sst_filename(FILE_ID + 1));
    fs::write(&new_path, b"new").unwrap();
    age(&new_path);
    let (retired_tx, retired_rx) = mpsc::channel();
    let retiring_engine = engine.engine.clone();
    let producer = thread::spawn(move || {
        for _ in 0..32 {
            assert!(retiring_engine.remove_shard(1));
            retiring_engine.insert_shard(shard.clone());
        }
        assert!(retiring_engine.remove_shard(1));
        retired_tx.send(()).unwrap();
    });
    let retired = retired_rx.recv_timeout(Duration::from_secs(10));
    // Always release the worker before checking the result so regressions
    // cannot strand either thread in teardown.
    resume_tx.send(()).unwrap();
    producer.join().unwrap();
    for _ in 0..3 {
        done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    }
    worker.stop_worker();
    drop(guard);
    retired.unwrap();
    assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
    assert_eq!(modified(&new_path), SystemTime::UNIX_EPOCH);
    cache.remove(FILE_ID);
    assert_eq!(reader.read_all().unwrap().as_ref(), b"reader payload");
}

#[test]
fn test_retired_file_gc_notification_drains_startup_backlog_without_full_gc() {
    for attach_before_retirement in [false, true] {
        let (engine, path, ..) = fixture();
        let orphan = path.with_file_name(kvengine::new_sst_filename(FILE_ID + 1));
        fs::write(&orphan, b"orphan").unwrap();
        age(&orphan);
        let (done_tx, done_rx) = mpsc::channel();
        let guard =
            FailpointGuard::new().cfg_callback("after_collect_retired_file_ids", move || {
                let _ = done_tx.send(());
            });
        let mut worker = LazyWorker::new("retired-file-startup");
        let runner = GcRunner::new(engine.engine.clone(), None, TIMEOUT);
        if attach_before_retirement {
            runner.attach_worker(&worker);
        }
        engine.remove_shard(1);
        if !attach_before_retirement {
            runner.attach_worker(&worker);
        }
        // Do not start a timer: the retirement notification alone must wake it.
        worker.start(runner);
        done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(orphan.exists(), "notification unexpectedly ran full GC");
        worker.scheduler().schedule(GcTask::Gc).unwrap();
        done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        worker.stop_worker();
        drop(guard);
        assert!(!orphan.exists());
        assert_eq!(modified(&path), SystemTime::UNIX_EPOCH);
    }
}
