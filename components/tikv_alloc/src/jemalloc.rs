// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// The implementation of this crate when jemalloc is turned on

use std::{
    collections::{HashMap, HashSet},
    ptr::{self, NonNull},
    slice,
    sync::Mutex,
    thread,
};

use libc::{self, c_char, c_void};
use tikv_jemalloc_ctl::{Error, epoch, stats};
use tikv_jemalloc_sys::malloc_stats_print;

use super::error::{ProfError, ProfResult};
use crate::AllocStats;

pub type Allocator = tikv_jemallocator::Jemalloc;
pub const fn allocator() -> Allocator {
    tikv_jemallocator::Jemalloc
}

lazy_static! {
    static ref THREAD_MEMORY_MAP: Mutex<HashMap<ThreadId, MemoryStatsAccessor>> =
        Mutex::new(HashMap::new());

    // thread id -> (thread name, arena index)
    static ref THREAD_ARENA_MAP: Mutex<HashMap<ThreadId, (String, u32)>> = Mutex::new(HashMap::new());

    // For shared arenas: thread_name/prefix -> (arena index, reference count)
    // Note: The thread_name here should match the thread_name in THREAD_ARENA_MAP for shared threads
    static ref SHARED_THREAD_ARENA_MAP: Mutex<HashMap<String, (u32, u64)>> = Mutex::new(HashMap::new());
}

// Shared arenas are keyed by thread-name prefix for reuse. Keep a bounded
// number of idle entries so short-lived prefixes can reuse arenas without
// allowing the cache to grow without bound.
const MAX_CACHED_IDLE_SHARED_ARENAS: usize = 64;

/// The struct for tracing the statistic of another thread.
/// The target pointer should be bound to some TLS of another thread, this
/// structure is just "peeking" it -- with out modifying.
// It should be covariant so we wrap it with `NonNull`.
#[repr(transparent)]
struct PeekableRemoteStat<T>(Option<NonNull<T>>);

// SAFETY: all constructors of `PeekableRemoteStat` returns pointer points to a
// thread local variable. Once this be sent, a reasonable life time of this
// variable should be as long as the thread holding the underlying thread local
// variable. But it is impossible to express such lifetime in current Rust.
// Then it is the user's responsibility to trace that lifetime.
unsafe impl<T: Send> Send for PeekableRemoteStat<T> {}

impl<T: Copy> PeekableRemoteStat<T> {
    /// Try access the underlying data. When the pointer is `nullptr`, returns
    /// `None`.
    ///
    /// # Safety
    ///
    /// The pointer should not be dangling. (i.e. the thread to be traced should
    /// be accessible.)
    unsafe fn peek(&self) -> Option<T> {
        self.0
            .map(|nlp| unsafe { core::intrinsics::atomic_load_seqcst(nlp.as_ptr()) })
    }

    fn from_raw(ptr: *mut T) -> Self {
        Self(NonNull::new(ptr))
    }
}

impl PeekableRemoteStat<u64> {
    fn allocated() -> Self {
        // SAFETY: it is transparent.
        // NOTE: perhaps we'd better add something like `as_raw()` for `ThreadLocal`...
        Self::from_raw(
            tikv_jemalloc_ctl::thread::allocatedp::read()
                .map(|x| unsafe { std::mem::transmute(x) })
                .unwrap_or(std::ptr::null_mut()),
        )
    }

    fn deallocated() -> Self {
        // SAFETY: it is transparent.
        Self::from_raw(
            tikv_jemalloc_ctl::thread::deallocatedp::read()
                .map(|x| unsafe { std::mem::transmute(x) })
                .unwrap_or(std::ptr::null_mut()),
        )
    }
}

struct MemoryStatsAccessor {
    allocated: PeekableRemoteStat<u64>,
    deallocated: PeekableRemoteStat<u64>,
    thread_name: String,
}

impl MemoryStatsAccessor {
    fn get_allocated(&self) -> u64 {
        // SAFETY: `add_thread_memory_accessor` is unsafe, and that is the only way for
        // outer crates to create this.
        unsafe { self.allocated.peek().unwrap_or_default() }
    }

    fn get_deallocated(&self) -> u64 {
        // SAFETY: `add_thread_memory_accessor` is unsafe, and that is the only way for
        // outer crates to create this.
        unsafe { self.deallocated.peek().unwrap_or_default() }
    }
}

/// Register the current thread to the collector that collects the jemalloc
/// allocation / deallocation info.
///
/// Generally you should call this via `spawn_wrapper`s instead of invoke this
/// directly. The former is a safe function.
///
/// # Safety
///
/// Make sure the `remove_thread_memory_accessor` is called before the thread
/// exits.
pub unsafe fn add_thread_memory_accessor() {
    let mut thread_memory_map = THREAD_MEMORY_MAP.lock().unwrap();
    thread_memory_map
        .entry(thread::current().id())
        .or_insert_with(|| {
            let allocated = PeekableRemoteStat::allocated();
            let deallocated = PeekableRemoteStat::deallocated();

            MemoryStatsAccessor {
                thread_name: thread::current().name().unwrap_or("<unknown>").to_string(),
                allocated,
                deallocated,
            }
        });
}

pub fn remove_thread_memory_accessor() {
    let tid = thread::current().id();
    // Remove it from the thread memory map.
    {
        let mut thread_memory_map = THREAD_MEMORY_MAP.lock().unwrap();
        thread_memory_map.remove(&tid);
    }
    // Shared arena bookkeeping is keyed by thread name, so update both maps
    // together and keep only currently active threads in the arena map.
    {
        let mut shared_thread_arena_map = SHARED_THREAD_ARENA_MAP.lock().unwrap();
        let mut thread_arena_map = THREAD_ARENA_MAP.lock().unwrap();
        if let Some((thread_name, arena_index)) = thread_arena_map.remove(&tid) {
            if let Some((shared_arena_index, ref_count)) =
                shared_thread_arena_map.get_mut(&thread_name)
            {
                if *shared_arena_index == arena_index {
                    if *ref_count > 1 {
                        *ref_count -= 1;
                    } else {
                        *ref_count = 0;
                        prune_idle_shared_arenas(
                            &mut shared_thread_arena_map,
                            MAX_CACHED_IDLE_SHARED_ARENAS,
                        );
                    }
                }
            }
        }
    }
}

use std::thread::ThreadId;

pub use self::profiling::*;

pub fn dump_stats() -> String {
    let mut buf = Vec::with_capacity(1024);

    unsafe {
        malloc_stats_print(
            Some(write_cb),
            &mut buf as *mut Vec<u8> as *mut c_void,
            ptr::null(),
        );
    }
    let mut memory_stats = format!(
        "Memory stats summary: {}\n",
        String::from_utf8_lossy(&buf).into_owned()
    );
    memory_stats.push_str("Memory stats by thread:\n");

    let thread_memory_map = THREAD_MEMORY_MAP.lock().unwrap();
    for (_, accessor) in thread_memory_map.iter() {
        memory_stats.push_str(format!("Thread [{}]: \n", accessor.thread_name).as_str());
    }
    memory_stats
}

pub fn fetch_stats() -> Result<Option<AllocStats>, Error> {
    // Stats are cached. Need to advance epoch to refresh.
    epoch::advance()?;

    Ok(Some(vec![
        ("allocated", stats::allocated::read()?),
        ("active", stats::active::read()?),
        ("metadata", stats::metadata::read()?),
        ("resident", stats::resident::read()?),
        ("mapped", stats::mapped::read()?),
        ("retained", stats::retained::read()?),
        (
            "dirty",
            stats::resident::read()?
                .saturating_sub(stats::active::read()?)
                .saturating_sub(stats::metadata::read()?),
        ),
        (
            "fragmentation",
            stats::active::read()? - stats::allocated::read()?,
        ),
    ]))
}

/// remove the postfix of threads generated by the thread pool.
/// For instance, YATP will append the id of the threads in a thread pool, which
/// will bring too many labels to the metric (and usually the memory usage
/// should be evenly distributed among these threads).
/// Fine-grained memory statistic is still available in the interface provided
/// for `cse-ctl`.
fn trim_thread_suffix(s: &str) -> &str {
    s.trim_end_matches(|c: char| c.is_ascii_digit() || c == '-')
}

/// Iterate over the allocation stat.
/// Format of the callback: `(name, allocated, deallocated)`.
pub fn iterate_thread_allocation_stats(mut f: impl FnMut(&str, u64, u64)) {
    // Given we have called `epoch::advance()` in `fetch_stats`, we (magically!)
    // skip advancing the epoch here.
    let thread_memory_map = THREAD_MEMORY_MAP.lock().unwrap();
    let mut collected = HashMap::<&str, (u64, u64)>::with_capacity(thread_memory_map.len());
    for (_, accessor) in thread_memory_map.iter() {
        let ent = collected
            .entry(trim_thread_suffix(&accessor.thread_name))
            .or_default();
        ent.0 += accessor.get_allocated();
        ent.1 += accessor.get_deallocated();
    }
    for (name, val) in collected {
        f(name, val.0, val.1)
    }
}

/// Iterate over arena-backed memory stats.
/// Format of the callback: `(name, resident, mapped, retained)`.
pub fn iterate_arena_allocation_stats(mut f: impl FnMut(&str, u64, u64, u64)) {
    // Given we have called `epoch::advance()` in `fetch_stats`, we (magically!)
    // skip advancing the epoch here.
    let (thread_arenas, active_shared_arenas) = get_arena_stats_snapshot();
    let mut collected = HashMap::<&str, (u64, u64, u64)>::with_capacity(thread_arenas.len());
    let mut visited_shared_arenas = HashSet::<u32>::with_capacity(active_shared_arenas.len());
    for (name, index) in &thread_arenas {
        let stats = if active_shared_arenas.contains(index) {
            if !visited_shared_arenas.insert(*index) {
                continue;
            }
            fetch_arena_stats(*index)
        } else {
            fetch_arena_stats(*index)
        };
        let ent = collected.entry(trim_thread_suffix(name)).or_default();
        ent.0 += stats.0;
        ent.1 += stats.1;
        ent.2 += stats.2;
    }
    for (name, val) in collected {
        f(name, val.0, val.1, val.2)
    }
}

/// Returns a consistent snapshot of active thread-arena bindings and the set of
/// shared arenas that currently have active threads.
fn get_arena_stats_snapshot() -> (Vec<(String, u32)>, HashSet<u32>) {
    let shared_map = SHARED_THREAD_ARENA_MAP.lock().unwrap();
    let thread_arena_map = THREAD_ARENA_MAP.lock().unwrap();
    let active_shared_arenas = shared_map
        .values()
        .filter_map(|(arena_index, ref_count)| (*ref_count > 0).then_some(*arena_index))
        .collect::<HashSet<_>>();
    let thread_arenas = thread_arena_map.values().cloned().collect();
    (thread_arenas, active_shared_arenas)
}

fn prune_idle_shared_arenas(
    shared_thread_arena_map: &mut HashMap<String, (u32, u64)>,
    max_cached_idle_shared_arenas: usize,
) {
    let idle_arenas = shared_thread_arena_map
        .iter()
        .filter_map(|(thread_name, (_, ref_count))| {
            (*ref_count == 0).then_some(thread_name.clone())
        })
        .collect::<Vec<_>>();
    let extra_idle_arenas = idle_arenas
        .len()
        .saturating_sub(max_cached_idle_shared_arenas);
    for thread_name in idle_arenas.into_iter().take(extra_idle_arenas) {
        shared_thread_arena_map.remove(&thread_name);
    }
}

#[allow(clippy::cast_ptr_alignment)]
extern "C" fn write_cb(printer: *mut c_void, msg: *const c_char) {
    unsafe {
        // This cast from *c_void to *Vec<u8> looks like a bad
        // cast to clippy due to pointer alignment, but we know
        // what type the pointer is.
        let buf = &mut *(printer as *mut Vec<u8>);
        let len = libc::strlen(msg);
        let bytes = slice::from_raw_parts(msg as *const u8, len);
        buf.extend_from_slice(bytes);
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "mem-profiling")]
    use std::collections::HashMap;

    use crate::{
        add_thread_memory_accessor, imp::THREAD_MEMORY_MAP, remove_thread_memory_accessor,
    };
    #[cfg(feature = "mem-profiling")]
    use crate::{
        fetch_arena_stats,
        imp::{SHARED_THREAD_ARENA_MAP, THREAD_ARENA_MAP},
        set_thread_exclusive_arena, thread_allocate_shared_exclusive_arena,
    };

    fn assert_delta(name: impl std::fmt::Display, delta: f64, a: u64, b: u64) {
        let (base, diff) = if a > b { (a, a - b) } else { (b, b - a) };
        let error = diff as f64 / base as f64;
        assert!(
            error < delta,
            "{}: the error is too huge: a={}, b={}, base={}, diff={}, error={}",
            name,
            a,
            b,
            base,
            diff,
            error
        );
    }
    #[test]
    fn dump_stats() {
        assert_ne!(super::dump_stats().len(), 0);
    }

    #[test]
    fn test_allocation_stat() {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut threads = vec![];
        for i in 1..6 {
            let tx = tx.clone();
            // It is in test... let skip calling hooks.
            #[allow(clippy::disallowed_methods)]
            let hnd = std::thread::Builder::new()
                .name(format!("test_allocation_stat_{i}"))
                .spawn(move || {
                    if i == 5 {
                        return;
                    }
                    // SAFETY: we call `remove_thread_memory_accessor` below.
                    unsafe {
                        add_thread_memory_accessor();
                    }
                    let (tx2, rx2) = std::sync::mpsc::channel::<()>();
                    let v = vec![42u8; 1024 * 1024 * i];
                    drop(v);
                    let _v2 = vec![42u8; 512 * 1024 * i];
                    tx.send((i, std::thread::current().id(), tx2)).unwrap();
                    drop(tx);
                    rx2.recv().unwrap();
                    remove_thread_memory_accessor();
                })
                .unwrap();
            threads.push(hnd);
        }
        drop(tx);

        let chs = rx.into_iter().collect::<Vec<_>>();
        let l = THREAD_MEMORY_MAP.lock().unwrap();
        for (i, tid, tx) in chs {
            let a = l.get(&tid).unwrap();
            unsafe {
                let alloc = a.allocated.peek().unwrap();
                let dealloc = a.deallocated.peek().unwrap();
                assert_delta(i, 0.05, alloc, (1024 + 512) * 1024 * i as u64);
                assert_delta(i, 0.05, dealloc, (1024) * 1024 * i as u64);
            }
            tx.send(()).unwrap();
        }
        drop(l);
        for th in threads.into_iter() {
            th.join().unwrap();
        }
    }

    #[cfg(feature = "mem-profiling")]
    #[test]
    fn test_shared_arena_thread_stats_cleanup_and_reuse() {
        const THREAD_NAME: &str = "test_shared_arena_thread_stats_cleanup";
        const THREAD_COUNT: usize = 2;

        set_thread_exclusive_arena(true);
        SHARED_THREAD_ARENA_MAP.lock().unwrap().remove(THREAD_NAME);
        THREAD_ARENA_MAP
            .lock()
            .unwrap()
            .retain(|_, (name, _)| name != THREAD_NAME);

        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let mut stop_txs = Vec::with_capacity(THREAD_COUNT);
        let mut threads = Vec::with_capacity(THREAD_COUNT);
        for _ in 0..THREAD_COUNT {
            let ready_tx = ready_tx.clone();
            let (stop_tx, stop_rx) = std::sync::mpsc::channel();
            stop_txs.push(stop_tx);
            #[allow(clippy::disallowed_methods)]
            let handle = std::thread::Builder::new()
                .name(THREAD_NAME.to_string())
                .spawn(move || {
                    thread_allocate_shared_exclusive_arena().unwrap();
                    ready_tx.send(std::thread::current().id()).unwrap();
                    stop_rx.recv().unwrap();
                    remove_thread_memory_accessor();
                })
                .unwrap();
            threads.push(handle);
        }
        drop(ready_tx);

        let tids = ready_rx.into_iter().take(THREAD_COUNT).collect::<Vec<_>>();
        assert_eq!(tids.len(), THREAD_COUNT);

        let shared_arena = {
            let thread_arena_map = THREAD_ARENA_MAP.lock().unwrap();
            let arena_indexes = tids
                .iter()
                .map(|tid| {
                    let (thread_name, arena_index) = thread_arena_map.get(tid).unwrap();
                    assert_eq!(thread_name, THREAD_NAME);
                    *arena_index
                })
                .collect::<Vec<_>>();
            assert!(arena_indexes.windows(2).all(|pair| pair[0] == pair[1]));
            arena_indexes[0]
        };
        assert_eq!(
            SHARED_THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .get(THREAD_NAME)
                .copied(),
            Some((shared_arena, THREAD_COUNT as u64))
        );
        let mut shared_stats = None;
        super::iterate_arena_allocation_stats(|name, resident, mapped, retained| {
            if name == THREAD_NAME {
                shared_stats = Some((resident, mapped, retained));
            }
        });
        assert_eq!(shared_stats, Some(fetch_arena_stats(shared_arena)));

        stop_txs.remove(0).send(()).unwrap();
        threads.remove(0).join().unwrap();
        assert_eq!(
            THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .values()
                .filter(|(thread_name, arena_index)| {
                    thread_name == THREAD_NAME && *arena_index == shared_arena
                })
                .count(),
            THREAD_COUNT - 1
        );
        assert_eq!(
            SHARED_THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .get(THREAD_NAME)
                .copied(),
            Some((shared_arena, 1))
        );

        stop_txs.pop().unwrap().send(()).unwrap();
        threads.pop().unwrap().join().unwrap();
        assert!(
            THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .values()
                .all(|(thread_name, _)| thread_name != THREAD_NAME)
        );
        assert_eq!(
            SHARED_THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .get(THREAD_NAME)
                .copied(),
            Some((shared_arena, 0))
        );

        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = std::sync::mpsc::channel();
        #[allow(clippy::disallowed_methods)]
        let handle = std::thread::Builder::new()
            .name(THREAD_NAME.to_string())
            .spawn(move || {
                thread_allocate_shared_exclusive_arena().unwrap();
                ready_tx.send(std::thread::current().id()).unwrap();
                stop_rx.recv().unwrap();
                remove_thread_memory_accessor();
            })
            .unwrap();
        let tid = ready_rx.recv().unwrap();
        let (thread_name, arena_index) =
            THREAD_ARENA_MAP.lock().unwrap().get(&tid).unwrap().clone();
        assert_eq!(thread_name, THREAD_NAME);
        assert_eq!(arena_index, shared_arena);
        assert_eq!(
            SHARED_THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .get(THREAD_NAME)
                .copied(),
            Some((shared_arena, 1))
        );
        stop_tx.send(()).unwrap();
        handle.join().unwrap();
        assert_eq!(
            SHARED_THREAD_ARENA_MAP
                .lock()
                .unwrap()
                .get(THREAD_NAME)
                .copied(),
            Some((shared_arena, 0))
        );
    }

    #[cfg(feature = "mem-profiling")]
    #[test]
    fn test_prune_idle_shared_arenas() {
        let mut shared_thread_arena_map = HashMap::new();
        shared_thread_arena_map.insert("active".to_string(), (1, 1));
        shared_thread_arena_map.insert("idle-1".to_string(), (2, 0));
        shared_thread_arena_map.insert("idle-2".to_string(), (3, 0));
        shared_thread_arena_map.insert("idle-3".to_string(), (4, 0));
        super::prune_idle_shared_arenas(&mut shared_thread_arena_map, 2);
        assert_eq!(shared_thread_arena_map.len(), 3);
        assert_eq!(
            shared_thread_arena_map
                .values()
                .filter(|(_, ref_count)| *ref_count == 0)
                .count(),
            2
        );
        assert_eq!(shared_thread_arena_map.get("active"), Some(&(1, 1)));
    }
}

#[cfg(feature = "mem-profiling")]
mod profiling {
    use std::{
        ffi::CString,
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    use libc::c_char;

    use super::{ProfError, ProfResult};

    static ENABLE_THREAD_EXCLUSIVE_ARENA: AtomicBool = AtomicBool::new(false);

    lazy_static! {
        static ref ARENA_ALLOC_MUTEX: Mutex<()> = Mutex::new(());
    }

    // C string should end with a '\0'.
    const PROF_ACTIVE: &[u8] = b"prof.active\0";
    const PROF_DUMP: &[u8] = b"prof.dump\0";
    const PROF_RESET: &[u8] = b"prof.reset\0";
    const PROF_SAMPLE: &[u8] = b"prof.lg_sample\0";
    const OPT_PROF: &[u8] = b"opt.prof\0";
    const ARENAS_CREATE: &[u8] = b"arenas.create\0";
    const THREAD_ARENA: &[u8] = b"thread.arena\0";
    const BACKGROUND_THREAD: &[u8] = b"background_thread\0";

    pub fn set_thread_exclusive_arena(enable: bool) {
        ENABLE_THREAD_EXCLUSIVE_ARENA.store(enable, Ordering::Relaxed);
    }

    /// Allocate arena with the arena index returns.
    fn allocate_exclusive_arena() -> ProfResult<u32> {
        let _arena_mtx = ARENA_ALLOC_MUTEX.lock();
        unsafe {
            let mut index: u32 = tikv_jemalloc_ctl::raw::read(THREAD_ARENA).map_err(|e| {
                ProfError::JemallocError(format!("failed to get thread's arena: {}", e))
            })?;
            // Verify the arena is properly bound
            let count: usize = tikv_jemalloc_ctl::raw::read(
                format!("stats.arenas.{}.nthreads\0", index).as_bytes(),
            )
            .unwrap_or(0);
            // If the arena has already been bind to the other thread, create a new arena.
            if count >= 1 {
                index = tikv_jemalloc_ctl::raw::read(ARENAS_CREATE).map_err(|e| {
                    ProfError::JemallocError(format!("failed to create arena: {}", e))
                })?;
                if let Err(e) = tikv_jemalloc_ctl::raw::write(THREAD_ARENA, index) {
                    return Err(ProfError::JemallocError(format!(
                        "failed to set thread's arena: {}",
                        e
                    )));
                }
            }
            Ok(index)
        }
    }

    /// Set exclusive arena for the current thread to avoid contention.
    pub fn thread_allocate_exclusive_arena() -> ProfResult<()> {
        if !ENABLE_THREAD_EXCLUSIVE_ARENA.load(Ordering::Relaxed) {
            return Ok(());
        }

        let index = allocate_exclusive_arena()?;
        super::THREAD_ARENA_MAP.lock().unwrap().insert(
            std::thread::current().id(),
            (
                std::thread::current()
                    .name()
                    .unwrap_or("unknown")
                    .to_string(),
                index,
            ),
        );
        Ok(())
    }

    /// Set shared exclusive arena for the current anonymous thread to avoid
    /// contention.
    pub fn thread_allocate_shared_exclusive_arena() -> ProfResult<()> {
        if !ENABLE_THREAD_EXCLUSIVE_ARENA.load(Ordering::Relaxed) {
            return Ok(());
        }

        let shared_prefix = std::thread::current()
            .name()
            .unwrap_or("unknown")
            .to_string();
        let tid = std::thread::current().id();
        let mut shared_thread_arena_map = super::SHARED_THREAD_ARENA_MAP.lock().unwrap();
        let arena_idx = if let Some((arena_index, ref_count)) =
            shared_thread_arena_map.get_mut(&shared_prefix)
        {
            // The given prefix is already allocated with a specific arena index,
            // shares and binds it to this calling thread. This handles both active
            // arenas (ref_count > 0) and idle arenas (ref_count == 0) for reuse.
            let arena_idx = *arena_index;
            *ref_count += 1; // Increment reference count
            debug_assert!(*ref_count >= 1);
            // Bind the given shared arena to this thread.
            unsafe {
                if let Err(e) = tikv_jemalloc_ctl::raw::update(THREAD_ARENA, arena_idx) {
                    *ref_count -= 1; // Rollback on error
                    return Err(ProfError::JemallocError(format!(
                        "failed to reset thread's arena with a shared index: {}",
                        e
                    )));
                }
            }
            arena_idx
        } else {
            // Create new arena if the shared prefix is new. This thread is the first
            // thread belonging to this thread prefix, regarding this thread as the
            // leader of this prefix.
            let index = allocate_exclusive_arena()?;
            shared_thread_arena_map.insert(shared_prefix.clone(), (index, 1)); // Initial ref count = 1
            index
        };
        super::prune_idle_shared_arenas(
            &mut shared_thread_arena_map,
            super::MAX_CACHED_IDLE_SHARED_ARENAS,
        );
        // Keep one arena-map entry per active thread so metric collection can
        // distinguish active shared arenas from idle cached prefixes.
        super::THREAD_ARENA_MAP
            .lock()
            .unwrap()
            .insert(tid, (shared_prefix, arena_idx));
        Ok(())
    }

    fn enable_background_thread() -> ProfResult<()> {
        unsafe {
            if let Err(e) = tikv_jemalloc_ctl::raw::write(BACKGROUND_THREAD, true) {
                return Err(ProfError::JemallocError(format!(
                    "failed to enable background thread: {}",
                    e
                )));
            }
        }
        Ok(())
    }

    pub fn fetch_arena_stats(index: u32) -> (u64, u64, u64) {
        let resident = unsafe {
            tikv_jemalloc_ctl::raw::read(format!("stats.arenas.{}.resident\0", index).as_bytes())
                .unwrap_or(0)
        };
        let mapped = unsafe {
            tikv_jemalloc_ctl::raw::read(format!("stats.arenas.{}.mapped\0", index).as_bytes())
                .unwrap_or(0)
        };
        let retained = unsafe {
            tikv_jemalloc_ctl::raw::read(format!("stats.arenas.{}.retained\0", index).as_bytes())
                .unwrap_or(0)
        };
        (resident, mapped, retained)
    }

    pub fn set_prof_sample(rate: u64) -> ProfResult<()> {
        let rate = (rate as f64).log2().ceil() as u64;
        unsafe {
            if let Err(e) = tikv_jemalloc_ctl::raw::write(PROF_RESET, rate) {
                return Err(ProfError::JemallocError(format!(
                    "failed to set prof sample: {}",
                    e
                )));
            }
        }
        Ok(())
    }

    pub fn get_prof_sample() -> u64 {
        let rate: u64 = unsafe { tikv_jemalloc_ctl::raw::read(PROF_SAMPLE).unwrap() };
        2_u64.pow(rate as u32)
    }

    pub fn get_arena_count() -> u32 {
        tikv_jemalloc_ctl::arenas::narenas::read().unwrap()
    }

    pub fn activate_prof() -> ProfResult<()> {
        unsafe {
            if let Err(e) = tikv_jemalloc_ctl::raw::update(PROF_ACTIVE, true) {
                return Err(ProfError::JemallocError(format!(
                    "failed to activate profiling: {}",
                    e
                )));
            }
        }
        enable_background_thread()?;
        Ok(())
    }

    pub fn deactivate_prof() -> ProfResult<()> {
        unsafe {
            if let Err(e) = tikv_jemalloc_ctl::raw::update(PROF_ACTIVE, false) {
                return Err(ProfError::JemallocError(format!(
                    "failed to deactivate profiling: {}",
                    e
                )));
            }
        }
        Ok(())
    }

    /// Dump the profile to the `path`.
    pub fn dump_prof(path: &str) -> ProfResult<()> {
        let mut bytes = CString::new(path)?.into_bytes_with_nul();
        let ptr = bytes.as_mut_ptr() as *mut c_char;
        unsafe {
            if let Err(e) = tikv_jemalloc_ctl::raw::write(PROF_DUMP, ptr) {
                return Err(ProfError::JemallocError(format!(
                    "failed to dump the profile to {:?}: {}",
                    path, e
                )));
            }
        }
        Ok(())
    }

    pub fn is_profiling_active() -> bool {
        match unsafe { tikv_jemalloc_ctl::raw::read(PROF_ACTIVE) } {
            Err(e) => {
                panic!("is_profiling_active: {:?}", e);
            }
            Ok(prof) => prof,
        }
    }

    pub fn is_profiling_enabled() -> bool {
        match unsafe { tikv_jemalloc_ctl::raw::read(OPT_PROF) } {
            Err(e) => {
                // Shouldn't be possible since mem-profiling is set
                panic!("is_profiling_enabled: {:?}", e);
            }
            Ok(prof) => prof,
        }
    }

    #[cfg(test)]
    mod tests {
        use std::fs;

        use tempfile::Builder;

        use super::*;

        #[test]
        #[ignore = "#ifdef MALLOC_CONF"]
        fn test_profiling_active() {
            // Make sure somebody has turned on profiling
            assert!(is_profiling_enabled(), "set MALLOC_CONF=prof:true");
            activate_prof().unwrap();
            assert!(is_profiling_active());
            deactivate_prof().unwrap();
            assert!(!is_profiling_active());

            super::set_prof_sample(256 * 1024).unwrap();
            assert_eq!(256 * 1024, super::get_prof_sample());
        }

        // Only trigger this test with jemallocs `opt.prof` set to
        // true ala `MALLOC_CONF="prof:true"`. It can be run by
        // passing `-- --ignored` to `cargo test -p tikv_alloc`.
        //
        // TODO: could probably unignore this by running a second
        // copy of the executable with MALLOC_CONF set.
        //
        // TODO: need a test for the dump_prof(None) case, but
        // the cleanup afterward is not simple.
        #[test]
        #[ignore = "#ifdef MALLOC_CONF"]
        fn test_profiling_memory_ifdef_malloc_conf() {
            // Make sure somebody has turned on profiling
            assert!(is_profiling_enabled(), "set MALLOC_CONF=prof:true");

            let dir = Builder::new()
                .prefix("test_profiling_memory")
                .tempdir()
                .unwrap();

            let os_path = dir.path().to_path_buf().join("test1.dump").into_os_string();
            let path = os_path.into_string().unwrap();
            dump_prof(&path).unwrap();

            let os_path = dir.path().to_path_buf().join("test2.dump").into_os_string();
            let path = os_path.into_string().unwrap();
            dump_prof(&path).unwrap();

            let files = fs::read_dir(dir.path()).unwrap().count();
            assert_eq!(files, 2);

            // Find the created files and check properties that
            // indicate they contain something interesting
            let mut prof_count = 0;
            for file_entry in fs::read_dir(dir.path()).unwrap() {
                let file_entry = file_entry.unwrap();
                let path = file_entry.path().to_str().unwrap().to_owned();
                if path.contains("test1.dump") || path.contains("test2.dump") {
                    let metadata = file_entry.metadata().unwrap();
                    let file_len = metadata.len();
                    assert!(file_len > 10); // arbitrary number
                    prof_count += 1
                }
            }
            assert_eq!(prof_count, 2);
        }
    }
}

#[cfg(not(feature = "mem-profiling"))]
mod profiling {
    use super::{ProfError, ProfResult};

    pub fn dump_prof(_path: &str) -> ProfResult<()> {
        Err(ProfError::MemProfilingNotEnabled)
    }
    pub fn activate_prof() -> ProfResult<()> {
        Err(ProfError::MemProfilingNotEnabled)
    }
    pub fn deactivate_prof() -> ProfResult<()> {
        Err(ProfError::MemProfilingNotEnabled)
    }
    pub fn set_prof_sample(_rate: u64) -> ProfResult<()> {
        Err(ProfError::MemProfilingNotEnabled)
    }
    pub fn get_arena_count() -> u32 {
        0
    }
    pub fn is_profiling_active() -> bool {
        false
    }
    pub fn thread_allocate_exclusive_arena() -> ProfResult<()> {
        Ok(())
    }
    pub fn thread_allocate_shared_exclusive_arena() -> ProfResult<()> {
        Ok(())
    }
    pub fn set_thread_exclusive_arena(_enable: bool) {
        // Do nothing
    }
    pub fn fetch_arena_stats(_index: u32) -> (u64, u64, u64) {
        (0, 0, 0)
    }
}
