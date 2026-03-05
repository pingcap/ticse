// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic failpoint gating for stress tests.
//!
//! When enabled, threads use deterministic RNGs to decide failpoint injection.
//!
//! ## Thread Initialization
//!
//! - **Workload threads**: Call `init_thread(seed + 1000 + thread_id,
//!   error_rate)` with explicit per-thread seeds.
//!
//! - **Background threads** (compaction, flush, GC, etc.): Automatically
//!   initialized via a thread-start hook registered by
//!   `enable_deterministic_with_seed()`. Each thread gets a unique seed derived
//!   from `hash(base_seed, thread_name)`.
//!
//! - **Fallback**: Threads not using `spawn_wrapper()` will lazily initialize
//!   on first `should_inject()` call using `BACKGROUND_THREAD_FALLBACK_SEED`.

use std::{
    cell::RefCell,
    collections::{hash_map::DefaultHasher, BTreeMap, HashMap},
    hash::{Hash, Hasher},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Mutex, OnceLock, RwLock,
    },
};

use rand::{rngs::StdRng, Rng, SeedableRng};
use slog_global::info;
use tikv_util::sys::thread::hook_thread_start;

static DETERMINISTIC_ENABLED: AtomicBool = AtomicBool::new(false);

/// Per-failpoint error rates. When set, overrides the thread-level default
/// rate.
static FAILPOINT_RATES: OnceLock<RwLock<HashMap<String, f64>>> = OnceLock::new();

/// Set error rate for a specific failpoint.
pub fn set_failpoint_rate(name: &str, rate: f64) {
    let rates = FAILPOINT_RATES.get_or_init(|| RwLock::new(HashMap::new()));
    rates.write().unwrap().insert(name.to_string(), rate);
}

/// Get error rate for a failpoint. Returns None if not specifically configured.
fn get_failpoint_rate(name: &str) -> Option<f64> {
    FAILPOINT_RATES
        .get()
        .and_then(|rates| rates.read().unwrap().get(name).copied())
}

// Background thread config. Set once by enable_deterministic_with_seed().
// - Hook-based init: thread-start hook uses these to initialize each thread
//   with unique seed.
// - Fallback lazy init: threads not using spawn_wrapper() read these on first
//   should_inject().
static BACKGROUND_THREAD_CONFIGURED: AtomicBool = AtomicBool::new(false);
static BACKGROUND_THREAD_FALLBACK_SEED: AtomicU64 = AtomicU64::new(0);
static BACKGROUND_THREAD_ERROR_RATE_BITS: AtomicU64 = AtomicU64::new(0);

static FAILPOINT_HITS: AtomicU64 = AtomicU64::new(0);
static FAILPOINT_HITS_BY_NAME: OnceLock<Mutex<BTreeMap<String, u64>>> = OnceLock::new();

thread_local! {
    static THREAD_STATE: RefCell<Option<ThreadState>> = RefCell::new(None);
}

struct ThreadState {
    rng: StdRng,
    error_rate: f64,
}

/// Enable deterministic gating for all failpoints.
pub fn enable_deterministic() {
    DETERMINISTIC_ENABLED.store(true, Ordering::SeqCst);
}

/// Compute a unique seed for a thread based on base seed and thread name.
fn compute_thread_seed(base_seed: u64, thread_name: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    base_seed.hash(&mut hasher);
    thread_name.hash(&mut hasher);
    hasher.finish()
}

/// Enable deterministic gating with a seed for background threads.
///
/// This function:
/// 1. Registers a thread-start hook that initializes each new thread with a
///    unique seed derived from `hash(seed, thread_name)`.
/// 2. Stores config for fallback lazy initialization (for threads not using
///    `spawn_wrapper()`).
pub fn enable_deterministic_with_seed(seed: u64, error_rate: f64) {
    // Store config for fallback lazy initialization.
    BACKGROUND_THREAD_FALLBACK_SEED.store(seed, Ordering::SeqCst);
    BACKGROUND_THREAD_ERROR_RATE_BITS.store(error_rate.to_bits(), Ordering::SeqCst);
    BACKGROUND_THREAD_CONFIGURED.store(true, Ordering::SeqCst);

    // Register thread-start hook for background threads.
    // Each thread gets a unique seed based on its name.
    hook_thread_start(Box::new(move || {
        let thread_name = std::thread::current()
            .name()
            .unwrap_or("unnamed")
            .to_string();

        // Skip workload threads - they call init_thread() explicitly with their own
        // seed. Workload threads are named "workload-N" where N is the thread
        // index.
        if thread_name.starts_with("workload-") {
            return;
        }

        let thread_seed = compute_thread_seed(seed, &thread_name);
        init_thread(thread_seed, error_rate);
    }));

    enable_deterministic();
}

/// Initialize per-thread RNG for deterministic failpoint injection.
pub fn init_thread(seed: u64, error_rate: f64) {
    if error_rate <= 0.0 {
        THREAD_STATE.with(|state| {
            *state.borrow_mut() = None;
        });
        return;
    }

    THREAD_STATE.with(|state| {
        *state.borrow_mut() = Some(ThreadState {
            rng: StdRng::seed_from_u64(seed),
            error_rate,
        });
    });
}

fn record_hit(name: &str) {
    let count = FAILPOINT_HITS.fetch_add(1, Ordering::Relaxed) + 1;
    let map = FAILPOINT_HITS_BY_NAME.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut map = map.lock().unwrap();
    let entry = map.entry(name.to_string()).or_insert(0);
    *entry += 1;
    let fp_count = *entry;
    drop(map);

    info!(
        "failpoint triggered";
        "name" => name,
        "fp_count" => fp_count,
        "total_count" => count
    );
}

pub fn failpoint_hits_total() -> u64 {
    FAILPOINT_HITS.load(Ordering::Relaxed)
}

pub fn failpoint_hits_by_name() -> BTreeMap<String, u64> {
    FAILPOINT_HITS_BY_NAME
        .get()
        .map(|map| map.lock().unwrap().clone())
        .unwrap_or_default()
}

pub fn reset_failpoint_hits() {
    FAILPOINT_HITS.store(0, Ordering::Relaxed);
    if let Some(map) = FAILPOINT_HITS_BY_NAME.get() {
        map.lock().unwrap().clear();
    }
}

/// Decide whether to trigger a configured failpoint at this call site.
/// Macro to inject IO errors at failpoint locations.
///
/// Usage:
/// ```ignore
/// // Without context:
/// inject_io_error!("kvengine_sst_write_io_error");
///
/// // With context for diagnostics:
/// inject_io_error!("kvengine_sst_write_io_error", file_id => file_id);
/// inject_io_error!("s3fs_get_object_error", file => file_name.as_str());
/// ```
#[macro_export]
macro_rules! inject_io_error {
    ($name:expr) => {
        fail_point!(
            $name,
            engine_traits::error_injection::should_inject($name),
            |_| {
                error!("failpoint triggered"; "name" => $name);
                return Err(Error::Io(format!("injected: {}", $name)));
            }
        );
    };
    ($name:expr, $($key:ident => $val:expr),+ $(,)?) => {
        fail_point!(
            $name,
            engine_traits::error_injection::should_inject($name),
            |_| {
                error!("failpoint triggered"; "name" => $name, $(stringify!($key) => $val),+);
                return Err(Error::Io(format!("injected: {}", $name)));
            }
        );
    };
}

/// Variant for dfs::Error::S3 error type.
#[macro_export]
macro_rules! inject_s3_error {
    ($name:expr) => {
        fail_point!(
            $name,
            engine_traits::error_injection::should_inject($name),
            |_| {
                error!("failpoint triggered"; "name" => $name);
                return Err(dfs::Error::S3(format!("injected: {}", $name)));
            }
        );
    };
    ($name:expr, $($key:ident => $val:expr),+ $(,)?) => {
        fail_point!(
            $name,
            engine_traits::error_injection::should_inject($name),
            |_| {
                error!("failpoint triggered"; "name" => $name, $(stringify!($key) => $val),+);
                return Err(dfs::Error::S3(format!("injected: {}", $name)));
            }
        );
    };
}

/// Variant for S3 that injects into a result variable (goes through retry
/// logic). Use inside retry loops after dispatch() to test retry behavior.
///
/// This macro checks if the result is Ok, the failpoint is enabled, and
/// injection should occur, then converts the Ok result to an HttpDispatch error
/// that will go through retry.
#[macro_export]
macro_rules! inject_s3_dispatch_error {
    ($name:expr, $result:ident) => {
        if $result.is_ok() && engine_traits::error_injection::should_inject($name) {
            // Use fail::eval to check if failpoint is enabled. If enabled, inject error.
            let _ = fail::eval($name, |_| {
                error!("failpoint triggered"; "name" => $name);
                $result = Err(rusoto_core::RusotoError::HttpDispatch(
                    rusoto_core::request::HttpDispatchError::new(format!("injected: {}", $name)),
                ));
            });
        }
    };
    ($name:expr, $result:ident, $($key:ident => $val:expr),+ $(,)?) => {
        if $result.is_ok() && engine_traits::error_injection::should_inject($name) {
            let _ = fail::eval($name, |_| {
                error!("failpoint triggered"; "name" => $name, $(stringify!($key) => $val),+);
                $result = Err(rusoto_core::RusotoError::HttpDispatch(
                    rusoto_core::request::HttpDispatchError::new(format!("injected: {}", $name)),
                ));
            });
        }
    };
}

/// Variant that returns early without error (for void functions like remove).
#[macro_export]
macro_rules! inject_io_error_return {
    ($name:expr) => {
        fail_point!(
            $name,
            engine_traits::error_injection::should_inject($name),
            |_| {
                error!("failpoint triggered"; "name" => $name);
                return;
            }
        );
    };
    ($name:expr, $($key:ident => $val:expr),+ $(,)?) => {
        fail_point!(
            $name,
            engine_traits::error_injection::should_inject($name),
            |_| {
                error!("failpoint triggered"; "name" => $name, $(stringify!($key) => $val),+);
                return;
            }
        );
    };
}

/// Decide whether to trigger a configured failpoint at this call site.
///
/// Rate priority:
/// 1. Per-failpoint rate (if configured via `set_failpoint_rate()`)
/// 2. Thread-level default rate (from `init_thread()` or background config)
pub fn should_inject(name: &str) -> bool {
    if !DETERMINISTIC_ENABLED.load(Ordering::Relaxed) {
        return true;
    }

    // Check per-failpoint rate first.
    let fp_rate = get_failpoint_rate(name);
    if let Some(rate) = fp_rate {
        if rate <= 0.0 {
            return false;
        }
    }

    THREAD_STATE.with(|state| {
        let mut state = state.borrow_mut();
        if state.is_none() {
            // Fallback lazy initialization for threads not using spawn_wrapper().
            // Most background threads are already initialized via thread-start hook,
            // but this covers edge cases like threads spawned by third-party libraries.
            if !BACKGROUND_THREAD_CONFIGURED.load(Ordering::Relaxed) {
                return false;
            }
            let error_rate =
                f64::from_bits(BACKGROUND_THREAD_ERROR_RATE_BITS.load(Ordering::Relaxed));
            if error_rate <= 0.0 && fp_rate.is_none() {
                return false;
            }
            // Use fallback seed directly (no thread-name hashing) for simplicity.
            // This is rare - most threads go through the hook path.
            *state = Some(ThreadState {
                rng: StdRng::seed_from_u64(BACKGROUND_THREAD_FALLBACK_SEED.load(Ordering::Relaxed)),
                error_rate,
            });
        }
        let state = match state.as_mut() {
            Some(state) => state,
            None => return false,
        };

        // Use per-failpoint rate if set, otherwise use thread default.
        let effective_rate = fp_rate.unwrap_or(state.error_rate);
        if effective_rate <= 0.0 {
            return false;
        }

        let should = state.rng.gen::<f64>() < effective_rate;
        if should {
            record_hit(name);
        }
        should
    })
}
