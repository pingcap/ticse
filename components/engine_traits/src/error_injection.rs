// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic failpoint gating for stress tests.
//!
//! When enabled, threads use deterministic RNGs to decide failpoint injection.
//! Threads that call `init_thread` use explicit seeds, while other threads lazily
//! initialize from the global seed to cover background work.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Mutex, OnceLock,
    },
};

use rand::{rngs::StdRng, Rng, SeedableRng};

static DETERMINISTIC_ENABLED: AtomicBool = AtomicBool::new(false);
static GLOBAL_CONFIGURED: AtomicBool = AtomicBool::new(false);
static GLOBAL_SEED: AtomicU64 = AtomicU64::new(0);
static GLOBAL_ERROR_RATE_BITS: AtomicU64 = AtomicU64::new(0);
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

/// Enable deterministic gating with a global seed for background threads.
pub fn enable_deterministic_with_seed(seed: u64, error_rate: f64) {
    GLOBAL_SEED.store(seed, Ordering::SeqCst);
    GLOBAL_ERROR_RATE_BITS.store(error_rate.to_bits(), Ordering::SeqCst);
    GLOBAL_CONFIGURED.store(true, Ordering::SeqCst);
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
    FAILPOINT_HITS.fetch_add(1, Ordering::Relaxed);
    let map = FAILPOINT_HITS_BY_NAME.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut map = map.lock().unwrap();
    let entry = map.entry(name.to_string()).or_insert(0);
    *entry += 1;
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
pub fn should_inject(name: &str) -> bool {
    if !DETERMINISTIC_ENABLED.load(Ordering::Relaxed) {
        return true;
    }

    THREAD_STATE.with(|state| {
        let mut state = state.borrow_mut();
        if state.is_none() {
            if !GLOBAL_CONFIGURED.load(Ordering::Relaxed) {
                return false;
            }
            let error_rate = f64::from_bits(GLOBAL_ERROR_RATE_BITS.load(Ordering::Relaxed));
            if error_rate <= 0.0 {
                return false;
            }
            *state = Some(ThreadState {
                rng: StdRng::seed_from_u64(GLOBAL_SEED.load(Ordering::Relaxed)),
                error_rate,
            });
        }
        let state = match state.as_mut() {
            Some(state) => state,
            None => return false,
        };
        if state.error_rate <= 0.0 {
            return false;
        }
        let should = state.rng.gen::<f64>() < state.error_rate;
        if should {
            record_hit(name);
        }
        should
    })
}
