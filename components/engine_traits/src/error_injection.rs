// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic failpoint gating for stress tests.
//!
//! When enabled, only threads that call `init_thread` can trigger failpoints.
//! This keeps background threads unaffected while preserving per-thread replay.

use std::{
    cell::RefCell,
    sync::atomic::{AtomicBool, Ordering},
};

use rand::{rngs::StdRng, Rng, SeedableRng};

static DETERMINISTIC_ENABLED: AtomicBool = AtomicBool::new(false);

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

/// Decide whether to trigger a configured failpoint at this call site.
pub fn should_inject(_name: &str) -> bool {
    if !DETERMINISTIC_ENABLED.load(Ordering::Relaxed) {
        return true;
    }

    THREAD_STATE.with(|state| {
        let mut state = state.borrow_mut();
        let state = match state.as_mut() {
            Some(state) => state,
            None => return false,
        };
        if state.error_rate <= 0.0 {
            return false;
        }
        state.rng.gen::<f64>() < state.error_rate
    })
}
