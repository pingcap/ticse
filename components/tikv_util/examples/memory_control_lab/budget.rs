// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Experimental admission policy. This is not a production memory gate.
//!
//! A single outer lock serializes policy and the existing reservation ledger.
//! Backing tokens all use its unclassified account: their only purpose here is
//! the fixed total hard limit. Account/pool policy is checked under the outer
//! lock, including release, so reassignment never refunds and reacquires bytes.

use std::{collections::BTreeMap, sync::Arc};

use parking_lot::Mutex;
use serde::Serialize;
use tikv_util::memory_budget::{MemoryBudget, MemoryBudgetExceeded, MemoryReservation};

/// Trusted attribution supplied by the experiment, separate from pool choice.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Account {
    Keyspace(u32),
    Shared,
    Staging,
}

/// Disjoint capacity sources within the fixed backing budget M.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pool {
    Ordinary,
    Control,
    Reclaim,
    Commit,
}

/// Injected pressure levels, ordered from least to most restrictive.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pressure {
    Normal,
    High,
    Critical,
}

/// Byte-sized experiment partitions and ordinary-admission policy. Defaults
/// are small lab values, not proposed production configuration.
#[derive(Clone, Debug, Serialize)]
pub struct Config {
    pub ordinary: usize,
    pub control: usize,
    pub reclaim: usize,
    pub commit: usize,
    pub commit_window: usize,
    pub guarantee: usize,
    pub tenant_limit: usize,
    pub staging_limit: usize,
    pub recovery_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            ordinary: 1024 * 1024,
            control: 64 * 1024,
            reclaim: 128 * 1024,
            commit: 256 * 1024,
            commit_window: 64 * 1024,
            guarantee: 128 * 1024,
            tenant_limit: 512 * 1024,
            staging_limit: 64 * 1024,
            recovery_ms: 1000,
        }
    }
}

/// A rejected experiment operation; rejection preserves existing charges.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AdmissionError {
    #[error("invalid experiment configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("keyspace must acquire an activation lease first")]
    Inactive,
    #[error("physical pressure blocks ordinary admission")]
    Pressure,
    #[error("keyspace has outstanding commit debt")]
    Debt,
    #[error("capacity exhausted: {0}")]
    Exhausted(&'static str),
    #[error("byte count overflow")]
    Overflow,
    #[error("amount exceeds the owned reservation")]
    InvalidAmount,
    #[error("unsupported experiment operation: {0}")]
    Unsupported(&'static str),
    #[error("{0}")]
    Backing(#[from] MemoryBudgetExceeded),
}

/// Per-account state. Debt includes both active commit workspace and retained
/// commit objects; zero-byte owners also keep an active account alive.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AccountSnapshot {
    pub account: Account,
    pub active: bool,
    pub leases: usize,
    pub owners: usize,
    pub ordinary: usize,
    pub debt: usize,
    pub total: usize,
}

/// Policy and backing-ledger counters sampled under the same outer lock.
/// ordinary_committed includes unused G; backing_reserved does not.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Snapshot {
    pub total_budget: usize,
    pub ordinary_limit: usize,
    pub ordinary_used: usize,
    pub ordinary_committed: usize,
    pub guarantee: usize,
    pub tenant_limit: usize,
    pub staging_limit: usize,
    pub control_used: usize,
    pub reclaim_used: usize,
    pub commit_used: usize,
    pub commit_retained: usize,
    pub commit_window_active: bool,
    pub pressure: Pressure,
    pub backing_reserved: usize,
    pub accounts: Vec<AccountSnapshot>,
}

/// Serialized experiment policy layered over the existing hard byte ledger.
#[derive(Clone, Debug)]
pub struct MemoryController {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct AccountState {
    active: bool,
    leases: usize,
    owners: usize,
    ordinary: usize,
    debt: usize,
    total: usize,
}

#[derive(Debug)]
struct State {
    config: Config,
    initial_ordinary: usize,
    total_budget: usize,
    backing: MemoryBudget,
    accounts: BTreeMap<Account, AccountState>,
    ordinary_used: usize,
    control_used: usize,
    reclaim_used: usize,
    commit_used: usize,
    commit_retained: usize,
    commit_window_active: bool,
    pressure: Pressure,
    recovery: Option<(Pressure, u64)>,
}

/// Explicit allocation attribution; it does not intercept allocator calls.
#[derive(Clone, Debug)]
pub struct MemoryContext {
    controller: MemoryController,
    account: Account,
    category: &'static str,
}

/// A live task/waiter after successful admission of its keyspace guarantee.
#[derive(Debug)]
pub struct TaskLease {
    controller: MemoryController,
    account: Account,
}

/// One owned charge, possibly not yet allocated. The caller must free backing
/// before shrinking or dropping it; move/split never allocates payload memory.
#[derive(Debug)]
pub struct Reservation {
    controller: MemoryController,
    backing: MemoryReservation,
    account: Account,
    category: &'static str,
    pool: Pool,
    retained: bool,
}

/// One simulated committed execution unit. The driver, not a real Raft path,
/// declares that this unit is committed and supplies its bounded workspace.
#[derive(Debug)]
pub struct CommitWindow {
    reservation: Reservation,
}

impl MemoryController {
    /// Validates all initial partitions and builds the fixed-M backing ledger.
    pub fn new(config: Config) -> Result<Self, AdmissionError> {
        if config.guarantee > config.tenant_limit || config.tenant_limit > config.ordinary {
            return Err(AdmissionError::InvalidConfig("require G <= L <= O"));
        }
        if config.staging_limit > config.ordinary {
            return Err(AdmissionError::InvalidConfig("staging limit exceeds O"));
        }
        if config.commit_window > config.commit || (config.commit > 0 && config.commit_window == 0)
        {
            return Err(AdmissionError::InvalidConfig(
                "commit requires a nonzero fitting window",
            ));
        }
        let total_budget = config
            .ordinary
            .checked_add(config.control)
            .and_then(|v| v.checked_add(config.reclaim))
            .and_then(|v| v.checked_add(config.commit))
            .ok_or(AdmissionError::Overflow)?;
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                initial_ordinary: config.ordinary,
                config,
                total_budget,
                backing: MemoryBudget::new(total_budget, total_budget, total_budget),
                accounts: BTreeMap::new(),
                ordinary_used: 0,
                control_used: 0,
                reclaim_used: 0,
                commit_used: 0,
                commit_retained: 0,
                commit_window_active: false,
                pressure: Pressure::Normal,
                recovery: None,
            })),
        })
    }

    /// Creates attribution without activating G or reserving any bytes.
    pub fn context(&self, account: Account, category: &'static str) -> MemoryContext {
        MemoryContext {
            controller: self.clone(),
            account,
            category,
        }
    }

    /// Admits control/reclaim workspace independently of ordinary pressure.
    pub fn reserve_maintenance(
        &self,
        pool: Pool,
        bytes: usize,
    ) -> Result<Reservation, AdmissionError> {
        let category = match pool {
            Pool::Control => "control",
            Pool::Reclaim => "reclaim",
            _ => {
                return Err(AdmissionError::Unsupported(
                    "maintenance only uses control/reclaim",
                ));
            }
        };
        self.reserve(Account::Shared, category, pool, false, bytes)
    }

    /// Reserves one complete simulated execution window without activating G.
    /// Only one window can be active, even if all its bytes have been retained.
    pub fn begin_commit(&self, keyspace: u32) -> Result<CommitWindow, AdmissionError> {
        let mut state = self.state.lock();
        if state.commit_window_active {
            return Err(AdmissionError::Exhausted(
                "one commit window is already active",
            ));
        }
        let bytes = state.config.commit_window;
        if bytes == 0 {
            return Err(AdmissionError::Unsupported("commit pool is disabled"));
        }
        let account = Account::Keyspace(keyspace);
        let backing = state.reserve(account, Pool::Commit, false, bytes)?;
        state.commit_window_active = true;
        Ok(CommitWindow {
            reservation: Reservation {
                controller: self.clone(),
                backing,
                account,
                category: "commit",
                pool: Pool::Commit,
                retained: false,
            },
        })
    }

    /// Reduces/reopens ordinary capacity within the initial partition. Existing
    /// commitments remain visible even when they exceed the new limits.
    pub fn set_limits(&self, ordinary: usize, tenant_limit: usize) -> Result<(), AdmissionError> {
        let mut state = self.state.lock();
        if ordinary > state.initial_ordinary
            || state.config.guarantee > tenant_limit
            || tenant_limit > ordinary
        {
            return Err(AdmissionError::InvalidConfig(
                "require G <= L <= O <= initial O",
            ));
        }
        state.config.ordinary = ordinary;
        state.config.tenant_limit = tenant_limit;
        Ok(())
    }

    /// Escalation is immediate; a lower level must be observed continuously for
    /// recovery_ms. A changed candidate or backwards test clock restarts it.
    pub fn observe_pressure(&self, pressure: Pressure, now_ms: u64) {
        let mut state = self.state.lock();
        if pressure >= state.pressure || state.config.recovery_ms == 0 {
            state.pressure = pressure;
            state.recovery = None;
            return;
        }
        match state.recovery {
            Some((candidate, since)) if candidate == pressure && now_ms >= since => {
                if now_ms - since >= state.config.recovery_ms {
                    state.pressure = pressure;
                    state.recovery = None;
                }
            }
            _ => state.recovery = Some((pressure, now_ms)),
        }
    }

    /// Reads policy and backing counters atomically with respect to lab APIs.
    pub fn snapshot(&self) -> Snapshot {
        let state = self.state.lock();
        Snapshot {
            total_budget: state.total_budget,
            ordinary_limit: state.config.ordinary,
            ordinary_used: state.ordinary_used,
            ordinary_committed: state.ordinary_committed(),
            guarantee: state.config.guarantee,
            tenant_limit: state.config.tenant_limit,
            staging_limit: state.config.staging_limit,
            control_used: state.control_used,
            reclaim_used: state.reclaim_used,
            commit_used: state.commit_used,
            commit_retained: state.commit_retained,
            commit_window_active: state.commit_window_active,
            pressure: state.pressure,
            backing_reserved: state.backing.in_use(),
            accounts: state
                .accounts
                .iter()
                .map(|(&account, entry)| AccountSnapshot {
                    account,
                    active: entry.active,
                    leases: entry.leases,
                    owners: entry.owners,
                    ordinary: entry.ordinary,
                    debt: entry.debt,
                    total: entry.total,
                })
                .collect(),
        }
    }

    fn reserve(
        &self,
        account: Account,
        category: &'static str,
        pool: Pool,
        retained: bool,
        bytes: usize,
    ) -> Result<Reservation, AdmissionError> {
        let backing = self.state.lock().reserve(account, pool, retained, bytes)?;
        Ok(Reservation {
            controller: self.clone(),
            backing,
            account,
            category,
            pool,
            retained,
        })
    }
}

impl State {
    fn ordinary_committed(&self) -> usize {
        self.accounts
            .iter()
            .map(|(&account, entry)| {
                if matches!(account, Account::Keyspace(_)) && entry.active {
                    entry.ordinary.max(self.config.guarantee)
                } else {
                    entry.ordinary
                }
            })
            .sum()
    }

    fn cleanup(&mut self, account: Account) {
        if self
            .accounts
            .get(&account)
            .is_some_and(|entry| entry.leases == 0 && entry.owners == 0)
        {
            let removed = self.accounts.remove(&account).unwrap();
            debug_assert_eq!(removed.total, 0);
        }
    }

    /// Checks a candidate ordinary charge; source is present only for an
    /// ownership reassignment. Repayment moves already allocated commit bytes,
    /// so it needs capacity/L but need not activate G or wait for pressure
    /// recovery.
    fn check_ordinary(
        &self,
        account: Account,
        bytes: usize,
        source: Option<(Account, usize)>,
        repayment: bool,
    ) -> Result<(), AdmissionError> {
        let target = self.accounts.get(&account);
        let ordinary = target
            .map_or(0, |entry| entry.ordinary)
            .checked_add(bytes)
            .ok_or(AdmissionError::Overflow)?;
        if !repayment {
            if self.pressure == Pressure::Critical {
                return Err(AdmissionError::Pressure);
            }
            if matches!(account, Account::Keyspace(_)) {
                if target.is_some_and(|entry| entry.debt > 0) {
                    return Err(AdmissionError::Debt);
                }
                if !target.is_some_and(|entry| entry.active) {
                    return Err(AdmissionError::Inactive);
                }
            }
            if self.pressure == Pressure::High
                && bytes > 0
                && (!matches!(account, Account::Keyspace(_)) || ordinary > self.config.guarantee)
            {
                return Err(AdmissionError::Pressure);
            }
        }
        match account {
            Account::Keyspace(_) if ordinary > self.config.tenant_limit => {
                return Err(AdmissionError::Exhausted("keyspace L"));
            }
            Account::Staging if ordinary > self.config.staging_limit => {
                return Err(AdmissionError::Exhausted("staging"));
            }
            _ => {}
        }
        let mut committed = 0u128;
        for (&id, entry) in &self.accounts {
            let mut q = entry.ordinary;
            let mut active = entry.active;
            if let Some((source_id, removed)) = source {
                if id == source_id {
                    q -= removed;
                    if entry.owners == 1 && entry.leases == 0 {
                        active = false;
                    }
                }
            }
            if id == account {
                q = ordinary;
            }
            committed += if matches!(id, Account::Keyspace(_)) && active {
                q.max(self.config.guarantee) as u128
            } else {
                q as u128
            };
        }
        if target.is_none() {
            committed += ordinary as u128;
        }
        if committed > self.config.ordinary as u128 {
            return Err(AdmissionError::Exhausted(
                "ordinary capacity including unused G",
            ));
        }
        Ok(())
    }

    fn check_pool(&self, pool: Pool, retained: bool, bytes: usize) -> Result<(), AdmissionError> {
        let (used, limit) = match pool {
            Pool::Ordinary => return Ok(()),
            Pool::Control => (self.control_used, self.config.control),
            Pool::Reclaim => (self.reclaim_used, self.config.reclaim),
            Pool::Commit => (self.commit_used, self.config.commit),
        };
        if used.checked_add(bytes).ok_or(AdmissionError::Overflow)? > limit {
            return Err(AdmissionError::Exhausted("reserved pool"));
        }
        if retained
            && self
                .commit_retained
                .checked_add(bytes)
                .ok_or(AdmissionError::Overflow)?
                > self.config.commit - self.config.commit_window
        {
            return Err(AdmissionError::Exhausted(
                "retain must leave a complete commit window",
            ));
        }
        Ok(())
    }

    fn reserve(
        &mut self,
        account: Account,
        pool: Pool,
        retained: bool,
        bytes: usize,
    ) -> Result<MemoryReservation, AdmissionError> {
        if pool == Pool::Ordinary {
            self.check_ordinary(account, bytes, None, false)?;
        } else {
            self.check_pool(pool, retained, bytes)?;
        }
        let backing = self.backing.try_reserve(None, bytes)?;
        self.add_bytes(account, pool, retained, bytes);
        self.accounts.get_mut(&account).unwrap().owners += 1;
        Ok(backing)
    }

    fn add_bytes(&mut self, account: Account, pool: Pool, retained: bool, bytes: usize) {
        let entry = self.accounts.entry(account).or_default();
        entry.total += bytes;
        match pool {
            Pool::Ordinary => {
                entry.ordinary += bytes;
                self.ordinary_used += bytes;
            }
            Pool::Control => self.control_used += bytes,
            Pool::Reclaim => self.reclaim_used += bytes,
            Pool::Commit => {
                entry.debt += bytes;
                self.commit_used += bytes;
                if retained {
                    self.commit_retained += bytes;
                }
            }
        }
    }

    fn remove_bytes(&mut self, account: Account, pool: Pool, retained: bool, bytes: usize) {
        let entry = self.accounts.get_mut(&account).unwrap();
        entry.total -= bytes;
        match pool {
            Pool::Ordinary => {
                entry.ordinary -= bytes;
                self.ordinary_used -= bytes;
            }
            Pool::Control => self.control_used -= bytes,
            Pool::Reclaim => self.reclaim_used -= bytes,
            Pool::Commit => {
                entry.debt -= bytes;
                self.commit_used -= bytes;
                if retained {
                    self.commit_retained -= bytes;
                }
            }
        }
    }
}

impl MemoryContext {
    /// Acquires a task/waiter lease. An inactive keyspace first protects G;
    /// pressure, debt, and already excessive O/L commitments reject new work.
    pub fn activate(&self) -> Result<TaskLease, AdmissionError> {
        let mut state = self.controller.state.lock();
        if state.pressure == Pressure::Critical {
            return Err(AdmissionError::Pressure);
        }
        if matches!(self.account, Account::Keyspace(_)) {
            let entry = state.accounts.get(&self.account);
            if entry.is_some_and(|entry| entry.debt > 0) {
                return Err(AdmissionError::Debt);
            }
            if entry.is_some_and(|entry| entry.ordinary > state.config.tenant_limit)
                || state.ordinary_committed() > state.config.ordinary
            {
                return Err(AdmissionError::Exhausted("existing commitment exceeds O/L"));
            }
            if !entry.is_some_and(|entry| entry.active) {
                if state.pressure == Pressure::High {
                    return Err(AdmissionError::Pressure);
                }
                let used = entry.map_or(0, |entry| entry.ordinary);
                let extra = state.config.guarantee.saturating_sub(used);
                if (state.ordinary_committed() as u128 + extra as u128)
                    > state.config.ordinary as u128
                {
                    return Err(AdmissionError::Exhausted("activation G"));
                }
                state.accounts.entry(self.account).or_default().active = true;
            }
        }
        state.accounts.entry(self.account).or_default().leases += 1;
        Ok(TaskLease {
            controller: self.controller.clone(),
            account: self.account,
        })
    }

    /// The sole ordinary allocation entry: keyspaces must already be active.
    pub fn reserve(&self, bytes: usize) -> Result<Reservation, AdmissionError> {
        self.controller
            .reserve(self.account, self.category, Pool::Ordinary, false, bytes)
    }
}

impl Drop for TaskLease {
    fn drop(&mut self) {
        let mut state = self.controller.state.lock();
        state.accounts.get_mut(&self.account).unwrap().leases -= 1;
        state.cleanup(self.account);
    }
}

impl Reservation {
    /// Returns this owner's reserved bytes, including any unallocated balance.
    pub fn bytes(&self) -> usize {
        self.backing.bytes()
    }
    /// Returns trusted attribution for this charge.
    pub fn account(&self) -> Account {
        self.account
    }
    /// Returns the observation category, which is not a quota level.
    pub fn category(&self) -> &'static str {
        self.category
    }
    /// Returns the capacity partition currently paying for the object.
    pub fn pool(&self) -> Pool {
        self.pool
    }
    /// Changes observation attribution without changing any charge.
    pub fn set_category(&mut self, category: &'static str) {
        self.category = category;
    }

    /// Admits additional bytes before allocation, preserving state on failure.
    /// Commit bytes must come from a complete window, never ad-hoc growth.
    pub fn try_grow(&mut self, additional: usize) -> Result<(), AdmissionError> {
        if additional == 0 {
            return Ok(());
        }
        if self.pool == Pool::Commit {
            return Err(AdmissionError::Unsupported(
                "commit growth requires a complete window",
            ));
        }
        let mut state = self.controller.state.lock();
        if self.pool == Pool::Ordinary {
            state.check_ordinary(self.account, additional, None, false)?;
        } else {
            state.check_pool(self.pool, self.retained, additional)?;
        }
        self.backing.try_grow(additional)?;
        state.add_bytes(self.account, self.pool, self.retained, additional);
        Ok(())
    }

    /// Refunds released backing or unused preallocation; panics on excess.
    pub fn shrink(&mut self, bytes: usize) {
        assert!(bytes <= self.bytes());
        let mut state = self.controller.state.lock();
        self.backing.shrink(bytes);
        state.remove_bytes(self.account, self.pool, self.retained, bytes);
    }

    /// Gives an independent owner part of this charge; total usage is
    /// unchanged.
    pub fn split(&mut self, bytes: usize) -> Result<Self, AdmissionError> {
        if bytes > self.bytes() {
            return Err(AdmissionError::InvalidAmount);
        }
        let mut state = self.controller.state.lock();
        let backing = self.backing.split(bytes);
        state.accounts.get_mut(&self.account).unwrap().owners += 1;
        Ok(Self {
            controller: self.controller.clone(),
            backing,
            account: self.account,
            category: self.category,
            pool: self.pool,
            retained: self.retained,
        })
    }

    /// Atomically moves an ordinary charge after checking its target. Account
    /// is trusted input from the experiment, not identity validation.
    pub fn try_reassign(&mut self, account: Account) -> Result<(), AdmissionError> {
        if account == self.account {
            return Ok(());
        }
        if self.pool != Pool::Ordinary {
            return Err(AdmissionError::Unsupported(
                "maintenance/debt keeps its original account",
            ));
        }
        let mut state = self.controller.state.lock();
        let bytes = self.bytes();
        state.check_ordinary(account, bytes, Some((self.account, bytes)), false)?;
        state.remove_bytes(self.account, self.pool, self.retained, bytes);
        state.accounts.get_mut(&self.account).unwrap().owners -= 1;
        state.cleanup(self.account);
        state.add_bytes(account, self.pool, self.retained, bytes);
        state.accounts.get_mut(&account).unwrap().owners += 1;
        self.account = account;
        Ok(())
    }

    /// Transfers existing retained bytes into ordinary capacity atomically.
    /// This does not activate G, allocate memory, or depend on pressure
    /// recovery.
    pub fn try_repay_commit(&mut self) -> Result<(), AdmissionError> {
        if self.pool != Pool::Commit || !self.retained {
            return Err(AdmissionError::Unsupported(
                "only retained commit bytes can be repaid",
            ));
        }
        let mut state = self.controller.state.lock();
        let bytes = self.bytes();
        state.check_ordinary(self.account, bytes, None, true)?;
        state.remove_bytes(self.account, self.pool, self.retained, bytes);
        state.add_bytes(self.account, Pool::Ordinary, false, bytes);
        self.pool = Pool::Ordinary;
        self.retained = false;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self.controller.state.lock();
        let bytes = self.bytes();
        self.backing.shrink(bytes);
        state.remove_bytes(self.account, self.pool, self.retained, bytes);
        state.accounts.get_mut(&self.account).unwrap().owners -= 1;
        state.cleanup(self.account);
    }
}

impl CommitWindow {
    /// Returns workspace that has not been transferred to retained objects.
    pub fn bytes(&self) -> usize {
        self.reservation.bytes()
    }

    /// Splits already reserved workspace into independently owned retained
    /// bytes. Retained objects may never consume the next complete window.
    pub fn retain(&mut self, bytes: usize) -> Result<Reservation, AdmissionError> {
        if bytes > self.reservation.bytes() {
            return Err(AdmissionError::InvalidAmount);
        }
        let mut state = self.reservation.controller.state.lock();
        if state
            .commit_retained
            .checked_add(bytes)
            .ok_or(AdmissionError::Overflow)?
            > state.config.commit - state.config.commit_window
        {
            return Err(AdmissionError::Exhausted(
                "retain must leave a complete commit window",
            ));
        }
        let backing = self.reservation.backing.split(bytes);
        state.commit_retained += bytes;
        state
            .accounts
            .get_mut(&self.reservation.account)
            .unwrap()
            .owners += 1;
        Ok(Reservation {
            controller: self.reservation.controller.clone(),
            backing,
            account: self.reservation.account,
            category: "commit",
            pool: Pool::Commit,
            retained: true,
        })
    }
}

impl Drop for CommitWindow {
    fn drop(&mut self) {
        // Refund the remaining workspace before advertising an available slot.
        let mut state = self.reservation.controller.state.lock();
        let bytes = self.reservation.bytes();
        self.reservation.backing.shrink(bytes);
        state.remove_bytes(self.reservation.account, Pool::Commit, false, bytes);
        state.commit_window_active = false;
        // The zero-byte reservation's ordinary Drop removes its owner record.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            ordinary: 100,
            control: 8,
            reclaim: 12,
            commit: 30,
            commit_window: 10,
            guarantee: 20,
            tenant_limit: 80,
            staging_limit: 16,
            recovery_ms: 10,
        }
    }

    fn account(snapshot: &Snapshot, id: Account) -> &AccountSnapshot {
        snapshot
            .accounts
            .iter()
            .find(|entry| entry.account == id)
            .unwrap()
    }

    #[test]
    fn guarantee_is_protected_until_last_lease_and_owner_exit() {
        let controller = MemoryController::new(config()).unwrap();
        let first = controller.context(Account::Keyspace(1), "input");
        let second = controller.context(Account::Keyspace(2), "file");
        let first_lease = first.activate().unwrap();
        let second_lease = second.activate().unwrap();
        let first_buffer = first.reserve(80).unwrap();
        let before = controller.snapshot();
        assert_eq!(before.ordinary_used, 80);
        assert_eq!(before.ordinary_committed, 100);
        assert!(
            controller
                .context(Account::Shared, "output")
                .reserve(1)
                .is_err()
        );
        assert!(
            controller
                .context(Account::Keyspace(3), "input")
                .activate()
                .is_err()
        );
        assert_eq!(before, controller.snapshot());

        let second_buffer = second.reserve(20).unwrap();
        drop(first_lease);
        assert!(account(&controller.snapshot(), Account::Keyspace(1)).active);
        drop(first_buffer);
        assert!(
            !controller
                .snapshot()
                .accounts
                .iter()
                .any(|entry| entry.account == Account::Keyspace(1))
        );
        let third = controller
            .context(Account::Keyspace(3), "input")
            .activate()
            .unwrap();
        drop((second_buffer, second_lease, third));
        assert_eq!(controller.snapshot().ordinary_committed, 0);
        assert_eq!(controller.snapshot().backing_reserved, 0);
    }

    #[test]
    fn zero_byte_owners_and_split_preserve_activation_and_charge() {
        let controller = MemoryController::new(config()).unwrap();
        let context = controller.context(Account::Keyspace(0), "input");
        assert_eq!(context.reserve(0).unwrap_err(), AdmissionError::Inactive);
        let lease = context.activate().unwrap();
        let mut original = context.reserve(40).unwrap();
        let child = original.split(30).unwrap();
        let empty = original.split(0).unwrap();
        assert_eq!(controller.snapshot().backing_reserved, 40);
        assert_eq!(original.bytes(), 10);
        let before = controller.snapshot();
        assert_eq!(
            original.split(11).unwrap_err(),
            AdmissionError::InvalidAmount
        );
        assert_eq!(controller.snapshot(), before);
        drop((lease, original, child));
        let snapshot = controller.snapshot();
        assert_eq!(snapshot.backing_reserved, 0);
        assert_eq!(snapshot.ordinary_committed, 20);
        assert_eq!(account(&snapshot, Account::Keyspace(0)).owners, 1);
        drop(empty);
        assert_eq!(controller.snapshot().ordinary_committed, 0);
    }

    #[test]
    fn staging_reassignment_is_atomic_and_does_not_double_charge() {
        let controller = MemoryController::new(config()).unwrap();
        let context = controller.context(Account::Keyspace(0), "input");
        let _lease = context.activate().unwrap();
        let mut tenant = context.reserve(75).unwrap();
        let mut staging = controller
            .context(Account::Staging, "input")
            .reserve(10)
            .unwrap();
        let before = controller.snapshot();
        assert!(staging.try_reassign(Account::Keyspace(0)).is_err());
        assert_eq!(controller.snapshot(), before);
        assert_eq!(staging.account(), Account::Staging);
        tenant.shrink(10);
        staging.try_reassign(Account::Keyspace(0)).unwrap();
        let snapshot = controller.snapshot();
        assert_eq!(snapshot.backing_reserved, 75);
        assert_eq!(account(&snapshot, Account::Keyspace(0)).ordinary, 75);
        assert!(
            !snapshot
                .accounts
                .iter()
                .any(|entry| entry.account == Account::Staging)
        );
        staging.try_reassign(Account::Shared).unwrap();
        assert_eq!(controller.snapshot().backing_reserved, 75);
        assert!(
            controller
                .context(Account::Staging, "input")
                .reserve(17)
                .is_err()
        );
    }

    #[test]
    fn shrinking_limits_preserves_excess_and_reopens_after_release() {
        let controller = MemoryController::new(config()).unwrap();
        let context = controller.context(Account::Keyspace(1), "input");
        let _lease = context.activate().unwrap();
        let mut buffer = context.reserve(80).unwrap();
        controller.set_limits(40, 30).unwrap();
        let excess = controller.snapshot();
        assert_eq!(excess.ordinary_used, 80);
        assert_eq!(excess.ordinary_committed, 80);
        assert_eq!(excess.ordinary_limit, 40);
        assert_eq!(excess.total_budget, 150);
        assert!(buffer.try_grow(1).is_err());
        assert!(context.activate().is_err());
        assert!(
            controller
                .context(Account::Shared, "input")
                .reserve(1)
                .is_err()
        );
        assert!(controller.set_limits(101, 80).is_err());
        assert_eq!(controller.snapshot(), excess);
        let control = controller.reserve_maintenance(Pool::Control, 8).unwrap();
        buffer.shrink(60);
        let next = context.reserve(10).unwrap();
        assert_eq!(controller.snapshot().ordinary_used, 30);
        drop((next, buffer, control));
        assert_eq!(controller.snapshot().backing_reserved, 0);
    }

    #[test]
    fn pressure_closes_optional_growth_and_requires_stable_recovery() {
        let controller = MemoryController::new(config()).unwrap();
        let context = controller.context(Account::Keyspace(1), "input");
        let _lease = context.activate().unwrap();
        let mut buffer = context.reserve(10).unwrap();
        controller.observe_pressure(Pressure::High, 0);
        buffer.try_grow(10).unwrap();
        assert_eq!(buffer.try_grow(1), Err(AdmissionError::Pressure));
        assert_eq!(
            controller
                .context(Account::Keyspace(2), "input")
                .activate()
                .unwrap_err(),
            AdmissionError::Pressure
        );
        let reclaim = controller.reserve_maintenance(Pool::Reclaim, 12).unwrap();
        controller.observe_pressure(Pressure::Critical, 1);
        assert_eq!(context.reserve(1).unwrap_err(), AdmissionError::Pressure);
        controller.observe_pressure(Pressure::Normal, 20);
        controller.observe_pressure(Pressure::Normal, 29);
        assert_eq!(controller.snapshot().pressure, Pressure::Critical);
        controller.observe_pressure(Pressure::Critical, 29);
        controller.observe_pressure(Pressure::Normal, 30);
        controller.observe_pressure(Pressure::Normal, 39);
        assert_eq!(controller.snapshot().pressure, Pressure::Critical);
        controller.observe_pressure(Pressure::Normal, 40);
        assert_eq!(controller.snapshot().pressure, Pressure::Normal);
        buffer.try_grow(1).unwrap();
        drop(reclaim);
    }

    #[test]
    fn backwards_clock_restarts_the_pressure_recovery_period() {
        let controller = MemoryController::new(config()).unwrap();
        controller.observe_pressure(Pressure::Critical, 50);
        controller.observe_pressure(Pressure::Normal, 100);
        controller.observe_pressure(Pressure::Normal, 90);
        controller.observe_pressure(Pressure::Normal, 99);
        assert_eq!(controller.snapshot().pressure, Pressure::Critical);
        controller.observe_pressure(Pressure::Normal, 100);
        assert_eq!(controller.snapshot().pressure, Pressure::Normal);
    }

    #[test]
    fn reserved_pools_allow_progress_without_consuming_the_next_window() {
        let controller = MemoryController::new(config()).unwrap();
        let ordinary = controller
            .context(Account::Shared, "input")
            .reserve(100)
            .unwrap();
        assert!(controller.reserve_maintenance(Pool::Ordinary, 1).is_err());
        assert!(controller.reserve_maintenance(Pool::Commit, 1).is_err());
        let control = controller.reserve_maintenance(Pool::Control, 8).unwrap();
        let reclaim = controller.reserve_maintenance(Pool::Reclaim, 12).unwrap();
        let mut window = controller.begin_commit(9).unwrap();
        assert!(controller.begin_commit(10).is_err());
        let mut first = window.retain(10).unwrap();
        drop(window);
        let mut window = controller.begin_commit(9).unwrap();
        let second = window.retain(10).unwrap();
        drop(window);
        let mut window = controller.begin_commit(9).unwrap();
        let full = controller.snapshot();
        assert_eq!(full.backing_reserved, full.total_budget);
        assert_eq!(full.commit_retained, 20);
        assert!(!account(&full, Account::Keyspace(9)).active);
        assert_eq!(account(&full, Account::Keyspace(9)).debt, 30);
        assert!(window.retain(1).is_err());
        assert!(first.try_grow(1).is_err());
        assert_eq!(controller.snapshot(), full);
        drop(window);
        // Full ordinary capacity cannot silently take over committed debt.
        let before = controller.snapshot();
        assert!(first.try_repay_commit().is_err());
        assert_eq!(controller.snapshot(), before);
        // Retained debt leaves exactly enough space for a fresh complete unit.
        drop(controller.begin_commit(9).unwrap());
        drop(ordinary);
        controller.observe_pressure(Pressure::Critical, 1);
        first.try_repay_commit().unwrap();
        let after = controller.snapshot();
        assert_eq!(first.pool(), Pool::Ordinary);
        assert_eq!(after.commit_retained, 10);
        assert_eq!(account(&after, Account::Keyspace(9)).ordinary, 10);
        assert!(!account(&after, Account::Keyspace(9)).active);
        drop((first, second, control, reclaim));
        assert_eq!(controller.snapshot().backing_reserved, 0);
        assert!(!controller.snapshot().commit_window_active);
        assert!(controller.snapshot().accounts.is_empty());
    }

    #[test]
    fn commit_debt_blocks_new_work_and_repayment_obeys_tenant_limit() {
        let controller = MemoryController::new(config()).unwrap();
        let context = controller.context(Account::Keyspace(1), "input");
        let _lease = context.activate().unwrap();
        let mut ordinary = context.reserve(78).unwrap();
        let mut window = controller.begin_commit(1).unwrap();
        let mut retained = window.retain(6).unwrap();
        drop(window);
        assert_eq!(context.reserve(1).unwrap_err(), AdmissionError::Debt);
        assert_eq!(context.activate().unwrap_err(), AdmissionError::Debt);
        let before = controller.snapshot();
        assert!(retained.try_repay_commit().is_err());
        assert!(retained.try_reassign(Account::Shared).is_err());
        assert_eq!(controller.snapshot(), before);
        ordinary.shrink(8);
        let backing = controller.snapshot().backing_reserved;
        retained.try_repay_commit().unwrap();
        assert_eq!(controller.snapshot().backing_reserved, backing);
        assert_eq!(
            account(&controller.snapshot(), Account::Keyspace(1)).debt,
            0
        );
        let next = context.reserve(4).unwrap();
        assert_eq!(
            account(&controller.snapshot(), Account::Keyspace(1)).ordinary,
            80
        );
        drop(next);
    }

    #[test]
    fn overflow_and_invalid_configuration_leave_no_partial_admission() {
        let controller = MemoryController::new(config()).unwrap();
        let context = controller.context(Account::Shared, "input");
        let mut buffer = context.reserve(1).unwrap();
        let before = controller.snapshot();
        assert_eq!(buffer.try_grow(usize::MAX), Err(AdmissionError::Overflow));
        assert_eq!(controller.snapshot(), before);
        let overflowing = Config {
            ordinary: usize::MAX,
            tenant_limit: usize::MAX,
            guarantee: 0,
            control: 1,
            reclaim: 0,
            commit: 0,
            commit_window: 0,
            staging_limit: 0,
            recovery_ms: 0,
        };
        assert!(matches!(
            MemoryController::new(overflowing),
            Err(AdmissionError::Overflow)
        ));
        let mut invalid = config();
        invalid.commit_window = 31;
        assert!(matches!(
            MemoryController::new(invalid),
            Err(AdmissionError::InvalidConfig(_))
        ));
        let disabled = Config {
            ordinary: 0,
            tenant_limit: 0,
            guarantee: 0,
            staging_limit: 0,
            control: 0,
            reclaim: 0,
            commit: 0,
            commit_window: 0,
            recovery_ms: 0,
        };
        let empty = MemoryController::new(disabled).unwrap();
        let zero = empty.context(Account::Shared, "input").reserve(0).unwrap();
        assert_eq!(empty.snapshot().backing_reserved, 0);
        assert!(empty.begin_commit(0).is_err());
        drop(zero);
        assert!(empty.snapshot().accounts.is_empty());
    }
}
