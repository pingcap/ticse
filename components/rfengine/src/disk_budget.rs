// Copyright 2026 PingCAP, Inc.

//! Physical-device reservations shared by rfengine writers.
//!
//! This ledger does not infer reclamation from Raft truncation. A reservation
//! accounts for every future local copy, including temporary output. A caller
//! must carry its ticket through queued, synchronous and asynchronous IO.

use std::sync::{Arc, Mutex};

use thiserror::Error;
use uuid::Uuid;

/// A filesystem device identity, shared by all configured paths on that device.
pub type DeviceId = u64;

/// The irreducible filesystem/OS headroom on one device.
#[derive(Clone, Copy, Debug)]
pub struct DeviceLimit {
    /// Filesystem identity shared by all paths on the same device.
    pub device: DeviceId,
    /// Absolute minimum free bytes. Business drain headroom is separate.
    pub minimum_free: u64,
}

/// Worst-case bytes a future operation can allocate on a physical device.
/// Multiple paths on one device must contribute separate charges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceCharge {
    /// Destination filesystem.
    pub device: DeviceId,
    /// Conservative bound including alignment and temporary output.
    pub bytes: u64,
}

/// Admission failure. Unknown capacity is never treated as free space.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BudgetError {
    #[error("unknown rfengine device {0}")]
    UnknownDevice(DeviceId),
    #[error("rfengine device {0} has no reliable free-space sample")]
    UnknownSpace(DeviceId),
    #[error("rfengine device {0} has insufficient reserved headroom")]
    Exhausted(DeviceId),
    #[error("invalid rfengine reservation: {0}")]
    Invalid(&'static str),
}

#[derive(Debug)]
struct SpaceObservation {
    free: u64,
    completed_at_start: u128,
    attempt: u128,
}

#[derive(Debug)]
struct DeviceState {
    limit: DeviceLimit,
    pending: u128,
    completed: u128,
    sample: Option<SpaceObservation>,
}

impl DeviceState {
    fn available(&self) -> Result<u64, BudgetError> {
        let sample = self
            .sample
            .as_ref()
            .ok_or(BudgetError::UnknownSpace(self.limit.device))?;
        let spent = self.completed - sample.completed_at_start;
        Ok(u128::from(sample.free)
            .saturating_sub(spent)
            .saturating_sub(self.pending) as u64)
    }
}

#[derive(Debug)]
struct State {
    sample_attempt: u128,
    devices: Vec<DeviceState>,
}

/// Atomic reservations across all filesystems used by one rfengine instance.
/// Device membership is immutable. Sampling and IO never hold this mutex while
/// calling the filesystem or waiting for a worker.
#[derive(Debug)]
pub struct DiskBudget {
    generation: Uuid,
    state: Mutex<State>,
}

/// One sample attempt. A delayed result cannot replace a newer attempt, and an
/// old engine instance cannot install capacity into a restarted instance.
#[derive(Debug)]
pub struct SpaceSample {
    generation: Uuid,
    attempt: u128,
    completed_at_start: Vec<u128>,
}

/// Requires a capacity observation begun after backend retirement/completion.
/// This is a sampling fence, not physical reclamation evidence by itself.
#[derive(Debug)]
pub struct SpaceFence {
    generation: Uuid,
    minimum_attempt: u128,
}

/// Pending bytes, before any of the corresponding IO starts. Dropping this
/// ticket cancels only its unstarted portion. Splitting transfers ownership
/// without increasing the global reservation.
#[must_use = "carry this reservation until IO starts or is cancelled"]
#[derive(Debug)]
pub struct WriteReservation {
    budget: Arc<DiskBudget>,
    charges: Vec<DeviceCharge>,
}

/// A started IO's charge. Hold this through the last possible write. Dropping
/// it accounts the entire bound as written, including on an uncertain error;
/// it never refunds potentially allocated bytes. A later sample reconciles
/// conservative overcharging with actual free space.
#[must_use = "hold this charge through completion of the corresponding IO"]
#[derive(Debug)]
pub struct StartedWrite {
    budget: Arc<DiskBudget>,
    charges: Vec<DeviceCharge>,
}

impl DiskBudget {
    /// Creates an unsampled budget; admission fails until sampling succeeds.
    pub fn new(limits: &[DeviceLimit]) -> Result<Arc<Self>, BudgetError> {
        if limits.is_empty() {
            return Err(BudgetError::Invalid("empty device set"));
        }
        let mut devices = Vec::with_capacity(limits.len());
        for limit in limits {
            if devices
                .iter()
                .any(|device: &DeviceState| device.limit.device == limit.device)
            {
                return Err(BudgetError::Invalid("duplicate device"));
            }
            devices.push(DeviceState {
                limit: *limit,
                pending: 0,
                completed: 0,
                sample: None,
            });
        }
        Ok(Arc::new(Self {
            generation: Uuid::new_v4(),
            state: Mutex::new(State {
                sample_attempt: 0,
                devices,
            }),
        }))
    }

    /// Captures completed-write counters before statfs runs outside the lock.
    /// Results must follow the device order supplied to `new`.
    pub fn begin_sample(&self) -> SpaceSample {
        let mut state = self.state.lock().unwrap();
        state.sample_attempt += 1;
        SpaceSample {
            generation: self.generation,
            attempt: state.sample_attempt,
            completed_at_start: state
                .devices
                .iter()
                .map(|device| device.completed)
                .collect(),
        }
    }

    /// Installs the latest attempt; `None` invalidates that device's old
    /// sample. Returns false for stale/foreign/malformed attempts without
    /// changing state.
    pub fn finish_sample(&self, token: SpaceSample, free: &[Option<u64>]) -> bool {
        let mut state = self.state.lock().unwrap();
        if token.generation != self.generation
            || token.attempt != state.sample_attempt
            || free.len() != state.devices.len()
        {
            return false;
        }
        let attempt = token.attempt;
        for ((device, value), completed) in state
            .devices
            .iter_mut()
            .zip(free)
            .zip(token.completed_at_start)
        {
            device.sample = value.map(|free| SpaceObservation {
                free,
                completed_at_start: completed,
                attempt,
            });
        }
        true
    }

    /// Captures a fresh-sample requirement after physical lifecycle evidence.
    /// Existing and in-flight samples cannot satisfy this fence.
    pub fn require_fresh_sample(&self) -> SpaceFence {
        SpaceFence {
            generation: self.generation,
            minimum_attempt: self.state.lock().unwrap().sample_attempt + 1,
        }
    }

    /// Returns a conservative unreserved byte count, including IO completed
    /// since sample start and all outstanding reservations.
    pub fn available_bytes(&self, device: DeviceId) -> Result<u64, BudgetError> {
        let state = self.state.lock().unwrap();
        state
            .devices
            .iter()
            .find(|entry| entry.limit.device == device)
            .ok_or(BudgetError::UnknownDevice(device))?
            .available()
    }

    /// Reserves a complete IO bundle atomically. Additional headroom is policy
    /// owned by the Store controller; the device's minimum-free floor is
    /// mandatory. An owner can split a pre-reserved drain/maintenance
    /// bundle rather than reserving the same recovery window again at every
    /// IO stage.
    pub fn try_reserve(
        self: &Arc<Self>,
        charges: &[DeviceCharge],
        additional_headroom: u64,
    ) -> Result<WriteReservation, BudgetError> {
        let charges = normalize(charges)?;
        let mut state = self.state.lock().unwrap();
        for charge in &charges {
            let device = state
                .devices
                .iter()
                .find(|entry| entry.limit.device == charge.device)
                .ok_or(BudgetError::UnknownDevice(charge.device))?;
            let required = device
                .limit
                .minimum_free
                .checked_add(additional_headroom)
                .and_then(|floor| floor.checked_add(charge.bytes))
                .ok_or(BudgetError::Invalid("headroom overflow"))?;
            if device.available()? < required {
                return Err(BudgetError::Exhausted(charge.device));
            }
        }
        for charge in &charges {
            state
                .devices
                .iter_mut()
                .find(|entry| entry.limit.device == charge.device)
                .unwrap()
                .pending += u128::from(charge.bytes);
        }
        Ok(WriteReservation {
            budget: self.clone(),
            charges,
        })
    }

    fn settle(&self, charges: &[DeviceCharge], written: bool, uncertain: bool) {
        if charges.is_empty() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if uncertain {
            // A sample already in flight cannot establish post-error capacity.
            state.sample_attempt += 1;
        }
        for charge in charges {
            let device = state
                .devices
                .iter_mut()
                .find(|entry| entry.limit.device == charge.device)
                .unwrap();
            device.pending -= u128::from(charge.bytes);
            if written {
                device.completed += u128::from(charge.bytes);
            }
            if uncertain {
                device.sample = None;
            }
        }
    }
}

#[derive(Debug)]
struct MaintenanceState {
    charges: Vec<DeviceCharge>,
    active: bool,
    blocked: bool,
    sample_after_retirement: u128,
    pending_manifest_dir: Option<std::path::PathBuf>,
}

/// A prepaid temporary-IO window. Its complete charge stays pending across
/// rewrite cycles: finishing one rewrite never returns its escrow to business
/// admission. Grow it before accepting metadata that increases the next peak.
#[derive(Debug)]
pub struct MaintenanceWindow {
    budget: Arc<DiskBudget>,
    state: Mutex<MaintenanceState>,
}

/// Exclusive use of a maintenance window. Only RFEngine's physical lifecycle
/// code can retire it. Dropping started IO leaves the window blocked, with its
/// full escrow retained, rather than granting another rewrite a false credit.
#[must_use = "keep this lease until the temporary footprint is durably retired"]
#[derive(Debug)]
pub struct MaintenanceLease {
    window: Arc<MaintenanceWindow>,
    charges: Vec<DeviceCharge>,
    started: bool,
    recorded: bool,
    retired: bool,
}

impl DiskBudget {
    /// Prepays a reusable maintenance peak. This is a persistent pending claim,
    /// not a ticket that may be completed and reacquired after each rewrite.
    pub fn reserve_maintenance_window(
        self: &Arc<Self>,
        charges: &[DeviceCharge],
        additional_headroom: u64,
    ) -> Result<Arc<MaintenanceWindow>, BudgetError> {
        let mut reservation = self.try_reserve(charges, additional_headroom)?;
        if reservation.charges.is_empty() {
            return Err(BudgetError::Invalid("empty maintenance window"));
        }
        let charges = std::mem::take(&mut reservation.charges);
        Ok(Arc::new(MaintenanceWindow {
            budget: self.clone(),
            state: Mutex::new(MaintenanceState {
                charges,
                active: false,
                blocked: false,
                sample_after_retirement: 0,
                pending_manifest_dir: None,
            }),
        }))
    }

    fn require_next_sample(&self) -> u128 {
        self.state.lock().unwrap().sample_attempt + 1
    }

    fn verify_maintenance_reuse(
        &self,
        charges: &[DeviceCharge],
        minimum_sample: u128,
    ) -> Result<(), BudgetError> {
        let state = self.state.lock().unwrap();
        for charge in charges {
            let device = state
                .devices
                .iter()
                .find(|device| device.limit.device == charge.device)
                .ok_or(BudgetError::UnknownDevice(charge.device))?;
            let sample = device
                .sample
                .as_ref()
                .ok_or(BudgetError::UnknownSpace(charge.device))?;
            if sample.attempt < minimum_sample {
                return Err(BudgetError::UnknownSpace(charge.device));
            }
            if device.available()? < device.limit.minimum_free {
                return Err(BudgetError::Exhausted(charge.device));
            }
        }
        Ok(())
    }

    fn invalidate_maintenance_samples(&self, charges: &[DeviceCharge]) {
        let mut state = self.state.lock().unwrap();
        state.sample_attempt += 1;
        for charge in charges {
            state
                .devices
                .iter_mut()
                .find(|device| device.limit.device == charge.device)
                .unwrap()
                .sample = None;
        }
    }

    fn record_maintenance_write(&self, charges: &[DeviceCharge], uncertain: bool) {
        let mut state = self.state.lock().unwrap();
        if uncertain {
            state.sample_attempt += 1;
        }
        for charge in charges {
            let device = state
                .devices
                .iter_mut()
                .find(|device| device.limit.device == charge.device)
                .unwrap();
            // The window remains pending while IO receives its independent
            // completed-write debt. A later sample may remove double charging.
            device.completed += u128::from(charge.bytes);
            if uncertain {
                device.sample = None;
            }
        }
    }
}

impl MaintenanceWindow {
    /// Reserves extra peak capacity before admitting metadata growth. The old
    /// window remains intact on any error; no IO is started by this operation.
    pub fn grow(
        self: &Arc<Self>,
        charges: &[DeviceCharge],
        additional_headroom: u64,
    ) -> Result<(), BudgetError> {
        let mut state = self.state.lock().unwrap();
        let mut planned = state.charges.clone();
        planned.extend_from_slice(charges);
        let planned = normalize(&planned)?;
        let mut increment = self.budget.try_reserve(charges, additional_headroom)?;
        state.charges = planned;
        // Transfer P into the persistent window; do not drop/refund it.
        increment.charges.clear();
        Ok(())
    }

    /// Transfers an already prepaid original-owner increment into the reusable
    /// escrow without reserving a second time or refunding its pending charge.
    pub(crate) fn absorb_reserved(
        &self,
        mut increment: WriteReservation,
    ) -> Result<(), (BudgetError, WriteReservation)> {
        if !Arc::ptr_eq(&self.budget, &increment.budget) {
            return Err((
                BudgetError::Invalid("maintenance increment belongs to another budget"),
                increment,
            ));
        }
        let mut state = self.state.lock().unwrap();
        let mut charges = state.charges.clone();
        charges.extend_from_slice(&increment.charges);
        match normalize(&charges) {
            Ok(charges) => {
                state.charges = charges;
                increment.charges.clear();
                Ok(())
            }
            Err(error) => Err((error, increment)),
        }
    }

    /// Retries only a directory sync whose old MANIFEST descriptor is already
    /// retired. A generic failed write cannot claim this recovery path.
    pub(crate) fn retry_manifest_retirement(&self) -> Result<(), crate::Error> {
        let mut state = self.state.lock().unwrap();
        if state.active {
            return Err(BudgetError::Invalid("maintenance IO is active").into());
        }
        let Some(dir) = state.pending_manifest_dir.as_ref() else {
            if state.blocked {
                return Err(
                    BudgetError::Invalid("maintenance IO has no retirement evidence").into(),
                );
            }
            return Ok(());
        };
        file_system::sync_dir(dir)?;
        state.sample_after_retirement = self.budget.require_next_sample();
        state.pending_manifest_dir = None;
        state.blocked = false;
        Ok(())
    }

    /// Acquires the prepaid peak without reserving the same bytes a second
    /// time. Reuse requires a successful sample begun after physical
    /// retirement.
    pub fn try_lease(self: &Arc<Self>) -> Result<MaintenanceLease, BudgetError> {
        let mut state = self.state.lock().unwrap();
        if state.active || state.blocked {
            return Err(BudgetError::Invalid("maintenance footprint is not retired"));
        }
        self.budget
            .verify_maintenance_reuse(&state.charges, state.sample_after_retirement)?;
        state.active = true;
        Ok(MaintenanceLease {
            window: self.clone(),
            charges: state.charges.clone(),
            started: false,
            recorded: false,
            retired: false,
        })
    }
}

impl Drop for MaintenanceWindow {
    fn drop(&mut self) {
        // An active lease owns an Arc, so the final window cannot disappear
        // while its IO is still in flight.
        self.budget
            .settle(&self.state.get_mut().unwrap().charges, false, false);
    }
}

impl MaintenanceLease {
    /// Checks a complete local write bound before the first file mutation.
    /// Metadata expansion must have grown the window before this admission.
    pub fn check_write_bound(&self, charges: &[DeviceCharge]) -> Result<(), BudgetError> {
        if self.started {
            return Err(BudgetError::Invalid("maintenance IO already started"));
        }
        for charge in normalize(charges)? {
            if self
                .charges
                .iter()
                .find(|limit| limit.device == charge.device)
                .is_none_or(|limit| limit.bytes < charge.bytes)
            {
                return Err(BudgetError::Exhausted(charge.device));
            }
        }
        Ok(())
    }

    /// Marks the first possible file mutation. An abandoned started lease
    /// retains conservative write debt and invalidates existing/in-flight
    /// samples.
    pub fn begin_io(&mut self) {
        assert!(!self.started);
        self.started = true;
    }

    /// Accounts the full peak after successful IO. This does not retire the
    /// old footprint or make the lease reusable.
    pub fn complete_io(&mut self) {
        assert!(self.started && !self.recorded);
        self.window
            .budget
            .record_maintenance_write(&self.charges, false);
        self.recorded = true;
    }

    /// Only the backend can confirm MANIFEST retirement. Drop the superseded
    /// descriptor and persist directory state before allowing a future sample
    /// to establish reusable capacity. The caller must already have renamed
    /// and installed the replacement MANIFEST.
    pub(crate) fn retire_manifest(
        mut self,
        old_manifest: std::fs::File,
        dir: &std::path::Path,
    ) -> std::io::Result<()> {
        assert!(self.started && self.recorded);
        use std::os::unix::fs::MetadataExt;
        if old_manifest.metadata()?.nlink() != 0 {
            return Err(std::io::Error::other(
                "superseded MANIFEST still has a directory link",
            ));
        }
        drop(old_manifest);
        self.window.state.lock().unwrap().pending_manifest_dir = Some(dir.to_owned());
        file_system::sync_dir(dir)?;
        let mut state = self.window.state.lock().unwrap();
        state.sample_after_retirement = self.window.budget.require_next_sample();
        state.active = false;
        state.blocked = false;
        state.pending_manifest_dir = None;
        self.retired = true;
        Ok(())
    }
}

impl Drop for MaintenanceLease {
    fn drop(&mut self) {
        if self.retired {
            return;
        }
        let mut state = self.window.state.lock().unwrap();
        state.active = false;
        if self.started {
            if !self.recorded {
                self.window
                    .budget
                    .record_maintenance_write(&self.charges, true);
            } else {
                self.window
                    .budget
                    .invalidate_maintenance_samples(&self.charges);
            }
            state.blocked = true;
        }
    }
}

impl WriteReservation {
    pub(crate) fn take_all(&mut self) -> Self {
        Self {
            budget: self.budget.clone(),
            charges: std::mem::take(&mut self.charges),
        }
    }

    /// Restores an unstarted partition without changing the ledger's total P.
    pub(crate) fn merge(&mut self, mut other: Self) -> Result<(), BudgetError> {
        if !Arc::ptr_eq(&self.budget, &other.budget) {
            return Err(BudgetError::Invalid(
                "reservation merge belongs to another budget",
            ));
        }
        let mut charges = self.charges.clone();
        charges.extend_from_slice(&other.charges);
        self.charges = normalize(&charges)?;
        other.charges.clear();
        Ok(())
    }

    /// Atomically rolls unused prepayment into the next complete plan while
    /// retaining separate final clear/control obligations in this ticket.
    ///
    /// Only unstarted charges can be transferred; written/queued IO already
    /// split out of this ticket stays charged independently. Fresh samples
    /// must include live control tails and all completed IO. No old bytes are
    /// reported as reclaimed. On any error both tickets and every device's
    /// accounting remain unchanged, with no temporarily unreserved window.
    pub fn rollover(
        &mut self,
        next: &[DeviceCharge],
        retain: &[DeviceCharge],
        fence: &SpaceFence,
    ) -> Result<Self, BudgetError> {
        if fence.generation != self.budget.generation {
            return Err(BudgetError::Invalid(
                "rollover sample belongs to another engine",
            ));
        }
        let next = normalize(next)?;
        let retain = normalize(retain)?;
        for charge in &retain {
            if self
                .charges
                .iter()
                .find(|old| old.device == charge.device)
                .is_none_or(|old| old.bytes < charge.bytes)
            {
                return Err(BudgetError::Invalid(
                    "retained clear credit exceeds original ticket",
                ));
            }
        }
        let mut state = self.budget.state.lock().unwrap();
        for charge in next.iter().chain(&retain) {
            if !state
                .devices
                .iter()
                .any(|device| device.limit.device == charge.device)
            {
                return Err(BudgetError::UnknownDevice(charge.device));
            }
        }
        for device in &state.devices {
            let sample = device
                .sample
                .as_ref()
                .ok_or(BudgetError::UnknownSpace(device.limit.device))?;
            if sample.attempt < fence.minimum_attempt {
                return Err(BudgetError::UnknownSpace(device.limit.device));
            }
            let original = self
                .charges
                .iter()
                .find(|old| old.device == device.limit.device)
                .map_or(0, |old| old.bytes);
            let retained = retain
                .iter()
                .find(|charge| charge.device == device.limit.device)
                .map_or(0, |charge| charge.bytes);
            let following = next
                .iter()
                .find(|charge| charge.device == device.limit.device)
                .map_or(0, |charge| charge.bytes);
            let other_pending = device.pending - u128::from(original);
            let spent = device.completed - sample.completed_at_start;
            // Do not use saturated available()+old: that loses an existing
            // deficit and could invent capacity when other IO owns the disk.
            let available = u128::from(sample.free)
                .checked_sub(spent)
                .and_then(|free| free.checked_sub(other_pending));
            let required = u128::from(device.limit.minimum_free)
                + u128::from(retained)
                + u128::from(following);
            if available.is_none_or(|free| free < required) {
                return Err(BudgetError::Exhausted(device.limit.device));
            }
        }
        for device in &mut state.devices {
            let original = self
                .charges
                .iter()
                .find(|old| old.device == device.limit.device)
                .map_or(0, |old| old.bytes);
            let retained = retain
                .iter()
                .find(|charge| charge.device == device.limit.device)
                .map_or(0, |charge| charge.bytes);
            let following = next
                .iter()
                .find(|charge| charge.device == device.limit.device)
                .map_or(0, |charge| charge.bytes);
            device.pending = device.pending - u128::from(original)
                + u128::from(retained)
                + u128::from(following);
        }
        self.charges = retain;
        Ok(Self {
            budget: self.budget.clone(),
            charges: next,
        })
    }

    /// Returns this ticket's normalized pending charges for diagnosis.
    pub fn charges(&self) -> &[DeviceCharge] {
        &self.charges
    }

    /// Transfers part of this ticket to an independently queued IO operation.
    /// A failed split leaves both the parent and the global ledger unchanged.
    pub fn split(&mut self, charges: &[DeviceCharge]) -> Result<Self, BudgetError> {
        let charges = normalize(charges)?;
        for charge in &charges {
            if self
                .charges
                .iter()
                .find(|entry| entry.device == charge.device)
                .is_none_or(|entry| entry.bytes < charge.bytes)
            {
                return Err(BudgetError::Invalid("split exceeds reservation"));
            }
        }
        for charge in &charges {
            self.charges
                .iter_mut()
                .find(|entry| entry.device == charge.device)
                .unwrap()
                .bytes -= charge.bytes;
        }
        Ok(Self {
            budget: self.budget.clone(),
            charges,
        })
    }

    /// Marks the point after which cancellation cannot prove zero disk writes.
    /// Move the returned guard into asynchronous workers rather than dropping
    /// it when the producer merely enqueues the IO.
    pub fn begin_io(mut self) -> StartedWrite {
        StartedWrite {
            budget: self.budget.clone(),
            charges: std::mem::take(&mut self.charges),
        }
    }
}

impl Drop for WriteReservation {
    fn drop(&mut self) {
        self.budget.settle(&self.charges, false, false);
    }
}

impl StartedWrite {
    /// Records successful completion after all possible writes have settled.
    /// Dropping without this confirmation conservatively charges written bytes
    /// and requires a fresh post-error free-space observation before admission.
    pub fn complete(mut self) {
        let charges = std::mem::take(&mut self.charges);
        self.budget.settle(&charges, true, false);
    }
}

impl Drop for StartedWrite {
    fn drop(&mut self) {
        self.budget.settle(&self.charges, true, true);
    }
}

fn normalize(charges: &[DeviceCharge]) -> Result<Vec<DeviceCharge>, BudgetError> {
    let mut merged: Vec<DeviceCharge> = Vec::with_capacity(charges.len());
    for charge in charges {
        if charge.bytes == 0 {
            continue;
        }
        match merged
            .iter_mut()
            .find(|entry| entry.device == charge.device)
        {
            Some(entry) => {
                entry.bytes = entry
                    .bytes
                    .checked_add(charge.bytes)
                    .ok_or(BudgetError::Invalid("charge overflow"))?
            }
            None => merged.push(*charge),
        }
    }
    Ok(merged)
}

#[cfg(test)]
#[path = "tests/test_disk_budget.rs"]
mod tests;
