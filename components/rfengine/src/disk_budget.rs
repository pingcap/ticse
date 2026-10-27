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

/// The irreducible control headroom on one filesystem.
#[derive(Clone, Copy, Debug)]
pub struct DeviceLimit {
    /// Filesystem identity shared by all paths on the same device.
    pub device: DeviceId,
    /// Bytes ordinary reservations must leave available for control work.
    pub control_reserve: u64,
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
        for ((device, value), completed) in state
            .devices
            .iter_mut()
            .zip(free)
            .zip(token.completed_at_start)
        {
            device.sample = value.map(|free| SpaceObservation {
                free,
                completed_at_start: completed,
            });
        }
        true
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
    /// owned by the Store controller; the device's control reserve is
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
                .control_reserve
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

impl WriteReservation {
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
