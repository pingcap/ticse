// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use super::{
    token_bucket::BucketReservation, CommandKind, CostReconcile, KeyspaceAdmissionState,
    WriteAdmissionController,
};

pub struct WriteAdmissionPermit {
    keyspace_id: u32,
    cmd_kind: CommandKind,
    estimated_cost: u64,
    estimated_write_bytes: u64,
    estimated_key_count: u64,
    admitted_at: Instant,
    controller: WriteAdmissionController,
    pass_through: bool,
    reconciled: AtomicBool,
    charged_global_bucket: Option<BucketReservation>,
    charged_local_bucket: Option<BucketReservation>,
    keyspace_state: Option<Arc<KeyspaceAdmissionState>>,
}

impl WriteAdmissionPermit {
    pub(crate) fn pass_through(
        controller: WriteAdmissionController,
        keyspace_id: u32,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) -> Self {
        WriteAdmissionPermit {
            keyspace_id,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
            admitted_at: Instant::now(),
            controller,
            pass_through: true,
            reconciled: AtomicBool::new(false),
            charged_global_bucket: None,
            charged_local_bucket: None,
            keyspace_state: None,
        }
    }

    pub(crate) fn admitted(
        controller: WriteAdmissionController,
        keyspace_id: u32,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
        charged_global_bucket: BucketReservation,
        charged_local_bucket: BucketReservation,
        keyspace_state: Arc<KeyspaceAdmissionState>,
    ) -> Self {
        WriteAdmissionPermit {
            keyspace_id,
            cmd_kind,
            estimated_cost,
            estimated_write_bytes,
            estimated_key_count,
            admitted_at: Instant::now(),
            controller,
            pass_through: false,
            reconciled: AtomicBool::new(false),
            charged_global_bucket: Some(charged_global_bucket),
            charged_local_bucket: Some(charged_local_bucket),
            keyspace_state: Some(keyspace_state),
        }
    }

    pub fn reconcile(
        &self,
        actual_write_bytes: u64,
        actual_key_count: u64,
    ) -> Option<CostReconcile> {
        if self.reconciled.swap(true, Ordering::AcqRel) {
            return None;
        }

        let reconcile = self.controller.reconcile_cost(
            self.cmd_kind,
            self.estimated_cost,
            actual_write_bytes,
            actual_key_count,
            !self.pass_through,
        );
        if !self.pass_through {
            if reconcile.refund > 0 {
                self.refund_reserved_cost(reconcile.refund);
            }
            if reconcile.debt > 0 {
                self.add_debt(reconcile.debt);
            }
            self.release_inflight(
                self.estimated_cost,
                self.estimated_write_bytes,
                self.estimated_key_count,
            );
        }
        Some(reconcile)
    }

    pub fn estimated_cost(&self) -> u64 {
        self.estimated_cost
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn estimated_write_bytes(&self) -> u64 {
        self.estimated_write_bytes
    }

    pub fn estimated_key_count(&self) -> u64 {
        self.estimated_key_count
    }

    pub fn admitted_at(&self) -> Instant {
        self.admitted_at
    }

    pub fn is_pass_through(&self) -> bool {
        self.pass_through
    }

    fn refund_reserved_cost(&self, refund_cost: u64) {
        if let Some(bucket) = &self.charged_global_bucket {
            bucket.refund_cost(refund_cost);
        }
        if let Some(bucket) = &self.charged_local_bucket {
            bucket.refund_cost(refund_cost);
        }
    }

    fn add_debt(&self, debt: u64) {
        if let Some(bucket) = &self.charged_global_bucket {
            bucket.bucket().add_debt(debt);
        }
        if let Some(bucket) = &self.charged_local_bucket {
            bucket.bucket().add_debt(debt);
        }
    }
}

impl Drop for WriteAdmissionPermit {
    fn drop(&mut self) {
        if self.reconciled.swap(true, Ordering::AcqRel) || self.pass_through {
            return;
        }
        if let Some(bucket) = &self.charged_global_bucket {
            bucket.rollback();
        }
        if let Some(bucket) = &self.charged_local_bucket {
            bucket.rollback();
        }
        self.release_inflight(
            self.estimated_cost,
            self.estimated_write_bytes,
            self.estimated_key_count,
        );
    }
}

impl WriteAdmissionPermit {
    fn release_inflight(
        &self,
        estimated_cost: u64,
        estimated_write_bytes: u64,
        estimated_key_count: u64,
    ) {
        if let Some(state) = &self.keyspace_state {
            state.release_inflight(estimated_cost, estimated_write_bytes, estimated_key_count);
        }
    }
}
