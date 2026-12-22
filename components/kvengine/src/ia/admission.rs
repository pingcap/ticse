// Copyright 2026 PingCAP, Inc.

//! Opt-in disk IA admission. Only downloads can wait for a slot. Reserving
//! bytes and promoting a cached segment are strictly non-blocking.

use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};

use bytes::Bytes;
use parking_lot::Mutex;
use tikv_util::memory::{MemoryLimiter, MemoryLimiterGuard};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    metrics::{ENGINE_IA_DISK_ADMISSION, ENGINE_IA_DISK_BYTES, ENGINE_IA_DISK_TASKS},
    table::{Error, Result},
};

const MIB: u64 = 1 << 20;
const RESERVED_BYTES: u64 = 256 * MIB;
const RESERVED_SLOTS: usize = 32;
const TENANT_RESERVED_SLOTS: usize = 8;

struct Pool {
    slots: Arc<Semaphore>,
    bytes: MemoryLimiter,
}

impl Pool {
    fn new(slots: usize, bytes: u64) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots)),
            bytes: MemoryLimiter::new(bytes, None),
        }
    }
}

struct Limits {
    ordinary: Pool,
    protected: Pool,
    writeback: Pool,
}

struct Tenant {
    // Serialize just the slot handoff, never the actual I/O. If two FIFO
    // semaphores both have waiters for this tenant they can hand off their
    // permits forever without a single task getting a complete pair.
    dispatch: tokio::sync::Mutex<()>,
    limits: Limits,
    prefetch: Pool,
    bucket: String,
}

impl Tenant {
    fn record(&self, outcome: &str) {
        ENGINE_IA_DISK_ADMISSION
            .with_label_values(&[&self.bucket, outcome])
            .inc();
    }

    fn track(&self, kind: &'static str, bytes: u64) -> Usage {
        let labels = [self.bucket.as_str(), kind];
        let tasks = ENGINE_IA_DISK_TASKS.with_label_values(&labels);
        let gauge = ENGINE_IA_DISK_BYTES.with_label_values(&labels);
        tasks.inc();
        gauge.add(bytes as i64);
        Usage {
            tasks,
            gauge,
            bytes,
        }
    }
}

struct Usage {
    tasks: prometheus::IntGauge,
    gauge: prometheus::IntGauge,
    bytes: u64,
}

impl Drop for Usage {
    fn drop(&mut self) {
        self.gauge.sub(self.bytes as i64);
        self.tasks.dec();
    }
}

/// Each live tenant, including the distinct unattributed bucket, has one
/// budget. Weak entries cannot keep an inactive tenant's resources alive.
pub(super) struct DiskAdmission {
    global: Arc<Limits>,
    tenants: Mutex<HashMap<Option<u32>, Weak<Tenant>>>,
    tenant_slots: usize,
}

impl DiskAdmission {
    pub(super) fn new(cap: u64, slots: usize, tenant_slots: usize) -> Result<Self> {
        if cap <= RESERVED_BYTES || slots <= RESERVED_SLOTS || tenant_slots <= TENANT_RESERVED_SLOTS
        {
            return Err(Error::IaMgr(
                "disk tenant admission needs >256 MiB and >32 global / >8 tenant DFS slots".into(),
            ));
        }
        Ok(Self {
            global: Arc::new(Limits {
                ordinary: Pool::new(slots - RESERVED_SLOTS, cap - RESERVED_BYTES),
                protected: Pool::new(RESERVED_SLOTS, RESERVED_BYTES),
                writeback: Pool::new(64, 256 * MIB),
            }),
            tenants: Mutex::default(),
            tenant_slots: tenant_slots - TENANT_RESERVED_SLOTS,
        })
    }

    fn tenant(&self, id: Option<u32>) -> Arc<Tenant> {
        let mut tenants = self.tenants.lock();
        if let Some(existing) = tenants.get(&id).and_then(Weak::upgrade) {
            return existing;
        }
        if tenants.len() >= 128 {
            tenants.retain(|_, entry| entry.strong_count() != 0);
        }
        let tenant = Arc::new(Tenant {
            dispatch: tokio::sync::Mutex::new(()),
            limits: Limits {
                ordinary: Pool::new(self.tenant_slots, 4096 * MIB),
                protected: Pool::new(TENANT_RESERVED_SLOTS, 64 * MIB),
                writeback: Pool::new(24, 96 * MIB),
            },
            prefetch: Pool::new(1024, 3072 * MIB),
            // Keep the experiment's A/B series separate without exporting
            // arbitrary keyspace IDs. Admission always uses the full ID.
            bucket: id.map_or_else(|| "unknown".to_owned(), |id| (id % 16).to_string()),
        });
        tenants.insert(id, Arc::downgrade(&tenant));
        tenant
    }

    /// Wait only for a dispatch turn or saturated DFS semaphore. Recheck both
    /// levels before committing, without a segment lock, a byte reservation
    /// or a partial slot pair. Demand may immediately use a separate,
    /// non-cacheable lane.
    pub(super) async fn admit(
        &self,
        id: Option<u32>,
        n: u64,
        prefetch: bool,
    ) -> Result<Option<Download>> {
        let tenant = self.tenant(id);
        let _waiting = tenant.track("pending", 0);
        let bytes = n.checked_mul(2).ok_or(Error::InvalidFileSize)?;
        let global = &self.global.ordinary;
        let local = &tenant.limits.ordinary;
        let mut turn = tenant.dispatch.try_lock().ok();
        let mut ordinary = turn.as_ref().map(|_| Slots::take(global, local));
        let (slots, mut charge, protected) = loop {
            let full = match ordinary {
                Some(Ok(slots)) => {
                    if let Some(charge) = Charge::take(global, local, bytes) {
                        break (slots, charge, false);
                    }
                    None
                }
                Some(Err(full)) => Some(full),
                None => None,
            };
            if !prefetch && id.is_some() {
                let reserved = &self.global.protected;
                let own = &tenant.limits.protected;
                if let Ok(slots) = Slots::take(reserved, own) {
                    if let Some(charge) = Charge::take(reserved, own, bytes) {
                        break (slots, charge, true);
                    }
                }
            }
            if turn.is_none() {
                tenant.record("wait_turn");
                turn = Some(tenant.dispatch.lock().await);
                ordinary = Some(Slots::take(global, local));
                continue;
            }
            // No byte waits: a reader may pin the very allocation that
            // eviction would need to release.
            if let Some(full) = full {
                tenant.record("wait_dfs");
                let ready = full
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::IaMgr("DFS closed".into()))?;
                let other = if Arc::ptr_eq(full, &local.slots) {
                    &global.slots
                } else {
                    &local.slots
                };
                let pair = other
                    .clone()
                    .try_acquire_owned()
                    .map(|second| Slots {
                        _first: ready,
                        _second: second,
                    })
                    .map_err(|_| other);
                ordinary = Some(pair);
                continue;
            }
            if prefetch {
                tenant.record("skip_memory");
                return Ok(None);
            }
            tenant.record("reject_memory");
            return Err(Error::MemoryLimitExceeded(bytes));
        };
        drop(turn);
        let prefetch_guard = if prefetch {
            let Ok(slot) = tenant.prefetch.slots.clone().try_acquire_owned() else {
                tenant.record("skip_count");
                return Ok(None);
            };
            let Ok(guard) = tenant.prefetch.bytes.acquire(n) else {
                tenant.record("skip_prefetch");
                return Ok(None);
            };
            Some((slot, guard))
        } else {
            None
        };
        let kind = if protected {
            "protected"
        } else if prefetch {
            "prefetch"
        } else {
            "demand"
        };
        tenant.record(kind);
        let backing = Arc::new(Backing {
            _quota: charge.split(n),
            _prefetch: prefetch_guard,
            _live: tenant.track(kind, n),
            bytes: n,
            tenant: tenant.clone(),
            global: self.global.clone(),
        });
        Ok(Some(Download {
            flight: Flight {
                _slots: slots,
                _flight: tenant.track("flight", n),
            },
            reservation: Reservation {
                backing,
                protected,
                _scratch: charge,
                _temporary: tenant.track("scratch", n),
            },
        }))
    }
}

struct Slots {
    _first: OwnedSemaphorePermit,
    _second: OwnedSemaphorePermit,
}

impl Slots {
    fn take<'a>(
        global: &'a Pool,
        local: &'a Pool,
    ) -> std::result::Result<Self, &'a Arc<Semaphore>> {
        let tenant = local
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| &local.slots)?;
        let shared = global
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| &global.slots)?;
        Ok(Self {
            _first: tenant,
            _second: shared,
        })
    }
}

struct Charge {
    tenant: MemoryLimiterGuard,
    shared: MemoryLimiterGuard,
}

impl Charge {
    fn take(global: &Pool, local: &Pool, bytes: u64) -> Option<Self> {
        Some(Self {
            tenant: local.bytes.acquire(bytes).ok()?,
            shared: global.bytes.acquire(bytes).ok()?,
        })
    }

    fn split(&mut self, bytes: u64) -> Self {
        Self {
            tenant: self.tenant.split(bytes),
            shared: self.shared.split(bytes),
        }
    }
}

/// DFS owns this guard until the actual read stops, even if its caller
/// abandons a spawned read. Completed results retain the reservation.
pub(super) struct Download {
    pub(super) flight: Flight,
    pub(super) reservation: Reservation,
}

pub(super) struct Flight {
    _slots: Slots,
    _flight: Usage,
}

pub(super) struct Reservation {
    backing: Arc<Backing>,
    protected: bool,
    _scratch: Charge,
    _temporary: Usage,
}

impl Reservation {
    /// Keep room for the input and an exact-sized backing simultaneously.
    /// The optional tag follows the cache entry, never a protected read.
    pub(super) fn finish(self, data: Bytes) -> Result<(Bytes, Option<Arc<Backing>>)> {
        if data.len() as u64 != self.backing.bytes {
            return Err(Error::InvalidFileSize);
        }
        let tag = (!self.protected).then(|| self.backing.clone());
        let data = Bytes::from_owner(Owner {
            data: Vec::from(data).into_boxed_slice(),
            _quota: self.backing,
        });
        Ok((data, tag))
    }
}

struct Owner {
    data: Box<[u8]>,
    _quota: Arc<Backing>,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

pub(super) struct Backing {
    _quota: Charge,
    _prefetch: Option<(OwnedSemaphorePermit, MemoryLimiterGuard)>,
    _live: Usage,
    bytes: u64,
    tenant: Arc<Tenant>,
    global: Arc<Limits>,
}

impl Backing {
    /// Writeback is a subset of live backing. Do not acquire more segment
    /// bytes. A full queue only denies the optional cache promotion.
    pub(super) fn try_write(&self) -> Option<Writeback> {
        let global = &self.global.writeback;
        let local = &self.tenant.limits.writeback;
        let permit = Slots::take(global, local).ok().and_then(|slots| {
            Some(Writeback {
                _slots: slots,
                _quota: Charge::take(global, local, self.bytes)?,
                _usage: self.tenant.track("writeback", self.bytes),
            })
        });
        self.tenant.record(if permit.is_some() {
            "write"
        } else {
            "skip_write"
        });
        permit
    }
}

pub(super) struct Writeback {
    _slots: Slots,
    _quota: Charge,
    _usage: Usage,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::FutureExt;

    use super::*;

    #[tokio::test]
    async fn demand_progresses_while_only_ordinary_slot_is_occupied() {
        let budget = DiskAdmission::new(RESERVED_BYTES + 16, 33, 9).unwrap();
        let a = budget.admit(Some(2), 8, true).await.unwrap().unwrap();
        let global = &budget.global;
        assert_eq!(global.ordinary.bytes.used(), 16);
        {
            let mut waiting = std::pin::pin!(budget.admit(Some(3), 4, true));
            assert!(waiting.as_mut().now_or_never().is_none());
            assert_eq!(global.ordinary.bytes.used(), 16);
            assert_eq!(global.protected.bytes.used(), 0);
            let b = budget
                .admit(Some(3), 4, false)
                .now_or_never()
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(global.protected.bytes.used(), 8);
            drop(b.flight);
            let (data, tag) = b.reservation.finish(Bytes::from_static(b"1234")).unwrap();
            assert!(tag.is_none());
            assert_eq!(global.protected.bytes.used(), 4);
            drop(data);
        }
        assert_eq!(global.protected.bytes.used(), 0);
        drop(a);
        assert_eq!(global.ordinary.bytes.used(), 0);
        assert_eq!(global.ordinary.slots.available_permits(), 1);
        assert_eq!(global.protected.slots.available_permits(), RESERVED_SLOTS);
    }

    #[tokio::test]
    async fn last_slice_holds_bytes_after_eviction_and_write_completion() {
        let budget = DiskAdmission::new(RESERVED_BYTES + 8, 33, 9).unwrap();
        let tenant = budget.tenant(Some(0));
        let read = budget.admit(Some(0), 4, true).await.unwrap().unwrap();
        drop(read.flight);
        assert_eq!(tenant.limits.ordinary.bytes.used(), 8);
        let (data, cache) = read
            .reservation
            .finish(Bytes::from_static(b"1234"))
            .unwrap();
        assert_eq!(tenant.limits.ordinary.bytes.used(), 4);
        let write = cache.as_ref().unwrap().try_write().unwrap();
        let last = data.slice(1..3);
        drop(data);
        drop(cache);
        assert_eq!(tenant.limits.writeback.bytes.used(), 4);
        drop(write);
        assert_eq!(tenant.limits.writeback.bytes.used(), 0);
        assert_eq!(budget.global.ordinary.bytes.used(), 4);
        assert_eq!(tenant.prefetch.bytes.used(), 4);
        assert!(budget.admit(Some(0), 4, true).await.unwrap().is_none());
        assert!(budget.admit(None, 4, false).await.is_err());
        assert_eq!(&last[..], b"23");
        drop(last);
        assert_eq!(tenant.prefetch.bytes.used(), 0);
        assert_eq!(budget.global.ordinary.bytes.used(), 0);
        assert_eq!(tenant.limits.ordinary.bytes.used(), 0);
    }

    #[tokio::test]
    async fn write_limit_is_per_owner_and_never_waits_for_read_bytes() {
        let budget = DiskAdmission::new(6144 * MIB, 512, 192).unwrap();
        let a = budget.tenant(Some(2));
        let read = budget.admit(Some(2), 4 * MIB, true).await.unwrap().unwrap();
        let slots: Vec<_> = (0..24)
            .map(|_| read.reservation.backing.try_write().unwrap())
            .collect();
        assert!(read.reservation.backing.try_write().is_none());
        assert_eq!(a.limits.writeback.bytes.used(), 96 * MIB);
        assert_eq!(a.limits.ordinary.bytes.used(), 8 * MIB);
        let b = budget
            .admit(Some(3), 8 * MIB, false)
            .await
            .unwrap()
            .unwrap();
        assert!(b.reservation.backing.try_write().is_some());
        drop(slots);
        assert_eq!(a.limits.writeback.bytes.used(), 0);
        assert_eq!(budget.global.writeback.bytes.used(), 0);
        let large = budget
            .admit(Some(2), 97 * MIB, true)
            .await
            .unwrap()
            .unwrap();
        assert!(large.reservation.backing.try_write().is_none());
        assert_eq!(a.limits.writeback.slots.available_permits(), 24);
    }

    #[tokio::test]
    async fn same_tenant_waiting_at_both_limits_makes_progress() {
        let budget = DiskAdmission::new(RESERVED_BYTES + 16, 33, 9).unwrap();
        let first = budget.admit(Some(2), 8, true).await.unwrap().unwrap();
        let read = || Box::pin(budget.admit(Some(3), 8, true));
        let mut leader = read();
        let mut queue = vec![read(), read()];
        assert!(leader.as_mut().now_or_never().is_none());
        for job in &mut queue {
            assert!(job.as_mut().now_or_never().is_none());
        }
        drop(first);
        let next = leader.await.unwrap().unwrap();
        // Without a dispatch turn these later requests would queue on the
        // tenant semaphore while the earlier ones queue on the global one.
        for _ in 0..2 {
            let mut job = read();
            assert!(job.as_mut().now_or_never().is_none());
            queue.push(job);
        }
        drop(next);
        // Alternate the two queues so neither drains just from poll order.
        queue.swap(1, 2);
        for _ in 0..8 {
            queue.retain_mut(|job| match job.as_mut().now_or_never() {
                Some(done) => {
                    drop(done.unwrap().unwrap());
                    false
                }
                None => true,
            });
            tokio::task::yield_now().await;
        }
        assert!(queue.is_empty(), "requests stalled across DFS queues");
        assert_eq!(budget.global.ordinary.slots.available_permits(), 1);
        assert_eq!(budget.global.ordinary.bytes.used(), 0);
    }

    #[tokio::test]
    async fn queued_prefetch_progresses_after_cancellation_and_repeated_contention() {
        let budget = Arc::new(DiskAdmission::new(RESERVED_BYTES + 16, 33, 9).unwrap());
        let first = budget.admit(Some(2), 8, true).await.unwrap().unwrap();
        let mut jobs = Vec::new();
        for i in 0..32 {
            let budget = budget.clone();
            jobs.push(tokio::spawn(async move {
                let _read = budget.admit(Some(i % 2), 8, true).await.unwrap().unwrap();
                tokio::task::yield_now().await;
            }));
        }
        tokio::task::yield_now().await;
        jobs[0].abort();
        drop(first);
        tokio::time::timeout(Duration::from_secs(2), async {
            for job in jobs {
                if let Err(err) = job.await {
                    assert!(err.is_cancelled());
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(budget.global.ordinary.bytes.used(), 0);
        assert_eq!(budget.global.ordinary.slots.available_permits(), 1);
    }
}
