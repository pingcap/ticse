// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Small eviction utilities shared by SPFresh caches.

use std::collections::VecDeque;

use crate::partition_meta::Level;

/// FIFO queues grouped by SPFresh tree level.
///
/// SPFresh tree height is small, so direct indexing with a `Vec` is cheaper and
/// simpler than a map on the eviction hot path.
pub(crate) struct QueuesByLevel<K> {
    queues_by_level: Vec<VecDeque<K>>,
}

impl<K> Default for QueuesByLevel<K> {
    fn default() -> Self {
        Self {
            queues_by_level: Vec::new(),
        }
    }
}

impl<K> QueuesByLevel<K> {
    #[inline]
    pub(crate) fn queue_for_level(&mut self, level: Level) -> &mut VecDeque<K> {
        let index = level as usize;
        if self.queues_by_level.len() <= index {
            self.queues_by_level.resize_with(index + 1, VecDeque::new);
        }
        &mut self.queues_by_level[index]
    }

    #[inline]
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (Level, &mut VecDeque<K>)> {
        self.queues_by_level
            .iter_mut()
            .enumerate()
            .map(|(level, queue)| (level as Level, queue))
    }

    pub(crate) fn clear(&mut self) {
        self.queues_by_level.clear();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueueEvictAction {
    /// The key does not map to an evictable entry (stale key, duplicate, etc.).
    Skip,
    /// Give the entry a second chance and push the key back to the queue tail.
    Requeue,
    /// The entry has been removed.
    Evicted,
}

/// Runs second-chance FIFO eviction over a single queue.
#[inline]
pub(crate) fn evict_one_from_queue<K: Copy>(
    queue: &mut VecDeque<K>,
    mut action_for_key: impl FnMut(K) -> QueueEvictAction,
) -> bool {
    while let Some(key) = queue.pop_front() {
        match action_for_key(key) {
            QueueEvictAction::Skip => continue,
            QueueEvictAction::Requeue => queue.push_back(key),
            QueueEvictAction::Evicted => return true,
        }
    }

    false
}
