// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Keyspace mapping management for id <-> name
// Responsible for fetching from PD, caching locally, and providing lookup APIs
// Usage:
// 1. Initialize the keyspace manager with `init_keyspace_manager`.
// 2. Use `to_keyspace_name` to convert keyspace id to keyspace name.

use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

use lazy_static::lazy_static;
use tikv_util::{info, warn};

use crate::PdClient;

thread_local! {
    // Thread local cache for all keyspaces
    static LOCAL_KEYSPACE_CACHE: RefCell<HashMap<u32, CachedName>> = RefCell::new(HashMap::new());
}

#[derive(Clone)]
struct CachedName {
    name: Arc<String>,
    // Shared with thread-local entries so invalidating this ID reaches every
    // thread without walking unrelated caches.
    valid: Arc<AtomicBool>,
}
impl CachedName {
    fn new(name: Arc<String>) -> Self {
        Self {
            name,
            valid: Arc::new(AtomicBool::new(true)),
        }
    }
}

/// Manages keyspace ID to name mapping with multi-level caching strategy.
///
/// This struct provides efficient keyspace name lookups by maintaining:
/// 1. A global cache shared across all threads
/// 2. Thread-local caches for faster access
/// 3. Background fetching from PD for cache misses
///
/// The manager uses a two-level caching approach:
/// - Thread-local cache: Provides fastest access for frequently accessed
///   keyspaces
/// - Global cache: Shared across all threads, preloaded during initialization
///
/// When a keyspace is not found in either cache, a background task is spawned
/// to fetch it from PD and update the global cache for future requests.
struct KeyspaceManager {
    global_cache: RwLock<HashMap<u32, CachedName>>,
    // This flag prevents duplicate PD requests for the same keyspace ID in the same thread or
    // different threads. It's overkill that this also prevents requests for different keyspace
    // IDs, but we accept this because:
    // 1. Cache misses are infrequent since existing keyspaces are preloaded and new keyspace
    //    creation is infrequent.
    // 2. The implementation simplicity justifies the trade-off
    pd_fetch_in_progress: AtomicBool,
    pd_client: Arc<dyn PdClient>,
}

lazy_static! {
    static ref KEYSPACE_MANAGER: RwLock<Option<Arc<KeyspaceManager>>> = RwLock::new(None);
}

impl KeyspaceManager {
    fn new(pd_client: Arc<dyn PdClient>) -> Self {
        Self {
            global_cache: RwLock::new(HashMap::new()),
            pd_fetch_in_progress: AtomicBool::new(false),
            pd_client,
        }
    }

    fn cache_name(&self, keyspace_id: u32, name: String) {
        let mut cache = self.global_cache.write().unwrap();
        if let Some(previous) = cache.insert(keyspace_id, CachedName::new(Arc::new(name))) {
            // Concurrent misses can trigger successive fetches. Retire the old
            // flag so thread-local entries remain reachable by invalidation.
            previous.valid.store(false, Ordering::Release);
        }
    }

    fn invalidate_name(&self, keyspace_id: u32) {
        if let Some(name) = self.global_cache.write().unwrap().remove(&keyspace_id) {
            name.valid.store(false, Ordering::Release);
        }
    }

    fn refresh_name(self: &Arc<Self>, keyspace_id: u32) {
        self.invalidate_name(keyspace_id);
        self.get_keyspace_name(keyspace_id);
    }

    fn get_keyspace_name(self: &Arc<Self>, keyspace_id: u32) -> Option<Arc<String>> {
        if let Some(name) = LOCAL_KEYSPACE_CACHE.with(|cache| {
            cache
                .borrow()
                .get(&keyspace_id)
                .filter(|name| name.valid.load(Ordering::Acquire))
                .map(|name| name.name.clone())
        }) {
            return Some(name);
        }

        let cache = self.global_cache.read().unwrap();
        if let Some(name) = cache.get(&keyspace_id).cloned() {
            LOCAL_KEYSPACE_CACHE.with(|cache| {
                cache.borrow_mut().insert(keyspace_id, name.clone());
            });
            return Some(name.name);
        }
        drop(cache);

        // If not in any cache and no other thread is fetching, spawn a background task
        // to load from PD
        if !self.pd_fetch_in_progress.load(Ordering::Acquire)
            && self
                .pd_fetch_in_progress
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            let pd_client = self.pd_client.clone();
            let manager = self.clone();
            std::thread::spawn(move || {
                if let Ok(meta) = pd_client.load_keyspace_by_id(keyspace_id) {
                    let name = meta.get_name().to_string();
                    manager.cache_name(keyspace_id, name);
                } else {
                    // Retired keyspaces and unallocated ranges have no tenant name.
                    info!("keyspace name by id not found"; "keyspace_id" => keyspace_id);
                }
                manager.pd_fetch_in_progress.store(false, Ordering::Release);
            });
        }

        // Return none for this request
        None
    }
}

/// Initialize the global keyspace manager.
/// This should be called once at startup.
pub fn init_keyspace_manager(pd_client: Arc<dyn PdClient>, config: &crate::Config) {
    // Load all keyspaces from PD in one RPC call to amortize the RPC overhead.
    let mut map = HashMap::new();
    if config.load_all_keyspaces_on_start {
        info!("loading all keyspaces on start");
        match pd_client.get_all_keyspaces(None, None) {
            Ok(all_keyspaces) => {
                for keyspace in all_keyspaces {
                    map.insert(keyspace.get_id(), Arc::new(keyspace.get_name().to_string()));
                }
            }
            Err(err) => {
                warn!("failed to preload keyspaces"; "err" => ?err);
            }
        }
    }

    let keyspace_manager = Arc::new(KeyspaceManager::new(pd_client.clone()));
    {
        let mut global_cache = keyspace_manager.global_cache.write().unwrap();
        global_cache.extend(
            map.into_iter()
                .map(|(id, name)| (id, CachedName::new(name))),
        );
    }

    let mut manager = KEYSPACE_MANAGER.write().unwrap();
    *manager = Some(keyspace_manager);
}

/// Forget a keyspace name when its last local Region disappears.
/// Shared validity flags also invalidate entries on other threads.
pub fn invalidate_keyspace_name(keyspace_id: u32) {
    if let Some(manager) = KEYSPACE_MANAGER.read().unwrap().as_ref() {
        manager.invalidate_name(keyspace_id);
    }
}

/// Refresh a keyspace name after local peer arrival or a complete-keyspace
/// split. Fetching uses the existing asynchronous cache-miss path with one PD
/// request in flight. If another fetch is running, the next lookup retries the
/// miss.
pub fn refresh_keyspace_name(keyspace_id: u32) {
    if let Some(manager) = KEYSPACE_MANAGER.read().unwrap().as_ref() {
        manager.refresh_name(keyspace_id);
    }
}

/// Convert keyspace id to keyspace name.
/// This is the main public interface for looking up keyspace names.
///
/// - Returns `Some(Arc<String>)` if the keyspace name is in the cache.
/// - Returns `None` if the keyspace name is not in the cache. In this case, the
///   keyspace name will be fetched from PD asynchronously in the background
///   thread and then added to the cache.
/// - Returns `None` if the keyspace manager has not been initialized.
pub fn to_keyspace_name(keyspace_id: u32) -> Option<Arc<String>> {
    let manager_guard = KEYSPACE_MANAGER.read().unwrap();
    let manager = manager_guard.as_ref()?;
    manager.get_keyspace_name(keyspace_id)
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, atomic::AtomicU32};

    use kvproto::keyspacepb::KeyspaceMeta;
    use security::{GetSecurityManager, SecurityManager};

    use super::*;
    use crate::Result;

    // Used to ensure test isolation.
    lazy_static! {
        static ref TEST_LOCK: Mutex<()> = Mutex::new(());
    }

    /// Reset all global state to ensure test isolation. This is necessary
    /// because:
    /// 1. The module uses global variables (KEYSPACE_MANAGER, etc.)
    /// 2. Tests run in parallel by default, which can cause state interference
    /// 3. Each test needs a clean state to avoid side effects from other tests
    fn reset_global_state_for_test_isolation() {
        // Clear manager
        let mut manager = KEYSPACE_MANAGER.write().unwrap();
        if let Some(m) = &*manager {
            m.global_cache.write().unwrap().clear();
            m.pd_fetch_in_progress.store(false, Ordering::SeqCst);
        }
        *manager = None;
        LOCAL_KEYSPACE_CACHE.with(|cache| {
            cache.borrow_mut().clear();
        });
    }

    struct MockPdClient {
        keyspaces: Vec<KeyspaceMeta>,
        call_count: AtomicU32,
        first_call_empty: bool,
        sleep_on_call: bool,
    }

    impl MockPdClient {
        fn new(keyspaces: Vec<KeyspaceMeta>, first_call_empty: bool, sleep_on_call: bool) -> Self {
            let mut sorted_keyspaces = keyspaces;
            sorted_keyspaces.sort_by_key(|k| k.get_id());
            Self {
                keyspaces: sorted_keyspaces,
                call_count: AtomicU32::new(0),
                first_call_empty,
                sleep_on_call,
            }
        }

        fn get_call_count(&self) -> u32 {
            self.call_count.load(Ordering::SeqCst)
        }
    }

    impl GetSecurityManager for MockPdClient {
        fn get_security_mgr(&self) -> Arc<SecurityManager> {
            Arc::new(SecurityManager::default())
        }
    }

    impl PdClient for MockPdClient {
        fn get_all_keyspaces(
            &self,
            start_id: Option<u32>,
            limit: Option<u32>,
        ) -> Result<Vec<KeyspaceMeta>> {
            self.call_count.fetch_add(1, Ordering::SeqCst);

            // First call returns empty result
            if self.first_call_empty && self.get_call_count() == 1 {
                return Ok(vec![]);
            }

            if self.sleep_on_call {
                std::thread::sleep(std::time::Duration::from_millis(200));
            }

            let start = start_id.unwrap_or(0);
            let limit = limit.unwrap_or(u32::MAX) as usize;

            // Find the first keyspace with ID >= start_id
            let result: Vec<_> = self
                .keyspaces
                .iter()
                .filter(|k| k.get_id() >= start)
                .take(limit)
                .cloned()
                .collect();

            Ok(result)
        }

        fn load_keyspace_by_id(&self, keyspace_id: u32) -> Result<KeyspaceMeta> {
            self.call_count.fetch_add(1, Ordering::SeqCst);

            if self.sleep_on_call {
                std::thread::sleep(std::time::Duration::from_millis(200));
            }

            self.keyspaces
                .iter()
                .find(|k| k.get_id() == keyspace_id)
                .cloned()
                .ok_or(crate::Error::KeyspaceNotFound(keyspace_id))
        }
    }

    fn create_test_keyspace(id: u32, name: &str) -> KeyspaceMeta {
        let mut meta = KeyspaceMeta::default();
        meta.set_id(id);
        meta.set_name(name.to_string());
        meta
    }

    #[test]
    fn test_keyspace_manager_initialization() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();

        let keyspaces = vec![
            create_test_keyspace(1, "test1"),
            create_test_keyspace(2, "test2"),
        ];
        let mock_client = Arc::new(MockPdClient::new(keyspaces, false, false));

        let config = crate::Config {
            load_all_keyspaces_on_start: true,
            ..Default::default()
        };
        init_keyspace_manager(mock_client.clone(), &config);

        // Test to_keyspace_name
        assert_eq!(*to_keyspace_name(1).unwrap(), "test1");
        assert_eq!(*to_keyspace_name(2).unwrap(), "test2");

        // Verify only one call to PD was made during eager loading.
        assert_eq!(mock_client.get_call_count(), 1);
    }

    #[test]
    fn test_keyspace_manager_initialization_disable_load_all_keyspaces_on_start() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();

        let keyspaces = vec![
            create_test_keyspace(1, "test1"),
            create_test_keyspace(2, "test2"),
        ];
        let mock_client = Arc::new(MockPdClient::new(keyspaces, false, false));

        // Default config disables load_all_keyspaces_on_start
        let config = crate::Config::default();
        init_keyspace_manager(mock_client.clone(), &config);

        // Test to_keyspace_name
        assert_eq!(to_keyspace_name(1), None);
        assert_eq!(to_keyspace_name(2), None);

        // Verify no PD call was made when eager loading is disabled.
        assert_eq!(mock_client.get_call_count(), 0);
    }

    #[test]
    fn test_keyspace_cache() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();

        let keyspaces = vec![
            create_test_keyspace(1, "test1"),
            create_test_keyspace(2, "test2"),
        ];
        let mock_client = Arc::new(MockPdClient::new(keyspaces, false, false));

        let config = crate::Config {
            load_all_keyspaces_on_start: true,
            ..Default::default()
        };
        init_keyspace_manager(mock_client.clone(), &config);

        // First call should hit cache
        assert_eq!(*to_keyspace_name(1).unwrap(), "test1");
        assert_eq!(*to_keyspace_name(1).unwrap(), "test1");
    }

    #[test]
    fn test_unknown_keyspace() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();

        let keyspaces = vec![
            create_test_keyspace(1, "test1"),
            create_test_keyspace(3, "test3"),
        ];
        let mock_client = Arc::new(MockPdClient::new(keyspaces, false, false));

        let config = crate::Config {
            load_all_keyspaces_on_start: true,
            ..Default::default()
        };
        init_keyspace_manager(mock_client.clone(), &config);

        // Test unknown keyspace
        assert_eq!(to_keyspace_name(2), None);
        // Wait for background fetch task to complete
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(to_keyspace_name(2), None);
        assert_eq!(to_keyspace_name(4), None);
        // Wait for background fetch task to complete
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(to_keyspace_name(4), None);
    }

    #[test]
    fn test_keyspace_lookup_with_delay() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();

        let keyspaces = vec![
            create_test_keyspace(1, "test1"),
            create_test_keyspace(2, "test2"),
        ];
        let mock_client = Arc::new(MockPdClient::new(keyspaces, true, false));

        let config = crate::Config {
            load_all_keyspaces_on_start: true,
            ..Default::default()
        };
        init_keyspace_manager(mock_client.clone(), &config);

        // First lookup should return None
        assert_eq!(to_keyspace_name(1), None);

        // Wait a bit for background task to complete
        std::thread::sleep(std::time::Duration::from_millis(200));

        // Second lookup should return the actual name
        assert_eq!(*to_keyspace_name(1).unwrap(), "test1");

        // Verify that PD was called twice: first for preload, then for fetch
        // specific keyspace.
        assert_eq!(mock_client.get_call_count(), 2);
    }

    #[test]
    fn test_pd_fetch_in_progress() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();

        let keyspaces = vec![
            create_test_keyspace(1, "test1"),
            create_test_keyspace(2, "test2"),
        ];
        let mock_client = Arc::new(MockPdClient::new(keyspaces, false, true));

        let config = crate::Config {
            load_all_keyspaces_on_start: true,
            ..Default::default()
        };
        init_keyspace_manager(mock_client.clone(), &config);

        // Spawn multiple threads to request the same unknown keyspace
        let handles: Vec<_> = (0..10)
            .map(|_| std::thread::spawn(move || to_keyspace_name(999)))
            .collect();

        // Wait for all threads to complete
        for handle in handles {
            assert_eq!(handle.join().unwrap(), None);
        }

        std::thread::sleep(std::time::Duration::from_millis(200));

        // Verify that PD was called only twice: first for preload, then for
        // fetch specific keyspace.
        assert_eq!(mock_client.get_call_count(), 2);
    }

    #[test]
    fn test_invalidation_reaches_every_thread_cache() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();
        let manager = Arc::new(KeyspaceManager::new(Arc::new(MockPdClient::new(
            vec![],
            false,
            false,
        ))));
        manager
            .global_cache
            .write()
            .unwrap()
            .insert(42, CachedName::new(Arc::new("old".to_owned())));
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let manager = manager.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    assert_eq!(*manager.get_keyspace_name(42).unwrap(), "old");
                    barrier.wait();
                    barrier.wait();
                    assert_eq!(*manager.get_keyspace_name(42).unwrap(), "new");
                })
            })
            .collect();
        barrier.wait();
        manager.invalidate_name(42);
        assert!(manager.global_cache.read().unwrap().is_empty());
        manager
            .global_cache
            .write()
            .unwrap()
            .insert(42, CachedName::new(Arc::new("new".to_owned())));
        barrier.wait();
        for worker in workers {
            worker.join().unwrap();
        }
    }

    #[test]
    fn test_invalidation_after_repeated_cache_fill() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();
        let manager = Arc::new(KeyspaceManager::new(Arc::new(MockPdClient::new(
            vec![],
            false,
            false,
        ))));
        manager.cache_name(42, "old".to_owned());
        assert_eq!(*manager.get_keyspace_name(42).unwrap(), "old");

        // Concurrent misses can produce successive fetches of the same name.
        // The thread-local entry still holds the first fetch's validity flag.
        manager.cache_name(42, "old".to_owned());
        manager.invalidate_name(42);
        manager.cache_name(42, "new".to_owned());
        assert_eq!(*manager.get_keyspace_name(42).unwrap(), "new");
    }

    #[test]
    fn test_invalidation_preserves_unrelated_names() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();
        let client = Arc::new(MockPdClient::new(vec![], false, false));
        let manager = Arc::new(KeyspaceManager::new(client.clone()));
        manager
            .global_cache
            .write()
            .unwrap()
            .insert(42, CachedName::new(Arc::new("old".to_owned())));
        manager
            .global_cache
            .write()
            .unwrap()
            .insert(43, CachedName::new(Arc::new("unchanged".to_owned())));
        assert_eq!(*manager.get_keyspace_name(42).unwrap(), "old");
        assert_eq!(*manager.get_keyspace_name(43).unwrap(), "unchanged");
        manager.invalidate_name(42);
        assert_eq!(*manager.get_keyspace_name(43).unwrap(), "unchanged");
        assert_eq!(client.get_call_count(), 0);
        LOCAL_KEYSPACE_CACHE.with(|cache| {
            assert!(
                !cache
                    .borrow()
                    .get(&42)
                    .unwrap()
                    .valid
                    .load(Ordering::Acquire)
            );
        });
    }

    #[test]
    fn test_refresh_replaces_cached_name_from_pd() {
        let _lock = TEST_LOCK.lock().unwrap();
        reset_global_state_for_test_isolation();
        let client = Arc::new(MockPdClient::new(
            vec![create_test_keyspace(42, "new")],
            false,
            false,
        ));
        let manager = Arc::new(KeyspaceManager::new(client.clone()));
        manager
            .global_cache
            .write()
            .unwrap()
            .insert(42, CachedName::new(Arc::new("old".to_owned())));
        assert_eq!(*manager.get_keyspace_name(42).unwrap(), "old");
        manager.refresh_name(42);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while manager.pd_fetch_in_progress.load(Ordering::Acquire) {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert_eq!(*manager.get_keyspace_name(42).unwrap(), "new");
        assert_eq!(client.get_call_count(), 1);
    }
}
