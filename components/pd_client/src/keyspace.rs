// Copyright 2026 PingCAP, Inc.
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
    static LOCAL_KEYSPACE_CACHE: RefCell<HashMap<u32, Arc<String>>> = RefCell::new(HashMap::new());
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
    global_cache: RwLock<HashMap<u32, Arc<String>>>,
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

    fn get_keyspace_name(self: &Arc<Self>, keyspace_id: u32) -> Option<Arc<String>> {
        // First try thread local cache
        if let Some(name) =
            LOCAL_KEYSPACE_CACHE.with(|cache| cache.borrow().get(&keyspace_id).cloned())
        {
            return Some(name);
        }

        // Check global cache
        if let Some(name) = self.global_cache.read().unwrap().get(&keyspace_id).cloned() {
            // Update thread local cache
            LOCAL_KEYSPACE_CACHE.with(|cache| {
                let mut cache = cache.borrow_mut();
                cache.insert(keyspace_id, name.clone());
            });
            return Some(name);
        }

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
                    manager
                        .global_cache
                        .write()
                        .unwrap()
                        .insert(keyspace_id, Arc::new(name));
                } else {
                    // Keyspace name by id not found. This can happen in two cases:
                    // 1. Deleted keyspace: Currently, merging the region metadata of a deleted
                    //    keyspace with regions from other keyspaces is not supported, so the region
                    //    metadata will persist and will query keyspace id during PD heartbeat.
                    // 2. Maximum range region: The region with the maximum range has a range of
                    //    [last_valid_keyspace_id + 1, infinity). This region will also fail to find
                    //    a keyspace id.
                    // Note: The minimum range region (start key is empty) does not have
                    // this problem because its keyspace is EMPTY_KEY (keyspace is none), so
                    // it will not call the keyspace name lookup request.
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
        global_cache.extend(map);
    }

    let mut manager = KEYSPACE_MANAGER.write().unwrap();
    *manager = Some(keyspace_manager);
}

/// Convert keyspace id to keyspace name.
/// This is the main public interface for looking up keyspace names.
///
/// - Returns `Some(Arc<String>)` if the keyspace name is in the cache.
/// - Returns `None` if the keyspace name is not in the cache. In this case, the
///   keyspace name will be fetched from PD asynchronously in the background
///   thread and then added to the cache.
pub fn to_keyspace_name(keyspace_id: u32) -> Option<Arc<String>> {
    let manager_guard = KEYSPACE_MANAGER.read().unwrap();
    let manager = manager_guard.as_ref().unwrap();
    manager.get_keyspace_name(keyspace_id)
}

#[cfg(feature = "api-v3-only")]
#[derive(Default)]
struct NamespaceCacheState {
    identities: HashMap<u32, u32>,
    last_watch_attempt: Option<std::time::Instant>,
    watching: bool,
}

/// Per-store V3 namespace cache, populated by PD's identity metadata watch.
#[cfg(feature = "api-v3-only")]
pub struct KeyspaceNamespaceCache {
    pd_client: Arc<dyn PdClient>,
    state: std::sync::Mutex<NamespaceCacheState>,
}

#[cfg(feature = "api-v3-only")]
impl KeyspaceNamespaceCache {
    /// Construct an empty cache; the first lookup starts the watch.
    pub fn new(pd_client: Arc<dyn PdClient>) -> Self {
        Self {
            pd_client,
            state: Default::default(),
        }
    }

    /// Resolve the namespace of a globally allocated V3 physical keyspace ID.
    /// The first miss starts a background watch (initial metadata then
    /// updates). Failed watches restart on a miss, at most once every 30
    /// seconds. Scrapes do not query PD, and unresolved IDs must not be
    /// published as namespace zero.
    pub fn get(self: &Arc<Self>, keyspace_id: u32) -> Option<u32> {
        let manager = self.clone();
        let mut cache = manager.state.lock().unwrap();
        if let Some(namespace) = cache.identities.get(&keyspace_id) {
            return Some(*namespace);
        }
        if cache.watching
            || cache
                .last_watch_attempt
                .is_some_and(|last| last.elapsed().as_secs() < 30)
        {
            return None;
        }
        let pd_client = manager.pd_client.clone();
        cache.watching = true;
        cache.last_watch_attempt = Some(std::time::Instant::now());
        drop(cache);
        std::thread::spawn(move || {
            let update_manager = manager.clone();
            let on_update = Box::new(move |identities: Vec<kvproto::apipb::KeyspaceIdentity>| {
                let mut cache = update_manager.state.lock().unwrap();
                for identity in identities {
                    if identity.get_namespace_id() != 0 && identity.get_keyspace_id() != 0 {
                        cache
                            .identities
                            .insert(identity.get_keyspace_id(), identity.get_namespace_id());
                    }
                }
            });
            if let Err(err) =
                futures::executor::block_on(pd_client.watch_keyspace_identities(on_update))
            {
                warn!("V3 metric identity watch stopped"; "err" => ?err);
            }
            manager.state.lock().unwrap().watching = false;
        });
        None
    }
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
}
