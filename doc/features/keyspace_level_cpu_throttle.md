# Background

The current resource control mechanisms of nextgen tikv are as follows:

- **QuotaLimiter**: Limit the bytes/CPU time for foreground and background tasks
    
- **IoRateLimiter**: Limit the IO (WriteOnly/ReadOnly/All_IO) rate and perform traffic control based on priority (High/Medium/Low)
    
- **WriteRateLimiter**: Limit the write rate to prevent the storage layer from being overloaded
    
- **WorkerLimiter**: Limit the concurrency of worker tasks and support two-level concurrency control at both the global and keyspace levels
    
- **MemoryLimiter**: Limit the memory usage
    
- **FlowController**: Write traffic control at scheduler layer, with dynamic write speed adjustment based on L0 file and memtable counts
    
- **RaftEngine WAL Throttle**: Throttle write operations when WAL compaction lags behind
    

  

For TiDB Cloud Essential, there is a resource control and isolation [solution](https://github.com/tidbcloud/cloud-storage-engine/issues/2054), and an [improvement](https://pingcap.feishu.cn/wiki/KeeJw61fKiJS9LkAYedcH1FTnJh) design. Current capabilities are:

- Isolate heavy and light read requests in the read pool.
    
- High-load regions or keyspaces don't consume more than half the resources of the node.
    
- When the water level remains high, all cop requests of the detected top keyspace will be offloaded to remote execution.
    

However, this resource control machanism remains coarse-grained and cannot completely isolate the impacts among multiple keyspaces.

  

When a hot region receives multiple read requests, or when heavy queries execute, these read operations can consume most CPU resources, potentially overloading the TiKV node.

We have collected some real-world cases from our customers related to resource control. Plaid, Gusto, CTW, and HangZhou Bank have all encountered cases where Resource Control fails to effectively limit resource usage, resulting in certain TiKV nodes being overloaded and subsequently affecting the performance of the entire cluster ([Preventing TiKV Single-Node Overload with Resource Control](https://pingcap.feishu.cn/wiki/DvTgwShWbipVLoke64ScTZF3nLd)).

  

Overall, current mechanisms have critical limitations:

1. **Node Overloaded Risk**: The tikv node may be overloaded
    
2. **Resource Monopolization**: A single keyspace may monopolize a tikv node's resources
    
3. **Lack of CPU-based Resource Control**:
    
    1. **No CPU Usage Monitoring**: No periodic monitoring of actual CPU usage for resource control
        
    2. **No CPU-Based Throttling**: No mechanism to throttle based on real CPU usage at keyspace or request level
        
    3. **No Keyspace-Level CPU Isolation**: Unlike remote coprocessor (which uses WorkerLimiter), local read operations lack keyspace-level CPU protection
        
4. **Quota Proportionality Violation**: When tikv node runs under high-load (eg. 70%), actual resource allocation diverges from configured quotas.
    

# Design Goals

1. **Prevent** **TiKV** **Node Overload**: Protect TiKV node from being overloaded by read requests
    
2. **CPU-based Resource Control**:
    
    1. **CPU Usage Monitoring**: Periodically measure real CPU usage (both global and per-keyspace)
        
    2. **CPU-Based Throttling**: Throttle read requests when:
        
        1. **Global threshold**: Total TiKV CPU usage is high (e.g., > 80%)
            
        2. **Keyspace** **threshold**: Single keyspace's CPU usage reaches a high level (eg. 60-70%) of total CPU resources
            
    3. **Keyspace-Level CPU Isolation**: Prevent cross-keyspace impacts
        
3. **Fairness**: When node runs on high pressure, allocate resources proportionally to keyspace configured quotas
    
4. **Low Overhead**: Minimal performance impact on normal operations
    

  

# Architecture Overview

```Plain
┌─────────────────────────────────────────────────────────────┐
│                               Read Operations (Unified Read Pool)                                    │
├─────────────────────────────────────────────────────────────┤
│                                                                                      │
│  ┌──────────────┐  ┌───────────────┐  ┌──────────────┐     
│  │      Coprocessor      │  │          Get            │  │     Batch-Get         │
│  │        Requests       │  │         Requests        │  │      Requests         │
│  └──────┬───────┘  └──────┬────────┘  └──────┬───────┘     
│              │                           │                            │              │
│              └────────────────┴─────────────────┘              │
│                                          ↓                                  
│         ┌──────────────────────────────────────┐             │
│         │            Token Bucket Check (PROACTIVE)                     │             │
│         │            - Acquire tokens from global bucket                │             │
│         │            - Acquire tokens from keyspace bucket              │           │
│         │            - Wait if tokens unavailable                       │             │
│         └──────────────────────────────────────┘             │
│                                       ↓                                  
│      ┌──────────────────────────────────────┐                │
│      │          CPU Usage Monitor (Periodic)                         │                │
│      │          - Global TiKV CPU usage                              │                │
│      │          - Per-keyspace CPU usage                             │                │
│      │          - Adjusts token refill rates                         │                │
│      └──────────────────────────────────────┘                │
│                                       ↓                                  
│      ┌──────────────────────────────────────┐                
│      │          Fair Allocation & Adaptive Rate                      │
│      │          - Proportional allocation by quota                   │
│      │          - Global CPU high? → Reduce global refill rate      │                
│      │          - Keyspace CPU high? → Reduce keyspace refill rate  │          
│      └──────────────────────────────────────┘                
│                                       ↓                                  
│                               Unified Read Pool                          
│                                                               
└─────────────────────────────────────────────────────────────┘
```

  

## Key Component 1: Cpu Usage Monitor

Periodically monitors real CPU usage of the node and each keyspace.

The existing `resource_control` infrastructure provides CPU time tracking with sliding windows. Here's how to measure CPU usage for a specific keyspace:

- **Sliding Window Mechanism**:
    
    - `InstantUsages` maintains a `VecDeque<InstantUsage>` with timestamps
        
    - Each `InstantUsage` contains: `(instant: Instant, usage: ResourceValue)`
        
    - Old entries outside the window are automatically evicted
        
- **Data Source**:
    
    - CPU time has been already collected via `ResourceCollector` from thread statistics
        
    - Threads need to be tagged with keyspace_id via resource metering
        
    - Aggregate CPU time per keyspace
        

  

**Structure**:

```Rust
pub struct CpuUsageMonitor {
    // Current CPU usage statistics
    global_cpu_usage: Arc<AtomicF64>,  // Total TiKV CPU usage (0.0-1.0)
    keyspace_cpu_usage: Arc<DashMap<u32, AtomicF64>>,  // Per-keyspace CPU usage ratio
    // Configuration
    config: Arc<CpuMonitorConfig>,

    // Measurement state
    last_measurement: Arc<Mutex<Instant>>,
    measurement_interval: Duration,
}

pub struct CpuMonitorConfig {
    // Global CPU usage threshold (0.0-1.0)
    // Throttle when total TiKV CPU > this threshold
    pub global_cpu_threshold: f64,  // e.g., 0.8 (80%)
    // Per-keyspace CPU usage threshold (0.0-1.0)
    // Throttle when single keyspace CPU > this threshold of total CPU
    pub keyspace_cpu_threshold: f64,  // e.g., 0.6 or 0.7 (60-70% of total)
    // Measurement interval (how often to check CPU usage)
    pub measurement_interval: Duration,  // e.g., 1s or 2s
    // CPU measurement window (sliding window for averaging)
    pub measurement_window: Duration,  // e.g., 5s
}
```

**Key Methods**:

```Rust
impl CpuUsageMonitor {
    /// Periodically measure CPU usage (called by background task)
    pub async fn measure_cpu_usage(&self) {
        loop {
            tokio::time::sleep(self.measurement_interval).await;

            // Measure global TiKV CPU usage
            let global_cpu = self.measure_global_cpu_usage().await;
            self.global_cpu_usage.store(global_cpu, Ordering::Relaxed);

            // Measure per-keyspace CPU usage
            let keyspace_cpus = self.measure_keyspace_cpu_usage().await;
            for (keyspace_id, cpu_ratio) in keyspace_cpus {
                self.keyspace_cpu_usage
                    .entry(keyspace_id)
                    .or_insert_with(|| AtomicF64::new(0.0))
                    .store(cpu_ratio, Ordering::Relaxed);
            }
        }
    }

    /// Check if throttling is needed based on current CPU usage
    pub fn should_throttle(&self, keyspace_id: u32) -> ThrottleDecision {
        let global_cpu = self.global_cpu_usage.load(Ordering::Relaxed);
        let keyspace_cpu = self.keyspace_cpu_usage
            .get(&keyspace_id)
            .map(|v| v.load(Ordering::Relaxed))
            .unwrap_or(0.0);

        // Check global threshold
        if global_cpu > self.config.global_cpu_threshold {
            return ThrottleDecision::Throttle {
                reason: ThrottleReason::GlobalCpuHigh(global_cpu),
                severity: self.calculate_severity(global_cpu, self.config.global_cpu_threshold),
            };
        }

        // Check keyspace threshold (percentage of total CPU)
        if keyspace_cpu > self.config.keyspace_cpu_threshold {
            return ThrottleDecision::Throttle {
                reason: ThrottleReason::KeyspaceCpuHigh(keyspace_cpu),
                severity: self.calculate_severity(keyspace_cpu, self.config.keyspace_cpu_threshold),
            };
        }

        ThrottleDecision::Allow
    }
    
    /// Get CPU time consumed by a keyspace in the past time window
    pub fn get_keyspace_cpu_time(
        &self,
        keyspace_id: u32,
        window_size: Duration,
    ) -> f64 {
        // Get usage from resource control hub
        let usage = self.resource_controller
            .event_hub
            .get_keyspace_usage(
                ResourceType::Cpu { cpu_type: CpuType::UnifiedReadPool },
                keyspace_id,
            );
        
        match usage {
            Some(usages) => {
                // The InstantUsages structure maintains a sliding window
                // cpu_time() calculates the difference between oldest and latest
                // usage in the window, which gives total CPU time consumed
                usages.usages.cpu_time()  // Returns CPU time in seconds (f64)
            }
            None => 0.0
        }
    }
    
    /// Get CPU usage ratio (0.0-1.0) for a keyspace in past time window
    pub fn get_keyspace_cpu_ratio(
        &self,
        keyspace_id: u32,
        window_size: Duration,
    ) -> f64 {
        let cpu_time_consumed = self.get_keyspace_cpu_time(keyspace_id, window_size);
        
        // Calculate maximum possible CPU time in the window
        let cpu_cores = SysQuota::cpu_cores_quota();
        let max_cpu_time = cpu_cores * window_size.as_secs_f64();
        
        // Return ratio (0.0-1.0)
        (cpu_time_consumed / max_cpu_time).min(1.0)
    }
    
    /// Get CPU time consumed by a keyspace in past N seconds
    pub fn get_keyspace_cpu_time_past_seconds(
        &self,
        keyspace_id: u32,
        seconds: u64,
    ) -> f64 {
        self.get_keyspace_cpu_time(keyspace_id, Duration::from_secs(seconds))
    }
}
```

  

## **Key Component 2:** **Keyspace** **Quota Manager (Quota Management)**

Manages CPU quotas for each keyspace with support for both static configuration and dynamic runtime updates.

**Purpose**:

- Provides centralized quota management for all keyspaces
    
- Supports static configuration (file-based) and dynamic updates (PD/API)
    
- Enables runtime quota adjustment without TiKV restart
    
- Maintains quota persistence via PD
    

**Structure**:

```Rust
pub struct KeyspaceQuotaManager {
    // Keyspace ID -> CPU quota mapping
    keyspace_quotas: Arc<DashMap<u32, KeyspaceCpuQuota>>,

    // Default quota for new/unconfigured keyspaces
    default_quota: KeyspaceCpuQuota,

    // PD client for persistent storage
    pd_client: Arc<dyn PdClient>,

    // Notify throttler when quotas change
    throttler_notifier: Arc<Mutex<Option<Arc<KeyspaceCpuThrottler>>>>,
}

pub struct KeyspaceCpuQuota {
    pub keyspace_id: u32,

    // CPU quota as ratio of total node CPU (0.0-1.0)
    // e.g., 0.25 = 25% of total CPU = 2 cores on 8-core node
    pub cpu_quota_ratio: f64,

    // Minimum guaranteed CPU (0.0-1.0)
    // Even under contention, keyspace gets at least this much
    pub min_cpu_ratio: f64,  // e.g., 0.05 = 5% minimum

    // Maximum CPU cap (0.0-1.0)
    // Keyspace never exceeds this limit
    pub max_cpu_ratio: f64,  // e.g., 0.5 = 50% maximum

    // Priority for scheduling (higher = more priority)
    // Used to break ties when multiple keyspaces need resources
    pub priority: i32,  // e.g., 0 (normal), 1 (high), -1 (low)

    // Timestamp when quota was last updated
    pub updated_at: Instant,
}

#[derive(Clone, Debug)]
pub enum QuotaSource {
    Default,           // Using default quota
    Configuration,     // Loaded from configuration file
    PdDynamic,        // Loaded from PD dynamically
}
```

**Key Methods**:

```Rust
impl KeyspaceQuotaManager {
    /// Create a new quota manager with default configuration
    pub fn new(
        default_quota: KeyspaceCpuQuota,
        pd_client: Arc<dyn PdClient>,
    ) -> Self {
        KeyspaceQuotaManager {
            keyspace_quotas: Arc::new(DashMap::new()),
            default_quota,
            pd_client,
            throttler_notifier: Arc::new(Mutex::new(None)),
        }
    }

    /// Get CPU quota for a keyspace
    /// Returns configured quota, or default if not configured
    pub fn get_quota(&self, keyspace_id: u32) -> KeyspaceCpuQuota {
        self.keyspace_quotas
            .get(&keyspace_id)
            .map(|entry| entry.value().clone())
            .unwrap_or_else(|| {
                let mut quota = self.default_quota.clone();
                quota.keyspace_id = keyspace_id;
                quota
            })
    }

    /// Update quota for a keyspace at runtime
    /// - Persists to PD
    /// - Notifies CPU throttler to adjust token bucket
    pub async fn update_quota(
        &self,
        keyspace_id: u32,
        new_quota: KeyspaceCpuQuota,
    ) -> Result<()> {
        // Validate quota
        if new_quota.cpu_quota_ratio < 0.0 || new_quota.cpu_quota_ratio > 1.0 {
            return Err(box_err!("Invalid CPU quota ratio"));
        }
        if new_quota.min_cpu_ratio > new_quota.cpu_quota_ratio {
            return Err(box_err!("Min quota exceeds CPU quota"));
        }
        if new_quota.max_cpu_ratio < new_quota.cpu_quota_ratio {
            return Err(box_err!("Max quota less than CPU quota"));
        }

        let mut updated_quota = new_quota;
        updated_quota.updated_at = Instant::now();

        // 1. Persist to PD
        self.pd_client
            .put_keyspace_cpu_quota(keyspace_id, &updated_quota)
            .await?;

        // 2. Update local cache
        self.keyspace_quotas.insert(keyspace_id, updated_quota.clone());

        // 3. Notify CPU throttler to update token bucket
        if let Some(throttler) = self.throttler_notifier.lock().unwrap().as_ref() {
            throttler.update_keyspace_quota(keyspace_id, updated_quota.cpu_quota_ratio);
        }

        info!("Updated keyspace CPU quota";
            "keyspace_id" => keyspace_id,
            "cpu_quota_ratio" => updated_quota.cpu_quota_ratio,
            "min_cpu_ratio" => updated_quota.min_cpu_ratio,
            "max_cpu_ratio" => updated_quota.max_cpu_ratio,
            "priority" => updated_quota.priority
        );

        Ok(())
    }

    /// Load quotas from configuration file (on startup)
    pub fn load_quotas_from_config(&self, config: &Config) -> Result<()> {
        for quota_config in &config.static_keyspace_quotas {
            let quota = quota_config.to_quota();
            self.keyspace_quotas.insert(quota.keyspace_id, quota);
        }
        Ok(())
    }

    /// Load quotas from PD (on startup or periodic sync)
    pub async fn load_quotas_from_pd(&self) -> Result<()> {
        let quotas = self.pd_client.get_all_keyspace_cpu_quotas().await?;

        for (keyspace_id, quota) in quotas {
            // PD quotas override configuration file quotas
            self.keyspace_quotas.insert(keyspace_id, quota);
        }

        info!("Loaded keyspace quotas from PD";
            "count" => self.keyspace_quotas.len()
        );

        Ok(())
    }

    /// Periodically sync quotas from PD
    pub async fn sync_quotas_loop(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;

            if let Err(e) = self.load_quotas_from_pd().await {
                warn!("Failed to sync keyspace quotas from PD"; "error" => ?e);
            }
        }
    }

    /// Get all active keyspaces and their quotas
    pub fn list_all_quotas(&self) -> Vec<(u32, KeyspaceCpuQuota)> {
        self.keyspace_quotas
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    /// Register CPU throttler for quota change notifications
    pub fn register_throttler(&self, throttler: Arc<KeyspaceCpuThrottler>) {
        *self.throttler_notifier.lock().unwrap() = Some(throttler);
    }

    /// Calculate fair share quota based on total available CPU
    /// Used when keyspace has not been explicitly assigned a quota
    pub fn calculate_fair_share_quota(&self) -> f64 {
        let active_keyspaces = self.keyspace_quotas.len();
        if active_keyspaces == 0 {
            return self.default_quota.cpu_quota_ratio;
        }
        1.0 / active_keyspaces as f64
    }
}
```

**Initialization Flow**:

```Rust
pub fn initialize_quota_manager(config: &Config, pd_client: Arc<dyn PdClient>)
    -> Arc<KeyspaceQuotaManager>
{
    // Create quota manager with default quota
    let manager = Arc::new(KeyspaceQuotaManager::new(
        config.default_keyspace_quota.clone(),
        pd_client,
    ));

    // Load static quotas from configuration file
    if let Err(e) = manager.load_quotas_from_config(config) {
        error!("Failed to load quotas from config"; "error" => ?e);
    }

    // Load dynamic quotas from PD (async)
    let manager_clone = manager.clone();
    tokio::spawn(async move {
        // Load initial quotas from PD
        if let Err(e) = manager_clone.load_quotas_from_pd().await {
            warn!("Failed to load quotas from PD"; "error" => ?e);
        }

        // Start periodic sync with PD
        manager_clone.sync_quotas_loop().await;
    });

    manager
}
```

## Key Component 3: Proportional Fair Allocation Algorithm

**Principle**: When node reaches high utilization, distribute remaining capacity proportionally to keyspace quotas.

**Algorithm**:

```Plain
When Node CPU Utilization > 70%:
  available_cpu = total_node_cpu - current_usage

  For each keyspace:
    if keyspace_usage < keyspace_quota:
      # Keyspace has unused quota
      active_keyspaces_quota = sum(keyspace_quotas for keyspaces within quota)
      fair_share = available_cpu * (keyspace_quota / active_keyspaces_quota)
      keyspace_can_use = min(keyspace_quota - keyspace_usage, fair_share)
    else:
      # Keyspace exceeded quota
      keyspace_can_use = 0  # Hard throttle
```

**Example**:

```Plain
Node: 8 cores total, currently 6.0 cores used (75%), 2.0 cores available

Keyspace quotas:   A=4 cores (50%), B=2 cores (25%), C=2 cores (25%)
Current usage:     A=2.5,          B=1.5,          C=2.0
Remaining quota:   A=1.5,          B=0.5,          C=0.0 (at limit)

Scenario: Three keyspaces have pending workload
  - A has requests needing 1.5 cores
  - B has requests needing 1.0 cores
  - C has requests needing 0.5 cores
  Total demand: 3.0 cores, but only 2.0 available at node level

Without proportional fair scheduling (FCFS):
  A=1.5, B=0.5, C=0 → unfair to B/C

With proportional fair scheduling:
  Step 1: Check each keyspace's remaining quota
    A can take up to 1.5 (has quota)
    B can take up to 0.5 (has quota)
    C can take 0.0 (already at quota limit)

  Step 2: Distribute 2.0 available cores by quota ratio among eligible keyspaces
    Eligible: A (quota 4) + B (quota 2) = 6 cores total eligible quota
    A gets: 2.0 * (4/6) = 1.33 → capped at 1.33
    B gets: 2.0 * (2/6) = 0.67 → capped at 0.5 (remaining quota)
    C gets: 0 (already at quota limit)

Final allocation:
  A: 2.5 + 1.33 = 3.83 cores ✓
  B: 1.5 + 0.5  = 2.0 cores (reaches quota limit) ✓
  C: 2.0 cores (already at limit, no more allocation) ✓

Result: Resources allocated proportionally (4:2 ratio), respecting individual quotas
```

## Key Component 4: Keyspace Cpu Throttler (Token Bucket-Based)

Throttles requests using token bucket algorithm for proactive CPU control.

**Token Bucket Advantages**:

- **Proactive**: Tokens checked BEFORE request execution based on estimated cpu consumption
    
- **Burst Handling**: Allows short bursts while limiting average rate
    
- **Smooth Throttling**: Natural rate limiting without sudden stops
    
- **Adaptive**: CPU monitoring adjusts refill rates dynamically
    
- **Low Overhead**: Token check is fast (atomic operations)
    

**How Token Bucket Works with CPU Monitoring?**

1. **Token Bucket (Proactive)**: Controls rate BEFORE requests run
    
2. **CPU Monitoring (Adaptive)**: Adjusts token refill rates based on actual CPU usage
    

  

Token Bucket Parameters:

- **Refill Rate**: How fast tokens are added (CPU microseconds per second)
    
- **Refill Interval**: How often tokens are added (e.g., every 100ms)
    
- **Bucket Capacity**: Maximum tokens that can accumulate
    

  

This component provides:

- **Proactive protection**: Tokens prevent overload before it happens
    
- **Adaptive control**: CPU monitoring adjusts rates based on actual usage
    
- **Best of both worlds**: Fast token checks + accurate CPU-based adjustments
    

  

**Structure**:

```Rust
pub struct KeyspaceCpuThrottler {
    cpu_monitor: Arc<CpuUsageMonitor>,

    // Global token bucket: limits total CPU consumption rate
    global_cpu_token_bucket: Arc<tikv_util::time::Limiter>,

    // Per-keyspace token buckets: limits CPU consumption rate per keyspace
    keyspace_token_buckets: Arc<DashMap<u32, Arc<KeyspaceCpuTokenBucket>>>,

    config: Arc<CpuThrottlerConfig>,
}

pub struct KeyspaceCpuTokenBucket {
    // Token bucket for CPU time (tokens = CPU microseconds)
    cpu_token_bucket: tikv_util::time::Limiter,

    keyspace_id: u32,
    // Current refill rate (CPU microseconds per second)
    refill_rate: AtomicU64,
}

pub struct CpuThrottlerConfig {
    // Global CPU token bucket refill rate (CPU microseconds per second)
    // e.g., 8 cores = 8,000,000 CPU-microseconds per second
    pub global_cpu_refill_rate: f64,

    // Per-keyspace base refill rate (as fraction of global)
    pub keyspace_base_refill_ratio: f64,  // e.g., 0.25 (25% of global)
    // Minimum refill rate per keyspace (CPU microseconds per second)
    pub min_keyspace_refill_rate: f64,

    // Token bucket refill interval
    pub refill_interval: Duration,  // e.g., 100ms
    // Estimated CPU time per request (for token consumption)
    pub estimated_cpu_per_request_us: u64,  // e.g., 1000 (1ms)
    // Low pressure threshold (0.0-1.0)
    pub low_pressure_threshold: f64,  // e.g., 0.5 (50% CPU usage)
    // Enable token bursting mechanism (for latency-sensitive OLTP)
    pub enable_token_bursting: bool,

    // Bursting threshold
    pub bursting_threshold: f64,  // e.g., 0.4 (40% CPU)
}
```

**Key Methods**:

```Rust
impl KeyspaceCpuThrottler {
    /// Acquire tokens before request execution (PROACTIVE throttling)
    /// Implements token bursting for zero-wait when system has capacity
    pub async fn acquire_tokens(
        &self,
        keyspace_id: u32,
        estimated_cpu_us: Option<u64>,
    ) -> Result<CpuTokenPermit, ThrottleError> {
        let cpu_us = estimated_cpu_us.unwrap_or(self.config.estimated_cpu_per_request_us);

        // Step 1: Check global CPU usage (from monitor) - fast atomic read
        let global_cpu_ratio = self.cpu_monitor.global_cpu_usage.load(Ordering::Relaxed);
        let keyspace_cpu_ratio = self.cpu_monitor.keyspace_cpu_usage
            .get(&keyspace_id)
            .map(|v| v.load(Ordering::Relaxed))
            .unwrap_or(0.0);

        // Step 2: Try to acquire tokens from global bucket
        let global_wait = self.global_cpu_token_bucket
            .consume_duration(cpu_us as usize);

        // Step 3: Try to acquire tokens from keyspace bucket
        let keyspace_bucket = self.get_or_create_keyspace_bucket(keyspace_id);
        let keyspace_wait = keyspace_bucket.cpu_token_bucket
            .consume_duration(cpu_us as usize);

        // Step 4: Token Bursting Strategy (ZERO-WAIT for OLTP)
        let (final_wait, burst_mode) =
            if global_wait == Duration::ZERO && self.can_burst_tokens(keyspace_id) {
                // CASE 1: Token Bursting (Preferred for OLTP)
                // System has capacity, use global tokens immediately
                (Duration::ZERO, true)
            } else if global_wait == Duration::ZERO && keyspace_wait == Duration::ZERO {
                // CASE 2: Both buckets have tokens (normal operation)
                (Duration::ZERO, false)
            } else if keyspace_cpu_ratio > self.config.keyspace_cpu_threshold {
                // CASE 3: Keyspace using too much CPU (strict throttling)
                let max_wait = global_wait.max(keyspace_wait);
                (max_wait, false)
            } else {
                // CASE 4: Normal operation, need to wait
                let max_wait = global_wait.max(keyspace_wait);
                (max_wait, false)
            };

        // Step 5: Wait only if necessary
        if !final_wait.is_zero() {
            tokio::time::sleep(final_wait).await;
        }

        Ok(CpuTokenPermit {
            keyspace_id,
            tokens_consumed: cpu_us,
            burst_mode,
        })
    }

    /// Check if keyspace can burst tokens from global bucket
    /// For latency-sensitive OLTP: zero-wait when system has capacity
    fn can_burst_tokens(&self, keyspace_id: u32) -> bool {
        if !self.config.enable_token_bursting {
            return false;
        }

        let global_cpu = self.cpu_monitor.global_cpu_usage.load(Ordering::Relaxed);
        let keyspace_cpu = self.cpu_monitor.keyspace_cpu_usage
            .get(&keyspace_id)
            .map(|v| v.load(Ordering::Relaxed))
            .unwrap_or(0.0);

        // Bursting conditions (all must be true):
        // 1. Global CPU is low (system has capacity)
        // 2. Keyspace CPU is not excessive
        global_cpu < self.config.bursting_threshold &&
        keyspace_cpu < self.config.keyspace_cpu_threshold
    }

    /// Update token bucket refill rates based on CPU usage (ADAPTIVE)
    pub fn update_refill_rates(&self, cpu_usage: &KeyspaceCpuUsage) {
        // Update global bucket if global CPU is high
        if cpu_usage.global_cpu_ratio > self.config.global_cpu_threshold {
            let reduction_factor = 1.0 -
                ((cpu_usage.global_cpu_ratio - self.config.global_cpu_threshold) * 0.5);
            let new_rate = self.config.global_cpu_refill_rate * reduction_factor;
            // Update refill rate
            self.global_cpu_token_bucket.update_refill_rate(new_rate);
        }

        // Update per-keyspace buckets
        for (keyspace_id, cpu_ratio) in &cpu_usage.keyspace_cpu_ratios {
            if let Some(bucket) = self.keyspace_token_buckets.get(keyspace_id) {
                if cpu_ratio > self.config.keyspace_cpu_threshold {
                    // Reduce refill rate (throttling)
                    let reduction_factor = 1.0 -
                        ((cpu_ratio - self.config.keyspace_cpu_threshold) * 0.5);
                    let new_rate = self.calculate_new_rate(reduction_factor);
                    bucket.update_refill_rate(new_rate);
                } else if cpu_usage.global_cpu_ratio < self.config.low_pressure_threshold {
                    // System under low pressure: increase keyspace refill rate
                    let increase_factor = 1.0 +
                        ((self.config.low_pressure_threshold - cpu_usage.global_cpu_ratio) * 2.0);
                    let new_rate = self.calculate_increased_rate(increase_factor);
                    bucket.update_refill_rate(new_rate);
                } else {
                    // Normal operation: restore to base rate
                    bucket.restore_base_rate();
                }
            }
        }
    }
}
```

  

# Configuration

```TOML
[resource-control]
# Enable CPU usage-based throttling for read operations
# Applies to: coprocessor, get, batch-get
enable-cpu-throttling = true

[resource-control.cpu-throttling]
# Global CPU usage threshold (0.0-1.0)
# Adjust token refill rates when total TiKV CPU usage exceeds this threshold
global-cpu-threshold = 0.8

# Per-keyspace CPU usage threshold (0.0-1.0)
# Adjust token refill rates when single keyspace CPU usage exceeds this percentage
keyspace-cpu-threshold = 0.65  # 65% of total CPU

# CPU measurement interval (how often to check CPU usage and adjust rates)
measurement-interval = "2s"

# CPU measurement window (sliding window for averaging)
measurement-window = "5s"

# Global CPU token bucket refill rate (CPU microseconds per second)
# Example: 8 cores = 8,000,000 CPU-microseconds per second
global-cpu-refill-rate = 8000000.0

# Per-keyspace base refill rate (as fraction of global)
# Example: 0.25 means each keyspace gets 25% of global rate by default
keyspace-base-refill-ratio = 0.25

# Minimum refill rate per keyspace (CPU microseconds per second)
min-keyspace-refill-rate = 100000.0  # 0.1 core minimum

# Token bucket refill interval
refill-interval = "100ms"

# Estimated CPU time per request (microseconds)
# Used when actual CPU time cannot be estimated
estimated-cpu-per-request-us = 1000  # 1ms default

# Low pressure threshold (0.0-1.0)
# When global CPU < this threshold, system is considered under low pressure
# Used for dynamic refill rate adjustment
low-pressure-threshold = 0.5  # 50% CPU usage

# Bursting threshold (0.0-1.0) - More conservative than low-pressure
# When global CPU < this threshold, allow token bursting for zero-wait
# Lower threshold = more capacity required before bursting (safer)
bursting-threshold = 0.4  # 40% CPU usage (conservative for OLTP)

# Enable token bursting mechanism (for latency-sensitive OLTP)
# When enabled, keyspaces can immediately use global tokens when:
# - Global bucket has tokens available
# - Global CPU < bursting_threshold (system has capacity)
# - Keyspace CPU < threshold (keyspace not excessive)
# Result: Zero-wait for requests, no latency jitter
enable-token-bursting = true

# Enable gradual throttling (start mild, increase if CPU stays high)
enable-gradual-throttling = true

# Hysteresis: Different thresholds for enabling vs. disabling throttling
# Prevents oscillation when CPU usage is near threshold
throttle-enable-threshold = 0.65
throttle-disable-threshold = 0.55
```

# Metrics

```Rust
// Global TiKV CPU usage (0.0-1.0)
TIKV_COPROCESSOR_CPU_USAGE.set(global_cpu_ratio);

// Per-keyspace CPU usage (0.0-1.0)
KEYSPACE_COPROCESSOR_CPU_USAGE
    .with_label_values(&[keyspace_id])
    .set(keyspace_cpu_ratio);

// Throttling decisions
KEYSPACE_COPROCESSOR_THROTTLED_REQUESTS
    .with_label_values(&[keyspace_id, "global_cpu_high"])
    .inc();

// Wait time for acquiring tokens
KEYSPACE_COPROCESSOR_THROTTLE_WAIT_TIME
    .with_label_values(&[keyspace_id])
    .observe(wait_time.as_secs_f64());

// Current concurrency limit
KEYSPACE_COPROCESSOR_CONCURRENCY_LIMIT
    .with_label_values(&[keyspace_id])
    .set(current_concurrency_limit);
```

# Behavior

## Normal Operation

- **Token Buckets Active**: Global and per-keyspace token buckets refill at base rates
    
- **Proactive Throttling**: Requests acquire tokens BEFORE execution
    
- **CPU Monitoring**: CPU usage measured periodically (every 2 seconds)
    
- **No Delays**: When tokens available, requests proceed immediately
    

  

## High CPU Usage - Global Threshold

When total TiKV CPU usage exceeds global threshold (e.g., > 80%, configurable):

- **Global token refill rate reduced**: Fewer tokens available globally
    
- **All keyspaces affected**: All requests wait longer for global tokens
    
- **Adaptive adjustment**: Refill rate decreases proportionally to CPU usage
    
- **Protects** **TiKV** **node**: Prevents total system overload
    
      
    

## High CPU Usage - Keyspace Threshold

When a single keyspace's CPU usage exceeds threshold (e.g., > 80% of total CPU, configurable):

- **Keyspace** **token refill rate reduced**: Fewer tokens for that keyspace
    
- **Only that** **keyspace** **throttled**: Other keyspaces continue normally
    
- **Requests wait for tokens**: Requests from that keyspace wait longer
    
- **Prevents monopolization**: Single keyspace cannot consume all CPU
    
- **All read operations affected**: Coprocessor, get, batch-get all use same token bucket
    
      
    

## Token Bucket Behavior

- **Token Consumption**: Each request consumes tokens based on estimated CPU time
    
- **Token Refill**: Tokens refill continuously at configured rate
    
- **Smooth Throttling**: Natural rate limiting without sudden stops
    
- **Wait Time**: If tokens unavailable, requests wait (with timeout)
    

## Token Bursting for OLTP (Zero-Wait Mechanism)

### Overview

Token bursting is a zero-wait mechanism designed for latency-sensitive OLTP workloads. When the node has CPU capacity available, keyspaces can immediately use global tokens (with limited amount) instead of waiting for their own token bucket to refill.

### Problem Statement

**Scenario**:

- Global CPU: 30% (system has 70% capacity)
    
- Global token bucket: Has many tokens
    
- Keyspace A token bucket: Empty
    
- Keyspace A CPU: 25% (not excessive)
    

**Without Bursting**: Request waits for keyspace bucket refill → latency jitter

**With Bursting**: Request uses global tokens immediately → zero wait

### Design Principles

1. **Zero-Wait Priority**: Immediate execution when capacity available
    
2. **Fast Path**: Atomic reads only (no locks, ~10-50ns overhead)
    
3. **No Jitter**: Consistent low latency for OLTP
    
4. **Capacity-Based**: Conservative threshold (40% CPU) ensures safety
    
5. **Mission-Critical**: Designed for latency-sensitive workloads
    

### Bursting Conditions

All must be true:

```Rust
global_bucket_has_tokens &&           // Global tokens available
global_cpu < bursting_threshold &&    // System has capacity (< 40%)
keyspace_cpu < keyspace_threshold     // Keyspace not excessive (< 65%)
```

### Performance Characteristics

- Bursting Path: ~10-50 nanoseconds (atomic reads + token check)
    
- Normal Path: ~10-50 nanoseconds (atomic reads + token check)
    
- Throttling Path: Wait time depends on token refill rate
    
- No Jitter: Bursting ensures zero-wait when capacity available
    

# Trade-offs

## Advantages

1. **Proactive Throttling**: Tokens checked BEFORE execution, prevents overload
    
2. **Fairness**: Token buckets ensure no single keyspace monopolizes CPU
    
3. **Burst Handling**: Naturally handles bursts while limiting average rate
    
4. **Smooth Throttling**: Natural rate limiting without sudden stops
    
5. **Adaptive**: CPU monitoring adjusts token refill rates dynamically
    
6. **Low Overhead**: Token check is fast (~10-50ns)
    
7. **Predictable**: Token-based throttling more predictable than reactive monitoring
    
8. **Multi-Level Defense**: Global + keyspace token buckets provide comprehensive protection
    
9. **Zero-Wait Bursting**: Ensures zero latency jitter for OLTP when capacity available
    
10. **Capacity Utilization**: Bursting mechanism ensures system capacity used efficiently
    

## Considerations

1. **CPU Estimation**: Need to estimate CPU time per read request
    
2. **False Positives**: May throttle legitimate high-load keyspaces (need adjust threshold)
    
3. **Estimation Accuracy**: Over/under-estimation affects fairness
    

# Testing Strategy

### Unit Tests

- Test token acquisition/release
    
- Test adaptive refill rate calculation
    
- Test timeout handling
    

### Integration Tests

- Test with multiple keyspaces
    
- Test hot region scenario
    
- Test recovery after load decreases
    
- Test get/batch-get throttling
    
- Test mixed workload
    
- Test keyspace isolation
    

### Benchmark Tests

- Measure overhead of token acquisition
    
- Compare with/without throttler
    
- Test under various load patterns
    

  

# Future Enhancements

1. **More accurate resource needs estimation**: Estimate CPU consumption by the request details (based on key / block count)
    
2. **Write Request Coverage**: Control CPU time on write requests
    
3. **Keyspace-Aware Thread Pool Management**: Distribute threads to keyspaces based on resource quota
    
4. **Cross-Node Coordination**: Coordinate limits across TiKV nodes
    
5. **Query Classification**: Different CPU quotas for different query types (OLTP vs OLAP)
    
6. **Preemption**: Ability to pause/resume queries based on priority
    

  

# References

- [Amazon DynamoDB Multi-Tenant Resource Control (USENIX ATC 2022)](https://www.usenix.org/system/files/atc22-elhemali.pdf)
    
- Linux CFS (Completely Fair Scheduler) - inspiration for proportional scheduling
    
- [Resource control and isolation](https://github.com/tidbcloud/cloud-storage-engine/issues/2054) in TiDB Cloud Serverless
    
- [Resource Control](https://pingcap.feishu.cn/wiki/KeeJw61fKiJS9LkAYedcH1FTnJh)
    
- [Coupang Serverless POC Issues](https://pingcap.feishu.cn/wiki/LPjRwGmMLiAbkxkzNkLcjTbjn9d)
    
- [Preventing TiKV Single-Node Overload with Resource Control](https://pingcap.feishu.cn/wiki/DvTgwShWbipVLoke64ScTZF3nLd)
    
- [Resource Control on TiKV Enhancement](https://pingcap.feishu.cn/wiki/JT1iwo1IQimXJQkVYJNcRVaInph)