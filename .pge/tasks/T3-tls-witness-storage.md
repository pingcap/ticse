# Task T3: TLS/Security Config for Witness Storage

## Context
`create_etcd_witness_storage()` in `components/rfstore/src/store/witness_storage.rs` passes `None` for `ConnectOptions` when connecting to etcd. On TLS-enabled clusters, this silently fails. The existing `generate_etcd_connect_opt()` in `components/native_br/src/common.rs` shows the pattern to follow.

## What to do
Thread security config into `create_etcd_witness_storage()` so it builds proper `ConnectOptions` for TLS clusters.

## Specific changes

### 1. Modify `create_etcd_witness_storage` signature (witness_storage.rs)
Change from:
```rust
pub fn create_etcd_witness_storage(endpoints: &[String]) -> Option<Arc<dyn WitnessStorage>>
```
To:
```rust
pub fn create_etcd_witness_storage(
    endpoints: &[String],
    security_config: &security::SecurityConfig,
) -> Option<Arc<dyn WitnessStorage>>
```

Build ConnectOptions from security config, following the same logic as `generate_etcd_connect_opt` in `components/native_br/src/common.rs`:
- If `ca_path` is empty, use plain `ConnectOptions::new()`
- Otherwise, load certs and build with OpenSSL TLS

You can either:
(a) Import and call `native_br::common::generate_etcd_connect_opt()` directly (check if native_br is a dependency), OR
(b) Inline the same logic (simpler, avoids dependency issues — just ~10 lines)

Prefer option (b) to avoid adding a new dependency. The logic is:
```rust
use etcd_client::{ConnectOptions, OpenSslClientConfig};

let opts = if security_config.ca_path.is_empty() {
    ConnectOptions::new()
} else {
    match security_config.load_certs() {
        Ok((ca, cert, key)) => ConnectOptions::new().with_openssl_tls(
            OpenSslClientConfig::default()
                .ca_cert_pem(&ca)
                .client_cert_pem_and_key(&cert, &key),
        ),
        Err(e) => {
            warn!("failed to load TLS certs for witness storage; witness mode disabled"; "err" => ?e);
            return None;
        }
    }
};

match block_on(etcd_client::Client::connect(endpoints, Some(opts))) { ... }
```

### 2. Update call site in tikv_server.rs
Change from:
```rust
create_etcd_witness_storage(&self.config.pd.endpoints)
```
To:
```rust
create_etcd_witness_storage(&self.config.pd.endpoints, &self.config.security)
```

Check that `self.config.security` is accessible at the call site (it should be, since security config is loaded early in `prepare()`).

### 3. Check Cargo.toml dependencies
The `rfstore` crate needs access to:
- `security::SecurityConfig` — check if `security` is already a dependency
- `etcd_client::{ConnectOptions, OpenSslClientConfig}` — check if `etcd-client` already provides these

## Files
- `components/rfstore/src/store/witness_storage.rs`
- `components/cloud_server/src/tikv_server.rs`
- Possibly `components/rfstore/Cargo.toml` (if `security` dependency is missing)

## Verify
```bash
cargo check --package rfstore
cargo check --package cloud_server
```