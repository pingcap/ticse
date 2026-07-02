# Evaluation: T3 — TLS/Security Config for Witness Storage

## Verdict: ✅ PASS (7/7 criteria fully met)

---

### Criterion 1: `create_etcd_witness_storage` accepts `&SecurityConfig` parameter — ✅
Signature changed from `(endpoints: &[String])` to `(endpoints: &[String], security_config: &SecurityConfig)`. The `SecurityConfig` import (`use security::SecurityConfig;`) was added.

### Criterion 2: Builds `ConnectOptions` with TLS when `ca_path` is non-empty — ✅
When `ca_path` is non-empty, the code calls `security_config.load_certs()` and builds an `OpenSslClientConfig` with `.ca_cert_pem(&ca).client_cert_pem_and_key(&cert, &key)`, then passes it via `.with_openssl_tls(...)`. Verified the etcd-client API has matching methods (`ca_cert_pem`, `client_cert_pem_and_key`, `with_openssl_tls`).

### Criterion 3: Falls back to plain `ConnectOptions::new()` when no TLS — ✅
When `security_config.ca_path.is_empty()`, the code uses `etcd_client::ConnectOptions::new()` (no TLS). Verified the etcd-client crate has `ConnectOptions::new()` returning a plain options struct with `otls: None`.

### Criterion 4: Returns None with warning on cert load failure — ✅
The `Err(e)` arm of `load_certs()` logs `warn!("failed to load TLS certs for witness storage; witness mode disabled"; "err" => ?e)` and returns `None`.

### Criterion 5: tikv_server.rs passes `&self.config.security` to the factory — ✅
The call site in `tikv_server.rs` now passes both `&self.config.pd.endpoints` and `&self.config.security`.

### Criterion 6: `security` is a proper (non-dev) dependency in rfstore Cargo.toml — ✅
The diff shows `security = { workspace = true }` removed from `[dev-dependencies]` and added to `[dependencies]` (alphabetically between `serde_with` and `slog`). Verified via grep: `security` appears only at line 68 under `[dependencies]`, not under `[dev-dependencies]`.

### Criterion 7: `cargo check --package rfstore` and `cargo check --package cloud_server` pass — ✅
Both packages compile successfully. The only warnings are pre-existing (mutable static references in raft-proto generated code, dead code in encryption_export) — unrelated to this change.

---

## Notes
- The `load_certs()` return type is `(Vec<u8>, Vec<u8>, Vec<u8>)`, and the etcd-client builder methods take `&[u8]`, so the `&ca` / `&cert` / `&key` references coerce correctly.
- `ConnectOptions` passed via `Some(opts)` to `Client::connect`, matching the `Option<ConnectOptions>` parameter type.