// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

use security::SecurityConfig;

use super::*;

#[test]
fn test_parse_in_memory_pessimistic_locks_target_from_drop_request() {
    assert!(matches!(
        StatusServer::parse_in_memory_pessimistic_locks_target_from_drop_request(
            InMemoryPessimisticLocksDropRequest { region_id: None }
        ),
        InMemoryPessimisticLocksTarget::Store
    ));
    assert!(matches!(
        StatusServer::parse_in_memory_pessimistic_locks_target_from_drop_request(
            InMemoryPessimisticLocksDropRequest { region_id: None }
        ),
        InMemoryPessimisticLocksTarget::Store
    ));
    assert!(matches!(
        StatusServer::parse_in_memory_pessimistic_locks_target_from_drop_request(
            InMemoryPessimisticLocksDropRequest { region_id: Some(7) }
        ),
        InMemoryPessimisticLocksTarget::Region(7)
    ));
}

#[test]
fn test_parse_in_memory_pessimistic_locks_drop_request() {
    assert!(matches!(
        StatusServer::parse_in_memory_pessimistic_locks_drop_request(&[]),
        Ok(InMemoryPessimisticLocksDropRequest { region_id: None })
    ));
    let body = br#"{"region_id":42}"#;
    assert!(matches!(
        StatusServer::parse_in_memory_pessimistic_locks_drop_request(body),
        Ok(InMemoryPessimisticLocksDropRequest {
            region_id: Some(42),
        })
    ));

    let body = br#"{"scope":"store"}"#;
    assert!(StatusServer::parse_in_memory_pessimistic_locks_drop_request(body).is_err());
}

#[test]
fn test_check_in_memory_pessimistic_lock_debug_access() {
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 10080));
    let non_loopback = SocketAddr::from((Ipv4Addr::new(10, 0, 0, 7), 10080));
    let config = Arc::new(SecurityConfig::default());

    assert!(check_in_memory_pessimistic_lock_debug_access(
        config.clone(),
        loopback
    ));
    assert!(!check_in_memory_pessimistic_lock_debug_access(
        config,
        non_loopback
    ));

    let mut config = SecurityConfig::default();
    config.cert_allowed_cn.insert("debug-cn".to_owned());
    assert!(check_in_memory_pessimistic_lock_debug_access(
        Arc::new(config),
        non_loopback
    ));
}
