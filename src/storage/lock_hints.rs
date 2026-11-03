// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Request-origin policies for read lock hints. Parse only on configuration
//! changes; reads borrow one atomically published immutable policy.

use std::sync::Arc;

use arc_swap::ArcSwap;
use kvproto::kvrpcpb::{Context, RequestOrigin};

const CONFIGURABLE_ORIGINS: &[(&str, RequestOrigin)] = &[
    ("unknown", RequestOrigin::RequestOriginUnknown),
    ("tidb", RequestOrigin::RequestOriginTiDb),
    ("ticdc", RequestOrigin::RequestOriginTiCdc),
    ("br", RequestOrigin::RequestOriginBr),
    ("tiflash", RequestOrigin::RequestOriginTiFlash),
];

fn parse_origin(name: &str) -> Option<RequestOrigin> {
    CONFIGURABLE_ORIGINS
        .iter()
        .find_map(|(configured_name, origin)| (*configured_name == name).then_some(*origin))
}

#[derive(Clone, Debug, Default)]
struct AllowedOrigins {
    allow_all: bool,
    deny_all: bool,
    allowed: Vec<RequestOrigin>,
    denied: Vec<RequestOrigin>,
}

impl AllowedOrigins {
    fn parse(rules: &str) -> Result<Self, String> {
        let mut policy = Self::default();
        if rules.trim().is_empty() {
            return Ok(policy);
        }
        let mut has_allow = false;
        for rule in rules.split(',') {
            let rule = rule.trim();
            let (excluded, name) = match rule.strip_prefix('!') {
                Some(name) => (true, name),
                None => (false, rule),
            };
            if name == "*" {
                if excluded {
                    policy.deny_all = true;
                } else {
                    has_allow = true;
                    policy.allow_all = true;
                }
                continue;
            }
            let origin = parse_origin(name)
                .ok_or_else(|| format!("invalid lock hint origin rule {rule:?}"))?;
            if excluded {
                if !policy.denied.contains(&origin) {
                    policy.denied.push(origin);
                }
            } else {
                has_allow = true;
                if !policy.allowed.contains(&origin) {
                    policy.allowed.push(origin);
                }
            }
        }
        // A nonempty deny-only list implicitly allows all other origins.
        if !has_allow {
            policy.allow_all = true;
        }
        Ok(policy)
    }

    fn allows(&self, origin: RequestOrigin) -> bool {
        !self.deny_all
            && !self.denied.contains(&origin)
            && (self.allow_all || self.allowed.contains(&origin))
    }
}

/// Immutable policy for both hints, snapshotted once at the request boundary.
/// An online change must not alter a request's later memory/persisted lock
/// checks.
#[derive(Clone, Debug)]
pub struct LockHintPolicy {
    committed: AllowedOrigins,
    resolved: AllowedOrigins,
}

impl LockHintPolicy {
    /// Parses both policies before publishing either; denials always win.
    pub fn parse(committed: &str, resolved: &str) -> Result<Self, String> {
        Ok(Self {
            committed: AllowedOrigins::parse(committed)
                .map_err(|e| format!("storage.committed-locks-allowed-origins: {e}"))?,
            resolved: AllowedOrigins::parse(resolved)
                .map_err(|e| format!("storage.resolved-locks-allowed-origins: {e}"))?,
        })
    }

    /// Removes disallowed hints before constructing lock sets or checking
    /// locks. Origin is client-provided metadata, not an authentication
    /// mechanism.
    pub fn filter(&self, context: &mut Context) {
        let origin = context.get_request_origin();
        if !self.committed.allows(origin) {
            context.mut_committed_locks().clear();
        }
        if !self.resolved.allows(origin) {
            context.mut_resolved_locks().clear();
        }
    }
}

/// Shared atomic reference to the immutable policy used by storage and
/// coprocessor.
#[derive(Clone, Debug)]
pub struct LockHintConfig {
    policy: Arc<ArcSwap<LockHintPolicy>>,
}

impl LockHintConfig {
    /// Initializes shared runtime state from validated configuration strings.
    pub fn new(committed: &str, resolved: &str) -> Result<Self, String> {
        Ok(Self {
            policy: Arc::new(ArcSwap::from_pointee(LockHintPolicy::parse(
                committed, resolved,
            )?)),
        })
    }

    /// Retains one immutable policy for work deferred beyond the entry point.
    /// Only the Arc is cloned, not the rule strings or lists.
    pub fn snapshot(&self) -> Arc<LockHintPolicy> {
        self.policy.load_full()
    }

    /// Filters one request without loading the shared policy when no hints are
    /// present, which is the common path for reads without lock conflicts.
    pub fn filter(&self, context: &mut Context) {
        if !context.get_committed_locks().is_empty() || !context.get_resolved_locks().is_empty() {
            self.policy.load().filter(context);
        }
    }

    /// Applies a serialized config-manager update. Both fields become visible
    /// together; invalid rules leave the entire previous policy unchanged.
    pub fn update(&self, committed: Option<&str>, resolved: Option<&str>) -> Result<(), String> {
        let mut policy = (**self.policy.load()).clone();
        if let Some(rules) = committed {
            policy.committed = AllowedOrigins::parse(rules)?;
        }
        if let Some(rules) = resolved {
            policy.resolved = AllowedOrigins::parse(rules)?;
        }
        self.policy.store(Arc::new(policy));
        Ok(())
    }
}

impl Default for LockHintConfig {
    fn default() -> Self {
        Self::new("tidb", "*").unwrap()
    }
}

#[cfg(test)]
mod tests {
    use protobuf::ProtobufEnum;

    use super::*;

    #[test]
    fn test_all_request_origins_have_config_names() {
        let configured_origins = CONFIGURABLE_ORIGINS
            .iter()
            .map(|(_, origin)| *origin)
            .collect::<Vec<_>>();
        assert_eq!(
            RequestOrigin::values(),
            configured_origins.as_slice(),
            "update CONFIGURABLE_ORIGINS when RequestOrigin changes"
        );
    }

    #[test]
    fn test_origin_rules_deny_overrides_allow() {
        for (rules, tidb, unknown) in [
            ("", false, false),
            ("  ", false, false),
            ("*", true, true),
            ("tidb", true, false),
            ("unknown", false, true),
            ("tidb,unknown", true, true),
            ("!tidb", false, true),
            ("*,!unknown", true, false),
            ("!unknown", true, false),
            ("!tidb,*", false, true),
            ("*,!tidb,tidb", false, true),
            ("tidb,!tidb", false, false),
            ("!tidb,!unknown", false, false),
            ("tidb,*,!*", false, false),
            (" tidb , unknown , !unknown ", true, false),
        ] {
            let policy = AllowedOrigins::parse(rules).unwrap();
            assert_eq!(
                policy.allows(RequestOrigin::RequestOriginTiDb),
                tidb,
                "{rules}"
            );
            assert_eq!(
                policy.allows(RequestOrigin::RequestOriginUnknown),
                unknown,
                "{rules}"
            );
        }
        for (name, origin) in [
            ("ticdc", RequestOrigin::RequestOriginTiCdc),
            ("br", RequestOrigin::RequestOriginBr),
            ("tiflash", RequestOrigin::RequestOriginTiFlash),
        ] {
            let policy = AllowedOrigins::parse(name).unwrap();
            assert!(policy.allows(origin), "{}", name);
            assert!(!policy.allows(RequestOrigin::RequestOriginTiDb), "{}", name);

            let policy = AllowedOrigins::parse(&format!("*,!{name}")).unwrap();
            assert!(!policy.allows(origin), "{}", name);
            assert!(policy.allows(RequestOrigin::RequestOriginTiDb), "{}", name);

            let defaults = LockHintConfig::default().snapshot();
            assert!(!defaults.committed.allows(origin), "{}", name);
            assert!(defaults.resolved.allows(origin), "{}", name);
        }
        for rules in [
            "tidb,",
            ",",
            "!",
            "!!tidb",
            "ti db",
            "tidb*",
            "tidbx",
            "*,!tiflashx",
        ] {
            AllowedOrigins::parse(rules).unwrap_err();
        }
    }

    #[test]
    fn test_named_origins_filter_hints_and_preserve_defaults() {
        for (name, origin) in [
            ("ticdc", RequestOrigin::RequestOriginTiCdc),
            ("br", RequestOrigin::RequestOriginBr),
            ("tiflash", RequestOrigin::RequestOriginTiFlash),
        ] {
            let mut context = Context::default();
            context.set_request_origin(origin);
            context.set_committed_locks(vec![1]);
            context.set_resolved_locks(vec![2]);

            let mut filtered = context.clone();
            LockHintConfig::default().filter(&mut filtered);
            assert!(filtered.get_committed_locks().is_empty(), "{}", name);
            assert_eq!(filtered.get_resolved_locks(), &[2], "{name}");

            for denied in [format!("!{name}"), format!("*,!{name}")] {
                let mut filtered = context.clone();
                LockHintConfig::new(name, &denied)
                    .unwrap()
                    .filter(&mut filtered);
                assert_eq!(filtered.get_committed_locks(), &[1], "{name}");
                assert!(filtered.get_resolved_locks().is_empty(), "{}", denied);

                let mut filtered = context.clone();
                LockHintConfig::new(&denied, name)
                    .unwrap()
                    .filter(&mut filtered);
                assert!(filtered.get_committed_locks().is_empty(), "{}", denied);
                assert_eq!(filtered.get_resolved_locks(), &[2], "{name}");
            }
        }
    }

    #[test]
    fn test_origin_rules_deduplicate_names() {
        let policy =
            AllowedOrigins::parse("tidb,unknown,tidb,!unknown,!tidb,!unknown,unknown").unwrap();
        assert_eq!(
            policy.allowed,
            [
                RequestOrigin::RequestOriginTiDb,
                RequestOrigin::RequestOriginUnknown
            ]
        );
        assert_eq!(
            policy.denied,
            [
                RequestOrigin::RequestOriginUnknown,
                RequestOrigin::RequestOriginTiDb
            ]
        );
        assert!(!policy.allows(RequestOrigin::RequestOriginTiDb));
        assert!(!policy.allows(RequestOrigin::RequestOriginUnknown));
    }

    #[test]
    fn test_online_policy_replacement_preserves_request_snapshot() {
        let config = LockHintConfig::default();
        let shared = config.clone();
        let old = config.snapshot();
        config.update(Some("*"), Some("")).unwrap();
        let current = shared.snapshot();
        assert!(!old.committed.allows(RequestOrigin::RequestOriginUnknown));
        assert!(old.resolved.allows(RequestOrigin::RequestOriginUnknown));
        assert!(
            current
                .committed
                .allows(RequestOrigin::RequestOriginUnknown)
        );
        assert!(!current.resolved.allows(RequestOrigin::RequestOriginUnknown));
        config.update(Some(""), Some("!")).unwrap_err();
        assert!(
            shared
                .snapshot()
                .committed
                .allows(RequestOrigin::RequestOriginUnknown)
        );
        config.update(None, Some("tidb")).unwrap();
        assert!(
            shared
                .snapshot()
                .committed
                .allows(RequestOrigin::RequestOriginUnknown)
        );
        assert!(
            shared
                .snapshot()
                .resolved
                .allows(RequestOrigin::RequestOriginTiDb)
        );
    }

    #[test]
    fn test_filter_unknown_origin_and_independent_hints() {
        for origin in [None, Some(RequestOrigin::RequestOriginUnknown)] {
            let mut context = Context::default();
            if let Some(origin) = origin {
                context.set_request_origin(origin);
            }
            context.set_committed_locks(vec![1]);
            context.set_resolved_locks(vec![2]);
            let mut filtered = context.clone();
            LockHintConfig::default().filter(&mut filtered);
            assert!(filtered.get_committed_locks().is_empty());
            assert_eq!(filtered.get_resolved_locks(), &[2]);
            let policy = LockHintConfig::new("*", "*,!unknown").unwrap();
            policy.filter(&mut context);
            assert_eq!(context.get_committed_locks(), &[1]);
            assert!(context.get_resolved_locks().is_empty());
        }
    }
}
