// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Request-origin policies for read lock hints. Parse only on configuration
//! changes; reads borrow one atomically published immutable policy.

use std::sync::Arc;

use arc_swap::ArcSwap;
use kvproto::kvrpcpb::{Context, RequestOrigin};

#[derive(Clone, Debug, Default)]
struct AllowedOrigins {
    allow_all: bool,
    deny_all: bool,
    allowed: Vec<String>,
    denied: Vec<String>,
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
            if name.is_empty()
                || name.contains('!')
                || name.chars().any(char::is_whitespace)
                || (name != "*" && name.contains('*'))
            {
                return Err(format!("invalid lock hint origin rule {rule:?}"));
            }
            if excluded {
                if name == "*" {
                    policy.deny_all = true;
                } else if !policy.denied.iter().any(|origin| origin == name) {
                    policy.denied.push(name.to_owned());
                }
            } else {
                has_allow = true;
                if name == "*" {
                    policy.allow_all = true;
                } else if !policy.allowed.iter().any(|origin| origin == name) {
                    policy.allowed.push(name.to_owned());
                }
            }
        }
        // A nonempty deny-only list implicitly allows all other origins.
        if !has_allow {
            policy.allow_all = true;
        }
        Ok(policy)
    }

    fn allows(&self, origin: &str) -> bool {
        !self.deny_all
            && !self.denied.iter().any(|name| name == origin)
            && (self.allow_all || self.allowed.iter().any(|name| name == origin))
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
        // The wire protocol currently exposes an enum, not request_source's
        // free-form string. Keep policy names extensible independently of it.
        let origin = match context.get_request_origin() {
            RequestOrigin::RequestOriginTiDb => "tidb",
            _ => "unknown",
        };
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
    use super::*;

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
            assert_eq!(policy.allows("tidb"), tidb, "{rules}");
            assert_eq!(policy.allows("unknown"), unknown, "{rules}");
        }
        for rules in ["tidb,", ",", "!", "!!tidb", "ti db", "tidb*"] {
            AllowedOrigins::parse(rules).unwrap_err();
        }
        for (rules, origin, expected) in [
            ("*", "custom-client", true),
            ("*,!ticdc", "ticdc", false),
            ("*,!ticdc", "custom-client", true),
            ("tidb,tiflash", "tiflash", true),
            ("tidb,tiflash", "custom-client", false),
            ("!custom-client,*,custom-client", "custom-client", false),
            ("custom-client", "custom-client", true),
            ("custom-client", "Custom-Client", false),
        ] {
            assert_eq!(
                AllowedOrigins::parse(rules).unwrap().allows(origin),
                expected
            );
        }
    }

    #[test]
    fn test_origin_rules_deduplicate_names() {
        let policy =
            AllowedOrigins::parse("tidb,unknown,tidb,!unknown,!custom,!unknown,unknown").unwrap();
        assert_eq!(policy.allowed, ["tidb", "unknown"]);
        assert_eq!(policy.denied, ["unknown", "custom"]);
        assert!(policy.allows("tidb"));
        assert!(!policy.allows("unknown"));
        assert!(!policy.allows("custom"));
    }

    #[test]
    fn test_online_policy_replacement_preserves_request_snapshot() {
        let config = LockHintConfig::default();
        let shared = config.clone();
        let old = config.snapshot();
        config.update(Some("*"), Some("")).unwrap();
        let current = shared.snapshot();
        assert!(!old.committed.allows("unknown"));
        assert!(old.resolved.allows("unknown"));
        assert!(current.committed.allows("unknown"));
        assert!(!current.resolved.allows("unknown"));
        config.update(Some(""), Some("!")).unwrap_err();
        assert!(shared.snapshot().committed.allows("unknown"));
        config.update(None, Some("tidb")).unwrap();
        assert!(shared.snapshot().committed.allows("unknown"));
        assert!(shared.snapshot().resolved.allows("tidb"));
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
