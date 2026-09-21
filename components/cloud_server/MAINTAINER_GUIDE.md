# Shared read lock-hint policy

[Server initialization](src/tikv_server.rs) shares Storage's `LockHintConfig` with
the coprocessor endpoint and storage config manager. Preserve this sharing so an
online policy update is published atomically to both request entry points.
Hints must be filtered before memory-lock checks and forwarding; requests keep
the policy decision made when they entered Storage or Coprocessor.
