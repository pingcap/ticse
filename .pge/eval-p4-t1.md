# T1 Evaluation

## Results

- **AC1 (witness in rule)**: ✅ — Placement rules include a rule with `"id": "witness"`, `"role": "witness"`, `"count": 1`. Verified via `curl -s http://127.0.0.1:2379/pd/api/v1/config/placement-rule`.

- **AC2 (witness peers)**: ✅ — 71 total regions, 71 witness peers (1 per region), 71 regions with 3 peers, all with exactly 2 voters + 1 witness. Verified via `curl -s http://127.0.0.1:2379/pd/api/v1/regions`.

- **AC3 (PD healthy)**: ✅ — PD reports `"name": "pd-0"` with `"health": true`. Verified via `curl -s http://127.0.0.1:2379/pd/api/v1/health`.

- **AC4 (stores Up)**: ✅ — Store 1 (Up), Store 4 (Up). Verified via `curl -s http://127.0.0.1:2379/pd/api/v1/stores`.

- **AC5 (read/write)**: ✅ — Successfully created table, inserted row `(1, 100)`, and read it back via `mysql -h127.0.0.1 -P4000 -u root -N test`. Output: `1	100`. TiDB status shows 100% initialized.

## Verdict

**PASS** — All 5 acceptance criteria fully met.