# agent-test Workflow

```mermaid
flowchart TD
  S["Start: pick next task (prd.json)"] --> C["Create context-pack (narrow scope)"]
  C --> R{"Role"}
  R -->|"Architect/Investigator"| X["Run Codex (clean session)"]
  R -->|"Test Owner/Fixer"| Y["Run Claude (clean session)"]
  X --> O["Write outputs (task card/logs/diffs)"]
  Y --> O
  O --> V{"validate_cmds?"}
  V -->|"Yes"| V1["Run validate commands"]
  V -->|"No"| V2["Skip validate"]

  V1 --> G{"Gate: requires_test_addition?"}
  V2 --> G
  G -->|"Fail"| B["Mark BLOCKED"]
  G -->|"Pass"| D{"Gate: dual_review?"}

  D -->|"No"| P["Mark PASS (passes=true)"]
  D -->|"Yes"| RV["Dual Review (Codex + Claude)"]
  RV --> PK["PK round: mutual challenge"]
  PK --> R2{"Both FINAL PASS?"}
  R2 -->|"No"| B
  R2 -->|"Yes"| P
```
