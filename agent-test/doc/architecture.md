# agent-test Architecture

```mermaid
flowchart TB
  subgraph "agent-test (root)"
    A1["config.json"]:::cfg
    A2["prd.json"]:::cfg
    A3["agentctl.py"]:::ctl
    A4["prompts/"]:::dir
    A5["tasks/"]:::dir
    A6["work/"]:::dir
    A7["issues/"]:::dir
    A8["doc/"]:::dir
  end

  A3 --> A1
  A3 --> A2
  A3 --> A4
  A3 --> A5
  A3 --> A6
  A3 --> A7

  subgraph "work/"
    W1["agents/*.md"]:::log
    W2["runs/"]:::log
    W3["reviews/"]:::log
    W4["sessions/"]:::log
    W5["context-packs/"]:::log
  end

  A6 --> W1
  A6 --> W2
  A6 --> W3
  A6 --> W4
  A6 --> W5

  subgraph "Backends"
    B1["codex exec"]:::backend
    B2["claude -p"]:::backend
  end

  A3 --> B1
  A3 --> B2

  classDef cfg fill:#eef,stroke:#446;
  classDef ctl fill:#efe,stroke:#484;
  classDef dir fill:#f7f7f7,stroke:#999;
  classDef log fill:#fff5e6,stroke:#c96;
  classDef backend fill:#f0fff0,stroke:#4a8;
```
