# 2F1A Extended Raft 测试实现

## Source
Design doc: `docs/design/2f1a-test-design.md`

## Goal
为 CSE 的 2F1A Extended Raft feature 补充测试覆盖。当前核心路径（`handle_witness_messages`、`conf_state_from_region` witness 映射、`apply.rs` witness 分支）零覆盖。测试分 L1 单测、L2 集成测试、L3 混沌测试三层。

## Phases

### Phase 1: 基础设施 + L1 单测
- **P1-T1**: test_rfstore 接线 `set_witness_storage()` — Cluster<T> 新增字段 + setter + run_node 注入
- **P1-T2**: L1-1 `conf_state_from_region()` witness 字段映射单测
- **P1-T3**: L1-2 WitnessStorage trait 契约测试（补充现有单测缺少的路径）
- **P1-T4**: L1-3 `apply.rs::region_apply_conf_change()` witness 分支单测
- **P1-T5**: 添加 witness 相关 failpoint（5 个 CSE 内部 failpoint）

### Phase 2: L2 核心路径（P0 场景）
- **P2-T1**: A1-A3 基础功能验证
- **P2-T2**: B1-B4 降级与恢复
- **P2-T3**: C1-C3 网络分区
- **P2-T4**: E1-E3 重启与持久化
- **P2-T5**: D5 降级态 ConfChange
- **P2-T6**: J1 ConfChange Joint Consensus
- **P2-T7**: J2 Recovery Mode × 2F1A

### Phase 3: L2 边界场景
- F1 级联失败、F2 追赶恢复、F3/F3c/F6 WitnessStorage 故障、D1-D6 生命周期、G1-G2 多 region、J3-J8 Feature 交集等

### Phase 4: L3 混沌测试
- 编写 `tests/chaos/` Go 程序（cluster + workload + nemesis + checker）

## Acceptance Criteria
1. `Cluster<T>` 支持 `set_witness_storage()`，2F1A 集群可正确接线 WitnessStorage
2. L1 单测覆盖 `conf_state_from_region`、`WitnessStorage` trait 契约、`region_apply_conf_change` witness 分支
3. 5 个 witness failpoint 添加到 rfstore 代码中
4. L2 P0 场景全部通过（B1/B2/C1/E1/F1/D5/J1/J2）
5. L1+L2 合计覆盖率 ≥ 80%
6. 所有测试通过 `make clippy` 和 `make format`

## Key Constraints
- test_rfstore 接线为显式开关，不影响现有测试
- failpoint 测试放入 `tests/cloud_engine_failpoints/`
- 集成测试使用 `cargo test --package tests --test cloud_engine --features testexport`
- 遵循现有代码模式，最小化改动