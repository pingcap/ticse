# Classic Restore 简化方案

日期：2026-09-18。状态：第一批 A～E 实现与本轮验证执行完成，数据/时序检查通过；严格 Clippy 为 **NOT_CLEAN**，部分故障日志为 **NEEDS_REVIEW**，未完整放行。第二批已授权采用 B2 保守版本，B1 合并其中，见[上传简化执行计划](classic-restore-upload-simplification-plan.md)。实际版本和断言迁移见[执行记录](classic-restore-simplification-progress.md)，分层验证结论及证据见[本轮验收报告](classic-restore-simplification-validation.md)。

代码基线：CSE `d24de9c42b565de9966541b719cf0f88a5372118`。行为依据为[精简前 E2E 验收报告](classic-restore-e2e-acceptance-report.md)，测试方法见[E2E 方案](classic-restore-e2e-before-simplification.md)。实施时记录实际起点及已有工作区修改，保留测试工具、用户的依赖覆盖和冻结证据。

## 1. 目标与边界

减少未使用实现、重复配置和测试搭建，让实际恢复路径更容易阅读与维护。第一批保持现有恢复语义；上传确认流程的改变放到第二批单独评审。

保持以下约定：

- BR 重试同一逻辑任务保持稳定 task ID；路由、epoch 变化不自行产生新逻辑身份。
- ShardMeta 按 Raft 顺序接受文件及 task ID 后，重复任务不能再次安装文件；完成响应仍遵守现有 Apply 等待顺序。
- 保持现有去重范围：只记录最近任务，依赖离线恢复的批次范围约束和禁止 merge，不扩大为任意历史任务永久去重。
- Worker 可以重做并生成新文件 ID；全部输出可靠上传后才能返回完整 Prepare 结果。失败允许留下孤儿文件，禁止返回可安装的部分结果。
- 保留错误分类、重试预算、取消和资源释放语义，以及不支持配置的明确拒绝。

本次主要修改 CSE Worker 及未使用的 kvengine 模块；不计划改变 BR 重试模型、RPC 协议、Raft 排队或 checkpoint 结构。现有 E2E 是行为基线，不是 GA 放行结论。

## 2. 第一批：保持行为的精简

### A. 移除未使用的 SST verifier

删除前位置（基线 `f6d96a1c7b`）：`components/kvengine/src/table/sstable/verifier.rs`、`components/kvengine/src/table/sstable/verifier/tests.rs`；[模块声明](../../components/kvengine/src/table/sstable/mod.rs)。

当前 verifier 没有生产调用，引用限于自己的测试，模块显式允许 dead code。删除实现、专属测试及模块声明；若以后确有接入需求，另行提出独立改动。

基线可明确减少 **2,586 行**：实现 1,793 行、测试 789 行、模块声明及注释 4 行。删除前重新检查所有 feature 下的引用，删除后编译相关 crate。保留现有 SST reader、checksum 以及 E2E 物理 MVCC 检查器。

### B. 收敛构建配置

位置：[target_store.rs](../../components/cloud_worker/src/classic_restore/target_store.rs)。

移除只有单一取值的 `BuilderCompatibility`、`CseTableFormat`、`CseValueFormat`、`SegmentationAlgorithm`，以及相应的字段、传参和不可能失败的枚举比较。固定格式由当前 builder 实现表达。

保留真实可变输入：block size、目标 SST size、压缩级别和 checksum 类型；优先复用已有 builder options，必要时只保留小型配置结构。保留尺寸非零、整数转换和底层 builder 的有效性检查。多种 checksum 不能按单值枚举删除。

验收：相同配置产生相同逻辑内容、边界和分段行为；不要求不同执行生成字节完全一致的 SST。

### C. 收敛目标存储 contract

位置：[runtime.rs](../../components/cloud_worker/src/classic_restore/runtime.rs)、[target_store.rs](../../components/cloud_worker/src/classic_restore/target_store.rs) 中的 factory、contract 和 preflight。

当前 namespace 指纹由启动配置生成，同时进入 runtime 和每次任务的 contract，再彼此比较；能力标记在允许的后端上固定为全真。这些内部副本不能独立证明 Worker 与 Store 指向同一存储位置。

改为启动时一次检查实际后端、可写性、存储路径与客户端的绑定；runtime 持有实际 DFS、ID allocator 和构建配置。每次任务保留来自请求的目标 cluster ID 检查及 DFS write hint。删除没有独立信息来源的 namespace 指纹副本、能力布尔组合及重复验证。

实施核查修正：原 `TargetEncryptionProfile::Enabled` 只在人工 contract 测试中出现，生产 factory 固定 `Disabled`，builder 固定传入 `None`。Worker 启动及 Store RestoreRegion 路径没有独立的目标加密配置拒绝分支，不能把这项拒绝当作已实现的保护。本批删除该未接入 contract，保持固定无目标加密输出；源备份 cipher 的验证和解密完整保留。目标加密支持或生产拒绝边界属于现有缺口，后续独立设计，不在简化中新增功能。

实施前沿构造链确认字段没有独立调用方或真实验证职责；遇到此类用途就保留，不能仅凭“由同一配置生成”删除客户端绑定检查。对外协议版本和输入验证不在本项删除范围。

验收：合法 S3/Azure 配置可构造；错误 cluster、只读配置、不支持的后端仍明确失败；请求不能指定任意目标存储；源备份 cipher 的接受/拒绝行为保持不变。被删除的人工 contract 组合测试以实际启动配置和请求边界测试替代；不再把未接入的目标加密枚举拒绝算作生产覆盖。

### D. 移除旧回调式构建入口

位置：[cse_build.rs](../../components/cloud_worker/src/classic_restore/cse_build.rs)、[source_download.rs](../../components/cloud_worker/src/classic_restore/source_download.rs)、[mod.rs](../../components/cloud_worker/src/classic_restore/mod.rs)。

删除 `build_cse_ssts_from_rewritten_legacy`、`build_cse_ssts_from_external_legacy` 及相关导出；实际 Prepare 统一沿用“可取消下载 → entries → table stream → 分配 ID 与上传”的路径。

先检查仓库及受支持调用方，确认这些公开入口没有兼容承诺。把旧入口测试中的裁剪、加密输入、转换错误和清理断言迁到实际路径或最小测试辅助函数，再删除包装层；底层下载器、转换器和 builder 继续复用。

### E. 随上述改动精简测试

位置：`target_store.rs` 与 [prepare_execution.rs](../../components/cloud_worker/src/classic_restore/prepare_execution.rs) 的测试模块，及旧入口测试。

- 删除只服务于已移除类型或不可能配置组合的测试。
- 共享语义相同的脚本化存储、ID allocator 和环境搭建；同类输入使用表驱动测试，不引入通用测试框架。
- 删除每个测试前列明其独立断言去向；上传函数与整个 Prepare 的失败原子性属于不同边界，不能合并掉后者。
- 保留损坏输入、错误粘滞传播、响应大小限制、并发准入、取消/关闭及 staging 生命周期覆盖。
- 保留去重、重启、snapshot、日志 GC、split、Apply 回调顺序测试，以及能发现重复物理 MVCC 的独立检查和旧路径反例。

## 3. 第二批：上传确认流程

位置：`target_store.rs::publish_sst`。本批不作为第一批完成的前提。用户已授权实施 B2 保守版本；具体阶段、版本保护和验收矩阵见[执行计划](classic-restore-upload-simplification-plan.md)。

本批实施前流程：先计算 SHA-256；PUT 成功后查大小；非永久失败时有界读回并检查大小与 SHA-256；对象不存在时，用相同 ID 和相同 bytes 再 PUT 一次。实施与验收状态见[第二批记录](classic-restore-upload-simplification-progress.md)。

**B1 不再单独实施。** 原“延迟计算 SHA-256”优化随 B2 删除该散列流程一并完成。

**B2：由整次 Prepare 重试替代专用上传确认，保留成功后的大小检查。** 核实现有 DFS 契约后，删除恢复层 SHA-256、专门读回、二次 PUT 及相关适配代码。上传失败直接使本次 Prepare 按明确错误分类失败，由 Store 决定重试、轮换 Worker 或终止；DFS 内部重试保持不变。临时错误才自动重试，权限/损坏等永久错误仍终止。

B2 实施前必须：

1. 核实所有允许的目标后端及 DFS 客户端实现，包括 S3、Azure、内部重试和上传完成语义；MinIO 测试不能替代该契约检查。
2. 保持成功结果只引用可靠上传的完整文件集合；新执行用新文件 ID，不覆盖或主动删除可能已被引用的文件。记录额外重做与孤儿文件成本。
3. 补充真实临时上传错误耗尽当前 I/O 重试、导致整个 Prepare 失败并由 Store 自动重做的 E2E，核对两次输出和三 peer 实际引用。现有“第二文件 403 后人工重发”不能替代此项。
4. 重跑实际 PUT 成功但响应丢失、部分上传失败、永久错误、Worker 切换、Store 成功响应丢失及预算耗尽；确认稳定 task ID 和无重复安装。

若证据不足，保留现有上传确认。若继续读回，必须保留读取大小上限和内容一致性校验。

## 4. 实施顺序与验收

独立可审查的顺序：A → B/C → D/E → 第一批整体验收 → B2 契约核查、实施及独立验收。测试迁移与对应产品改动放在同一批，避免中间版本丢失覆盖。

| 改动 | 必要验证 |
| --- | --- |
| A | 无剩余引用、相关 crate 编译、现有 SST/build 定向回归 |
| B/C | 配置接受/拒绝、真实参数传递、目标 cluster 校验；正常与多输出 Prepare |
| D/E | 裁剪、加密、空输出、多版本、转换失败和清理；删除前后独立断言映射 |
| 第一批整体 | 10 万行正常恢复与加密样本；同 ID 顺序/并发、部分 Region 成功、Worker/Store 丢响应、split、Apply 等待、Store 重启、取消及故障后复用 |
| B2（合并 B1） | 上传成功后的大小检查、上传失败直接返回分类错误且无读回/二次 PUT；完成第 3 节及新执行计划的真实自动重做与预算验证 |

复用验收报告中的数据规模、物理 MVCC 检查和故障屏障；第一批整体检查三 peer 引用与历史版本，并核对 SQL、索引和 checksum。精确时序故障沿用三次重复，普通确定性回归通过后不无故重复。每批运行相关测试，不运行整个 workspace；Cargo 命令串行。

每批交付：实际版本、文件级增删统计、生产代码/测试/文档分类、删除断言的去向、测试命令与原始结果。运行 `make format`；涉及 Rust/Cargo 时运行 `make clippy`，warning 不计干净通过。既有 `nom 2.2.1` 警告仍是开放门禁，不能以基线存在为由写成通过，也不混入无关依赖升级。

基线报告中的时间差异常、固定 checksum Worker 依赖和日志例外继续单独跟踪；不能把原失败记录改成通过。新证据写入独立目录，不覆盖冻结归档。若出现新的数据、错误分类或生命周期回归，暂停当前批次，定位后再继续缩减。

## 5. 预期收益与完成标准

确定减量为 A 的 2,586 行。其他项目按迁移后的净差报告，新增共享 helper 和测试必须计入，不承诺未经验证的总减量，也不以行数作为验收门槛。

第一批完成标准：上述冗余已移除，实际执行路径与配置更直接，独立测试断言有去向，要求的回归及构建门禁通过，文档不再描述已删除的内部 contract。只在长期架构说明失实时更新 maintainer guide，不把执行记录追加进去。

B2 单独记录改变的故障行为、后端契约依据与新增 E2E 结果。第一批完成不依赖 B2，也不等同 GA 就绪。
