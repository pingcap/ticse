# Classic Restore 简化执行记录

日期：2026-09-18。依据：[简化方案](classic-restore-simplification-plan.md)。实施由子代理完成，主代理审查改动与验收证据。第一批实现与本轮验证执行完成，数据/时序检查通过；严格 Clippy 为 **NOT_CLEAN**，部分故障日志为 **NEEDS_REVIEW**，未完整放行。分层结论与证据见[本轮验收报告](classic-restore-simplification-validation.md)。

## 起点与回退保护

- 分支：`agent/classic-restore-offload-converter`。
- 初始 HEAD：`d24de9c42b565de9966541b719cf0f88a5372118`。
- 本地保护分支：`rollback/classic-restore-before-simplification-20260918T055727Z`，指向初始 HEAD。
- 初始工作区快照：`target/classic-restore-simplification-baseline-20260918T055727Z/`（目录权限 `0700`）。包含 9 个已有修改/未跟踪文件的内容副本、`tracked.patch`、`index.patch`、版本和分支信息、`manifest.json` 及 `SHA256SUMS`；复制后逐文件验证 SHA-256。
- 用户的 `Cargo.lock` 覆盖保持未提交，初始 SHA-256 为 `f468cbe937f53c7e929041141b8f945ee2d48accdc5511bd3b633081f14f3ab7`。不删除该覆盖，也不把它混入本轮提交。
- 不写入或改动外部冻结 E2E 归档；新增证据使用独立目录。

先单独保存已有 E2E 工具、测试和三份文档，再按 A、B/C、D/E 分批提交。所有提交带 signoff，不推送远端。基线保存提交只是记录已有状态，不代表本轮格式、Clippy 或回归门禁已经通过。

需要撤销某批时，先确认工作区状态，按逆序选择性 `git revert <commit>`；如有冲突，结合本记录及快照人工处理。不要使用 `reset --hard`、`clean` 或覆盖整个工作区的恢复命令，避免丢失用户的依赖覆盖与其他改动。初始未提交内容保存在上述快照，按需逐文件比对取回。

`f6d96a1c7b` 是已保存 E2E 工具/测试/方案的保留点。通常只撤销后续简化提交，顺序为 D/E `85ec76d568` → B/C `ea8e5add30` → A `b0b8a29bd7`，保留该 E2E 基线；不需要撤销基线保存提交。各批次包含产品改动及相应文档，按完整提交回退后再核对记录。后续文档验收提交可以保留为历史证据，但需明确标注对应产品版本；若与回退的早期文档改动冲突，人工合并记录，不能覆盖用户工作区。

## 批次状态

| 批次 | 状态 | 版本与验证 |
| --- | --- | --- |
| 已有 E2E 与方案基线 | 已提交 | `f6d96a1c7b`；保存既有 8 个工作文件及本记录，排除 `Cargo.lock`；+1,528/-13 行 |
| A：未使用 verifier | 已提交；代码审查及定向测试通过，整体门禁未完成 | `b0b8a29bd7`；删除 3 个文件中的 2,586 行；SST 120/120、legacy ingest 4/4 |
| B/C：构建配置和目标存储 contract | 已提交；代码审查及冻结版定向测试通过 | `ea8e5add30`；4 个 Rust 文件 +193/-917，净减 724 行；Worker 85/85 |
| D/E：旧入口与测试搭建 | 已提交；代码审查及最终 Worker 定向测试通过 | `85ec76d568`；5 个 Rust 文件 +178/-507，净减 329 行；Worker 79/79；独立断言迁移见下表 |
| 第一批整体验收 | 本轮验证执行完成，未完整放行 | `85ec76d568`；21 服务 case、18 BR 场景、13 项 Store/Raft 定向的数据/时序通过，format 通过；部分故障日志 NEEDS_REVIEW；Clippy NOT_CLEAN |
| B1/B2：上传确认流程 | 未实施 | 不计入第一批，B2 须另行评审 |

## 开放门禁

最终 `make clippy` 进程退出码为 0，但唯一 warning 是既有 `nom 2.2.1` future-incompatibility，严格门禁为 **NOT_CLEAN**；未压制警告或混入无关依赖升级。精简前 E2E 报告中的时间差异常、固定 checksum Worker 依赖及日志例外仍按原结论保留。本轮 Worker 丢响应/终止、Store 重启和 Apply 暂停的数据/时序检查已通过，但 clock ERROR 和计划断链日志仍为 **NEEDS_REVIEW**；不能以数据正确替代日志门禁通过。

核查发现方案原先对目标加密拒绝的描述失实：`TargetEncryptionProfile::Enabled` 仅用于人工 contract 测试，生产 factory 固定 `Disabled`、builder 固定 `None`。Worker 启动、Store RestoreRegion 和 worker protocol 未建立独立的目标加密拒绝边界；worker protocol 的 cipher 校验服务于源备份。B/C 删除未接入的目标加密 contract，保持输出行为及源备份解密不变；目标加密支持或生产拒绝是现有缺口，须另行设计，不能声称已被本批测试覆盖。

## A：删除断言与检查

删除前对全仓 Rust、Cargo 和 build script 搜索 `verify_regular_sst`、`RegularSstVerify*`、`VerifiedSstMetadata`、`sstable::verifier` 和 `mod verifier`：引用仅在 verifier、专属测试及模块声明内，没有 feature 条件下的外部调用。模块为 `pub(crate)` 并显式允许 dead code。

删除实现 1,793 行、专属测试 789 行、模块注释/声明 4 行，总计 2,586 行。专属测试的断言随未接入的解析器整体移出；现有 SST reader/checksum、生产构建路径和 E2E 的物理 MVCC 检查器未修改。删除后再次搜索上述符号，Rust/Cargo/build script 中无残留引用。提交时 `git diff --check` 已通过，编译和统一门禁当时待验收；后续实际结果如下及本轮验收报告所列。

验收代理随后在 A 冻结提交、正式依赖上完成 SST 定向测试 120/120、legacy ingest 4/4，退出码均为 0。证据位于 `target/classic-restore-simplification/20260918-batch1/environment/commands/stage-a-kvengine-sstable-r2` 和 `stage-a-kvengine-legacy-ingest`。`nom 2.2.1` 警告复现，故这些通过结果不代表无 warning 的整体门禁已完成。

## B/C：删除断言与检查

范围为 `components/cloud_worker/src/classic_restore/{target_store,runtime,prepare_execution,mod}.rs`。移除单值格式枚举、checksum 镜像枚举、namespace 指纹和能力布尔副本；构建参数保留真实尺寸、压缩等级及 `ChecksumType`，DFS 客户端绑定和请求 cluster 检查保留。

| 原断言 | 去向 |
| --- | --- |
| namespace 固定 hash、字段改变指纹及专属 Debug | 与无独立信息来源的描述器一并删除 |
| default prefix、前后 slash、长度与后端拒绝 | 迁到 runtime 真实 `DFSConfig` 配置表；S3 及 Azure normalized identity 长度限制保留 |
| capability 布尔组合 | 人工组合删除，实际 `builtin` 等不支持后端由启动配置测试拒绝 |
| 人工 `TargetEncryptionProfile::Enabled` | 随未接入的 contract 删除；既有目标加密缺口见上文 |
| checksum 镜像枚举映射 | 删除镜像，直接传底层 `ChecksumType` |
| cluster 不匹配时零副作用 | 保留 preflight 测试 |
| DFS namespace 与客户端绑定 | prefix 和 storage 分别不匹配的拒绝断言保留/补充，均不执行 I/O |
| 构建尺寸 | 保留有效性检查，补充零 block size/target SST size 拒绝测试 |

主代理已审查 B/C，确认 `publish_sst` 及其 helper 和 Prepare 主执行逻辑逐字节保持；未采用第二批上传语义改变。实现代理对上述 4 个文件运行 rustfmt，`git diff --check` 通过；提交前 SHA-256 与实现代理冻结版本逐项匹配。提交时 Cargo 和仓库门禁待验收，后续结果分别记录于下文与验收报告。

验收代理随后在 B/C 冻结版完成 Worker 定向测试 85/85（包含 HTTP integration），实际退出码 0，耗时 207.397 秒；主代理独立抽查原始 stdout/stderr。证据位于 `target/classic-restore-simplification/20260918-batch1/environment/commands/stage-bc-worker-classic-restore/{command.json,stdout,stderr,exit-code}`，源清单为同一 `environment/stage-bc-source.json`。stderr 中 cleanup 测试故意触发的 panic 由 `catch_unwind` 捕获，对应 stdout 测试结果为 ok；`nom` 警告仍存在。该结果只覆盖 B/C 冻结版本，后续 D/E 和第一批整体验收以最终 `85ec76d568` 验证为准。

## D/E：旧入口与断言迁移

范围为 `components/cloud_worker/src/classic_restore/{cse_build,source_download,prepare_execution,fixture,mod}.rs`。删除两个旧回调式构建入口及导出、失去调用方的 `finish_with_cleanup`、唯一使用旧输出类型的 `read_cse_rows` helper；保留实际 pull stream、可取消下载及 Prepare 流程。两个存储 mock 对 write hint、allocator 和取消的观测边界不同，本批不强行合并。

| 原断言 | 实际去向 |
| --- | --- |
| rewritten SST 的可读性、输出 ID、每文件 bounds/meta offset、完整物理行 | 原 `test_builds_readable_cse_ssts_from_rewritten_legacy_files` 直接调用 `table_stream` / `build_next`，复用 `read_regular_cse_rows` |
| `table.id() == file.id` | 删除同值回读：`InMemFile::new` 保存调用方 ID，`SsTable::id` 直接读该值，不验证 SST 内嵌身份；独立的 expected output IDs 检查保留 |
| 空 rewritten 输入 | `test_entry_owner_opens_pull_stream_once` 的 empty 分支 |
| converter sticky error | `test_entry_owner_reports_sticky_error_after_pull_stream_eof` |
| emit 错误优先于 converter sticky error | Prepare 新增 `test_upload_error_precedes_converter_sticky_error`，验证实际上传错误、分配/PUT 次数及清理 |
| 本地 default-only 输入 | 直接调用 `RewrittenLegacyEntries::new`，保留具体错误断言 |
| 外部正常/加密源的裁剪、转换、可读性、清理 | `test_prepare_task_returns_builder_metadata_and_max_ts_without_control_io` 对明文/密文双输入执行完整元信息、物理行、I/O 顺序及清理断言 |
| 外部输入裁剪后为空 | 原 `test_zero_crop_returns_empty_result_without_allocating` |
| 外部 converter 失败及部分完成输出 | 原 `test_conversion_error_cleans_source_after_publishing_completed_sst`，补充恰好一次 Allocate 和 PUT |
| 外部 default-only 输入 | Prepare 新增 `test_default_only_source_is_rejected_and_cleaned_before_target_io`，验证错误分类/操作、零目标 I/O 及清理 |
| wrong IV、checksum、rewrite、invalid CF/duplicate importer path、existing importer file | 保留原测试名称与具体错误/清理/不误删断言，直接验证下载边界 |

三个测试模块的函数数量为 cse_build 7→4、source_download 18→13、prepare_execution 11→13，合计 36→30；正常 Prepare 测试额外执行加密输入，不能只按函数数衡量场景覆盖。

主代理审查确认生产 Prepare、可取消下载、cleanup guard 和 publication 逻辑逐字节保持。实现代理的 5 个文件 rustfmt 与 `git diff --check` 通过，提交前逐文件 SHA-256 与冻结值匹配。提交时编译、迁移后测试及 E2E 待验收；本批未修改原始 E2E 证据或引入上传流程第二批改动。

最终冻结版 Worker 回归为 79/79，包含 HTTP integration 与迁移后的实际 Prepare 断言；从 B/C 的 85 项减少 6 个测试函数，与上述迁移清单一致。另有 12 项普通及 1 项 failpoint 定向测试通过，`make format` 退出 0 且源码无 diff。最终源码仍为 `85ec76d568`；21 个真实服务 case（另有 Worker 重启后 3 次独立复用 harness）和 18 个 BR 场景（12 次完整成功恢复、6 次主动取消）均完成本轮数据/时序验证。覆盖完整 10 万行及 AES 正常 BR、顺序/严格并发各三轮、多版本、Worker/Store 丢响应与重启、实际 Apply 暂停、split 及取消；故障日志 NEEDS_REVIEW 不计入日志门禁通过。

故障后独立 1,000 行完整恢复以及最终环境检查均 PASS / exit 0。五个容器恢复正常镜像，Store concurrency=2，自动注册两个真实 Worker，DFS 直连 MinIO，无活跃 failpoint、暂停 scheduler 或本轮故障代理；running/waiting=0，staging 为空，验收数据保留。主代理独立核对 `target/classic-restore-simplification/20260918-batch1/case-index.json` 的 143 个 SHA 引用及 `final-tools/SHA256.json` 的 105 份只读工具副本；逐 case 路径、原始结果和环境证据见验收报告。控制器失败尝试仍保留，不计入通过次数。大型证据与工具不加入产品提交，用户 `Cargo.lock` 的初始 SHA 保持不变。

## 第一批代码规模统计

统计固定比较 **E2E 已保存基线 `f6d96a1c7b` → 实施冻结版 `85ec76d568`**，不把原始工作区 E2E 保存提交的 +1,515 行计入简化增量。10 个 Rust 文件合计 +371/-4,010，净减 **3,639 行**。同一固定区间的两份文档合计 +61/-8，净增 53 行；本节及后续验收记录属于冻结版之后的文档更新，另行提交，不改变源码净减数。

下面按物理行计数，包括空行、注释和属性。内联测试段从顶层 `#[cfg(test)]` 紧接 `mod tests {` 起算到文件末尾；verifier 的 `#[cfg(test)] mod tests;` 两行计入测试段。独立 `fixture.rs` 和 `verifier/tests.rs` 全部计入测试。其余前置部分列为“生产/辅助段”，其中可能含测试专用 helper/字段，**不是通过 Rust AST 计算的纯生产有效代码行数**；注释计入所在段，避免将物理行缩减误解成运行时工作减少。

| 文件（相对对应 classic_restore 或 sstable 目录） | 生产/辅助段净差 | 内联测试段净差 | 独立测试净差 | 总净差 |
| --- | ---: | ---: | ---: | ---: |
| cloud_worker / cse_build.rs | -43 | -121 | 0 | -164 |
| cloud_worker / fixture.rs | 0 | 0 | -4 | -4 |
| cloud_worker / mod.rs | -6 | 0 | 0 | -6 |
| cloud_worker / prepare_execution.rs | 0 | +48 | 0 | +48 |
| cloud_worker / runtime.rs | -43 | -1 | 0 | -44 |
| cloud_worker / source_download.rs | -59 | -177 | 0 | -236 |
| cloud_worker / target_store.rs | -409 | -238 | 0 | -647 |
| kvengine / mod.rs | -4 | 0 | 0 | -4 |
| kvengine / verifier.rs | -1,791 | -2 | 0 | -1,793 |
| kvengine / verifier/tests.rs | 0 | 0 | -789 | -789 |
| **合计** | **-2,355** | **-491** | **-793** | **-3,639** |

生产/辅助段从 4,373 行降至 2,018 行，内联测试段从 2,527 行降至 2,036 行，独立测试从 1,306 行降至 513 行。测试总净减 1,284 行；其中未使用 verifier 的专属测试及声明占 791 行，其余主要来自旧入口和重复配置组合的迁移/删除。`prepare_execution.rs` 增加 48 行，体现断言迁入实际执行边界，而非直接删去覆盖。
