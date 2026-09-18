# Classic Restore 简化执行记录

日期：2026-09-18。依据：[简化方案](classic-restore-simplification-plan.md)。实施由子代理完成，主代理审查改动与验收证据；本记录不把提交成功等同于测试通过。

## 起点与回退保护

- 分支：`agent/classic-restore-offload-converter`。
- 初始 HEAD：`d24de9c42b565de9966541b719cf0f88a5372118`。
- 本地保护分支：`rollback/classic-restore-before-simplification-20260918T055727Z`，指向初始 HEAD。
- 初始工作区快照：`target/classic-restore-simplification-baseline-20260918T055727Z/`（目录权限 `0700`）。包含 9 个已有修改/未跟踪文件的内容副本、`tracked.patch`、`index.patch`、版本和分支信息、`manifest.json` 及 `SHA256SUMS`；复制后逐文件验证 SHA-256。
- 用户的 `Cargo.lock` 覆盖保持未提交，初始 SHA-256 为 `f468cbe937f53c7e929041141b8f945ee2d48accdc5511bd3b633081f14f3ab7`。不删除该覆盖，也不把它混入本轮提交。
- 不写入或改动外部冻结 E2E 归档；新增证据使用独立目录。

先单独保存已有 E2E 工具、测试和三份文档，再按 A、B/C、D/E 分批提交。所有提交带 signoff，不推送远端。基线保存提交只是记录已有状态，不代表本轮格式、Clippy 或回归门禁已经通过。

需要撤销某批时，先确认工作区状态，按逆序选择性 `git revert <commit>`；如有冲突，结合本记录及快照人工处理。不要使用 `reset --hard`、`clean` 或覆盖整个工作区的恢复命令，避免丢失用户的依赖覆盖与其他改动。初始未提交内容保存在上述快照，按需逐文件比对取回。

`f6d96a1c7b` 是已保存 E2E 工具/测试/方案的保留点。通常只撤销后续简化提交，按最新批次到 A（`b0b8a29bd7`）的逆序进行，保留该 E2E 基线；不需要撤销基线保存提交。各批次包含产品改动及相应文档，按完整提交回退后再核对记录。

## 批次状态

| 批次 | 状态 | 版本与验证 |
| --- | --- | --- |
| 已有 E2E 与方案基线 | 已提交 | `f6d96a1c7b`；保存既有 8 个工作文件及本记录，排除 `Cargo.lock`；+1,528/-13 行 |
| A：未使用 verifier | 已提交；代码审查及定向测试通过，整体门禁未完成 | `b0b8a29bd7`；删除 3 个文件中的 2,586 行；SST 120/120、legacy ingest 4/4 |
| B/C：构建配置和目标存储 contract | 已提交，代码审查通过；编译测试待验收 | `ea8e5add30`；4 个 Rust 文件 +193/-917，净减 724 行 |
| D/E：旧入口与测试搭建 | 已实施，代码审查通过；编译测试待验收 | 5 个 Rust 文件 +178/-507，净减 329 行；独立断言迁移见下表 |
| 第一批整体验收 | 未开始 | 需要定向回归、E2E、`make format` 和无 warning 的 `make clippy` |
| B1/B2：上传确认流程 | 未实施 | 不计入第一批，B2 须另行评审 |

## 开放门禁

基线的 `nom 2.2.1` future-incompatibility 警告尚未消除；不能将有警告的 Clippy 写为干净通过。精简前 E2E 报告中的时间差异常、固定 checksum Worker 依赖及日志例外仍按原结论保留。本轮定向测试结果按批次记录，不等同整体门禁通过。

核查发现方案原先对目标加密拒绝的描述失实：`TargetEncryptionProfile::Enabled` 仅用于人工 contract 测试，生产 factory 固定 `Disabled`、builder 固定 `None`。Worker 启动、Store RestoreRegion 和 worker protocol 未建立独立的目标加密拒绝边界；worker protocol 的 cipher 校验服务于源备份。B/C 删除未接入的目标加密 contract，保持输出行为及源备份解密不变；目标加密支持或生产拒绝是现有缺口，须另行设计，不能声称已被本批测试覆盖。

## A：删除断言与检查

删除前对全仓 Rust、Cargo 和 build script 搜索 `verify_regular_sst`、`RegularSstVerify*`、`VerifiedSstMetadata`、`sstable::verifier` 和 `mod verifier`：引用仅在 verifier、专属测试及模块声明内，没有 feature 条件下的外部调用。模块为 `pub(crate)` 并显式允许 dead code。

删除实现 1,793 行、专属测试 789 行、模块注释/声明 4 行，总计 2,586 行。专属测试的断言随未接入的解析器整体移出；现有 SST reader/checksum、生产构建路径和 E2E 的物理 MVCC 检查器未修改。删除后再次搜索上述符号，Rust/Cargo/build script 中无残留引用。`git diff --check` 通过；编译、格式与 Clippy 等统一门禁由验收代理串行执行，尚未声称通过。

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

主代理已审查 B/C，确认 `publish_sst` 及其 helper 和 Prepare 主执行逻辑逐字节保持；未采用第二批上传语义改变。实现代理对上述 4 个文件运行 rustfmt，`git diff --check` 通过；提交前 SHA-256 与实现代理冻结版本逐项匹配。Cargo 编译、测试及仓库整体格式/Clippy 门禁尚待验收。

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

主代理审查确认生产 Prepare、可取消下载、cleanup guard 和 publication 逻辑逐字节保持。实现代理的 5 个文件 rustfmt 与 `git diff --check` 通过，提交前逐文件 SHA-256 与冻结值匹配。编译、迁移后测试及 E2E 待验收；本批未修改原始 E2E 证据或引入上传流程第二批改动。
