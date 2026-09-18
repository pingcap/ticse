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
| B/C：构建配置和目标存储 contract | 已实施，代码审查通过；编译测试待验收 | 4 个 Rust 文件 +193/-917，净减 724 行；保留实际启动配置及请求边界检查 |
| D/E：旧入口与测试搭建 | 待实施 | 删除前记录独立断言迁移 |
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
