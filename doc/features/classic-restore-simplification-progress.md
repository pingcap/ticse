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

## 批次状态

| 批次 | 状态 | 版本与验证 |
| --- | --- | --- |
| 已有 E2E 与方案基线 | 已提交 | `f6d96a1c7b`；保存既有 8 个工作文件及本记录，排除 `Cargo.lock`；+1,528/-13 行 |
| A：未使用 verifier | 代码审查通过，编译测试待验证 | 删除 3 个文件中的 2,586 行；仅删除实现、专属测试和模块声明 |
| B/C：构建配置和目标存储 contract | 待实施 | 保留实际启动配置及请求边界检查 |
| D/E：旧入口与测试搭建 | 待实施 | 删除前记录独立断言迁移 |
| 第一批整体验收 | 未开始 | 需要定向回归、E2E、`make format` 和无 warning 的 `make clippy` |
| B1/B2：上传确认流程 | 未实施 | 不计入第一批，B2 须另行评审 |

## 开放门禁

基线的 `nom 2.2.1` future-incompatibility 警告尚未消除；不能将有警告的 Clippy 写为干净通过。精简前 E2E 报告中的时间差异常、固定 checksum Worker 依赖及日志例外仍按原结论保留。本轮暂未产生新的测试通过结论。

## A：删除断言与检查

删除前对全仓 Rust、Cargo 和 build script 搜索 `verify_regular_sst`、`RegularSstVerify*`、`VerifiedSstMetadata`、`sstable::verifier` 和 `mod verifier`：引用仅在 verifier、专属测试及模块声明内，没有 feature 条件下的外部调用。模块为 `pub(crate)` 并显式允许 dead code。

删除实现 1,793 行、专属测试 789 行、模块注释/声明 4 行，总计 2,586 行。专属测试的断言随未接入的解析器整体移出；现有 SST reader/checksum、生产构建路径和 E2E 的物理 MVCC 检查器未修改。删除后再次搜索上述符号，Rust/Cargo/build script 中无残留引用。`git diff --check` 通过；编译、格式与 Clippy 等统一门禁由验收代理串行执行，尚未声称通过。
