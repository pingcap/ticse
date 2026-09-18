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
| 已有 E2E 与方案基线 | 准备提交 | 精确保存既有 8 个工作文件及本记录，排除 `Cargo.lock` |
| A：未使用 verifier | 待实施 | 删除前检查全仓引用，相关编译与定向测试另行记录 |
| B/C：构建配置和目标存储 contract | 待实施 | 保留实际启动配置及请求边界检查 |
| D/E：旧入口与测试搭建 | 待实施 | 删除前记录独立断言迁移 |
| 第一批整体验收 | 未开始 | 需要定向回归、E2E、`make format` 和无 warning 的 `make clippy` |
| B1/B2：上传确认流程 | 未实施 | 不计入第一批，B2 须另行评审 |

## 开放门禁

基线的 `nom 2.2.1` future-incompatibility 警告尚未消除；不能将有警告的 Clippy 写为干净通过。精简前 E2E 报告中的时间差异常、固定 checksum Worker 依赖及日志例外仍按原结论保留。本轮暂未产生新的测试通过结论。
