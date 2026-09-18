# Classic Restore 上传简化执行与验收记录

日期：2026-09-18。依据：[执行计划](classic-restore-upload-simplification-plan.md)。状态：实现与约定行为验证完成，严格 Clippy 为 **NOT_CLEAN**，正式场景中的两处 clock ERROR 为 **NEEDS_REVIEW**，门禁未清，尚未完整放行。实施、版本记录和验证由子代理完成，主代理负责监督及独立核查。第一批结果保留在原报告，不计为本批通过。

## 版本与改动

| 版本 | 内容 |
| --- | --- |
| `88a0f57ee2f29da53251e83767ab106ac71e32eb` | 本批起点；回退 ref、工作区快照与用户文件 SHA 见执行计划 |
| `a1f6800aec51cf894cb29cc4c9aaac0bc7a5c40b` | 独立执行计划保护点 |
| `860163963e` | 计划纠正为实际最多 6 次 Prepare、Internal 最多一次重试；不修改产品预算 |
| `0799c14cbff9c289457b46e643794ac2a55c4db1` | 首个产品版本，删除 Restore 专用上传确认并迁移断言；随后构建发现新增 dead_code warning |
| `7356342735c73172033fe443d93bfe0709bebd51` | 删除无生产调用的 `source_or_build` helper，测试直接构造原错误类型；修复第一项新增 warning |
| `3a526e7396025a991566c662c7e5f43c007cc4ba` | 测试 DFS 记录意外 Read 并返回显式错误，以原 exact events 断言禁止读回，替代触发 async_trait lint 的 panic；最终冻结版，两个新增 warning 已消失 |

以上提交均带 signoff，未推送。产品提交前五个文件 SHA 与实现代理冻结值逐项一致，后续 warning 修复单独核对目标文件 SHA 并经主代理审查，`git diff --check` 通过。用户 `Cargo.lock` 保持原 SHA `f468cbe937f53c7e929041141b8f945ee2d48accdc5511bd3b633081f14f3ab7`、未提交。最新隔离 checkout `/tmp/cse-upload-3a526e7396` 位于修复后的冻结版，初始状态干净；正式 `Cargo.lock` SHA 为 `c7654195538989cd91d833ca6e33c00b8b3b03fd3e234b7f501b5820a5a04ef1`。初版的两项新增 warning 结果保留，不覆盖为新版通过，也不使用 allow 压制。

`publish_sst` 现在只调用一次 Restore 层 PUT，成功后检查远端大小；失败立即返回既有分类错误。删除 SHA-256、读回及同 ID 二次 PUT，移除专用读接口和局部 `Conflict` 分支。正式协议及指标标签仍保留；DFS 内部重试、源校验、SST checksum、Store 重试与 Raft/Apply 均未改动。维护指南只替换失实的上传确认描述。

固定区间 `860163963e` → `3a526e7396`，四个 Rust 文件 **+149/-461，净减 312 行**；维护指南 +3/-3。按顶层 `#[cfg(test)] mod tests` 边界统计物理行（含注释、空行，非 AST 有效代码）：生产/辅助段净减 173 行，内联测试净减 139 行。后续维护指南的重试措辞修订属于文档收尾，不改变 Rust 净差。

| 文件（相对 `components/cloud_worker`） | 增加 | 删除 | 净差 |
| --- | ---: | ---: | ---: |
| `src/classic_restore/target_store.rs` | 96 | 404 | -308 |
| `src/classic_restore/prepare_execution.rs` | 53 | 41 | +12 |
| `src/classic_restore/service.rs` | 0 | 1 | -1 |
| `src/server.rs` | 0 | 15 | -15 |
| `MAINTAINER_GUIDE.md` | 3 | 3 | 0 |

撤销产品时先核对工作区，逆序选择性 `git revert 3a526e7396025a991566c662c7e5f43c007cc4ba`、`git revert 7356342735c73172033fe443d93bfe0709bebd51`、`git revert 0799c14cbff9c289457b46e643794ac2a55c4db1`，保留计划及证据作为历史记录并标明对应版本。不要 reset/clean 或覆盖用户 `Cargo.lock`；发生冲突时人工处理，不自动丢弃其他修改。

## 断言迁移与审查

| 旧断言/实现 | 本批去向 |
| --- | --- |
| PUT 后读回确认、同 ID 第二次 PUT、两次失败封闭返回 | `returns_put_error_without_confirmation_or_retry` 的三种失败：未写 generic、未写 typed、已写 typed；精确仅一次 PUT，无失败后读回/size，检查遗留对象 |
| 内容冲突与大小错误 | 内容冲突分支随读回删除；`rejects_wrong_size` 保留大小错误；局部 Conflict 测试移除，正式协议不删 |
| 过大对象有界读回、adapter 读大小上限 | 专属读接口整体删除；测试 DFS 的 `read_file` 记录 Read 并返回错误，exact events 断言禁止读回；canonical create/size 参数断言保留 |
| 成功 PUT 后 size 依赖错误 | `size_errors_keep_their_category_after_successful_put` 四种错误覆盖 generic、missing、typed permanent、typed transient |
| 上传失败后的源清理 | `upload_failure_after_partial_publication_cleans_source_without_result` 覆盖首文件成功、第二文件写前失败及写后响应丢失；无部分成功结果/第三输出，精确事件并检查清理 |
| 上传错误优先于 converter sticky error | 保留错误优先级，按新流程断言一次 PUT |

正常路径、永久拒绝、取消、size 失败清理和新文件 ID 断言保留。主代理已完整审查五文件 diff 和迁移关系；实现代理 rustfmt 通过，但不能替代冻结版 `make format`、`make clippy` 及实际运行结果。

## 本批验证状态

证据根目录：`target/classic-restore-upload-simplification/20260918T074449Z/`。正式行为验收覆盖 12 次独立真实执行，另保留未通过尝试：五次直接服务故障、七次 BR（正常、AES、403、三次 Store 丢响应、最终复用）；403 同时出现在服务视图，但只计一次。全部使用新执行结果，控制器与输入的复用记录来源和 SHA；第一批冻结目录保持原状。

| 门禁 | 当前状态 |
| --- | --- |
| 后端契约与源码审查 | 已核查，接受条件仍是 PUT 成功加大小正确；S3/Azure 依据及 Azure 错误分类限制见计划 |
| Worker、HTTP 映射、Store 预算定向 | 最终版 Worker 75/75、server 10/10、Store 3/3；覆盖实际六次总预算、Internal 一次重试、永久错误终止、轮换及 permit 释放 |
| `make format` | PASS，最终冻结版已完成 |
| 严格 `make clippy` | **NOT_CLEAN**：最终 `v2-clippy` exit 0；主代理及独立审查确认本批两个新增 warning 均消失，唯一 warning 仍为既有 `nom 2.2.1` future-incompatibility，不计干净通过 |
| 正常 1,000 行 BR 与 AES 32 行 | SQL/索引/checksum、三 peer 物理及三 leader 查询通过；normal 数据 PASS、clock 日志 NEEDS_REVIEW，AES 全部 PASS |
| 部分发布及实际成功 PUT 响应丢失后自动重做 ×3 | `upload-drop-1-r3`、`upload-drop-2`、`upload-drop-3` 数据/时序通过；每轮目标 PUT 十次真实成功响应被丢弃，九次 DFS 内部重试耗尽后 Prepare 返回 unavailable，首次 RestoreRegion 内自动重做并使用新文件 ID；三 peer 无重复物理 key/version |
| 503-before-PUT 与真实 Worker 切换 | 各一轮通过；503 十次失败耗尽 I/O 重试后自动重做；rotation 从实际 Worker A 切到 B。只完整成功文件集合进入 Ingest |
| 永久 403 | 按 task/Region 独立补验通过：失败 Region 2516 仅一次 Prepare、无重试/安装；其余成功批次允许留下 250/1,000 行。对象归属依赖单一注入 403、单一 Worker permission_denied 和另两次 Prepare 成功的因果推断，没有直接关联失败 file ID 与 task 的日志；不代表全批次回滚 |
| Store 成功响应丢失 ×3 | 三份独立 1,000 行恢复的数据/时序和三 peer 物理检查通过；第 1 轮 clock 日志 NEEDS_REVIEW，第 2/3 轮日志通过 |
| 故障后独立 1,000 行恢复与环境/资源 | 最终恢复数据/日志、三 peer 物理和三 leader 查询 PASS；环境 v2 检查 PASS：正常镜像、Store concurrency=2、两个真实 Worker 自动注册、无暂停 scheduler/failpoint/本轮代理，running/waiting=0、staging 为空。源数据生成进程已 STOPPED，保留数据与证据 |
| 故障日志独立审查 | normal 的 tikv-1（08:28:15.419 UTC）及 StoreDrop 第 1 轮 tikv-3（08:41:03.688 UTC）clock ERROR 仍 NEEDS_REVIEW；注入相关日志需按对象和时间窗归属，不使用全局 ERROR 白名单 |

核心上传故障采用三行服务样本，实际生成三个 SST；失败执行前两个对象可留在 DFS，重做生成三个新 ID。物理检查比较首次成功和稳定 task 重放后的三 peer 文件引用及精确 key/version/value，未引用的失败输出不混入安装集合。自动重试发生在第一次客户端 RestoreRegion 完成之前，后续显式重放单独验证去重，不冒充 TiKV 自动重试。

## 证据、失败尝试与限制

上述根目录下，`environment/commands/v2-*` 保存最终构建与测试命令和原始退出码，`environment/directed/results.json` 索引三项定向测试。正常/AES/最终恢复见 `br/accepted-upload-{normal,aes,final}/result.json`，服务故障见对应 `service/<case>/result.json`，Store 丢响应见 `environment/store-drops/results.json`；最终环境及六个运行时二进制/源进程退出见 `environment/final-environment-v2/result.json`、`environment/terminal-state/result.json`。永久错误以 `br/permanent-upload-403-regex-v2/result.json`、`region-matcher-control.json` 及独立 `reviews/permanent-scope-raw/{run.json,stdout}` 为准；成功 Region 2512/2540 的日志正对照证明 matcher 可命中，失败 2516 无 ingest。

最终[证据索引](../../target/classic-restore-upload-simplification/20260918T074449Z/case-index.json) SHA-256 为 `9ad286f22b2284ca876993fca8c84947aaf2613395a8d1bc6c4c52778591dbed`；131 份[冻结工具清单](../../target/classic-restore-upload-simplification/20260918T074449Z/final-tools/SHA256.json)的 SHA-256 为 `36330049df08c657da77a313ee07ebdd286180f52b6b635116c66a019c480593`。主代理独立复算两份清单合计 224 个引用文件的 SHA 与大小全部吻合。另有七项间接工具及二进制来源的[依赖补清单](../../target/classic-restore-upload-simplification/20260918T074449Z/final-tools-supplement/manifest.json)，SHA-256 为 `d789fe3392d01cb4d01abac66af850acf7f2ab6c6a5dbfcf309b43d1a10a643d`。[独立审查报告](../../target/classic-restore-upload-simplification/20260918T074449Z/reviews/independent-final-review.md)覆盖五个直接服务场景、403 目标范围补验和三次 Store 丢响应的原始因果及物理证据；对应 61 项[审查清单](../../target/classic-restore-upload-simplification/20260918T074449Z/reviews/independent-review-manifest.json) SHA-256 为 `30fd40bb1bee7141d08c534b5acd9e26f119a2c65090cfca197ebd86791bce4b`，独立保存，不改写原索引。

- 首轮 `upload-drop-1` 已得到实际故障与正确物理数据，但控制器错误要求未参与 Worker 也发出 running gauge；不算正式通过，其日志另有 08:29:32.735 UTC clock ERROR，仍保留开放。`upload-drop-1-r2` 遇 PD 主动转移 leader，固定 leader harness 收到 NotLeader；保留失败，正式 r3 临时暂停相关调度，结束后恢复。没有用人工补发首次 RPC 伪造自动 Prepare 重试。
- 原 403 控制器把三个 Region 的并行 Prepare 总数当成同一任务重试；追加按 task/Region 的检查。早期补验的日志 regex 未适配实际格式，修正后以成功 Region 作正对照；原失败和旧补验都保留，不能只引用旧 PASS。
- 初版严重日志扫描遗漏 slog 的 `ERRO` 格式；随后按完整原日志补核，仅对精确故障对象及时间窗内的预期 ERRO 作归因，原结果不覆盖。
- 初版构建的两项新增 warning 分别通过两个小提交修复；0799 仅执行环境预检，未运行正式恢复。最终环境首个 checker 残留上一批 SHA，失败后 v2 从本批 manifest 取值复验；不修改失败记录。
- 故障 Worker 的 DFS 设置为九次重试、10ms 起始退避，保留十次真实网络尝试，但未覆盖默认 500ms 退避约 511 秒的整段耗时。正常阶段使用正常配置；这不是默认超时预算或性能结论。服务注入时人工隔离注册与调度；最后恢复正常自动注册和环境。
- 永久 403 的失败任务不安装，不代表整次 BR 原子回滚；已完成的其他 Region 可以保留数据。Azure 错误字符串化、真实云 IAM/TLS、GC、默认长退避与 GA 条件仍未由本批证明。

数据/时序及最终证据核验已完成；严格 Clippy 和 clock 日志仍是开放门禁，不作整体 PASS 或 GA 放行结论。
