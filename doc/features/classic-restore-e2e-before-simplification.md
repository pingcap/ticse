# Classic Restore 精简前 E2E 测试方案

状态：已执行并完成限定范围的行为基线验收。2026-09-16（UTC）。逐场景采用结果、失败记录、覆盖边界和未关闭门禁见[验收报告](/home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/SUPERVISOR-ACCEPTANCE.md)；本方案保留原测试目标，不替代结果记录。

目标：先证明当前完整实现的数据正确性和故障行为，冻结可复跑的基线，再逐项精简。测试通过不能证明任意代码都可删除；每项删减必须结合调用关系审查，并重跑对应场景。

## 1. 基线与范围

| 组件 | 本次规划时的版本 |
| --- | --- |
| CSE / TiKV / Worker | `d24de9c42b565de9966541b719cf0f88a5372118` |
| BR | `ab1f700263014726d50cc81db709b7930eb77842` |
| kvproto 正式依赖 | `698a8958f77440d7f54a1ec55f70d25ec4574711` |

这比代码量审计使用的 `dfb7415e48` 更新，已包含 Worker 错误分类、Store 最多六轮 Prepare、BR 最多十六轮文件批次重试。执行前重新冻结所有 HEAD、工作区差异、实际依赖、二进制摘要和容器 image ID；不能拿历史镜像验收新源码。现有 Cargo.lock 本地 override 不应被误提交或悄悄删除，正式基线优先在隔离构建目录使用已发布依赖。

本轮覆盖 Classic full snapshot → CSE 离线新表恢复。checkpoint resume、任意历史任务去重、在线恢复、生产规模性能不属于本轮新增能力；BR 中止用例不能解释成支持断点续传。保留现有超时与次数限制，不借测试引入新的产品总时限。

## 2. 测试分层与复用

| 层次 | 真实组件及用途 | 复用入口 |
| --- | --- | --- |
| BR 全链路 E2E | 真实备份、BR、PD、Store、Worker、对象存储、SQL；验收用户恢复及外层重试 | TiDB `br/tests/br_restore_region/run-manual.sh`、`fixture.py`、`capture.py`、`audit.py` |
| 服务链路 E2E | 直接发真实 RestoreRegion，使用真实 Worker、对象存储及三个 Store；精确控制相同 task ID、并发及响应丢失 | `scripts/docker-compose/run-classic-restore-region-smoke.sh`、`tests/cloud_engine/classic_restore_region.rs` |
| 定向集成回归 | 精确覆盖 Apply 暂停、snapshot/log GC、错误类型和重试计数，补充难以稳定观测的内部边界 | `classic_restore_retry.rs`、`classic_restore_region_errors.rs` 及 failpoints 套件 |

第三层使用 ControlledWorker 的用例不能计作“真实 Worker E2E”。真实恢复不能用预制 BuildResult 替代下载、转换、上传。已有单元和集成测试先全部保留，不在建立基线时同步删测试。

实施前先修正测试入口：

- 当前 Compose 请求没有设置 `restore_task_id`，重复恢复还放在 `--include-known-issues` 下。新增独立的稳定 ID 场景，重复请求固定同一 32 字节 ID；不同批次分配不同 ID。保留空 ID / fresh UUID 的历史实验及失败证据，不把它们改名当成新去重验证。
- BR 手工工具 README 中“自动重试不支持”的描述已过时；checkpoint resume 仍不支持。旧审计脚本的“每次只发一次”正常路径假设不能直接用于故障场景，应按逻辑批次、Region、attempt 关联。
- 当前 Compose smoke 强制恰好一个 Worker。正常用例可继续复用；轮换用例需独立 overlay 启动两个真实 Restore Worker，分别注册地址、staging 目录，验证 Store 发现两者。不要把 copr-worker 当第二个 Restore Worker。
- 现有 full-v1 历史通过记录只作为复现输入；新版本必须重新执行。`ignored`、编译通过、曾经通过均不算本轮 PASS。

## 3. 环境与固定数据

使用独立测试 Compose project：一个 PD、三个 Store、TiDB、两个 Restore Worker、MinIO；Classic 源集群只用于制作真实 BR 备份。每轮使用新目标 keyspace 或新隔离集群，保证原库名不存在。故障只作用于本轮组件、连接或对象前缀，不清理共享环境、不覆盖失败现场。

源备份和目标 DFS 分离 bucket/prefix；源对象默认只读。损坏、缺失、权限测试使用备份的独立副本或请求级故障注入，不修改冻结的正常样本。源码/二进制编译与用例执行分开计时。

| 样本 | 要求 |
| --- | --- |
| F1 最小样本 | 2 行短值，快速确认链路和观测工具可用 |
| F2 完整 SQL 样本 | 复用 32 行长短值、主键、二级索引、write/default CF 样本；至少两个非空目标 Region，源/目标表 ID 和 keyspace 发生重写 |
| F3 边界样本 | 真实备份或已有 SST fixture 覆盖范围外键、边界键、空裁剪结果、多版本键；用例明确哪些 MVCC 版本实际存在于备份，不假设 full backup 包含所有历史版本 |
| F4 加密与多文件样本 | 真实加密备份，显式凭证/密钥；数据足以产生多个输出 SST。先检查实际 CF、输出数、Region 数，不靠“数据量应该够大”推断覆盖 |

正常样本冻结 schema、逐行预期值、索引查询结果、对象清单及 SHA-256。不同版本对比复用同一源备份；不要求恢复生成的文件 ID、字节布局或表 ID 相同。

## 4. 所有成功用例共用的验收标准

1. **链路**：证明 BR 使用 RestoreRegion，真实 Worker 完成下载、转换、上传，Store 进入原 Ingest/Raft 路径。测试数据导入不回退到旧 Download/MultiIngest。审计关联逻辑批次/task ID、Region/epoch、Worker、输出文件与完成事件。
2. **SQL**：BR 退出 0 且 checksum 实际成功；逐行主键、字段、长度和摘要一致；强制二级索引查询与基准一致，EXPLAIN 证明使用索引，`ADMIN CHECK TABLE` 成功。
3. **KV/MVCC**：边界及范围外键正确；小型多版本样本在指定 read_ts 下读到预期结果。不能仅凭 SQL COUNT 或 Get 正确宣布没有重复导入。
4. **去重**：对指定 Region/task，关联每次 Worker 的输出文件集合与实际被接纳的文件引用；允许 Worker 多次构建和 orphan，但不允许重试产生的第二份输出再次安装。排除已有 compaction 产生的文件替换，按安装事件及来源关联，不简单比较整个 bucket 的文件总数。
5. **副本与资源**：三个 peer 达到相应 applied 状态后轮流转为 leader 验证读取；请求结束并等待后台执行收敛后，准入配额可复用，staging 无本轮残留，未产生非预期 panic/重启。

第 4 项需要新增或复用只读观测：优先已有 shard/file 元数据与测试可用引擎读接口，缺失时补最小 test-only observer。至少在小型重复任务场景中核对原始 MVCC 记录及文件引用；用保存的重复导入异常样本验证检查器确实能识别异常。普通 Scan 会合并相同键，不能作为唯一物理去重证据。若 Compose 环境无法取得该证据，则标记覆盖不完整，并保留定向引擎测试，不能用日志一句“deduplicated”替代。

## 5. 必跑场景

表中“重试”均指同一 BR 进程内，或直接 RPC 工具对同一逻辑任务重发。除专门的异 ID 正例外，同批 task ID 保持不变。

| ID / 层次 | 操作与故障位置 | 必须观察到的结果 |
| --- | --- | --- |
| E01 / BR | F1 后运行 F2，无故障 | 共用成功标准全部满足；至少两个非空 Region 和 write/default CF 真正参与，完成批次才记录 progress/checkpoint |
| E02 / BR + 服务 | F4 加密备份、多输出 SST；F3 边界及空输出 | 加密恢复数据正确，未使用 ambient 错误凭证；范围外键不进入目标；空输出不提交 Ingest、不登记新的 task ID |
| E03 / 服务 | 相同 ID 顺序重发，再并发发两次；Worker 实际重新构建不同文件 ID | 每组任务仅安装一份输出；并发请求最终收敛、无提前越过原 Apply 的成功；独立正例中不同 ID、不同合法批次均可执行 |
| E04 / BR | 同批涉及 R1/R2，确认 R1 已完成后，使 R2 返回一次路由/暂时错误 | BR 重扫 PD 并重做批次；R1 使用原 ID 去重，R2 完成；整批成功前不记录完成，最终 checksum/数据一致 |
| E05 / BR | Worker A 已接收 Prepare，在下载或构建中终止其进程；B 正常 | Store 在预算内改选 B，真实重做成功；A 未完成的输出不会安装，配额及临时文件在相应进程收敛/重启清理后恢复 |
| E06 / BR | A 的真实 Prepare 已上传成功，丢弃其 HTTP 成功响应，允许 B 重做 | 允许 fresh file ID 和 orphan；只向 Ingest 交付一份成功结果；迟到的 A 不造成第二次安装，不删除已引用文件 |
| E07 / BR | 分别在源 GET、目标 PUT 注入短暂网络/5xx 故障；另做“PUT 已落对象但响应丢失” | 故障解除后恢复成功；上传未确认且整个 Prepare 失败时不交付部分 BuildResult。分别记录底层 I/O 重试与完整 Prepare 次数；不强制必须回读成功，以允许后续用整任务重做替代发布兜底 |
| E08 / BR | 错误权限、缺失源文件、损坏 SST/错误密钥，分别触发真实错误 | BR 非零退出，保留明确分类；该失败不在 Store/BR 被当临时错误无限重做；没有该失败任务的部分 Ingest/完成记录。允许其他已完成批次仍有数据，不要求恢复事务回滚 |
| E09 / BR + 定向 | 两 Worker 持续不可用/繁忙；另验证连续 Internal、协议不兼容 | 单批 BR 最多 16 轮，每个 Store RPC 最多 6 轮 Prepare 选择/调用；Worker Internal 在 Store 层最多引起一次额外重试，最终返回 BR 的 gRPC Internal 不触发 BR 外层重试；不兼容停止。首次尝试计入预算，Worker 轮换不重置预算；最终失败且未标记批次完成 |
| E10 / BR | BR 缓存路由后切换 leader；另在 Prepare 已成功、Ingest 前变更 epoch | 返回结构化路由错误，BR 重新查询 PD；保持逻辑 task ID，不用旧 epoch 强行提交；最终数据正确，没有 Store 在 Ingest 失败后重新进入自己的 Prepare 循环 |
| E11 / 服务 + 定向 | 已 committed preprocess 更新 ShardMeta，暂停文件准备/Apply；发同 ID 请求，然后解除暂停 | task 记录代表已提交文件引用，重复任务不安装新输出；成功回调不能早于原 Apply 完成；后续有序操作不能越过暂停点。沿用旧本地错误处理，不要求新增 task-specific panic 或重下载换 ID |
| E12 / BR | Ingest/Apply 实际成功后丢弃 Store→BR 成功响应 | BR 使用同 ID 重试并最终成功，已接纳文件继续可用，无重复安装；另一次运行持续丢响应至失败，最终诊断保留“先前请求可能已生效”，不得报告已回滚/没有数据 |
| E13 / 服务 | 已接纳任务完成后依次切换 leader、重启相关 Store，再发同 ID | 去重记录持久；只接受原输出，所有 peer 数据正确；重启后的重复请求不产生第二份 MVCC 数据 |
| E14 / BR | 分别在提交前、已有部分 Region 提交后向 BR 发送终止信号 | 取消观察到后不再调度新的批次重试；允许已在途 Store/Worker 继续收敛。BR 非成功退出，不误记未完成批次；已提交文件/数据仍可用，停止并不回滚；在途任务结束后配额可用于独立新任务 |
| E15 / BR | 一个副本（包括 learner 的定向子例）报告不支持 retry capability；无故障对照全部支持 | 初始已知不兼容副本时，BR 在发送对应 RestoreRegion 前拒绝；无新恢复数据导入。后续轮次新发现副本重新检查；不宣称能力检查能原子阻止执行中降级 |

计数细节：固定一个批次、一个 Region，且每次都能实际选择 Worker 时，16×6 才是 96 次 Prepare 调用上界。没有 Worker 的轮次可能只有选择没有 HTTP；多 Region 批次也不能以总计 96 为上限。S3 SDK/DFS 内部重试另外计数。E09 采用单批单 Region 以免混淆，并用定向测试验证具体错误映射。

Split、snapshot/log GC 先复跑已有定向测试作为强制补充；若精简触及 task ID/metadata/Ingest/回调，则增加对应真实服务链路故障测试后才删除。这次不是借精简扩展到任意 A→B→A 历史任务交错去重。

## 6. 故障注入和观测实现

注入按本轮 task/Region/对象匹配，并记录“已命中”事件；未命中算 INCOMPLETE。先用现有网络代理、容器终止、PD leader 操作、已有 failpoint；没有精确入口时补最小 test-only hook。时序依靠“已接收/已上传/已提交/待回调”事件屏障，不用固定 sleep 猜位置。

丢响应要发生在真实后端完成之后；返回一个假的超时不能证明先前执行真的发生。HTTP/S3 用代理只切断指定请求响应，保留真实对象落地证据；BR gRPC 回调边界若代理无法精确识别，使用明确标记的 test-only response hook。实际 Worker 轮换通过观察 A 请求后再触发故障，避免随机调度导致根本没测到 A。

未知 Internal、协议不兼容等难以自然制造的分支可由受控响应测试验证，报告注明注入层次，不计入“真实依赖故障分类”覆盖。Apply 精确暂停等全局 failpoint 用例放在 `tests/cloud_engine_failpoints/` 串行执行；不并发运行 Cargo 命令。

记录最小事件集：run ID、逻辑批次/task ID、Region/epoch、BR attempt、Store Prepare 轮次、Worker 地址、文件 ID、故障命中/解除、Ingest 接纳及 Apply 完成。缺少现成计数器时补测试侧记录，不为本轮建立通用重试追踪框架。不要记录凭证、完整含认证请求或 cipher key。

## 7. 执行顺序与交付物

1. **准备入口**：固定版本及依赖；校准旧 smoke/task ID、文档、审计规则；搭建第二 Worker、故障注入和只读观测。先在 F1 验证采集器，不能一边删除实现一边修测试。
2. **正常基线**：执行 E01/E02；确认实际长值、索引、多 Region、多输出和三个 peer 的覆盖。缺数据覆盖先调整样本，不往下宣称全链路已验收。
3. **故障基线**：依次执行 E03–E15，加现有 split、snapshot/log GC、Apply 等待定向回归。每个时序敏感场景至少成功命中并通过三次；失败后重跑不能覆盖第一次失败记录。
4. **冻结结果**：保存基线二进制/镜像摘要、fixture、命令、退出码、日志、事件、对象及文件引用快照、SQL/MVCC 断言和逐场景结论。
5. **逐项精简**：先 verifier，再目标配置抽象，再旧包装器/mock；上传确认流程单独修改。每项形成独立可回退的提交，重跑下表对应集合，最后跑一次全套基线。若发现基线 bug，先单独修复并重建基线，不与删减混为一项。

执行时的分层安排：E05–E07 的每种 Worker/S3 时序故障在真实服务链路各命中三次，再分别补一次 1,000 行 BR 全链路恢复，验证外层集成及 SQL/checksum。报告分别记录这两层，不能写成 BR 各跑三次。E04、E10、E12 单次成功响应丢失和 E14 的时序重复仍在 BR 层执行。

| 精简内容 | 至少重跑 |
| --- | --- |
| 移出无调用 verifier | E01/E02、模块编译检查；不把 verifier 自测移出后用例数变少当作覆盖损失已解决的证明 |
| 简化目标配置/能力抽象 | E01/E02/E07/E08/E15；保留 cluster/backend/只读/加密等真实配置边界定向测试 |
| 移除旧构建包装器 | E01/E02/E05/E08；格式、范围、长值和取消 cleanup 定向测试 |
| 简化 PUT hash/HEAD/回读兜底 | E06/E07/E08/E12/E14；核对额外重做、orphan、上传成功契约和已引用文件可用性 |
| 合并测试 mock/helper | 所有直接受影响的测试，加 E01/E03；确认独有断言没丢，不按“绿灯数量”替代覆盖审查 |
| 精简集合最终验收 | E01–E15 及指定定向回归；时序用例按上述重复要求执行 |

每轮独占创建 `run-id/`：`manifest.json`、`commands/`、`events/`、`before/`、`after/`、`assertions/`、`report.md`。schema 固定、内容尽量复用现有 recorder/capture/audit。报告逐项写 PASS / FAIL / NOT RUN / INCOMPLETE，原始材料只在私有目录保存，分享摘要脱敏。

默认用例时限由测试 runner 提供，单独记录，不能改变产品退避来伪造次数通过。正常样本可沿用现有 900 秒外部限制；故障套件需覆盖真实 RPC 超时及全部退避，另定足够的 watchdog。超时记失败/结果不确定，不自动换新目标重跑并隐藏现场。

## 8. 允许开始删代码的条件

- E01–E15 及强制补充用例具有当前版本的实际结果；任何未运行、未命中或缺乏去重证据的必跑项都不算通过。
- 现有已知失败实验与应通过的新任务 ID 场景已经分开，没有通过跳过错误或放松数据断言制造绿灯。
- 准确记录失败批次可能留下部分数据、orphan 的处理边界、BR 中止不等于回滚、resume 仍禁用。
- 同一套输入、注入规则和行为断言可用于精简后的版本；断言不依赖即将删除的类名、helper 或固定内部调用方式。

这套方案是精简的行为基线，不是 GA 认证。MinIO 不能代替真实 S3/IAM/TLS/限流及生产性能验收；未完成的 GC 生命周期、长期故障及发布门禁应继续单列。E2E 也不能替代保留代码的格式/解析边界测试或所需的 format/clippy 检查。

## 参考入口

- [当前精简审计](../../target/review-report-20260916-classic-restore-pr6016-scope.md)（本地审计产物，源代码证据以固定提交链接为准）。
- [Compose RestoreRegion runner](../../scripts/docker-compose/run-classic-restore-region-smoke.sh)、[真实 Region 用例](../../tests/cloud_engine/classic_restore_region.rs)、[真实 Worker Prepare 用例](../../tests/cloud_engine/classic_restore_prepare.rs)。
- [去重回归](../../tests/cloud_engine/classic_restore_retry.rs)、[错误/轮换回归](../../tests/cloud_engine/classic_restore_region_errors.rs)、[Apply 等待回归](../../tests/cloud_engine_failpoints/classic_restore_retry.rs)。
- BR 工作树：`/home/hanzhen/tidb/br/tests/br_restore_region/`。
- 设计文档工作树：`/home/hanzhen/cloud-storage-engine/doc/classic-restore-offload/` 下的 `design/region-orchestrated/retry-design.md`、`plans/region-orchestrated/retry-s3-s5-implementation.md` 和首轮 BR 测试计划/报告。历史记录的未重试限制不能覆盖最新代码事实。
