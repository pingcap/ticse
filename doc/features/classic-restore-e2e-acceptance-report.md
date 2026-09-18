# Classic Restore E2E 测试验收报告

编制日期：2026-09-17（北京时间）。测试批次：`20260916-baseline`（UTC）。

用途：验收当前 Classic full snapshot → CSE 恢复实现，并作为后续代码精简的行为基线。本文根据已冻结的执行记录和独立复核编写，不代表重新执行了一轮测试。

## 1. 验收结论

**技术验收建议：在本文列明的范围及例外下，通过精简前行为基线验收；不作为 GA 放行结论。**

在采用的用例中，未发现新 RestoreRegion 路径的数据正确性回归、相同任务重复安装或部分 Prepare 结果被安装的问题。正常恢复、故障重试、去重、路由变化、进程终止以及故障后复用均取得了实际执行证据。

保留以下限制，不能用后续重跑通过覆盖：

- 双 Worker 停机用例的重试预算和数据检查通过，但原严格日志门禁失败；21 条后台 compaction ERROR 已逐条归因为本轮主动停机的副作用。
- 切主首轮出现一次尚未定位的时间差异常，原轮严格日志检查失败；采用另外三轮完整通过的结果。
- 现有 `nom 2.2.1` 依赖仍触发未来不兼容警告，严格无 warning 的构建门禁未通过。
- 本测试配置的 checksum 依赖固定 Worker A；已经验证 B 接管恢复任务，但未证明 A 持续停机时整个 BR 作业仍可完成。

完整采用/排除清单见[用例索引][cases]，独立复核依据见[执行验收总报告][supervisor]。

## 2. 版本、环境和工作范围

| 项目 | 实际测试基线 |
| --- | --- |
| CSE / TiKV / Restore Worker | `d24de9c42b565de9966541b719cf0f88a5372118` |
| BR | `ab1f700263014726d50cc81db709b7930eb77842` |
| 正式 kvproto | `698a8958f77440d7f54a1ec55f70d25ec4574711` |
| 源端 | 独立 Classic TiDB 集群，制作真实 BR 备份 |
| 目标端 | 独立 NextGen Compose 集群：PD、TiDB、三个 Store、两个真实 Restore Worker、MinIO |
| 依赖和构建 | 使用正式依赖的隔离构建；实际二进制、镜像、测试源码及配置均保存摘要 |
| 执行与复核 | BR、服务链路、环境三个子代理执行；主代理审查测试方法并独立核对关键原始证据，子代理之间交叉复核 |

本轮修改测试工具及测试代码，没有修改恢复产品逻辑或重试策略，没有进行代码精简、提交或推送；用户已有的 `Cargo.lock` 改动保持原样。

以下配置只用于特定测试，结果中不隐去这些差异：

- Apply 暂停测试使用已存在的 failpoint，测试镜像启用相应 feature；Store 并发准入临时设为 4，以容纳第三个等待请求。正常值为 2。
- 部分上传失败测试将 Worker A 的 `target-sst-size` 临时设为 `1B`，让小样本产生多份真实 SST。
- 使用 HTTP/gRPC 代理注入指定故障或等待屏障；正常对照和日志用于验证代理行为。测试未缩短产品超时或退避。

最终恢复正常镜像、自动发现两个 Worker、直连对象存储及默认配置后，再执行独立完整恢复。环境和来源记录见[环境报告][environment]。

## 3. 数据规模和验收方法

| 数据集 | 实际规模 | 作用和结果 |
| --- | --- | --- |
| 最小冒烟 | 2 行 | 链路可运行，但源/目标表 ID 恰好相同；不作为表 ID 重写通过证据 |
| 完整 SQL 样本 | 32 行，131,195 字节逻辑载荷，9 个备份 SST | 长短值、主键、二级索引、write/default CF；目标 5 个 Region，包含实际表 ID 重写；通过 |
| 多文件大样本 | 100,000 行，420,068,059 字节逻辑载荷，约 401 MiB | 备份对象 322,154,078 字节，约 307 MiB，33 个备份 SST；目标 16 个记录 Region 和 1 个索引 Region；通过 |
| 加密备份 | 32 行，真实 AES-256-CTR 备份 | 正确密钥恢复通过；错误密钥另做失败用例 |
| BR 故障样本 | 通常 1,000 行，约 4 MiB，包含二级索引 | 正常初始形态为 9 个 Region；分裂后按实际 Region 集合验收 |
| 单批预算样本 | 1,000 行，无二级索引，不预分裂 | 排除多个批次交错对重试计数的干扰；不是用它替代索引验收 |
| 服务链路样本 | 通常 3 条记录；另有多版本和不同批次样本 | 精确验证并发、Apply 等待、重复请求、边界及部分上传失败 |

成功恢复的检查不只依赖退出码或 SQL COUNT：

1. **链路**：记录 BR RestoreRegion、真实 Worker 下载/转换/上传、返回文件及 Store 安装事件，核对 task ID、Region、实际 Worker 和文件集合。
2. **逻辑数据**：BR checksum、逐行字段与摘要、强制二级索引查询及执行计划、`ADMIN CHECK TABLE`；正常样本和最终复用还切换三个 Store 为 leader 验证读取。
3. **物理数据**：读取三个 peer 实际引用的 SST，遍历最新及历史版本，核对 `(key, timestamp)` 数量。BR 样本核对完整记录和索引 handle 集合；服务样本还核对实际值。大样本没有只抽查部分 Region。
4. **失败边界**：区分 Worker 上传成功、Prepare 成功、Store 接受和 Apply 完成；失败任务检查无部分安装，其他任务已经完成的数据允许保留。
5. **资源及日志**：核对进程身份、实际信号、准入和运行计数、staging 清理，以及 BR stdout/stderr 和组件日志。尚未产生的惰性指标记录为 `NOT_EMITTED`，不伪记为零。

物理检查器用真实旧路径作反例校准：同一备份换 UUID，重新 Download → MultiIngest 后，3 条 MVCC 记录变成 6 条物理记录，检查器正确报错。该结果是[预期反例][negative]，不是新路径回归。

## 4. 已执行场景和结果

“通过”指表内所述断言通过。永久错误、预算耗尽和主动终止用例预期 BR 失败退出，不要求退出码为 0。服务链路 E2E 直接发 RPC，但仍使用真实 Store、Worker 和对象存储；受控 Worker/client 的定向回归另列于第 6 节。

| 编号 | 做了什么 / 次数 | 实际结果 | 判定及证据 |
| --- | --- | --- | --- |
| E01 正常恢复 | 完整 SQL 样本及 10 万行大样本分别完整恢复 | checksum、SQL、索引、三副本物理记录和切主读取一致 | 通过；[BR 结果][br-results] |
| E02 加密、边界、空输出、多版本 | 加密 BR 恢复；真实服务边界和显式多版本输入；定向补充稳定 ID 空输出 | 加密恢复正确，边界外记录未导入，多版本按时间戳读取正确；稳定 ID 空输出不登记由定向测试证明 | 分层通过；真实空请求未携带稳定 ID，不冒充同一条 E2E 覆盖了全部断言；[服务覆盖][service] |
| E03 同 ID 顺序/并发请求 | 顺序 3 次、严格并发屏障 3 次；另测同 Region 不同 ID 的两个合法批次 | 相同 ID 的真实 Worker 新输出只安装一份，三 peer 物理数据不重复；不同 ID 的合法批次均能安装 | 通过；[顺序复核][sequential]、[服务覆盖][service] |
| E04 同批部分 Region 已成功后重试 | BR 3 次：实际分裂后，R1 成功，R2 暂时失败，再重做批次 | 保持原逻辑 ID，R1 去重、R2 完成；最终 10 个 Region 的三 peer 数据完整，整批完成事件只有一次 | 通过；[路由/部分完成/取消复核][routing] |
| E05 终止 Worker | 服务 3 次、BR 完整链路 1 次采用轮次；A 正在执行时实际 SIGKILL，B 接管 | B 完成恢复；服务用例还验证重启 A 后清理与独立任务复用；BR 在全部恢复 RPC 成功后恢复 A 完成 checksum | 限定范围通过；不证明固定 checksum 依赖也能切换；[BR 最终采用轮次][worker-kill] |
| E06 丢失 Worker 成功响应 | 服务 3 次、BR 1 次；A 真实上传成功后丢弃响应，B 重做 | A 的输出未安装，B 的新输出成为唯一结果；BR 完整链路此例无外层重试 | 通过；[独立复核][worker-drop] |
| E07 S3 I/O 故障 | GET 503、PUT 503、PUT 实际成功但响应丢失，各服务 3 次和 BR 1 次 | 同对象 I/O 在原 Prepare 内恢复；远端文件可读，实际引用数据正确 | 通过；[服务覆盖][service]、[BR 结果][br-results] |
| E07 补充：部分上传后整次 Prepare 失败 | 服务 3 次：首文件 PUT/HEAD 成功，第二文件 PUT 403 | 真实 Worker/Store 返回 PermissionDenied，三个 peer 无部分安装；解除故障后人工原样重发，完整 3 份 SST 安装；再次同 ID 重放产生的另 3 份新 SST 不安装 | 通过；人工重发不是产品自动重试永久错误；[主代理复核][partial]、[组件日志复核][partial-logs] |
| E08 永久错误 | 缺失对象、损坏 SST、错误密钥、权限拒绝，BR 各 1 类 | 明确分类并失败退出；失败任务不被当临时错误反复执行，无该任务的 Ingest；其他已完成批次允许保留部分数据 | 通过；[BR 结果][br-results] |
| E09 重试耗尽 | 受控 Busy 1 次；两个真实 Worker 持续停机 1 次；均用单批样本 | 每例 16 次 RPC、15 次 BR 重试后自然失败；不可用例每 RPC 有 5 条 Store 重试事件，对应含首次的 6 轮选择；失败 Region 三 peer 无数据 | 预算通过、日志有明确例外，见第 5 节；[独立审计][budget] |
| E10 切主/epoch 变化 | 切主采用 3 个完整通过轮次；Prepare 已成功后实际 split 3 次 | 真实 NotLeader/EpochNotMatch；BR 重查 PD、保持逻辑 ID，最终数据完整；Ingest 路由错误未让 Store 回到自己的 Prepare 重试循环 | 采用轮次通过；首轮时间异常保留失败；[路由复核][routing]、[Prepare 后 split][split] |
| E11 Apply 暂停 | 服务 3 次：真实 Apply 暂停，发送重复及第三个同 Region 请求 | 实际暂停栈和调试器脱离后等待证据完整；回调未提前成功，解除后成功；4 份真实输出只安装一份 | 通过；允许 Worker Prepare 提前执行，不要求所有计算串行；[独立复核][apply] |
| E12 丢失 Store 成功响应 | 单次丢失 3 次；持续丢失至预算耗尽 1 次 | 单次丢失后同 ID 重试成功；持续丢失时后端成功 16 次，BR 自然失败并提示先前请求可能生效，但三 peer 仍只有一次安装、1,000 条记录 | 通过；[持续丢响应复核][store-drop]、[BR 结果][br-results] |
| E13 已完成任务后 Store 重启 | 三个 Store 各实际重启一次，再发同 ID | 新进程/心跳/切主证据完整；重启后仍只引用原输出，三 peer 物理数据一致 | 通过；[服务覆盖][service] |
| E14 BR 终止 | 提交前 3 次、部分完成后 3 次，向实际 BR 进程发送 SIGTERM | 前者三个 peer 无恢复文件；后者最终保留 625/625/500 行，在途工作允许收敛；取消观察到后不再新调度重试 | 通过；不回滚、不证明断点续传；[独立复核][routing] |
| E15 能力检查 | 控制真实 GetMode 响应中的能力位为 false；另做定向 learner/新发现副本检查 | BR 自然失败，零 RestoreRegion、零 Worker Prepare，目标表未创建 | 协议与定向通过；不是旧版本二进制混部测试；[独立复核][capability] |
| 故障后完整复用 | 双 Worker 停机后 1 次；全部部分上传补测并恢复正常配置后再 1 次 | 每次 1,000 行、9 个 Region，SQL/index/checksum、三 leader 读取与三 peer 物理记录完整；任务 ID 与此前测试不重复，资源清理完成 | 两次均通过，无错误豁免；[首次复用][reuse-first]、[最终复用][reuse-final] |

E05–E07 的“三次”主要是服务层精确时序重复，每种故障的 BR 扩大样本闭环另做一次；没有把服务层次数写成 BR 全链路次数。

## 5. 需要验收人明确接受或继续跟踪的问题

| 事项 | 观察事实 | 验收处理 |
| --- | --- | --- |
| checksum 的 Worker 依赖 | 测试配置把 `/coprocessor` 固定到 A；B 完成恢复任务后，仍需恢复 A 完成 checksum | E05 只接受恢复任务接管结论；核实生产配置是否有相同依赖，再判断整个作业的高可用性 |
| 时间差异常 | 切主首轮 `time.rs:506` 报 `monotonic time jumped back`；早于首个 RestoreRegion RPC 约 3.23 秒，具体调用来源未知 | 原轮严格日志失败保持不变；继续定位，不能据时间先后或重跑成功宣称已排除产品问题；[诊断][time-error] |
| 停双 Worker 的 compaction ERROR | 18 条远程 compaction 连接失败、3 条本地 fallback 禁用；逐条对应实际停机 Worker，涉及其他两个 Region | E09 标记为预算通过并伴随预期注入副作用；原严格日志 FAIL 保留，不作为其他用例通用的 ERROR 白名单 |
| 预算耗尽耗时 | 两 Worker 持续不可用时，16 次 BR 尝试约耗时 11 分钟；未修改超时/退避，非外部 watchdog 终止 | 符合本轮按次数限制的设计；不承诺固定总时限。96 是 Worker 选择循环次数，不是测得的 HTTP 请求数 |
| BR 取消后的不完整表 | 部分提交后可能保留全部 1,000 条索引，但记录只有 625 或 500 行 | 属于中止不回滚的行为；目标表不能按恢复完成验收，也不能直接视为可用完整表 |
| 部分上传的孤儿文件 | 失败 Prepare 的第一份 SST 真实存在，但未被任何目标 peer 安装 | 本轮接受“允许孤儿、禁止部分安装”；没有验收这些对象的长期 GC 回收 |
| 构建警告 | `make clippy` 退出 0，无新增 clippy 诊断，但有既有 `nom 2.2.1` 未来不兼容警告 | 严格无 warning 门禁为 `NOT_CLEAN`，不能写成全部构建门禁通过 |

## 6. 定向回归和测试可信度

- CSE 现有定向回归共 **39 次通过**：去重/重启/分裂/snapshot/Apply 相关 6 个测试各 3 次，错误分类/取消/epoch/Worker 重试相关 7 个测试各 3 次。这些受控依赖测试与真实 Worker E2E 分开统计。
- BR 四组定向测试通过，补充重试预算、永久错误、最终 gRPC Internal 不触发外层重试、能力检查及新发现副本检查。Worker Internal 在 Store 层最多额外重试一次，不等同 BR 也重试 Internal。
- 物理 SST 检查器的历史版本测试通过，且有前述旧路径重复导入的真实反例校准。
- BR 测试工具 7 个 Python 测试及 `make lint` 通过；代理有协议、错误及屏障回归。改正长请求代理后，还做了约 75.2 秒真实 BR held-RPC 对照。
- 隔离 `make format` 通过，实际冻结的 Rust 测试文件单独 `rustfmt --check` 通过；clippy 的例外见第 5 节。原始记录见[构建门禁][checks]。

以下旧结果不纳入干净通过集合；原始日志和改正后的新轮次都保留：

| 旧轮次 / 问题 | 处理 |
| --- | --- |
| 最小样本源/目标表 ID 相同 | 不采用其重写覆盖结论，完整样本另行验证实际重写 |
| 旧代理 keepalive 过严，造成 GOAWAY；旧审计遗漏 BR stdout | 撤回 E05 r2 的整体通过结论，旧 E09 不可用例记 INCOMPLETE；修复代理与日志审计后重新执行 |
| 首次部分上传故障持续至 Prepare 结束之后，误伤后台 compaction | 原轮不计通过；限制故障生命周期后，三个新轮次完整通过 |
| failpoint HTTP feature 缺失、屏障动作错误、PD 就绪或测试断言不合适 | 记环境/控制器 INCOMPLETE，修正后重新执行；不当作产品通过证据 |
| 切主首轮时间差 ERROR | 保留严格失败和开放诊断，采用另外三轮完整通过结果 |

最终历史 BR 传输日志扫描覆盖 **47 个 case、204 个文件**，GOAWAY 只出现在已经排除的两个旧代理轮次；该扫描是特定传输异常检查，不等于所有历史日志都无错误。[扫描结果][log-scan]

## 7. 不在本次验收结论内的能力

- 真实 AWS S3/IAM/TLS 环境、生产规模吞吐、长时间稳定性及长期孤儿文件 GC。
- 在线恢复、checkpoint resume、任意历史任务永久去重。
- 旧版本二进制混部兼容性；本轮能力拒绝是当前真实服务响应上的协议控制。
- 持久 checkpoint 内容的直接解码验证：本轮通过实际批次完成事件及成功分支代码审查验证完成边界。
- 稳定 task ID 空输出的单条完整真实 Worker E2E：本轮用真实空请求与定向稳定 ID 测试分层覆盖。

`/kvengine/meta` 不暴露 ShardMeta 的 task 属性，不能由该端点缺少 task ID 推导“任务未登记”。本报告的持久去重结论依据实际 Store 重启及同 ID 重放；部分上传失败结论依据真实错误、无 Ingest、文件引用及后续原样重发。

## 8. 证据归档和验收使用方式

证据归档根目录为 `/home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline`，原始证据在其 `evidence/` 下。共 **30,317 个文件、13,222,581,067 字节（约 12.3 GiB）**，包括实际镜像、源码和工具、备份输入、原始日志、SST、成功和失败记录。

归档为本机私有独立副本；已核对全部路径/大小及与源文件不同的 inode，并抽核关键文件摘要。manifest 的 SHA-256 为：

```text
21c37be89cf85f53e3b48a35ae35b898c315fac84e696a1b71f4e111d90e5f54
```

最终状态见[归档验收凭据][receipt]。Classic 源进程已正常退出；目标测试集群和数据卷保留，故障配置与代理已清理。重建环境及复现方法见[复现说明][reproduce]。本文是归档后新增的验收说明，不在这份已冻结 manifest 的文件清单内；没有回写或改变原归档。

建议验收顺序：先核对第 2 节版本，再按第 4 节选取场景打开对应结果及原始证据，最后明确第 5 节例外和第 7 节范围。后续精简的每项改动仍需审查调用关系并重跑对应场景，不能把本轮通过理解成任意代码都可删除。

验收人结论：待确认。验收人 / 日期：待填写。

[cases]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/accepted-cases.json
[supervisor]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/SUPERVISOR-ACCEPTANCE.md
[br-results]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/br/BR-RESULTS.md
[service]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service/coverage.md
[environment]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/20260916-baseline/environment/report.md
[checks]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/20260916-baseline/environment/checks-summary.json
[negative]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service/legacy-negative-control-20260916T125100Z/negative-control.json
[sequential]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/sequential-physical-supervisor-check.json
[routing]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/e10-e04-e14-independent-results.json
[worker-kill]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/e05-worker-kill-scaled-r3-cross-check.json
[worker-drop]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/br-e06-worker-drop-cross-check.json
[partial]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/partial-upload-supervisor-cross-check.json
[partial-logs]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/20260916-baseline/environment/service-partial-upload-phase/log-review/independent-review/review.json
[budget]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/20260916-baseline/environment/reviews/e09-unavailable-r2-single/review.json
[split]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/br-e10-prepare-split-cross-check.json
[apply]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service/e11-independent-cross-check.json
[store-drop]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/e12-all-single-cross-check.json
[capability]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/e15-incompatible-scaled-cross-check.json
[reuse-first]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/fault-reuse-scaled-cross-check.json
[reuse-final]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/post-publication-failure-reuse-cross-check.json
[time-error]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/20260916-baseline/environment/reviews/e10-monotonic-time/review.json
[log-scan]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/service-review/br-goaway-final-runtime-scan.json
[receipt]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/verification-receipt.json
[reproduce]: /home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline/evidence/20260916-baseline/environment/REPRODUCE.md
