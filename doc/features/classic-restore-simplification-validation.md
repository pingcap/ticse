# Classic Restore 第一批简化验收

日期：2026-09-18。**本轮验证执行完成，数据与时序检查通过；严格门禁仍未全部通过。** 本报告仅记录第一批 A～E；B1/B2 上传确认流程未实施，历史验收报告及冻结证据未改写。版本和断言迁移见[执行记录](classic-restore-simplification-progress.md)。

## 版本与证据

产品冻结版本为 `85ec76d568968fefa6ca9e5783ff84fa94d8a7ab`。A 独立版本 `b0b8a29bd7`，B/C 为 `ea8e5add30`；构建在独立正式依赖 checkout 中串行执行。完成全部构建及 lint 后重新核对 1,715 个 tracked 文件，内容均等于冻结清单、checkout 无修改。主工作区用户 Cargo.lock SHA-256 `f468cbe937f53c7e929041141b8f945ee2d48accdc5511bd3b633081f14f3ab7` 未变。

新证据根目录：`target/classic-restore-simplification/`，下文简称 `R`；环境和命令目录 `R/20260918-batch1/environment/` 简称 `E`。命令原始 argv、cwd、时间、stdout/stderr 和退出码保存在 `E/commands/<name>/`。原冻结归档 `/home/hanzhen/classic-restore-e2e-artifacts/20260916-baseline` 仅用于输入和测试方法，不将其中 PASS 计作新版本结果。

- 独立 Compose project：`classic-restore-e2e-simplify-20260918`；独立 named volumes、`172.30.0.0/16` 网络及 4xxxx host ports。旧集群未改动。
- 正常镜像 ID：`sha256:e86e7963d05697e3905c5b5be0d074c12b147195b4353c9b5fe55e7caeade71c`。
- FP HTTP 镜像 ID：`sha256:35534547b46257a0a7410beadac11f44e080fee62cefcb46d4a1f47edd8b51b4`。
- `tikv-server` / `tikv-worker` 的逐个 SHA、features、version 在 `E/*-binary-provenance.json` 和 `commands/verify-*-image/`；实际容器 image ID 与可执行文件核对在 `initial-ready/`、各 transition manifest，主代理另行只读核验正常和 FP 镜像。
- 服务测试和物理检查固定使用 `E/test-binaries/cloud_engine-final`，SHA-256 `a6df469af133a009f2037267835c0002ea1ae64c466c7c1fd9e4ecf28e86551d`；不使用可能被后续构建覆盖的 `target/debug` 路径。
- BR 使用冻结正式依赖版本 `ab1f700263`；gRPC proxy 使用已修复 keepalive 的 r9，SHA-256 `cc49ab462e49c9c20c8d33d69f4a5b0d79e5719701ca2e0e82a76da34b11e45c`。实际运行身份均随 case 保存。

19 份原备份输入复制至新证据目录，上传至新 MinIO 后独立读回核对 456 个对象的 SHA-256。备份输入复用，不等于旧恢复结果复用。

## 构建与定向回归

| 层次 | 实际结果 | 原始命令目录 |
| --- | --- | --- |
| A 相关 SST 回归 | 120 passed / 0 failed | `stage-a-kvengine-sstable-r2` |
| A 旧 Ingest 回归 | 4 passed / 0 failed | `stage-a-kvengine-legacy-ingest` |
| B/C Worker 回归 | 85 passed / 0 failed | `stage-bc-worker-classic-restore` |
| 最终 Worker 回归 | 79 passed / 0 failed | `final-worker-classic-restore` |
| Store/Raft/错误重试定向 | 12 普通 + 1 failpoint，均独立 running 1 test、1 passed、exit 0 | `final-directed-tests`、`final-directed-apply`，详情 `E/directed/` |
| `make format` | exit 0，无源码 diff | `final-make-format` |
| `make clippy` | 进程 exit 0，严格门禁 **NOT_CLEAN** | `final-make-clippy` |

79 项最终 Worker 测试包含实际启动边界、HTTP integration、default-only 输入拒绝和清理、上传错误优先于 converter sticky error，以及同一正常 Prepare 测试内明文/AES256CTR 两种输入；具体通过行及代码双输入证明在 `E/final-targeted-assertions.json`。85→79 是测试迁移/合并后的函数数量变化，不以函数数量代替断言对应关系。受控依赖的 13 项覆盖稳定任务去重、重启、snapshot/log GC、split、并发、Apply 等待、错误分类/预算、Worker 轮换、epoch、取消和准入；与下列真实服务 E2E 分层列示。

Clippy 唯一 warning 是 `nom v2.2.1` future incompatibility。未压制警告、未为本批升级无关依赖；按仓库规则仍是门禁未通过，不能称“带警告通过”。

## 真实 E2E

所有非空物理验收读取每个请求 Region 的三个 peer SST，并遍历最新及旧 MVCC 版本，核对真实记录/索引、key+version、获胜文件 ID；空 Region 需独立验证完整 snapshot 身份、范围及无任何数据引用。每次 Rust harness 均检查正确测试名、恰好一个测试及真实退出码，避免 filter 零测试假通过。

| 场景 | 已完成数据/时序验收 | 日志门禁与证据 |
| --- | --- | --- |
| 完整 BR，100,000 行、约 401 MiB logical、33 backup SST | PASS；17 Region × 3 peer、99 SST 文件；SQL/index/checksum 和三种 leader 读取一致 | PASS；`R/br/accepted-f4-large/`；独立复算 `R/20260918-batch1/reviews/worker-normal-f4-large-raw-review.json` |
| 完整 BR，AES256CTR 源备份、32 行 | PASS；三 peer 物理与 SQL/index/checksum | PASS；`R/br/accepted-f4-encrypted/`；独立复核同名 review |
| 正常/空输出、顺序稳定重试 ×3、不同合法批次、多版本 | 六个实际服务 case PASS | PASS；`R/service/normal-sequential/` |
| 严格并发相同任务 ×3 | 两个真实 Worker 200 均先于放行；三 peer 仅获胜 SST，重试新 SST 不安装 | PASS；`R/service/proxy-concurrent-20260918T063620Z/{1,2,3}`；资源检查边界见后文 |
| Worker 成功回包丢失 ×3 | A 真实 200 后丢包；B 重做，稳定 retry 再生成新 SST；三 peer 仅首次获胜输出 | NEEDS_REVIEW；`R/service/worker-response-drop-r2/{1,2,3}`，clock ERROR 分别 4/5/5 条 |
| Worker 下载中实际终止 ×3 | 实际进程终止、B 接管并物理正确；A 重启后独立新任务成功 | NEEDS_REVIEW；`R/service/worker-kill/{1,2,3}/1`，宽时窗含计划重启断链和 clock |
| 三个 Store 各重启一次 | 真实新进程、leader 转移后 retry 路由到重启 peer，所有副本只引用原获胜 SST | NEEDS_REVIEW；`R/service/restart-20260918T064942Z/{1,2,3}`，计划断链和 clock |
| 实际 Apply 暂停 ×3 | 同线程 Apply→fail eval→condvar 栈；detach 后两原请求及第三请求回调 pending，release 后完成；三 peer 物理正确 | NEEDS_REVIEW；`R/service/apply-pause/{1,2,3}/1`，clock ERROR 分别 1/2/2 条 |
| BR Prepare 200 后 split ×3 | 真实 HTTP 200→响应持有→实际 epoch 变化→EpochNotMatch→重试；三 peer 原始 MVCC 正确 | NEEDS_REVIEW，clock 8/8/10 条；`R/br/retry-e10-prepare-split-{1,2,3}-scaled-r3/result.json` |
| BR 部分 Region 成功后 split ×3 | 同一文件批次中已成功 Region 的重试保持 ID、每个 Region/peer 只安装一次；全量 SQL/index/checksum/物理检查 | NEEDS_REVIEW，clock 12/1/1 条；`R/br/retry-e04-split-{1,2,3}-scaled/result.json` |
| Store 成功回包丢失 ×3 | 真实 backend success 后丢回包；BR 重试保持 ID、Worker 新 SST 未重复安装 | PASS；`R/br/retry-e12-once-{1,2,3}-scaled/result.json` |
| BR 首次转发前取消 ×3 | 真实 BR SIGTERM、停止后无新派发；三 peer 全部请求范围以有效空 snapshot 证明 | PASS；`R/br/cancel-e14-before-{1,2,3}-scaled/result.json` |
| BR 部分恢复后取消 ×3 | 允许已在途任务完成；保留有效部分记录，资源收敛后不漂移；三 peer 物理一致 | PASS；`R/br/cancel-e14-partial-{1,2,3}-scaled/result.json` |
| 故障后独立 1,000 行完整恢复 | PASS；9 Region × 3 peer；SQL/index/checksum、三个 leader 读取、Worker 请求与 cleanup 4/4、5/5 | PASS；`R/br/final-reuse/result.json`，真实命令 `E/commands/e2e-final-reuse/` exit 0 |

真实服务 case 的 controller exit 0 仅说明对应数据、时序和资源断言完成。`E/service-log-windows/` 保存每轮前后容器身份、日志 delta、资源和单独 `log-review.json`；日志未解释时外层 exit 1，不能用继续执行脚本的 exit 0 覆盖该门禁。

## 开放边界与保留的失败尝试

- `time.rs:506` 的 ERROR 来自既有 `saturating_elapsed_duration`：检测 later < earlier 后记录错误并把时间差饱和到零。日志只有毫秒精度，显示相同不代表没有回拨；本轮没有调用栈证据，也未证明触发原因。原基线亦出现该路径，但这不足以免除本轮日志门禁。原行与源码片段在 `E/clock-log-open-boundary.json`；不修改产品或全局忽略 ERROR，不无限重跑挑无错误轮次。
- 并发 ×3 最初只有完整物理/时序及日志检查，没有逐 case after-resource。后续 Worker-drop 阶段开始前独立 quiescent 采样证明此前任务已释放；这是延后组级资源收口，不能描述成逐并发 case 当场采样。
- 初次 F2 的 SQL/index/checksum 成功，但 source/target table ID 同为 124，严格 table rewrite 覆盖失败，保留 `accepted-f2` 原失败。之后增加本轮自建占位表，使大样本、加密等正式场景明确非恒等 rewrite；未把 F2 改成通过。
- Worker-drop 原组第 1 轮数据/时序 PASS，第二轮准备时 controller 错把已是 leader 当作完成一次新 transfer，组中止。修正为“已是目标则先转走再转回”，原组未计作完整三轮；r2 三轮独立记录。
- E10 初次真实 Prepare 已成功，但旧 controller 硬编码 keyspace=2，新集群实际=1，错判 record 范围后 assert 并终止本轮 BR；尚未 split，故障覆盖 INCOMPLETE。改为查询 PD 实际 ID，正式结果使用 `-r3` 独立命名；原备份和失败证据保留。首轮其他两批次已成功，并非整个 attempt 未 Ingest；清理前保存原测试表记录，随后通过官方 abort 清理对应 checkpoint 后重新恢复。
- E10 第二次尝试未发送 RestoreRegion：同一备份/过滤器的旧 running registration 进入 BR 固定 5 分钟 stale-heartbeat 检查，120 秒 controller 屏障先超时。保存 INCOMPLETE，并使用官方 `br abort restore full` 精确清理本轮任务及 checkpoint；未直接修改系统表。后续 controller 分开限制注册/首 RPC 阶段 420 秒、实际故障屏障 120 秒。
- 首次 Cargo 命令 PATH 缺 cargo，以及首次 AWS CLI 上传默认 checksum 兼容问题，均保留失败命令；修正工具调用后重新执行，不算产品回归。

目标端加密支持仍是既有缺口：删除的 Enabled contract 只服务人工测试，生产原本固定无目标加密。AES256CTR E2E 验证的是源备份解密。Azure 构造边界有受控测试，没有真实 Azure E2E；MinIO 测试也不能代替云后端持久性契约证明。

## 收口与复核

本轮分别完成 **21 个真实服务 case**（另有 Worker 重启后 3 次独立复用 harness）、**18 个 BR 场景**（12 次完整成功恢复、6 次主动取消）和 13 个受控依赖定向测试。未把控制器失败尝试、旧反例、单元测试混入新版本全链路次数。物理检查器源码 SHA 与冻结反例验证版一致；本批没有重新执行旧 Download→MultiIngest 反例。

精确逐 case 路径、真实测试计数、命令退出码、数据/日志分层状态及摘要哈希在 `R/20260918-batch1/case-index.json`。控制器、环境配置、输入脚本及可用历史版本冻结于 `R/20260918-batch1/final-tools/`，`SHA256.json` 列出逐文件 SHA；副本只读，后续不修改。较晚的命令另保存启动时脚本副本；个别早期重构副本明确标注为重建，不冒充当时采集的哈希。原始备份输入清单、所有失败尝试继续保留。这些大型证据和工具不加入产品 PR。

最终环境检查 `E/final-environment/result.json`、`E/commands/final-environment-check/` 均 PASS / exit 0：正常镜像及五个实际可执行文件 SHA 匹配、Store concurrency=2、自动注册两个真实 Worker、DFS 直连 MinIO，无活跃 failpoint、暂停 scheduler 或本轮 BR/故障代理；Worker running/waiting=0，staging 为空。保留恢复数据及取消后的部分状态，不清空验收现场。

主代理独立检查镜像、关键源码/退出码、故障时序及物理结果；另一子代理从原始 SST/SQL/事件重新核对，报告在 `R/20260918-batch1/reviews/`，最终复用为 `worker-final-fault-reuse-scaled-raw-review.json`。计划重启引发的传输 ERROR 与 clock 记录仍单列待审，未把解释可能性改写成日志门禁 PASS。当前未发现本批新增的数据、去重、重试或生命周期回归；`nom` 严格 lint 门禁和已出现的日志 ERROR 仍阻止“全部门禁干净”的结论。
