# Classic Restore 上传简化执行计划

日期：2026-09-18。状态：产品及最小 warning 修复已提交，最终冻结版 `3a526e7396025a991566c662c7e5f43c007cc4ba`；实现与约定行为验证完成，严格 Clippy/clock 门禁未清，结果见[执行与验收记录](classic-restore-upload-simplification-progress.md)。由子代理实施、构建和执行测试，主代理只负责监督、代码审查与独立证据核验。本计划承接[简化方案](classic-restore-simplification-plan.md)第二批；第一批历史结果见[验收报告](classic-restore-simplification-validation.md)，不以旧结果替代本批验证。

## 目标与边界

TiKV 分发一次 Prepare，Worker 尝试完成一次转换并返回完整结果或分类错误；是否再发起 Prepare、选择哪个 Worker，继续由 TiKV 按现有规则与预算决定。

本批采用 B2 的保守版本，B1 不再单独实施：删除 Restore 层整文件 SHA-256、上传失败后的读回确认、同 ID 第二次 PUT 及无其他用途的适配；保留 PUT 成功后的远端大小检查。DFS 客户端内部重试、源备份校验、SST checksum、错误分类、取消及资源清理不变。预计净减 300–400 行只是估计，新增有效测试计入净差，不以删行数验收。

必须保持：

- 只有全部输出上传并通过大小检查，Worker 才能返回完整可安装文件列表；任一失败不得返回可安装的部分结果。
- 同一逻辑任务重试保持 task ID；每次物理 Prepare 重做使用新 SST 文件 ID，不覆盖另一执行的输出。Worker HTTP 协议不增加 task ID 或持久化状态，身份继续由 Store 管理。
- 不确定上传和失败执行允许留下未引用文件，不主动删除可能已被引用的输出；额外重做及孤儿文件成本如实记录，GC 策略本批不改。
- 已被 Raft/ShardMeta 接受的任务按既有去重及 Apply 完成顺序处理；不修改 BR、checkpoint、RPC 协议、Raft 排队或本地 Apply 失败契约。

## 上传契约核查

本批保留现有“PUT 成功且大小正确”的接受条件，只删除将不确定 PUT 失败通过读回提升为成功的分支，因此不增加成功路径的后端假设。仍依赖已有的文件 ID 不可变、全对象发布及上传后可读性约定。

- [S3 DFS 实现](../../components/kvengine/src/dfs/s3.rs)：`create` 上传完整 `Bytes`，设置长度并执行有界内部重试；AWS 分支自带 CRC32，均保留。[S3 PutObject 官方契约](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)明确成功响应意味着整个对象已经加入。
- [Azure DFS 实现](../../components/kvengine/src/dfs/azure.rs)：`put_block_blob` 等待完整 body 上传完成，SDK 重试保持不变；对应[Put Blob 官方契约](https://learn.microsoft.com/en-us/rest/api/storageservices/put-blob)。已有 Azure 错误经 `Error::Other` 字符串化可能退化为 Internal，本批不修此映射，也不声称 Azure 403 已被永久分类。
- 任意 S3 兼容 endpoint 仍必须满足现有配置前提；本地 MinIO 注入不能证明所有云后端。永久 403 验证的范围是具备现有结构化分类的 S3 路径。

## 版本与回退保护

- 起点：分支 `agent/classic-restore-offload-converter`，HEAD `88a0f57ee2f29da53251e83767ab106ac71e32eb`。
- 回退保护分支：`rollback/classic-restore-before-upload-simplification-20260918T074243Z`，指向上述起点。
- 工作区快照：`target/classic-restore-upload-baseline-20260918T074243Z/`，权限 `0700`，包含初始状态、tracked/index binary patch、`Cargo.lock` 内容及逐文件 SHA-256 清单。
- 用户 `Cargo.lock` 初始 SHA-256：`f468cbe937f53c7e929041141b8f945ee2d48accdc5511bd3b633081f14f3ab7`，保持未修改、未提交；在隔离源码上使用正式依赖构建。
- 计划、产品与断言迁移、最终验收记录分开提交，均带 signoff，不推送。主代理审查后才提交对应阶段；版本代理独占 git index。

回退时先检查工作区，按逆序选择性 `git revert` 本批产品提交，人工处理文档冲突并标注结果对应版本。不要 `reset --hard`、`clean` 或覆盖用户文件。快照用于逐文件比对，第一批 `target/classic-restore-simplification/` 及外部冻结归档保持原状。

## 实施阶段

| 阶段 | 交付与门禁 |
| --- | --- |
| 基线与契约 | 核查所有允许的目标后端及 DFS `create` 调用链，至少覆盖 S3、Azure 的完整对象发布、成功/失败映射、内部重试及上传后可读性；与现有 compaction 实际调用对照。记录源码和依赖版本依据，主代理与实现代理确认后进入实现；MinIO 结果不替代后端契约。 |
| 源码与断言迁移 | 局部修改 `target_store` 及真实调用方，删除专属读回接口和 mock；保留失败分类、大小检查及 Prepare 原子性。逐项记录删除断言去向；只更新失实的长期架构描述。 |
| 冻结构建与定向回归 | 冻结版本/文件 SHA，串行运行相关 Worker、上传分类、Prepare 清理及 Store 重试测试；运行 `make format`、`make clippy`。不跑全 workspace，不同时启动 Cargo。 |
| 真实故障 E2E | 使用新构建及新证据目录，执行下表。记录镜像、容器实际二进制、固定测试程序、代理、输入与原始日志 SHA；主代理独立复核，不能仅凭控制器 PASS。 |
| 验收与版本记录 | 报告实际文件级及生产/测试/文档净差、断言映射、各层结论、失败尝试、资源和环境恢复、剩余门禁；审查后提交文档，不改写历史报告。 |

若发现底层成功契约不足或新数据、错误分类、资源生命周期回归，停止扩大改动并定位；不能通过降低检查标准让测试通过。

## 本批验证矩阵

正常路径验证多输出 Prepare、1,000 行完整 BR 恢复及 AES 短样本，检查 SQL、索引、checksum 与三 peer 物理数据。复用第一批物理检查方法，不重复其 10 万行验证，也不将旧结果计为本批通过。服务故障用小样本，预检保证单次 Prepare 至少生成两个 SST；实际数据和 target size 写入证据。上传单元测试需明确成功仅一次 Restore 层 PUT 加大小检查；上传失败不读回、不做第二次 Restore 层 PUT，保留临时/永久错误和大小不符的断言。

| 场景 | 必须证明的事实 |
| --- | --- |
| 临时 PUT 错误耗尽 DFS 内部重试（1 轮） | 显式 503-before-PUT，一次客户端 RestoreRegion 调用内真实 Prepare 失败，TiKV 自动再次分发并成功；不能人工重发代替自动重试。记录完整 I/O 次数与 Prepare 次数。 |
| 部分发布后 PUT 已成功但响应丢失（3 轮） | 先有其他 SST 上传成功；目标对象确已完整发布，丢弃本次 DFS 所有内部重试的成功响应，直至真实 Prepare 失败。TiKV 自动重做使用新文件 ID；失败执行没有完整成功响应且无部分结果进入 Ingest。另区分 DFS 内部自行恢复、未触发 Prepare 重做的结果，后者不能替代此项。 |
| 永久 403（1 轮） | 错误类型明确，不被错误地当作临时失败自动重做；无新安装、资源收敛。 |
| Worker 切换（1 轮） | 第一个真实 Worker 的失败满足现有切换条件；后续 Prepare 由另一真实 Worker 完成，不能仅改代理标签。 |
| Store 成功响应丢失（3 轮） | 重发同一逻辑任务仍受已有 Raft/ShardMeta 去重约束，三 peer 无重复安装或重复物理 MVCC。 |
| 重试预算耗尽（受控定向） | 当前单次 RestoreRegion 最多 6 次 Prepare，含首次；Internal 只允许一次重试。按现有受控定向测试验证停止分发、最终错误和无部分安装，本批不调整次数；不是实际云 I/O 连续故障实验，不重跑全部 13 项 Store/Raft 定向。 |
| 故障后复用（独立 1,000 行恢复） | 清除注入后完整恢复成功，running/waiting 归零、staging 为空；恢复正常注册、路由和进程配置。 |

核心响应丢失时序按表执行三次独立重复；其余确定性回归通过后不无故重复。每个真实场景同时核对 task ID 稳定、新执行文件 ID 不重用、成功 Prepare 文件列表和三 peer 实际引用、物理 key/version 无重复、预期数据一致、资源收敛。对于预期失败场景，核对目标范围未安装，不能要求最终成功。代理必须记录真实上游响应与下游处理，注入只作用于目标输出，避免误伤源备份或后台任务而得到假阳性。

预算以当前源码为准：[Prepare 循环](../../components/cloud_server/src/service/sst_service/restore_region.rs#L87)为 `1..=6`，[Internal 分支](../../components/cloud_server/src/service/sst_service/restore_region.rs#L215)最多允许一次重试。早期讨论中的 96 次不是当前实现，本批不将其写成既有能力或已验证结果。

## 验收结论规则

分别报告源码审查、定向测试、E2E 数据/时序、日志、format 和严格 Clippy。测试进程 exit 0 还须证明正确测试名及非零执行数量；真实服务测试核实全部参与容器二进制和三副本物理结果。保留失败和不完整尝试，不覆盖或计入通过次数。

第一批已有 `nom 2.2.1` 警告使严格 Clippy 为 **NOT_CLEAN**，clock ERROR 等故障日志为 **NEEDS_REVIEW**。本批不得将它们自动转成 PASS、压制警告或混入无关依赖升级。新增错误要独立分析；数据正确不能代替日志门禁。S3/MinIO 本地注入不代表真实 AWS、Azure、IAM/TLS、性能或 GC 已完成生产验收，本批通过也不等同 GA。
