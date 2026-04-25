使用 $developer-driven-development 来实现一个功能：将一个 packed backup（ `components/native_br/src/packing.rs` ）中的某几张表，离线地转化成 Apache Iceberg 格式。

当前委派轮次需要把这条导出链路推进到面向 10TiB 数据规模的实现，优先走 scale out，而不是依赖 scale up。我们没有这样的数据集，也不应尝试制造它；本轮需要基于现有的小规模真实数据（例如 tpcc300）分析并验证扩展性改进。

在 Delegated DDD 模式下，主代理应派生合适的 subagent，并且只通过 `OPUS` 文件与 `git status` 回看子代理产物；不要 peek 子代理会话，并允许子代理长时间运行。

提示：在 packed backup 的 storage 中，包含了 TiDB 的表格式，你可以在 `~/workspace/tidb/main` 里面一个叫 `meta` 的包里找到它的格式。
提示：packed backup 已经接近一个可以直接读出来的 snapshot 了，包含了整个 TiKV 的内容。
提示：应当尽快用真实的 packed backup 来验证链路，而不要长期停留在 synthetic / playground 数据上。
提示：当前 localhost:9000 上运行着一个 MinIO 服务，用户名和密码都是默认值（minioadmin / minioadmin）。
提示：bucket `juncen-native-br` 中存在一个真实的 packed meta：`backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`。
提示：原先 bucket `backups` 下的旧路径已被删除；后续涉及 packed backup 的测试与验证，应以此新位置为准。
提示：此对象已经被校验为真实 packed meta；后续涉及 packed backup 的测试与验证，应优先基于它展开。
提示：不要尝试从 MinIO 底层文件系统读取内容；应当始终通过 MinIO / S3 接口访问该 packed backup。
提示：即便你可以在 tidb 仓库里找到关系数据是如何被编码为 KV 的，你还是最好使用 TiKV 自带的 components/tidb_* 包来进行解码。
提示：workspace 依赖中已经加入了 `iceberg` 与 `parquet`，后续实现应优先直接取用它们，而不是重复引入同类新依赖。
提示：尽量不要添加新的依赖；如果确有必要新增依赖，务必先停下来与用户交流，再继续实现。
提示：你的 OPUS 最好用古汉语写，文白夹杂就好。
提示：这是一个相当长的任务，因此你最好善用 subagent，不要吝啬 subagent 的模型和思考等级。
提示：你应该把你的代码放在合适的地方，随着迭代，很可能有些代码的位置现在看来并不合适，这样的情况下，你总是应该改变它们，而非适应它们。不要忽略这句话。
重要提示：在合适的时候，抽象出来 Context 对象，善待你的调用者，不要满天飞自由函数（一定程度上，当你发现你在 Playground 的调用就像释放黑魔法一样要构造一车参数，唤醒一个单一的神秘函数，你就应该意识到情况不对了）。
重要提示：本轮还要把 `components/packed_to_iceberg` 的重构约束并入此文，不再在 crate 目录下另放 `refactor_goals`。
重要提示：`components/packed_to_iceberg` 内的 production 逻辑应归于有语义的 type、extension trait 或 helper type；不要迁入 `tikv_util`，也不要在 `tikv_util` 新增 mod；避免只转发的 wrapper。
重要提示：`PackedExportContext` 是唯一执行真实 I/O 的 public type；metadata、parquet、resolved table 等非 context 类型只做内存转换，不负责 scan、publish 或 object-store 读写。
重要提示：`PackedExportContext` 自身不可 `Clone`，也不可被 `Arc` 包裹；需要共享 I/O 能力时使用内部 I/O handle，执行 I/O 的方法应能取得 `&mut PackedExportContext`。
重要提示：production API 不应把 I/O 相关类型作为普通参数暴露，包括 `Dfs`、`KvScanner`、`PackedExportContext`；context construction seam 除外。
重要提示：Iceberg 概念应直接使用 `iceberg::spec` 类型，不要用本地 wrapper 重述 spec。
重要提示：helper type 不应只是 static namespace；有 constructor 的 helper 应有实际 state 和多个有意义的 self 方法，外部只调用一次的 oneshot helper 不应保留。
重要提示：`components/packed_to_iceberg` 内不应出现超过 100 行的函数；验证以 `make format` 与 `make clippy` 为准，未满足目标前不要跑 test。

我们最终的目标不是 CLI：我们需要支持多个来源的调用，你应该实现为一个 library 而非 CLI。
我们最终需要把 iceberg 写到 DFS（参考 `dfs.rs`）中去，而非仅仅是本地文件系统。

## Goals

- 离线地将 packed backup 中选定的表导出为 Apache Iceberg。
- 以 library 形式实现导出能力，而不是把最终形态做成 CLI。
- 让导出结果最终可以写入 DFS（参考 `dfs.rs`），而不只是本地文件系统。
- 尽快基于真实的 packed backup 验证链路，优先使用 MinIO / S3 上的 `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`。
- 让导出链路面向 10TiB 数据规模具备可扩展性，并优先通过 scale out 达成。
- 在没有 10TiB 数据集的前提下，使用 tpcc300 这类小规模真实数据来分析并验证扩展性改进，而不是构造超大 synthetic 数据。
- 优先复用 TiKV 自带的 `components/tidb_*` 解码能力，以及 workspace 中已经存在的 `iceberg` 与 `parquet` 依赖。
- 在合适的时候抽象 `Context` 对象，保持调用面清晰，避免让调用者拼装大量自由函数参数。
- 通过 Delegated DDD 持续推进：主代理负责派生合适的 subagent，并只通过 `OPUS` 文件与 `git status` 回看其成果。
- 将 `components/packed_to_iceberg` 的 production 自由函数归入有语义的 type、extension trait 或 helper type；不迁入 `tikv_util`，不新增 `tikv_util` mod。
- 让 `PackedExportContext` 成为唯一执行真实 I/O 的 public type；非 context 类型只做内存转换，不持有 scan / publish / object-store 读写职责。
- 保持 `PackedExportContext` 不 `Clone`、不 `Arc` 包裹；共享 I/O 能力由内部 handle 承担，I/O 方法应可使用 `&mut PackedExportContext`。
- 对 Iceberg spec 已有概念，直接使用 `iceberg::spec` 类型；只为 TiDB export 状态保留本地 value / batch 类型。
- 减少 static-only helper 与 oneshot helper；helper state 要有实际语义，外部只调用一次的 constructor + method 形态不应保留。
- 保持 `components/packed_to_iceberg` 内无超过 100 行的函数，并以 `make format`、`make clippy` 验证 Rust 改动。
