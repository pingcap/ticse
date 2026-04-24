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
