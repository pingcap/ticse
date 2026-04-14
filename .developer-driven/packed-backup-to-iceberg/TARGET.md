使用 $developer-driven-development 来实现一个功能：将一个 packed backup（ components/native_br/src/packing.rs ） 中的某几张表，离线地转化成 Apache Iceberg 格式。
提示：在 packed backup 的 storage 中，包含了 TiDB 的表格式，你可以在 `~/workspace/tidb/main` 里面一个叫 `meta` 的包里找到它的格式.
提示：packed backup 已经接近一个可以直接读出来的 snapshot 了，包含了整个 TiKV 的内容。
提示：即便你可以在 tidb 仓库里找到关系数据是如何被编码为 KV 的，你还是最好使用 TiKV 自带的 components/tidb_* 包来进行解码。
提示：你的 OPUS 最好用古汉语写，文白夹杂就好。
提示：这是一个相当长的任务，因此你最好善用 subagent，不要吝啬 subagent 的模型和思考等级。
提示：你应该把你的代码放在合适的地方，随着迭代，很可能有些代码的位置现在看来并不合适，这样的情况下，你总是应该改变它们，而非适应它们。不要忽略这句话。

我们最终的目标不是 CLI：我们需要支持多个来源的调用，你应该实现为一个 library 而非 CLI。
我们最终需要把 iceberg 写到 DFS（参考 dfs.rs)中去，而非仅仅是本地文件系统。