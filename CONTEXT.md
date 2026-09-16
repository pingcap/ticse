# CSE GC 领域术语

本词汇表定义 CSE 与 PD 协作进行多 keyspace 垃圾回收时使用的领域概念。

## Language

**GC safe point**：允许垃圾回收清理历史版本的时间边界；早于该边界的历史读取不再获得完整性保证。
_Avoid_: 与 txn safe point 混用。

**Txn safe point**：事务存活的时间边界；早于该边界开始的事务不再保证能够提交。
_Avoid_: 与 GC safe point 混用。

**GC barrier**：由保护历史数据或事务的参与者设置的时间限制，约束相应 safe point 的推进。
_Avoid_: 将 barrier 等同于已经生效的 GC safe point。

**Keyspace-level GC**：一个 keyspace 独立推进事务及垃圾回收边界的管理方式。
_Avoid_: 将所有 API v2 keyspace 都视为独立 GC。

**Unified GC**：多个 keyspace 共用统一事务及垃圾回收边界的管理方式。
_Avoid_: 将 keyspace 自身的零值状态解释为统一 GC 的实际边界。

**Null keyspace**：表示不使用 keyspace 隔离的全局作用域，也承载 unified GC 的边界。
_Avoid_: Default keyspace、默认租户。

**Default keyspace**：集群默认创建的 keyspace；它是实际存在的 keyspace，与 null keyspace 不同。
_Avoid_: Null keyspace、全局作用域。
