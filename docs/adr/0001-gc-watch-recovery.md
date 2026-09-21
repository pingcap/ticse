---
status: accepted
---

# WatchGCStates 重连时逐 keyspace 重建缓存

PD WatchGCStates 没有恢复游标或初始加载完成标记，重连时的初始状态也不会包含离线期间已经移除的 scope。CSE 每次重连都请求初始加载，在首个有效响应到达时使旧代缓存失效并逐条安装新状态；此前保留旧视图。Watch 整个订阅生命周期中，未知普通 keyspace 和未知 default 的 safe point 都为零，包括 removed 之后；default 可能独立管理 GC，只有收到其 unified 标记后才可使用 null 边界。完整 GetAll Snapshot 保留 default 缺失时回退 null 的行为，已知 scope 和 Legacy 的解析规则不变。来源读取规则与数据在同一锁内按 generation 发布，预留 generation 本身不改变视图。接受恢复期间暂缓 GC，以避免遗留失效条目，也避免仅为无停顿切换而扩展 PD/kvproto 协议。
