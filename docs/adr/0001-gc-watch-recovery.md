---
status: accepted
---

# WatchGCStates 重连时逐 keyspace 重建缓存

PD WatchGCStates 没有恢复游标或初始加载完成标记，重连时的初始状态也不会包含离线期间已经移除的 scope。CSE 每次重连都请求初始加载，使旧代缓存失效并逐条安装新状态；未知普通 keyspace 的 safe point 为零，保留已有 null/default/unified scope 解析规则。接受恢复期间暂缓 GC，以避免遗留失效条目，也避免仅为无停顿切换而扩展 PD/kvproto 协议。
