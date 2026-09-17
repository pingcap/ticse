# Export control PoC

实现入口: TiKV worker 的 `POST /api/v1/x/cluster/committed_log_export/{enable|disable}?keyspace_id=N`.
返回按 range 排序的成功 region ID 列表 `[region_id, ...]`.

```sh
curl -X POST 'http://WORKER/api/v1/x/cluster/committed_log_export/enable?keyspace_id=1'
curl -X POST 'http://WORKER/api/v1/x/cluster/committed_log_export/disable?keyspace_id=1'
```

## 本轮实现选择

这些是 PoC 的具体取舍, 不视为额外确认的长期设计.

- 复用 EngineMeta property 的 Raft 路径. JSON 控制属性随 shard metadata 持久化和传递; 缺少属性时为 Stopped@0. 全局 `enable_raft_log_export` 已移除.
- TiKV worker 在每次 keyspace Enable/Disable 操作开始时从 PD 获取一个 TSO generation, 同一次操作的所有 Store batch, region 请求和内部重试共用该值. 每次请求都提交; apply 根据当时的状态决定 Nop 或采用请求 generation. Metadata 预处理和 KV apply 使用 change set sequence 识别恢复时的旧 entry. 重复 Disable 保留已有 error.
- 以成功 apply 回调确认每个 region 的命令完成, 并收集完整 keyspace 覆盖. 回调后的状态或拓扑变化不否定这次成功. Enable 不等待 baseline.
- 整体 deadline 复用 `instant_backup_timeout`; 单次 region apply 等待 10s, 未完成覆盖每 200ms 重试. 超时或错误可能留下已生效的部分结果, 可重新调用. 不提供跨 region 原子性.
- 进度在创建时绑定 `generation`. 切换时以空值清除原持久化进度; 已在途的上传可以完成, 旧结果无法被接受. 已发布对象仍遵循原有保留/GC 规则.
- Split 新 ID 继承控制模式和 generation, 但不继承进度. 混合模式 merge 记录两端身份和状态并停止, 结果保留 target generation. 数据 restore 保留目标 region 控制.
- 备份与控制共用范围执行器. 明确失败和 Stopped 返回错误; HTTP 409 避免客户端把业务失败当作 5xx 重试. 查询和强制重建 baseline 接口留待后续.

## 检查

- `make format` 和 `git diff --check` 通过.
- rfstore 的 21 个 export 相关用例通过, 覆盖请求标识, apply 幂等性, KV/metadata 一致性与恢复重放, 旧 gossip, merge 模式组合及 snapshot 轮次隔离. 另有 split 继承和 commit-index 捕获用例.
- RangeRequest 验证范围覆盖和错误直接中断; 错误分类用例归 operation, 服务端用例验证逐 region 结果及失败原因.
- `test_api_v1_x_committed_log_backup_and_restore` 通过: 两个 region 的 Enable/Disable 幂等性, Stopped 时备份失败, Re-enable 后备份成功, keyspace 1 -> 2 恢复后的 100 条数据一致.
- 已核对控制属性被普通/initial flush 排除, 延迟 flush 保留 metadata 中的新控制值. 未访问 Kubernetes 集群.
- `make clippy` 最终复核通过. Cargo 提示现有依赖 `nom 2.2.1` 的未来兼容性问题, 未修改该依赖.
- `COMMITTED_LOG_EXPORT_TOGGLE=1` 为默认关闭的 random test 探针. 本轮通过, 耗时 160.04s: 7 轮 HTTP 启停及 Stopped 409 校验, 24 次 committed-log 备份, 7 次恢复校验; 期间 7 次节点重启和 15 次 merge, 最终校验 464 个 region 的 159139 条记录. 本轮关闭 OSS chaos.
