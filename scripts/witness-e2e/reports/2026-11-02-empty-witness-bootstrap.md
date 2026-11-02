# 新 Witness 首次 snapshot 的空日志采样修复

Runtime 源码：`da3bb93bd0ad7570aa382fcb276a853ed78d653f`。实现与测试先推送至
draft PR 6381，再运行验证。

本次升级使用 [8240920](https://tcms.pingcap.net/dashboard/executions/plan/8240920)：
ksyun-benchbot，2:2:1，Full/W 均 4C/16GiB，W data 请求 5GiB。
升级期间没有创建第二个 testbed。该环境已于 2026-11-02 09:33 UTC 释放，
RMS 返回 404；截图中的 8250122、8214217 也已释放。

前一版 `4b5d5e4447` 已完成双架构镜像构建及 registry 校验，并仅部署到 W。
实际 Pod 的 digest、二进制 Git hash、Store ID 与 capability 均已核对。
Region 61 配置追赶恢复，完整满足放置规则的 Region 从 0 增至 61/126。
剩余 65 个 W peer 暴露了另一处启动边界：示例 Region 14267/14231 的 W
为 term/index/control/truncated 均 0、没有 data boundary、未初始化状态。
RFEngine 尚无该新 peer 的行，资源采样将其视为未知 retained log 用量；
Store 持有前一 owner 回收后的 next-window 额度时，选择器又要求已有
checkpoint，导致首次 snapshot 无法进入。

本轮修复只澄清“尚无持久化 peer”这一可证明的空日志状态：

- 调用端必须是未初始化、未移除、未应用 snapshot 的 W，所有本地与
  Raft 日志进度均为 0，且没有 data boundary。
- 异步读 worker 还须确认 checkpoint 为 0、RFEngine 没有该 peer。
  已存在 peer 的日志和文件 IO 错误继续走原有采样路径；不把错误转换为空。
- rlog 与所有 sync-WAL 设备仍须实际采样。磁盘已满或余量未知不会得到
  Normal；健康空间下才进入已有的普通 prepaid snapshot 路径。
- 回调检查 storage generation，并再次检查空日志条件。snapshot 替换、
  新 entry 或移除状态不能复用此前的空日志证明。

没有改变 wire protocol、持久化格式、角色或 owner 的预算/回收条件。
物理压力下没有 checkpoint 的新 peer/snapshot 准入仍待实现，继续拒绝
无完整报价的输入；本轮健康空间下的 bootstrap 通过不代替这项工作。

| 验证范围 | 独立用例数 | 结果 |
| --- | ---: | --- |
| Peer FSM、采样 generation/空日志条件、原有压力边界 | 150 | 通过 |
| 异步采样：无 peer、已有日志、临界/未知磁盘余量 | 3 | 通过 |
| Pressure session/leader activity | 13 | 通过 |
| Store owner/预算 | 22 | 通过 |
| Worker/真实 IO seal、clear、重启 | 53 | 通过 |
| 回收 owner 后移除旧 W、添加新 W 并完成 bootstrap | 1 | 通过 |
| PD 不可用的日志/snapshot/配置落后/父子 Region 恢复 | 6 | 通过 |
| Full 与 PD 故障后的自主 owner 选择 | 1 | 通过 |
| 完整 `make clippy` / `make format` | — | 通过，零 warning |

合计 241 个单元测试、8 个本机集群端到端用例，其中 7 个覆盖 PD 不可用。
新增端到端用例实际选择并回收 recovery owner，再将 peer 2 替换为新
incarnation 22；验证新 W 追平控制日志、Full 继续写入且数据核对正确，
W 不创建用户 Shard。它没有使用测试侧强制清空 owner 或重置额度。

首次回归中两个 snapshot mock 在本机绑定端口时被沙箱以 EPERM 拒绝；
源码未变化，在允许本机监听的上下文重跑完整 6 用例恢复组后全部通过。
原失败日志与最终通过记录分别保留。

仅提交一次的
[镜像构建 41400352609](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41400352609)，
关闭共享 daily tag 更新，双架构与 combined manifest 均已成功。独立 registry
校验的 AMD64 runtime leaf 为
`sha256:c90dd6c3d6f954fe8974faa54fb4ae26ad4505f314d073db8cd4a715597d19f7`。
2026-11-02 07:09 UTC 已完成 W、所有 Full 和 worker 的同环境滚动升级。
实际二进制 source、digest、Store ID、capability 均核验；126/126 Region
满足放置规则，pending W 为 0，基线数据 checksum 保持不变，smoke 通过。
owner ConfigMap 在全量核验后才更新源码；此前 61/126 的失败等待记录保留。

该结果证明健康空间下的远端首次 bootstrap，不代表 PD 不可用时恢复已通过。
后续真实故障测试的失败、清理及重测边界见
[进程故障与远端恢复记录](2026-11-02-remote-process-recovery.md)。

低密日志/snapshot 故障、写入压力下的高密 CPU/RSS、匹配 3F 对照及成本
数字仍待远端验证。当前 5GiB 是 PVC 请求，底层约 3.6TiB 文件系统没有
证明硬 quota；同为 4C 的回退也没有证明更小的 W 计算规格或账单节省。
