# PD 不可用时的 Raft 地址解析与重连

本轮 runtime 源码为 `54892931c6323ce9791dcf88fd6da186c4a8fb1e`；
实现、测试和修正均先签名提交并推送 draft PR 6381，再执行验证。
PD companion 为 `9bea49fbb650d3f5722b34037b2b5e10baa12345`，本轮未修改。

## 真实故障与修复边界

唯一保留的 ksyun-benchbot 环境为
[8215291](https://tcms.pingcap.net/dashboard/executions/plan/8215291)，
shape `2:2:1`：四个 Full、一个 W，均为已授权的 4C/16GiB 回退规格；
W data 请求 5GiB，data/Raft 使用不同设备，无 TiFlash 或固定 hostname。

上一版 runtime `73a58bf33b` 已完成双架构构建、registry leaf 校验及原地升级，
实际 binary source 与 digest 均核对一致。测试已进入真实 Full/PD 故障窗口，
因此与更早停在 SQL fixture 准备阶段的失败不同。
目标 Region 8829 原 Full leader 为 Store1，W 为 Store116，落后 F 为 Store4088。
故障边界处 W 的 log/control index 为87，F 为76，term 均为15。
两者随后持续处于 PreCandidate，120秒内未完成自动恢复；截断日志后的
snapshot 用例未执行。这次结果保留为失败，没有计入恢复通过。

服务日志显示，暂停 F 导致 gRPC keepalive 超时；重连时地址缓存已超过60秒，
解析任务进入单个 worker，并同步等待不可用的 PD。即使其他 Store 的地址已
缓存，其解析回调也排在阻塞任务之后。投票回复直到 PD 恢复后才出现。
本轮修复针对这一传输依赖，不修改 Raft 投票、priority、SafeMax 或 recovery
transfer 的安全条件。

已确认地址由调用方与解析 worker 共享：命中即返回，过期只调度后台刷新，
同一 Store 同时最多一个刷新任务。成功刷新更新地址；临时 PD 错误保留地址并
限制重试频率。PD 返回 Tombstone 或空地址会清除缓存。回调在锁外执行，允许
重入。未知 Store 仍须从 PD 获取地址，缓存不授予成员身份或数据服务能力。

该实现保证已确认地址的重连不因 TTL 重新依赖 PD。尚未确认过的现有成员地址
仍需单独补齐发现/预热机制；不能由本轮测试推导出任意首次联系均可脱离 PD。

## 本机验证

| 范围 | 独立用例数 | 结果 |
| --- | ---: | --- |
| 地址解析、后台刷新、重入、失效和真实 gRPC 重连 | 11 | 通过 |
| Raft 发送队列 | 2 | 通过 |
| PD 不可用的日志、snapshot、父子和旧配置恢复 | 6 | 通过 |
| 多 Region 故障恢复 | 1 | 通过 |
| make clippy / make format | — | 通过，零 warning |

真实 gRPC 回归先建立 batch_raft stream，再令地址缓存过期，阻塞 PD 刷新，
主动断开第一条 stream，要求新 stream 上的 PreVoteResponse 在 PD 释放前到达。
另一个并发用例阻塞唯一 worker，验证两个已知 Store 的过期地址仍可用、刷新
不会按重复请求无限排队，而未知 Store 不会凭空得到地址。Tombstone/空地址
后的 PD 失败也不能复活已清除的地址。

合计13个独立单元测试、7个独立本机 E2E，全部门禁于2026-11-02 20:33:07 UTC结束。

上述本机 Raft 恢复 E2E 使用 MockTransport；新增 gRPC 测试独立覆盖真实传输，
二者均不能代替测试集群的整条恢复验收。

## 真实集群日志恢复结果

[构建41520352750](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41520352750)
的双架构及合并 manifest 均成功。8215291已原地升级到 runtime54892931c6，
实际五个 TiKV 和 worker 的 binary source/digest、原 Store ID、固定 capability
及5行基线 checksum均核对一致。AMD64 leaf为
`sha256:29b259676008e28ca60fc32a6995dbcb5b26ef35b0764ee184b046e16161c576`。

2026-11-02 21:01:21 UTC，真实 retained-log PD-down 用例通过：Region8829
原主为Full4088，落后Full为1，W为116。故障前已确认commit110，停止原主和
PD后释放落后F；结构化日志证明W当选并对同一目标Full8830发起typed transfer，
不是仅根据最终角色或集群级计数推测。采样观察到W在term23当选，Full1在term24
恢复为leader、apply112，随后完成预写事务的commit/read并推进至113。

| 观测范围 | 秒数 |
| --- | ---: |
| 原主隔离开始至Full就绪 | 32.15 |
| 释放落后F至Full就绪 | 18.47 |
| 原主隔离开始至预写事务commit/read完成的上界 | 37.06 |

这些是本次fixture的单次观测，包含主动停止/检查PD的准备耗时，不是延迟分位数。
PD停止期间验证的是已预写普通事务的完成及缓存路由读取，没有将其表述成新SQL
能够取得TSO。PD恢复后的SQL checksum与预期一致，故障、调度和事务均已清理。

原driver随后在snapshot用例的全Region前置收敛检查处停止；该失败保留。
后续只读复查确认126/126 Region收敛，不把整个被中断driver改写成通过。

## Snapshot测试前提与当前结果

检查发现，SIGSTOP无法清除TCP中缓冲的Append；暂停前读取的leader位点只能
约束预先存在的日志，不能充当全部在途消息的上界。snapshot用例现默认先安装
Raft隔离，保留同namespace的PD/MinIO启动访问，重启F清除旧连接，核对新的
Pod身份、Full身份/源码和来自另一Pod的新20160连接被拒绝，再制造日志缺口。
纯process-pause模式只用于日志恢复，其暂停前位点不再导出为snapshot上界。

上述测试修改和防误判用例先推送draft PR。脚本源码
`861e8d38713b3735856b4b901e01353c5b0a3ec1`的完整**205项离线测试通过**。
新脚本以明确的harness来源复用同一testbed和runtime54892931c6；旧部署、
日志恢复通过及前置检查失败的目录均保留。没有重新创建或adopt资源。

新snapshot尝试已验证Full4088重启后保持last117，且新Raft连接被拒绝。
Full flush后，W的持久化基线到131、control到132，但物理truncated仍为5。
等待180秒未形成日志缺口，用例在原主和PD仍运行时失败；隔离和预写事务均清理。
因此**尚未完成真实W→F snapshot恢复验收**。

代码把可回收安全位点与回收触发条件分开：flush推进基线不等于强制删除可选
历史。runtime548的Raft盘回收水位默认90且为启动参数；该次失败说明测试必须
显式触发安全GC，并核对相关拓扑/恢复pin，再用实际截断位点及snapshot安装
证据完成验证。不得将仍能从保留日志恢复的场景计入snapshot通过，也不放宽
SafeMax或暂停namespace GC。

## 在线GC策略与新一轮验证准备

runtime源码`310e3861420cdfec96457f0966a8e8d7c710f3b6`已先推送draft PR，
随后通过178个独立单元测试、7个本机恢复E2E、完整clippy零warning和格式检查。
`witness-raft-disk-gc-high-watermark`现允许在线调整，默认仍为90、范围1..99。
Legacy、Full和LogOnly均在发布配置、调整线程池前拒绝非法值；已有数据/控制
边界及恢复、拓扑pin不随策略更新变化。只读诊断增加SafeMax、压力触发、资源
状态、parent/dependent和Store recovery owner证据。

测试控制器源码`5b0e4c4ec2e001a251b0f57f6ba0ae9d285ff962`也已先推送，
完整207项离线测试通过。snapshot fixture在SQL、native prewrite及Full flush
完成后，等待未被pin的checkpoint，再将水位暂时降为1以回收真实安全前缀。
原值在POST前写入journal；响应丢失或控制器重启仍可恢复。发生恢复失败时，
后续fault preflight拒绝继续，须用`restore-gc-policy`恢复原配置。测试在停止
原主/PD前恢复原水位，并等待资源恢复正常且Store owner清空；不把GC触发水位
同时降低业务准入的影响带入故障窗口。

[构建41534499788](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41534499788)
用于该确切runtime源码，未更新共享daily标签。原环境已恢复测试包装器及
Operator reconciliation，恢复前后6行基线checksum均为4239927；随后原地滚动
升级仍须校验registry leaf及每个TiKV/worker的实际binary source。
该镜像已构建成功，并于2026-11-02 22:29:05 UTC完成原地升级；五个TiKV及
worker的实际binary source/digest、原Store ID、capability和基线均核对通过。
AMD64 leaf为`sha256:91f93b2e103db300cd9855c81b8bdf9d16232bb7e28d4e0c590698acb64a7f73`。
新runtime的retained-log PD-down用例也再次通过。

### 本轮snapshot准备失败与修复

新用例在原主和PD停止前失败。Full重启隔离后的last index为159，W checkpoint
为171、control为172、truncated仍为5。配置POST返回500：Operator挂载的原始
配置目录只读，而现有ConfigController先发布内存配置，再尝试写文件。因此不能
把该POST视为完整成功，也未形成真实日志缺口。

将GC水位恢复为90后，Full仍以`witness retained-log pressure`拒绝预写事务的
rollback。原有critical解除规则要求真实资源改善，恢复策略值本身不构成改善。
常规Full flush未解除该锁存；随后逐个滚动重启准确的两个Full，核对原Store及
已应用数据，再完成普通rollback。事务journal已为cleaned，GC策略已恢复90，
没有遗留进程停止或网络隔离。该次driver仍保留失败，未改写为通过。

后续修复将在线GC时机与启动时业务压力水位分开，两者默认仍为90，且GC水位
不能晚于压力水位；不放宽原critical解除规则或物理预算。测试包装器使用私有
mode-600可写配置副本，仅替换原启动脚本中唯一的配置路径。原ConfigMap、
其他启动参数和服务源码保持原值；HTTP配置更新仍必须完整成功。
修复源码`4cf335e6497687ca06c05cb11fd1ab9234926b14`已先推送draft PR。
相关179个独立Rust单元测试和7个本地恢复E2E通过：配置管理12项在82e9db64dc
验证，其后产品配置代码未变；其余167项及7个E2E在c6fccfb417验证。一个GC用例
新增Normal断言后发现原helper刻意缺少usage，现改为读取rfengine实际保留量；
Unknown判断未放宽，失败记录仍保留。

完整209项离线测试在a676d0749f通过。负向测试曾抓到条件子shell中的set -e
未传播awk失败，已改为显式返回值检查；缺失/重复配置路径必须拒绝启动。
4cf335e649相对该源码仅为Rust格式化，harness可执行文件相同。最终源码的完整
clippy零warning、make format及clean worktree检查通过。

[构建41544444887](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41544444887)
已提交，用于该确切修复源码的同环境升级。新一轮升级同时校验按id排序的
逐行SHA256基线。真实snapshot复测尚未计入通过，也尚未进入全部Region故障、
高密容量或成本验收。

## 环境与剩余验收

截图中的8250122、8214217经TCMS/RMS确认均已释放，RMS返回404。
只保留8215291，无额外待分配请求。全部Region进程故障、PD在线补Full、
高密无故障写压、Full容量及匹配3F的资源/成本比较尚未执行本轮验收。

完整方案仍需完成首次联系地址发现、压力下 fresh-peer/snapshot 准入、
Full-drain 跨 Region 清理报价、历史 orphan roots、外围组件/mixed-version 验收，
以及高密无故障写压、Full 极限校准、匹配3F的 CPU/RSS/磁盘与成本比较。
相同规格的 Full/W 及5GiB PVC请求不证明较小硬件 SKU 或底层硬 quota。
