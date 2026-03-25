# 地址覆盖参数测试计划

本文档对应当前这一轮的实际 scope：

- 只规范调用参数名
- 不改现有返回值
- 不改底层地址语义

它与 [address-override-consolidated.md](./address-override-consolidated.md) 的关系是：

- 前者定义本轮参数收敛范围
- 本文定义如何测试这些参数规则

## 1. 目标

本轮测试要固定的是三件事：

1. 新的主参数名可正常工作
2. 旧参数名继续兼容
3. 新旧同义字段同时出现时会被拒绝

本轮不测试这些事情：

- `exotic_backup` 是否必须是完整 URL
- `restore_packed` / `query_exotic_backup` 是否应该删除 override
- 返回值是否应改成完整 URL

## 2. 参数基线

### 2.1 主参数名与兼容别名

| 主参数名 | 兼容别名 | 语义 |
|---|---|---|
| `use_endpoint` | `use_exotic_endpoint` | 覆盖当前 API 使用的 endpoint / account 相关配置 |
| `use_bucket` | `use_s3_bucket` | 覆盖 bucket / container |
| `use_prefix` | 无 | 覆盖 prefix |

本轮规则：

1. 服务端同时接受新旧参数名
2. 新文档与新客户端只使用新参数名
3. 单次请求里同时出现同义新旧字段时直接报错

### 2.2 功能语义保持不变

本轮不重定义各 API 的地址模型。

也就是说：

- 哪些 API 当前支持 override，本轮仍然支持
- 哪些 API 当前通过 `exotic_backup` 工作，本轮仍然按当前逻辑工作
- 本轮只收敛“叫什么”，不收敛“内部到底怎么组装地址”

## 3. API 覆盖范围

本轮参数规范化应覆盖所有当前已经暴露 override 的相关 API：

| API | 本轮测试重点 |
|---|---|
| `pack_backup` | 新旧参数名都能正常驱动现有行为 |
| `list_backup` | 新旧参数名都能正常驱动现有行为 |
| `get_backup(for-pitr)` | 新旧参数名都能正常驱动现有行为 |
| `copy_backup` | 新旧参数名都能正常驱动现有行为 |
| `restore_packed` | 新旧参数名都能正常驱动现有行为 |
| `query_exotic_backup` | 新旧参数名都能正常驱动现有行为 |

## 4. 现有测试基础设施

### 4.1 `components/cloud_worker/src/native_br.rs`

现有能力：

- 有请求结构定义
- 有 `NativeBrSvcClient` 测试客户端
- 已有 `append_s3_override()` 和若干 `*_with_override()` helper

适合承担的职责：

- 参数解析单测
- 新旧名字兼容与冲突规则单测

### 4.2 `tests/cloud_engine_failpoints/cases/test_native_br.rs`

现有能力：

- 已有 `test_native_br_service_x()`
- 已覆盖 `get_backup(for-pitr) -> pack_backup -> copy_backup -> restore_packed` 主链路

适合承担的职责：

- 新旧参数名在真实 API 链路上的行为一致性回归

### 4.3 不在本轮测试层

本轮不要求新增下面这些层的测试：

- `components/native_br/src/packing.rs`
- `components/kvengine/src/dfs/azure.rs`
- real Azure cross-account locator 解析

原因：

- 这些属于底层地址语义或 DFS 行为
- 不属于当前“参数名规范化”范围

## 5. 测试分层

### 5.1 第一层：请求解析单测

目标文件：

- `components/cloud_worker/src/native_br.rs`

必须新增的用例：

| 用例 | 目标 |
|---|---|
| `use_endpoint` 可解析到与 `use_exotic_endpoint` 相同字段 | 固化新主参数名 |
| `use_bucket` 可解析到与 `use_s3_bucket` 相同字段 | 固化新主参数名 |
| `use_prefix` 继续正常解析 | 固化不变字段 |
| 同时传 `use_endpoint` 和 `use_exotic_endpoint` 会报错 | 固化冲突规则 |
| 同时传 `use_bucket` 和 `use_s3_bucket` 会报错 | 固化冲突规则 |
| `CreatePackBackupRequest` 支持新旧两套名字 | 覆盖 pack_backup |
| `ListBackupRequest` 支持新旧两套名字 | 覆盖 list_backup |
| `GetBackupRequest` 支持新旧两套名字 | 覆盖 get_backup |
| `CreateCopyBackupRequest` 支持新旧两套名字 | 覆盖 copy_backup |
| `CreateRestorePackedBackupRequest` 支持新旧两套名字 | 覆盖 restore_packed |
| `QueryExoticBackupRequest` 支持新旧两套名字 | 覆盖 query_exotic_backup |

### 5.2 第二层：API 回归测试

目标文件：

- `tests/cloud_engine_failpoints/cases/test_native_br.rs`

建议新增的场景：

| 用例 | 目标 |
|---|---|
| 使用新参数名调用 `pack_backup` / `get_backup(for-pitr)` | 验证新名字在现有链路可用 |
| 使用新参数名调用 `copy_backup` | 验证新名字在现有链路可用 |
| 使用新参数名调用 `restore_packed` | 验证新名字在现有链路可用 |
| 使用旧参数名保留一条兼容回归 | 防止兼容回归 |

这里的重点是“新旧名字行为一致”，不是重测底层地址模型。

## 6. 推荐测试矩阵

| 层级 | 文件 | 预计新增场景数 | 必须性 |
|---|---|---:|---|
| 请求解析单测 | `components/cloud_worker/src/native_br.rs` | 8-12 | 必须 |
| API failpoint 回归 | `tests/cloud_engine_failpoints/cases/test_native_br.rs` | 2-4 | 必须 |

## 7. 不在本轮强求的内容

以下内容都不应阻塞本轮：

- `restore_packed` 是否应该删除 override
- `query_exotic_backup` 是否应该删除 override
- `exotic_backup` 是否必须完整 URL
- `PackedBackupView.path` / `CopiedPackedBackup.new_exotic_path` 是否改成 URL
- Azure DFS source URL 组装重构

## 8. 建议执行命令

按层执行，不要并发跑多个 `cargo`：

```bash
cargo test -p cloud_worker request_tests -- --nocapture
```

```bash
cargo test --package tests --test cloud_engine_failpoints --features testexport test_native_br_service_x -- --nocapture
```

## 9. 最终落地标准

本轮测试补完后，应该能回答下面五个问题，而且答案都来自测试：

1. `use_endpoint` / `use_exotic_endpoint` 的兼容关系是什么
2. `use_bucket` / `use_s3_bucket` 的兼容关系是什么
3. 同义新旧字段同时出现时是否会报错
4. 新参数名是否已覆盖当前暴露 override 的各个 API
5. 旧参数名是否仍然保持兼容

如果这五个问题仍然要靠文档解释而不是靠测试证明，那么本轮参数规范化就还没有完成。
