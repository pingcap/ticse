# 地址覆盖参数收敛结论

本文档只保留当前这轮真正要做的范围：

- 统一对外调用参数名
- 保留旧参数兼容
- 不改现有返回值格式
- 不重写现有地址组装逻辑

配套测试计划见 [address-override-test-plan.md](./address-override-test-plan.md)。

## 1. 本轮范围

本轮不是地址语义重构，只是参数规范化。

本轮要做：

- 引入新的主参数名：`use_endpoint`、`use_bucket`、`use_prefix`
- 保留旧参数名兼容：`use_exotic_endpoint`、`use_s3_bucket`
- 文档、示例、新调用方统一优先使用新参数名
- 单次请求里新旧同义字段同时出现时，直接报错

本轮不做：

- 不删除现有 API 的 override 支持
- 不把非默认地址统一改成完整 URL
- 不修改 `PackedBackupView.path` / `CopiedPackedBackup.new_exotic_path`
- 不改 `packing.rs` / `azure.rs` 的底层 locator 语义
- 不引入 `use_s3_bucket=account/container` 这种复合语法

## 2. 参数规范

### 2.1 主参数名

新的主参数名统一为：

| 主参数名 | 规范语义 |
|---|---|
| `use_endpoint` | 覆盖当前 API 访问所使用的 endpoint / account 相关配置 |
| `use_bucket` | 覆盖 bucket / container |
| `use_prefix` | 覆盖 prefix |

这里的重点是“统一对外名字”，不是在本轮重新定义每个 API 的底层 source / target 逻辑。

### 2.2 兼容别名

旧参数继续保留为兼容别名：

| 旧参数名 | 新参数名 |
|---|---|
| `use_exotic_endpoint` | `use_endpoint` |
| `use_s3_bucket` | `use_bucket` |

迁移规则：

- 服务端同时接受新旧名字
- 文档、示例、新客户端只使用新名字
- 同一请求里同时传新旧同义字段时直接报错

### 2.3 `use_bucket` 的边界

`use_bucket` 只表示 bucket / container。

本轮不做下面这些事情：

- 不让 `use_bucket` 表示 `account/container`
- 不让 `use_bucket` 隐式承载 endpoint
- 不把 bucket/container 和 endpoint/account 混进同一个字段

## 3. API 适用范围

本轮只做“参数名收敛”，所以各 API 的功能语义保持当前实现。

| API | 本轮结论 |
|---|---|
| `pack_backup` | 保持现有 override 行为，只新增新参数名/兼容规则 |
| `list_backup` | 保持现有 override 行为，只新增新参数名/兼容规则 |
| `get_backup(for-pitr)` | 保持现有 override 行为，只新增新参数名/兼容规则 |
| `copy_backup` | 保持现有 override 行为，只新增新参数名/兼容规则 |
| `restore_packed` | 保持现有 override 行为，只新增新参数名/兼容规则 |
| `query_exotic_backup` | 保持现有 override 行为，只新增新参数名/兼容规则 |

换句话说，本轮不处理这些问题：

- 哪些 API 理论上该不该继续接收 `use_*`
- `exotic_backup` 是否应该强制完整 URL
- source / target 是否应该彻底分离

这些都留到后续真正的语义重构再处理。

## 4. 返回值保持不变

本轮不改下面这些返回字段的格式：

- `PackedBackupView.path`
- `CopiedPackedBackup.new_exotic_path`

这样做的原因很简单：

- 当前 scope 只收敛调用参数
- 返回值 URL 化会引出额外 DFS 抽象和兼容问题
- 这会把本轮从“参数规范化”扩成“地址模型重构”

## 5. 代码改动范围

本轮预期是小范围改动，重点在请求解析层。

### 5.1 代码

核心文件：

1. `components/cloud_worker/src/native_br.rs`
   - 为现有请求结构增加新参数名解析
   - 保留旧字段兼容
   - 同义新旧字段同时出现时报错
   - 更新测试客户端 query serialization

### 5.2 测试

主要测试文件：

1. `components/cloud_worker/src/native_br.rs`
   - 参数解析与冲突单测
2. `tests/cloud_engine_failpoints/cases/test_native_br.rs`
   - 新旧参数名行为一致性回归

### 5.3 文档

需要同步的文档：

1. `docs/address-override-test-plan.md`
2. `docs/api-cross-account-copy.md`

## 6. 暂不处理的事项

以下内容都不在本轮：

- 删除 `restore_packed` / `query_exotic_backup` 的 `use_*`
- 要求外部地址必须用完整 URL
- 重写 `MigratePackEnv::load_exotic()` 语义
- 修改 Azure DFS `raw_copy_object()` 组装逻辑
- 修改返回值以支持跨 endpoint 直接串联调用

## 7. 最终建议

本轮只落一个稳定、可执行的结论：

**统一调用参数名，保留旧字段兼容；其余地址语义、返回值和底层 locator 行为都不在本轮修改。**
