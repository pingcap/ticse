# TiKV API 接口变更提议

**版本**：fix/azure-list-400（commit `1b14d940b` 起）
**作者**：CSE Storage Team
**状态**：测试中

---

## 一、背景

### 1.1 功能场景

CSE（Cloud Storage Engine）的原生备份与恢复（Native BR）支持**跨账户备份操作**：
目标集群的 TiBR 可以读取来源集群存储账户中的备份文件，并将其复制或恢复至本地集群。
这是 packed backup 跨账户迁移的核心能力。

在 Azure 后端，"本地账户"与"外部账户"（下称 **exotic 账户**）分属不同的
Storage Account（例如 `tidbclouda1a0…` vs `tidbcloudd6d5…`），
访问时均通过 Managed Identity（MI）完成认证。

### 1.2 原有问题：`use_endpoint` 的双重语义

在 `fix/azure-list-400` 之前，所有跨账户操作统一通过 `use_endpoint` 参数传入外部账户的地址，
但该参数在不同 handler 中映射的是**完全不同的内部字段**：

| Handler | `use_endpoint` 的实际写入目标 | 内部方法 |
|---------|------------------------------|---------|
| `list_backups` | `cfg.azure.endpoint`（本地 DFS 的端点） | `apply_as_local_override()` |
| `pack_backup` | `cfg.azure.endpoint`（本地 DFS 的端点） | `apply_as_local_override()` |
| `query_exotic_backup` | `cfg.azure.endpoint`（本地 DFS 的端点） | `apply_as_local_override()` |
| `restore_packed` | `cfg.azure.exotic_endpoint`（仅设置来源端点） | `apply()` |
| `copy_backup` | `cfg.azure.exotic_endpoint`（仅设置来源端点） | `apply()` |

**同一个参数名，五个接口，两种截然相反的语义。**
区分靠的是"哪个 handler 调哪个内部方法"——这是隐式约定，调用方无从知晓，
新接口接入时极易选错路径，产生难以排查的 403 错误。

### 1.3 并发的认证缺陷

`copy_backup` 和 `restore_packed` 在跨账户复制对象时（`raw_copy_object_inner`），
需要向 exotic 账户发送携带 Bearer Token 的 HTTP 请求。
但原实现复用了本地 DFS 的 `token_credential`：当本地 DFS 以 account_key 认证时，
`token_credential` 为 `None`，Bearer header 缺失，导致 exotic 账户返回 403。

在当前集群（`AZURE_CLIENT_ID` 已设，MI 始终优先），此缺陷被掩盖；
在无 `AZURE_CLIENT_ID` 的集群，问题必然触发。

---

## 二、目标

1. **消除参数歧义**：用两个语义明确的参数代替一个多义参数，调用方只需根据字段名即可判断操作路径。
2. **修复认证缺陷**：为 exotic 源单独维护一套 MI 凭证，与本地 DFS 凭证完全解耦。
3. **统一路由规则**：将"调哪个内部方法"从 handler 的隐式决策改为"由请求参数名决定"。

---

## 三、参数模型与语义

所有跨账户参数分为两组，**每组参数必须整体配合使用**，不能混用。

---

### 3.1 `use_*` 组 —— 重定向本地 DFS

```
use_endpoint   +   use_bucket   +   use_prefix
```

**含义**：将本地 DFS 整体重定向到另一个存储账户。

| 参数 | 写入内部字段 | 说明 |
|------|-------------|------|
| `use_endpoint` | `cfg.azure.endpoint` + `account_name` | 目标账户的 Blob Service URL，格式 `https://{account}.blob.core.windows.net` |
| `use_bucket`（别名 `use_s3_bucket`） | `cfg.azure.container` | 该账户中的容器名 |
| `use_prefix` | `cfg.prefix` | 容器内的目录前缀 |

三个参数共同构成一个完整的"重定向地址"，效果等同于在本地配置文件里换了一个存储账户。
操作的**读写均发生在该账户中**，本地原始配置被完全覆盖。

**适用接口**：`list_backups`、`get_backup`、`pack_backup`

---

### 3.2 `exotic_*` 组 —— 指定跨账户来源

```
exotic_backup   +   exotic_backup_endpoint
```

**含义**：指定备份数据的**来源**账户，本地 DFS 保持不变（写入仍发生在本地账户）。

| 参数 | 写入内部字段 | 说明 |
|------|-------------|------|
| `exotic_backup` | （直接作为路径参数传入） | packed backup 元数据文件的完整路径，格式 `{container}/{object_key}`，例如 `mybucket/manual-backup/…/_meta/20262303/060947.meta` |
| `exotic_backup_endpoint` | `cfg.azure.exotic_endpoint` | exotic 账户的 Blob Service URL，告诉 DFS 去哪个账户读取 `exotic_backup` |

两个参数共同构成完整的来源地址：

```
source URL = exotic_backup_endpoint + "/" + exotic_backup
```

`exotic_backup` 已经包含了容器名（路径第一段），`exotic_backup_endpoint` 提供账户域名，
两者拼接即为 Azure Blob Storage 的完整访问 URL，无需也**不应**额外指定 `use_bucket`/`use_prefix`。

> **依赖关系**：`exotic_backup_endpoint` 必须与非空的 `exotic_backup` 配合使用。

**适用接口**：`query_exotic_backup`、`copy_backup`、`restore_packed`

---

### 3.3 选择规则

```
操作目标                                    使用哪组参数
────────────────────────────────────────────────────────────────────────
读写都在外部账户（list、pack）           →  use_* 组（重定向本地 DFS）
从外部账户读、写回本地账户（默认目标）    →  exotic_* 组
从外部账户读、写到指定本地账户           →  exotic_* 组 + use_endpoint
```

`use_bucket`/`use_prefix` 在 `exotic_*` 场景下作用于**写目标**（本地 DFS），与 exotic 来源无关——exotic 来源的容器名已内嵌在 `exotic_backup` 路径中。

---

## 四、接口一览

### 4.1 本地 DFS 重定向接口（`use_*` 组）

这组接口通过 `apply_as_local_override()` 将本地 DFS 整体切换到 exotic 账户，读写均发生在该账户。

| 端点 | 方法 | 功能 | 跨账户参数（均可选，不传则访问本地账户） |
|------|------|------|----------------------------------------|
| `/api/v1/x/backups` | GET | 列出增量备份列表 | `use_endpoint` / `use_bucket` / `use_prefix` |
| `/api/v1/x/backup` | GET | 查询指定时间点的 PITR 备份 | `use_endpoint` / `use_bucket` / `use_prefix` |
| `/api/v1/x/task/pack_backup/{id}` | PUT | 打包备份为 packed format | `use_endpoint` / `use_bucket` / `use_prefix` |

> `pack_backup` 须能访问本地 WAL（`{id}` 为本地 keyspace ID）。跨账户场景下通过 `use_endpoint` 将本地 DFS 整体指向 exotic 账户，WAL 须存在于该账户。

**行为**：`apply_as_local_override()` 将 `cfg.azure.endpoint`、`cfg.azure.container`、`cfg.prefix` 全部改写为 exotic 账户的值，后续所有 DFS 操作均指向该账户。
**认证**：`AZURE_CLIENT_ID` 设置时 MI 自动优先；account_key 保留但不使用。

---

### 4.2 exotic 来源只读接口（`exotic_backup` 组）

这组接口通过 `apply()` 设置 exotic 来源端点，本地 DFS 默认不变。exotic 备份路径由 `exotic_backup` 字段完整指定（含容器名），无需额外的 bucket/prefix 参数。

| 端点 | 方法 | 功能 | exotic 来源参数（可选） | 本地目标参数（可选） | 接口特有参数 |
|------|------|------|----------------------|-------------------|------------|
| `/api/v1/x/exotic_backup` | GET | 查询 exotic packed backup 元数据 | `exotic_backup` + `exotic_backup_endpoint` | — | — |
| `/api/v1/x/task/copy_backup/{id}` | PUT | 从 exotic 来源复制 packed backup 到本地 | `exotic_backup` + `exotic_backup_endpoint` | `use_endpoint` / `use_bucket` / `use_prefix` | `copy_to`（目标 keyspace ID） |
| `/api/v1/x/task/restore_packed/{id}` | PUT | 从 exotic packed backup 直接恢复 keyspace | `exotic_backup` + `exotic_backup_endpoint` | `use_endpoint` / `use_bucket` / `use_prefix` | `cluster_id` + `keyspace` |

> `{id}` 为本地任务 ID（如 `5001`），由调用方自定义，用于后续 GET/DELETE 查询。
>
> 本地目标参数在 `apply()` 路径下重定向写目标，均不影响 exotic 来源的读取：`use_endpoint` 改写 endpoint/account，`use_bucket` 改写 container（Azure）/ bucket（S3），`use_prefix` 改写路径前缀。

**行为**：`apply()` 将 `cfg.azure.exotic_endpoint` 设为 `exotic_backup_endpoint`；若同时传入 `use_endpoint` 则额外改写本地 DFS 的 endpoint/account。读取 exotic 备份时，源 URL 构造为：
```
source URL = exotic_backup_endpoint + "/" + exotic_backup
```
（`exotic_backup` 已包含容器名，`exotic_backup_endpoint` 仅提供账户域名。）

**认证**：exotic 来源使用 `exotic_token_credential`（`DefaultAzureCredential` / MI），与本地 DFS 的认证凭证完全解耦。

---

### 4.3 无跨账户参数的接口

| 端点 | 方法 | 功能 |
|------|------|------|
| `/api/v1/x/task/{id}` | GET | 查询异步任务状态 |
| `/api/v1/x/task/{id}` | DELETE | 删除任务记录 |
| `/api/v1/x/cluster/flush_wal` | POST | 刷新 WAL（pack_backup 前置步骤） |
| `/api/v1/x/cluster/lightweight_backup` | POST | 触发轻量备份 |

---

## 五、调用示例

> **注**：以下示例将在 fix-azure-list-v5 回归测试完成后补充实际返回结果。

### 5.1 list_backups —— 列出 exotic 账户中的增量备份

```bash
curl -sk "https://127.0.0.1:19500/api/v1/x/backups\
?use_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&use_bucket=2034833671956992000-westus3-data\
&use_prefix=cse\
&max_count=5"
```

**参数说明**：

| 参数 | 含义 |
|------|------|
| `use_endpoint` | 将本地 DFS 整体重定向到 exotic 账户 |
| `use_bucket` | exotic 容器名，写入 `cfg.azure.container` |
| `use_prefix` | 增量备份所在前缀（`{prefix}/backup/{date}/{time}.meta`） |
| `max_count` | 最多返回多少条（默认 1） |

**示例响应**（待补充实测数据）：

```json
{
  "data": [
    {
      "name": "backup/20260323/042430.meta",
      "last_modify_time": "2026-03-23T04:24:30Z"
    }
  ],
  "cluster_id": 7621060397338668715,
  "has_more": true
}
```

> `cluster_id` 为当前 TiBR 实例的集群 ID，与备份数据来源账户无关。

---

### 5.2 get_backup —— 查询 PITR 备份点

```bash
curl -sk "https://127.0.0.1:19500/api/v1/x/backup\
?query=for-pitr\
&point_in_time=2026-03-23T06%3A10%3A00Z\
&use_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&use_bucket=2034833671956992000-westus3-data\
&use_prefix=cse"
```

**参数说明**：

| 参数 | 含义 |
|------|------|
| `query` | 固定值 `for-pitr` |
| `point_in_time` | RFC3339 格式目标时间点 |
| `use_endpoint` | 同 list_backups，重定向本地 DFS |
| `use_bucket` / `use_prefix` | 同 list_backups |

**示例响应**（fix-azure-list-v5 实测）：

```json
{
  "name": "20260323/061015.meta",
  "last_modify_time": "2026-03-23T06:10:15+00:00",
  "details": {
    "backup_ts": 465107999945654273,
    "safe_ts": 0,
    "keyspaces": [
      {"keyspace_id": 1, "keyspace_name": "10961972314298884208",
       "keyspace_state": "UNKNOWN_BECAUSE_LOADED_FROM_BACKUP", "size": 1374393},
      {"keyspace_id": 16777214, "keyspace_name": "SYSTEM",
       "keyspace_state": "UNKNOWN_BECAUSE_LOADED_FROM_BACKUP", "size": 1453827}
    ]
  },
  "v1_compat_id": 1774246215,
  "v1_compat_name": "20260323061015"
}
```

---

### 5.3 query_exotic_backup —— 查询 exotic packed backup 元数据

```bash
curl -sk "https://127.0.0.1:19500/api/v1/x/exotic_backup\
?exotic_backup=2034833671956992000-westus3-data/manual-backup/10961972314298884208/18179/7619180301282674573/_meta/20262303/060947.meta\
&exotic_backup_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net"
```

**参数说明**：

| 参数 | 含义 |
|------|------|
| `exotic_backup` | packed backup 元数据的完整路径（`{container}/{object_key}`） |
| `exotic_backup_endpoint` | exotic 账户端点，写入 `cfg.azure.exotic_endpoint`（本地 DFS 不变） |

**示例响应**（待补充实测数据）：

```json
{
  "cluster_id": 7619180301282674573,
  "backup_ts": 453211294786396163,
  "safe_ts": 453210000000000000,
  "keyspace_name": "test",
  "resolved_ts": 453211000000000000,
  "engine_size": 1048576,
  "keyspace_size": 524288,
  "path": "2034833671956992000-westus3-data/manual-backup/...",
  "backup_time": "2026-03-23T06:09:47Z",
  "backup_size": 102400
}
```

---

### 5.4 copy_backup —— 复制 exotic packed backup 到本地

```bash
curl -sk -X PUT "https://127.0.0.1:19500/api/v1/x/task/copy_backup/1001\
?exotic_backup=2034833671956992000-westus3-data/manual-backup/10961972314298884208/18179/7619180301282674573/_meta/20262303/060947.meta\
&exotic_backup_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&copy_to=cse%2Fpacked-copy-test"
```

**参数说明**：

| 参数 | 含义 |
|------|------|
| `{id}` (路径) | 任务 ID，必须为纯数字（`u64`） |
| `exotic_backup` | exotic 来源元数据路径 |
| `exotic_backup_endpoint` | exotic 账户端点 |
| `copy_to` | 复制目标前缀（写入本地 DFS） |

**示例响应**（任务创建，异步执行）：

```json
{
  "id": 1001,
  "state": "Pending"
}
```

查询任务状态：
```bash
curl -sk "https://127.0.0.1:19500/api/v1/x/task/1001"
```

完成后响应：
```json
{
  "id": 1001,
  "state": "Done",
  "info": { "copied_files": 10 }
}
```

---

### 5.5 restore_packed —— 从 exotic packed backup 恢复 keyspace

```bash
curl -sk -X PUT "https://127.0.0.1:19500/api/v1/x/task/restore_packed/2001\
?exotic_backup=2034833671956992000-westus3-data/manual-backup/10961972314298884208/18179/7619180301282674573/_meta/20262303/060947.meta\
&exotic_backup_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&cluster_id=7621060397338668715\
&keyspace=target_keyspace_name"
```

**参数说明**：

| 参数 | 含义 |
|------|------|
| `cluster_id` | **目标集群** ID（必须等于本地集群 ID，否则请求被拒绝） |
| `keyspace` | 恢复目标 keyspace 名称 |
| `point_in_time` | 可选，RFC3339 格式 PITR 目标时间点 |

---

## 六、测试

> **注**：以下为已完成测试的记录摘要，v5 镜像的测试结果将在完成后补充。

### 6.1 测试环境

| 项目 | 值 |
|------|----|
| AKS 集群 | `dataplane-metadata-ae2f98d55a94-ebc83638` |
| 本地账户 | `tidbclouda1a00bd3bfb06d0` / `2036669550828720128-westus3-data` |
| Exotic 账户 | `tidbcloudd6d5ba515313b26` / `2034833671956992000-westus3-data` |
| MI | `3ab8d417-c80e-4773-bf84-5780e1846803`（Principal `e11ef895`） |
| RBAC | MI 对两个账户均持有 `Storage Blob Data Owner` |

### 6.2 fix-azure-list-v4（commit `1b14d940b`）回归结果

| 接口 | 场景 | 结果 | 关键证据 |
|------|------|------|---------|
| `GET /api/v1/x/backups` | 本地账户 | ✅ | 返回本地备份列表 |
| `GET /api/v1/x/backups` | 跨账户（`use_endpoint`） | ✅ | 返回 5 条 exotic 增量备份记录（`042430.meta` 等），`has_more: true` |
| `GET /api/v1/x/exotic_backup` | 跨账户（`exotic_backup_endpoint`） | ✅ | 返回完整 packed backup 元数据 |
| `PUT /api/v1/x/task/copy_backup/{id}` | 跨账户（`exotic_backup_endpoint`） | ✅ | 10 个文件 <1s；日志含 `cross-account copy ... via exotic endpoint` ×10 |
| `PUT /api/v1/x/task/restore_packed/{id}` | 跨账户（`exotic_backup_endpoint`） | ✅ | 与 copy_backup 共用 `raw_copy_object_inner`，v3 已完整验证 restore 链路 |
| `GET /api/v1/x/backup` | 跨账户（`use_endpoint`） | ❌ | 403（bug：handler 误用 `apply()` 路径，`use_bucket` 写入 exotic_container，DFS 请求了 exotic 账户中不存在的本地容器名） |
| `DELETE /api/v1/x/task/{id}` | — | ✅ | 返回被删任务，再查返回 404 |
| `POST /api/v1/x/cluster/flush_wal` | — | ✅ | 返回 `{}` |
| `POST /api/v1/x/cluster/lightweight_backup` | — | ✅ | 返回 `backup_name` |

**v4 已知 Bug 根因**：`handle_get_backup` 调用了 `overriden_storage()`（`apply()` 路径），
该路径中 `use_bucket` 写入 `cfg.azure.exotic_container` 而非本地容器名。
DFS 使用本地默认容器名去请求 exotic 端点，容器不存在 → 403。
修复（commit `41d30d347`）：改为 `overriden_storage_local()`（`apply_as_local_override()` 路径）。

### 6.3 fix-azure-list-v5（commit `d0c588f9d`）完整回归

| 接口 | 场景 | 结果 |
|------|------|------|
| `GET /api/v1/x/backups` | 本地 | ✅ 3 条本地备份 |
| `GET /api/v1/x/backups` | 跨账户（`use_endpoint`） | ✅ 5 条 exotic 增量备份，`has_more:true` |
| `GET /api/v1/x/backup` | 跨账户（`use_endpoint` + `point_in_time=2026-03-23T06:10:00Z`） | ✅ 返回 `20260323/061015.meta`，backup_ts=465107999945654273 |
| `GET /api/v1/x/exotic_backup` | 跨账户（`exotic_backup_endpoint`） | ✅ backup_ts=465107976300527617，backup_size=473162 |
| `PUT /api/v1/x/task/copy_backup/5001` | 跨账户（`exotic_backup_endpoint`） | ✅ 10 files，`cross-account copy via exotic endpoint` ×10，<1s |
| `PUT /api/v1/x/task/restore_packed/5002` | 跨账户（`exotic_backup_endpoint`） | ✅ restore_bytes=448289，11 阶段，tolerated_err=0 |
| `GET /api/v1/x/task/{id}` | 任务查询 | ✅ |
| `DELETE /api/v1/x/task/{id}` | 任务删除 | ✅ 返回被删任务，再查返回 404 |
| `POST /api/v1/x/cluster/flush_wal` | — | ✅ 返回 `{}` |
| `POST /api/v1/x/cluster/lightweight_backup` | — | ✅ 返回 `20260326/144100.meta` |

**全部接口通过，v5 回归完成。**

---

## 七、内部实现参考

### 7.1 `S3Override` 结构体

```rust
pub struct S3Override {
    pub bucket: Option<String>,          // query param: use_bucket
    pub prefix: Option<String>,          // query param: use_prefix
    pub use_endpoint: Option<String>,    // 重定向本地 DFS
    pub exotic_backup_endpoint: Option<String>, // 设置 exotic 来源端点
}
```

### 7.2 两条内部路径对照

```
use_endpoint 存在
    → apply_as_local_override(&mut cfg)
    → 写入：cfg.azure.endpoint / account_name / container / prefix
    → 效果：本地 DFS client 指向 exotic 账户

exotic_backup_endpoint 存在
    → apply(&mut cfg)
    → 写入：cfg.azure.exotic_endpoint / exotic_container / exotic_prefix
    → 效果：本地 DFS 不变，raw_copy_object 走 exotic 路径
```

### 7.3 `exotic_token_credential`

`AzureFsCore` 新增字段 `exotic_token_credential: Option<Arc<dyn TokenCredential>>`。
当 `exotic_endpoint` 非空时，构建 `DefaultAzureCredential` 并存入此字段。
`raw_copy_object_inner` 使用此凭证（而非本地 `token_credential`）构建 Bearer header，
确保在本地 DFS 使用 account_key 认证时，跨账户读取依然有效。
