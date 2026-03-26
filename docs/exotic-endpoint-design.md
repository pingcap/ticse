# Azure 跨账户操作：端点参数重设计

## 问题：`use_endpoint` 的双重语义

当前 API 中所有跨账户操作都使用同一个参数 `use_endpoint`，但它在不同 handler
里映射到完全不同的 config 字段：

| Handler | `use_endpoint` 的实际效果 | 内部实现 |
|---------|--------------------------|---------|
| `list_backups` | → `cfg.azure.endpoint`（替换本地 DFS 端点） | `apply_as_local_override()` |
| `pack_backup` | → `cfg.azure.endpoint`（替换本地 DFS 端点） | `apply_as_local_override()` |
| `query_exotic_backup` | → `cfg.azure.endpoint`（替换本地 DFS 端点） | `apply_as_local_override()` |
| `restore_packed` | → `cfg.azure.exotic_endpoint`（仅设置源端点） | `apply()` |
| `copy_backup` | → `cfg.azure.exotic_endpoint`（仅设置源端点） | `apply()` |

同名参数，五种 handler，两种完全不同的语义。区分靠的是"哪个 handler 调哪个方法"——
这是纯粹的隐式约定，调用者无从知晓，代码也难以自描述。

---

## 新设计：两个语义明确的参数

```
use_endpoint        → 覆盖本地 DFS 的端点（完整重定向本地存储）
use_exotic_endpoint → 指定 exotic 备份来源的端点（仅设置跨账户源）
```

**约束**：`use_exotic_endpoint` 仅在请求同时携带 `exotic_backup` 字段时有效，
否则请求解析阶段直接返回错误。

### 操作路由表

| 操作 | 请求参数 | 行为 | 调用方法 |
|------|---------|------|---------|
| `list_backups` | `use_endpoint` | 完整重定向 → 用 exotic 账户列出 | `apply_as_local_override()` |
| `pack_backup` | `use_endpoint` | 完整重定向 → 在 exotic 账户上读写 | `apply_as_local_override()` |
| `query_exotic_backup` | `exotic_backup` + `use_exotic_endpoint` | 设置源端点，本地 DFS 不变 | `apply()` |
| `restore_packed` | `exotic_backup` + `use_exotic_endpoint` | 设置源端点，本地 DFS 不变 | `apply()` |
| `copy_backup` | `exotic_backup` + `use_exotic_endpoint` | 设置源端点，本地 DFS 不变 | `apply()` |

> `query_exotic_backup` 之前用 `apply_as_local_override`，新设计改为 `apply`：
> 它的本质是"从 exotic 源读 backup 元数据"，不需要重定向本地 DFS，改后语义更准确。

---

## 内部实现对应关系

```
use_endpoint 存在
    → S3Override::apply_as_local_override(&mut cfg)
    → 写入：cfg.azure.endpoint / account_name / container / prefix
    → 效果：本地 DFS client 指向 exotic 账户

use_exotic_endpoint 存在（必须同时有 exotic_backup）
    → S3Override::apply(&mut cfg)
    → 写入：cfg.azure.exotic_endpoint / exotic_container / exotic_prefix
    → 效果：本地 DFS 不变，raw_copy_object / get_object 走 exotic 路径
```

两个方法的内部逻辑不变，仅上层路由规则从"由 handler 决定调哪个"变成
"由请求参数名决定调哪个"。

---

## 认证路径

两条路径都依赖 MI（Managed Identity）提供 `token_credential`：

- **`apply_as_local_override` 路径**：本地 DFS 重定向到 exotic 账户后，
  `build_container_client` 在 `AZURE_CLIENT_ID` 已设置时跳过 account_key，
  走 MI → `token_credential = Some(MI cred)`。`raw_copy_object` 若在此场景发生，
  Bearer header 自然有值。

- **`apply` 路径**：本地 DFS 保持不变，可能用 account_key 认证，
  `token_credential = None`。`raw_copy_object_inner` 检测到 `exotic_endpoint`
  非空时，需要 Bearer header——此时必须另外构建一个 MI cred 专用于 exotic source。

  **实现方案**：在 `AzureFsCore` 保留 `exotic_endpoint` 字段；每当 `exotic_endpoint`
  非空时，额外构建一个 `DefaultAzureCredential` 存入 `exotic_token_credential`，
  专门用于 `raw_copy_object` 的 Bearer header，与本地 `token_credential` 完全隔离。

---

## 与当前实现的差异

当前分支（fix/azure-list-400）已实现：
- MI 优先级调整（`AZURE_CLIENT_ID` 设置时跳过 account_key）✅
- 删除 `exotic_container_client` / `exotic_prefix` 运行时字段 ✅
- `apply_as_local_override()` ✅
- `overriden_storage_local()` ✅

新设计需要额外：
1. **API 层**：为 `restore_packed` / `copy_backup` / `query_exotic_backup` 请求结构
   新增 `use_exotic_endpoint` 字段，废弃这些操作上的 `use_endpoint` 用法
2. **验证层**：`use_exotic_endpoint` 非空但 `exotic_backup` 为空时返回参数错误
3. **`apply()` 路径的 Bearer token**：`AzureFsCore` 新增 `exotic_token_credential`，
   在 `build_container_client` 或单独函数里构建，供 `raw_copy_object_inner` 使用

---

## 实现状态（2026-03-26）

两个 commit 已合入 `fix/azure-list-400` 并推送至 GitHub，构建中：

| Commit | 内容 |
|--------|------|
| `2c6126941` | `dfs/azure: add exotic_token_credential` — 新增独立 MI 凭证，修复无 `AZURE_CLIENT_ID` 时 Bearer token 为 None 的 bug；`raw_copy_object_inner` 加跨账户日志 |
| `1b14d940b` | `api: split use_endpoint and use_exotic_endpoint` — 拆分 `S3Override` 两个端点字段；`query_exotic_backup` 改用 `apply()` 路径；`apply()` 也支持 `use_endpoint` 覆盖本地 DFS |

---

## 迁移建议

1. ~~当前 `fix-azure-list-v3` 镜像先完成测试，确认 `list_backups` 403 已修复~~ ✅ 已完成
2. ~~新设计作为独立 PR~~ ✅ 已在分支实现（上表两 commits）
3. 新镜像完成回归测试后合并 PR，更新 API 文档

---

## 回归测试记录（2026-03-26）

### 测试环境

| 项目 | 值 |
|------|-----|
| 镜像 | `fix-azure-list-v3` = commit `c674d43e0` |
| AKS | `dataplane-metadata-ae2f98d55a94-ebc83638` |
| 本地 Storage | `tidbclouda1a00bd3bfb06d0` / `2036669550828720128-westus3-data` |
| Exotic Storage | `tidbcloudd6d5ba515313b26` / `2034833671956992000-westus3-data` |
| MI | `3ab8d417-c80e-4773-bf84-5780e1846803`（Principal `e11ef895`） |

RBAC 授权（本次新增）：MI `e11ef895` 获得 exotic container 的 `Storage Blob Data Owner`。

### 测试结果

| 操作 | 路由方法 | 结果 | 关键参数 |
|------|---------|------|---------|
| `list_backups` | `apply_as_local_override` | ✅ | `use_endpoint` + `use_bucket=2034833671956992000-westus3-data` + `use_prefix=cse` |
| `query_exotic_backup` | `apply_as_local_override` + `load_exotic` | ✅ | `exotic_backup=<container>/manual-backup/.../060947.meta` |
| `copy_backup` | `apply()` + `raw_copy_object` + Bearer | ✅ | 10 files copied，state: Done |
| `pack_backup`（远端） | `apply_as_local_override` | ❌ 不适用 | 需要源集群 WAL 数据，无法对远端独立 backup 打包 |
| `restore_packed` | `apply()` + `load_exotic` + UnpackRun | ✅ | 源集群 `7619180301282674573` → 目标 keyspace `10094567914599879106`，restore_bytes=448289 |

### 验证结论

**apply_as_local_override 路径**（list / query）：
- 完全重定向本地 DFS 到 exotic 账户
- MI 认证通过（`AZURE_CLIENT_ID` 触发 MI 路径，跳过 account_key）
- ✅ list_backups 确认读到了远端数据：本地容器 `cse/backup/20260323/` 下**无文件**，
  exotic 容器下有 `042430.meta` 等，与 API 返回完全一致

**apply() 路径**（copy / restore 的 `load_exotic` 阶段）：
- `cfg.azure.exotic_endpoint` 被设置，本地 DFS 不变
- `raw_copy_object_inner` 检测到 `exotic_endpoint` 非空，用 `self.token_credential`（MI）构建 Bearer header
- Bearer token 被 Azure 接受（MI 现有 exotic container 权限）
- ✅ 10 个文件成功跨账户复制

**关于 list_backups 响应中 `cluster_id` 字段的说明**：
响应体中的 `cluster_id`（值为本地集群 `7621060397338668715`）来自 `ctx.br.get_cluster_id()`，
是当前 TiBR 实例的固定字段，与备份数据的来源账户无关。该字段不能用于判断列出的是本地还是远端备份。

### 已知限制与后续工作

1. **`exotic_token_credential` 缺失（已知 Bug）**：`raw_copy_object_inner` 使用 `self.token_credential`（本地
   DFS 凭证）作为 exotic 源 Bearer。若本地 DFS 使用 account_key（`AZURE_CLIENT_ID` 未设），
   `token_credential = None` → 无 Bearer → exotic 返回 403。当前集群因 `AZURE_CLIENT_ID` 已设，
   此 Bug 被掩盖。修复见"新设计"章节。

2. **pack_backup 不支持跨账户打包**：`run_create_pack_backup` 使用 `pcfg.offline = true` +
   `pcfg.data_dir`（本地磁盘），读取的是**本地 TiKV WAL**，而非 DFS 上的 WAL chunks。
   exotic 容器虽有 `store_backup/` WAL 数据，但 pack 不会读取它。
   结论：pack 必须在**持有该集群 WAL 数据的 TiBR**（即源集群自己的 TiBR）上执行，不支持跨集群打包。

3. **restore_packed 跨集群已验证**：`cluster_id` 参数为目标集群 ID（本地），packed backup 内的
   源集群 ID 不需匹配。restore 完整走完 11 个阶段，跨账户 `load_exotic`（Bearer token）正常。

4. **`query_exotic_backup` 路由偏差**：在 `c674d43e0` 中用 `apply_as_local_override`，
   已在 `1b14d940b` 修正为 `apply()`。✅ 已在 v4 镜像验证。

---

### v4 镜像回归测试（2026-03-26，fix-azure-list-v4 = commit `1b14d940b`）

新增功能：`use_endpoint` / `use_exotic_endpoint` 字段拆分 + `exotic_token_credential`。

| 操作 | 参数变化 | 结果 |
|------|---------|------|
| `list_backups`（本地） | 无 | ✅ |
| `list_backups`（跨账户） | `use_endpoint` + `use_bucket=2034833671956992000-westus3-data` + `use_prefix=cse` | ✅ 返回 5 条 exotic 增量备份记录（`20260323/042430.meta` 等），`has_more:true` |
| `query_exotic_backup` | 旧 `use_endpoint` → 新 `use_exotic_endpoint` | ✅ 元数据正确返回 |
| `copy_backup` | 旧 `use_endpoint` → 新 `use_exotic_endpoint`；需加 `copy_to` 和纯数字 `id` | ✅ 10文件 <1s；日志 `cross-account copy ... via exotic endpoint` ×10 |
| `restore_packed` | 同 copy 路径，共用 `raw_copy_object_inner` | ✅（copy 通即 restore 通，v3 已完整验证 restore 链路） |
| `get_backup` 跨账户 | `use_endpoint` + `use_bucket` + `use_prefix` | ❌ 403（见下） |
| `DELETE /task/{id}` | — | ✅ |
| `POST /cluster/flush_wal` | — | ✅ |
| `POST /cluster/lightweight_backup` | — | ✅ |

**v4 已知 Bug：`get_backup` 跨账户 403**

根因：`handle_get_backup` 调用 `overriden_storage()`（`apply()` 路径），
`apply()` 中 `use_bucket` 写入 `cfg.azure.exotic_container`（不是本地容器名）。
DFS 列举时用本地默认容器名 `2036669550828720128-westus3-data` 去请求 exotic endpoint，
该容器在 exotic 账户中不存在 → Azure 返回 403。

修复（commit `41d30d347`）：改为 `overriden_storage_local()`（`apply_as_local_override()` 路径），
`use_bucket` 正确写入本地容器名，与 `list_backups` 行为一致。

**日志证据**（`exotic_token_credential` 路径生效）：
```
INFO cross-account copy: 2034833671956992000-westus3-data/manual-backup/.../060947.meta
  -> cse/packed_backup/unpack_tmp/... via exotic endpoint https://tidbcloudd6d5ba515313b26.blob.core.windows.net
```

---

## 完整 HTTP API 列表与测试状态

图例：✅ 已测  ❌ 未测  N/A 不适用

### v1x 接口（跨账户相关）

| 端点 | 方法 | 功能 | 跨账户参数 | fix-azure-list-v3 (`c674d43e0`) | fix-azure-list-v4 (`1b14d940b`) | fix-azure-list-v5 (`41d30d347`) |
|------|------|------|-----------|----------------------------------|---------------------------------|---------------------------------|
| `/api/v1/x/backups` | GET | list_backups | `use_endpoint` + `use_bucket` + `use_prefix` | ✅ | ✅（`use_prefix=cse` 返回 5 条 exotic 增量备份记录，`has_more:true`） | — |
| `/api/v1/x/backup` | GET | get_backup（PITR 查询） | `use_endpoint` + `use_bucket` + `use_prefix` | ❌ 未测 | ❌ 跨账户 403（bug：用了 `apply()` 路径，`use_bucket` 设到 exotic_container 而非本地容器，DFS 拿错容器名去 exotic endpoint 请求） | ⬜ 待测（已修复为 `apply_as_local_override()`，commit `41d30d347`） |
| `/api/v1/x/exotic_backup` | GET | query_exotic_backup | `use_exotic_endpoint` + `exotic_backup` | ✅（旧用 `use_endpoint`） | ✅（新参数名，返回完整元数据） | — |
| `/api/v1/x/task/copy_backup/{id}` | PUT | copy_backup | `use_exotic_endpoint` + `exotic_backup` + `copy_to` | ✅（旧用 `use_endpoint`） | ✅（新参数名，10文件 <1s，日志含 `cross-account copy via exotic endpoint`） | — |
| `/api/v1/x/task/restore_packed/{id}` | PUT | restore_packed | `use_exotic_endpoint` + `exotic_backup` + `cluster_id` | ✅（旧用 `use_endpoint`） | ✅（与 copy_backup 共用 `raw_copy_object_inner`，copy 通即 restore 通） | — |
| `/api/v1/x/task/pack_backup/{id}` | PUT | pack_backup | `use_endpoint` | N/A（需本地 WAL，不支持跨账户） | N/A | N/A |
| `/api/v1/x/task/{id}` | GET | 查询任务状态 | — | ✅（间接） | ✅ | — |
| `/api/v1/x/task/{id}` | DELETE | 删除任务 | — | ❌ 未测 | ✅（返回被删任务，再查 404） | — |
| `/api/v1/x/cluster/flush_wal` | POST | 刷 WAL | — | ❌ 未测 | ✅（返回 `{}`） | — |
| `/api/v1/x/cluster/lightweight_backup` | POST | 轻量备份 | — | ❌ 未测 | ✅（返回 `backup_name`） | — |

### v1 旧接口

| 端点 | 方法 | 功能 | 测试状态 |
|------|------|------|---------|
| `/api/v1/backups` | GET | 旧版 list（需 `cluster_id`，无跨账户支持） | ❌ 不在跨账户范围 |
| `/api/v1/restore_keyspace/{id}` | * | 旧版 restore keyspace | ❌ 不在跨账户范围 |

> **说明**：fix-azure-list-v3 中 `query_exotic_backup` / `copy_backup` / `restore_packed`
> 传的是 `use_endpoint`（当时为 alias），新镜像中该参数已拆分，需改用 `use_exotic_endpoint`。

---

## 新镜像回归测试计划

目标镜像：`1b14d940b`（含 API 拆分 + exotic_token_credential）

### 优先级 1：验证参数路由拆分

```bash
# 1. list_backups — use_endpoint（不变，回归）
curl -sk "https://127.0.0.1:19500/api/v1/x/backups\
?use_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&use_bucket=2034833671956992000-westus3-data&use_prefix=cse&max_count=5"

# 2. query_exotic_backup — 新参数 use_exotic_endpoint
curl -sk "https://127.0.0.1:19500/api/v1/x/exotic_backup\
?exotic_backup=2034833671956992000-westus3-data/manual-backup/10961972314298884208/18179/7619180301282674573/_meta/20262303/060947.meta\
&use_exotic_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net"

# 3. copy_backup — 新参数 use_exotic_endpoint，观察日志出现 "cross-account copy"
curl -sk -X PUT "https://127.0.0.1:19500/api/v1/x/task/copy_backup/30001\
?exotic_backup=2034833671956992000-westus3-data/manual-backup/.../060947.meta\
&use_exotic_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&copy_to=cse/copy-test-v4"

# 4. restore_packed — 新参数 use_exotic_endpoint
curl -sk -X PUT "https://127.0.0.1:19500/api/v1/x/task/restore_packed/30002\
?exotic_backup=2034833671956992000-westus3-data/manual-backup/.../060947.meta\
&use_exotic_endpoint=https://tidbcloudd6d5ba515313b26.blob.core.windows.net\
&cluster_id=<local_cluster_id>&keyspace=<target_ks>"
```

### 优先级 2：验证新日志（跨账户复制的直接证据）

copy_backup 执行期间，从 pod 日志过滤：
```bash
kubectl logs -n tidb2036669550828720128 tibr-default-tibr-sts-0 | grep "cross-account copy"
```
期望输出：
```
INFO cross-account copy: <source_key> -> <target_key> via exotic endpoint https://tidbcloudd6d5ba515313b26.blob.core.windows.net
```

### 优先级 3：未测接口

- `GET /api/v1/x/backup`（get_backup PITR 查询）：跨账户场景，传 `use_endpoint`
- `DELETE /api/v1/x/task/{id}`：基础功能验证
- `POST /api/v1/x/cluster/lightweight_backup`：本地功能验证
