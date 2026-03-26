# Azure Exotic Source 修复状态说明

## 已合并的改动（commit a17dcaba7）

三个文件变更，解决 `list_backups + use_endpoint` 返回 403 的问题：

### config.rs
`AzureConfig` 新增两个字段：
- `exotic_container`：exotic 账号上的容器名，由 `S3Override::apply()` 从 `use_bucket` 写入
- `exotic_prefix`：exotic 访问路径前缀，由 `use_prefix` 写入

原则：这两个字段只追加，不替换 `container` / `prefix` 等本地字段。

### native_br.rs — S3Override::apply()
**改前**：
```rust
cfg.azure.container = bucket.clone();     // ❌ 覆盖本地 container
cfg.prefix = prefix.clone();              // ❌ 覆盖本地 prefix
cfg.azure.connection_string.clear();      // ❌ 销毁本地凭据
cfg.azure.account_key.clear();            // ❌ 销毁本地凭据
```
**改后**：
```rust
cfg.azure.exotic_container = bucket.clone();  // ✅ 只写 exotic 字段
cfg.azure.exotic_prefix = prefix.clone();     // ✅ 只写 exotic 字段
// exotic_endpoint 只设置，不清除本地凭据
```

### azure.rs — AzureFsCore
新增：
- `exotic_container_client: Option<Arc<ContainerClient>>`：用 MI (DefaultAzureCredential) 认证，指向 exotic 账号的容器
- `exotic_prefix: String`
- `build_exotic_container_client()`：解析 exotic_endpoint 中的 account name，构建 MI client
- `list()` 修改：有 exotic client 时，用 `exotic_prefix` 作 base_prefix，用 exotic client 列出

---

## 回归测试结果

| 接口 | 结果 |
|------|------|
| `list_backups` local | ✅ 正常 |
| `list_backups` + use_endpoint + use_bucket + use_prefix=cse | ✅ **已修复**，原 403 现正常返回 |
| `get_backup for-pitr` local | ✅ 正常 |
| `restore_keyspace` local（创建/查询/删除） | ✅ 正常 |
| `list restore tasks` | ✅ 正常 |
| `restore_packed` + use_endpoint | ❌ 见问题 #1 |
| `copy_backup` + use_endpoint | ❌ 见问题 #1（预期） |
| `query_exotic_backup` + use_endpoint | ❌ 见问题 #1 |
| `get_backup for-pitr` + use_endpoint | ⚠️ 见问题 #2 |

---

## 遗留问题

### 问题 #1：raw_copy_object 403（回退）

**现象**：`restore_packed`、`copy_backup`、`query_exotic_backup` 使用 `use_endpoint` 时，
`raw_copy_object` 返回 403：
```
native backup/restore error DFS error Other error raw_copy_object:
server returned error status which will not be retried: 403
```

**根因**：

`raw_copy_object_inner`（azure.rs:483）在跨账号 copy 时，需要向 Azure 请求添加
`x-ms-copy-source-authorization: Bearer <token>` 头，让 Azure 服务能访问 exotic source：

```rust
if is_cross_account {
    if let Some(ref cred) = self.token_credential {
        // 加 Bearer header → copy 成功
    } else {
        warn!("cross-account copy without token credential...");
        // 不加 header → source 返回 403
    }
}
```

`token_credential` 只有在 `build_container_client` 走 **MI 路径**时才有值。
当 `account_key` 或 `connection_string` 存在时，走 key 认证路径，`token_credential = None`。

**老代码为什么能工作**：
`S3Override::apply()` 旧实现在 `exotic_endpoint` 非空时会 `clear()` 掉 `connection_string`
和 `account_key`，迫使 `build_container_client` 走 MI 路径 → `token_credential` 有值 →
Bearer header 被加上 → 跨账号 copy 成功。

**新代码打破了这个隐式依赖**：
我们停止清除本地凭据（设计正确），但 `raw_copy_object` 依赖 `token_credential` 来做跨账号
source 认证，这条路径断了。

**修复方向**：
在 `AzureFsCore` 存一个独立的 `exotic_token_credential: Option<Arc<dyn TokenCredential>>`，
只要 `exotic_endpoint` 非空就构建一个 `DefaultAzureCredential`，不依赖 `exotic_container` 是否存在。
`raw_copy_object_inner` 中用 `token_credential.or(exotic_token_credential)` 取凭据加 Bearer header。

当前 azure.rs 中已有**未完成的实现**（uncommitted diff）——`exotic_token_credential` 字段和构建逻辑
已加入，`raw_copy_object_inner` 也已更新，但尚未 `cargo check` 验证，未 commit。

---

### 问题 #2：get_backup for-pitr exotic 路径拼接错误

**现象**：
```
dfs error The specified key cse/backup/20260323/050015.meta does not exist.
```

**根因**：

`get_backup for-pitr` 的调用链：
1. `handle_get_backup` → `get_all_incremental_backups(exotic_dfs, ...)`
2. `get_all_incremental_backups` 内部调用 `dfs.list("", Some("backup/"), None)` —— 固定传 `"backup/"` 前缀
3. `list()` 在 exotic 模式下：`base_prefix = exotic_prefix = "cse"`，
   最终列表前缀为 `"cse/" + "backup/" = "cse/backup/"` → 正确找到文件 ✓
4. 找到 backup name `"20260323/050015.meta"` 后调用：
   `backup_file_full_path(s3.get_prefix(), "20260323/050015.meta", None)`
5. `s3.get_prefix()` 返回 `self.prefix`（本地 DFS prefix，如空串或 `"default"`）
6. `backup_file_full_path(prefix, name)` = `Path::new(prefix).join("backup").join(name)`
   → 若 prefix 为空：`"backup/20260323/050015.meta"` ✓
   → 但 `fetch_backup_details` 用 exotic_dfs 读这个 key，exotic_dfs 的 `get_object` 用
     local `container_client`（不是 exotic client）

   **实际出错路径**：exotic list 时 `base_prefix = "cse"`，但 `get_prefix()` 也返回 `"cse"`
   （待确认：本地 prefix 可能是 `"cse"` 而非空）。
   `backup_file_full_path("cse", "20260323/050015.meta")` = `"cse/backup/20260323/050015.meta"`

根本矛盾：**`get_prefix()` 返回本地 prefix，但 exotic 场景下读文件应该用 exotic_prefix 作 base**。

**修复方向**：
- 方案 A：`AzureFsCore::get_prefix()` 在有 exotic_container_client 时返回 `exotic_prefix`
- 方案 B：`get_object` 也感知 exotic client，像 `list()` 一样选择 client 和 prefix
- 方案 A 更简单但影响面需评估，方案 B 更精确

---

## 未 commit 的 azure.rs 改动

当前工作目录有一个 uncommitted diff（`exotic_token_credential` 相关），
是针对问题 #1 的半成品修复，尚未验证编译。建议：

1. 评估是否继续推进，还是先 revert 到干净状态
2. 若继续，需在 storage-vm 上 `cargo check` 验证后再 commit
