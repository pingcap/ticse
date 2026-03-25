# TiBR API: Cross-Account Copy Support

## Motivation

TiBR currently supports copying packed backups within the same storage account via `copy-packed` API. When the source backup resides in a different Azure storage account (e.g., migrating data between tenants), the operation fails because `raw_copy_object` cannot construct the correct source URL or authenticate against the source account.

This proposal standardizes the public parameter names used by packed-backup APIs while preserving backward compatibility.

## API Changes

### Canonical Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `use_endpoint` | string | No | Canonical parameter name for overriding the endpoint / account-related setting used by the current API. |
| `use_bucket` | string | No | Canonical parameter name for overriding the destination bucket (S3) or container (Azure). |
| `use_prefix` | string | No | Canonical parameter name for overriding the destination prefix. |

Backward compatibility aliases:

- `use_exotic_endpoint` -> `use_endpoint`
- `use_s3_bucket` -> `use_bucket`

During the transition period, the service accepts both names, but new callers should use only the canonical names.

### Affected APIs

| API | `use_bucket` | `use_prefix` | `use_endpoint` |
|-----|:---:|:---:|:---:|
| `PUT /api/v1/pack` | ✅ | ✅ | ✅ |
| `PUT /api/v1/copy-packed` | ✅ | ✅ | ✅ |
| `GET /api/v1/backup?for-pitr` | ✅ | ✅ | ✅ |
| `PUT /api/v1/restore-packed` | ✅ | ✅ | ✅ |

This document only normalizes parameter names. It does not redefine the underlying source / target address semantics of each API.

## Usage Scenarios

### 1. Same account, same container (default)

```bash
curl -X PUT "https://{tibr}/api/v1/copy-packed?\
  id=1&\
  exotic_backup=mycontainer/prefix/_meta/backup.meta&\
  copy_to=target"
```

No additional parameters needed. Source and target are in the same container.

### 2. Same account, cross container

```bash
curl -X PUT "https://{tibr}/api/v1/copy-packed?\
  id=1&\
  use_bucket=dst-container&\
  exotic_backup=src-container/prefix/_meta/backup.meta&\
  copy_to=target"
```

`use_bucket` overrides the destination container. Source is accessed via the same account credentials.

### 3. Cross account (MI RBAC)

```bash
curl -X PUT "https://{tibr}/api/v1/copy-packed?\
  id=1&\
  use_endpoint=https://src-account.blob.core.windows.net&\
  exotic_backup=src-container/prefix/_meta/backup.meta&\
  copy_to=target"
```

TiBR uses its Managed Identity to obtain a Bearer token and passes it via `x-ms-copy-source-authorization` header on the Azure [Copy Blob From URL](https://learn.microsoft.com/en-us/rest/api/storageservices/copy-blob-from-url) request.

### 4. Cross account with custom destination

```bash
curl -X PUT "https://{tibr}/api/v1/copy-packed?\
  id=1&\
  use_endpoint=https://src-account.blob.core.windows.net&\
  use_bucket=dst-container&\
  use_prefix=backups/cluster1&\
  exotic_backup=src-container/prefix/_meta/backup.meta&\
  copy_to=copied"
```

Combines cross-account source with destination container/prefix overrides.

### 5. Cross account direct restore

```bash
curl -X PUT "https://{tibr}/api/v1/restore-packed?\
  id=2&\
  cluster_id=7617775215601680944&\
  use_endpoint=https://src-account.blob.core.windows.net&\
  exotic_backup=src-container/prefix/_meta/backup.meta&\
  keyspace=target-keyspace"
```

The service continues to accept the legacy `use_exotic_endpoint` / `use_s3_bucket` names for compatibility, but new callers should use `use_endpoint` / `use_bucket`.

## Prerequisites

For cross-account copy (scenario 3 & 4), the following must be configured at the infrastructure level:

1. **TiBR's Managed Identity** must be granted the `Storage Blob Data Reader` role on the **source** storage account.
2. The source storage account must allow access from the network where TiBR runs (firewall/VNET rules).

No changes to TiBR's own configuration or environment variables are required — MI authentication is handled automatically via `DefaultAzureCredential`.

## Authentication Flow

```
TiBR                        Azure AD                   Source Account
  |                            |                            |
  |-- get_token(storage) ----->|                            |
  |<--- Bearer token ---------|                            |
  |                            |                            |
  |-- PUT Copy Blob From URL --|--------------------------->|
  |   x-ms-copy-source: https://src-account.../blob        |
  |   x-ms-copy-source-authorization: Bearer {token}        |
  |<--------------- 200 OK ---------------------------------|
```

- Token scope: `https://storage.azure.com/.default`
- Token is cached and auto-refreshed by `DefaultAzureCredential`
- The Bearer token authenticates TiBR's MI as a reader on the source; the destination uses TiBR's own storage credentials as usual

## S3 Backend Behavior

When the storage backend is S3, `use_endpoint` (and its legacy alias `use_exotic_endpoint`) is accepted but ignored. S3's `CopyObject` API uses relative paths (`/{bucket}/{key}`) and resolves cross-account access via IAM policies — no endpoint override is needed.

## Compatibility Note

This document is about parameter-name normalization only.

It does not change:

- the current request routing of each API
- the current return value format
- the current backend-specific address assembly logic

## OpenAPI Specification

```yaml
openapi: 3.0.3
info:
  title: TiBR Cross-Account Copy API
  description: Extension to TiBR API for cross-account backup copy operations.
  version: 1.1.0

paths:
  /api/v1/copy-packed:
    put:
      summary: Copy a packed backup
      description: |
        Copies a packed backup from an exotic (external) location to the local storage.
        Supports cross-container and cross-account scenarios.

        For cross-account Azure copies, TiBR automatically obtains a Bearer token
        from Managed Identity and passes it via `x-ms-copy-source-authorization`
        header on the Copy Blob From URL request.
      operationId: copyPackedBackup
      parameters:
        - name: id
          in: query
          required: true
          description: Task ID for this copy operation.
          schema:
            type: integer
            format: uint64
            example: 123
        - name: exotic_backup
          in: query
          required: true
          description: |
            Path to the source packed backup metadata file.
            Format: `{container}/{prefix}/_meta/{backup}.meta`
          schema:
            type: string
            example: "src-container/prefix/_meta/20250101/backup.meta"
        - name: copy_to
          in: query
          required: true
          description: Target prefix under which the copied files will be placed.
          schema:
            type: string
            example: "copied"
        - name: use_bucket
          in: query
          required: false
          description: Override the destination bucket (S3) or container (Azure).
          schema:
            type: string
            example: "dst-container"
        - name: use_prefix
          in: query
          required: false
          description: Override the destination DFS prefix.
          schema:
            type: string
            example: "backups/cluster1"
        - name: use_endpoint
          in: query
          required: false
          description: |
            Blob endpoint of the storage account where `exotic_backup` resides.
            Required for cross-account copy on Azure.

            Supported formats:
            - MI authentication: `https://{account}.blob.core.windows.net`
            - SAS token (future): `https://{account}.blob.core.windows.net?sv=...&sig=...`
            - S3-compatible (future): `https://{host}:{port}?access_key=AK&secret_key=SK`

            When the storage backend is S3, this parameter is accepted but ignored.
          schema:
            type: string
            format: uri
            example: "https://src-account.blob.core.windows.net"
      responses:
        "200":
          description: Task created successfully.
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/TaskResponse"
        "409":
          description: A task with the same ID already exists.
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/ErrorResponse"
        "500":
          description: Internal server error (e.g., authentication failure, source unreachable).
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/ErrorResponse"

  /api/v1/pack:
    put:
      summary: Create a packed backup
      operationId: createPackBackup
      parameters:
        - name: id
          in: query
          required: true
          schema:
            type: integer
            format: uint64
        - name: backup_name
          in: query
          required: true
          schema:
            type: string
        - name: keyspace
          in: query
          required: true
          schema:
            type: string
        - name: use_bucket
          in: query
          required: false
          schema:
            type: string
        - name: use_prefix
          in: query
          required: false
          schema:
            type: string
        - name: use_endpoint
          in: query
          required: false
          schema:
            type: string
            format: uri
      responses:
        "200":
          description: Task created successfully.
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/TaskResponse"

  /api/v1/restore-packed:
    put:
      summary: Restore a packed backup
      operationId: restorePackedBackup
      description: |
        Restores a packed backup identified by `exotic_backup`.
        This document keeps the current restore behavior unchanged and only
        normalizes the public parameter names.
      parameters:
        - name: id
          in: query
          required: true
          schema:
            type: integer
            format: uint64
        - name: cluster_id
          in: query
          required: true
          schema:
            type: integer
            format: uint64
        - name: exotic_backup
          in: query
          required: true
          schema:
            type: string
        - name: keyspace
          in: query
          required: true
          schema:
            type: string
        - name: point_in_time
          in: query
          required: false
          description: Point-in-time for PITR restore (RFC 3339 format).
          schema:
            type: string
            format: date-time
        - name: use_bucket
          in: query
          required: false
          description: Canonical parameter name for overriding the bucket/container.
          schema:
            type: string
            example: "dst-container"
        - name: use_prefix
          in: query
          required: false
          description: Canonical parameter name for overriding the DFS prefix.
          schema:
            type: string
            example: "backups/cluster1"
        - name: use_endpoint
          in: query
          required: false
          description: Canonical parameter name for overriding the endpoint/account-related setting.
          schema:
            type: string
            format: uri
            example: "https://src-account.blob.core.windows.net"
      responses:
        "200":
          description: Task created successfully.
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/TaskResponse"

  /api/v1/backup:
    get:
      summary: Get backup information
      operationId: getBackup
      parameters:
        - name: for-pitr
          in: query
          required: false
          description: Query backups available for point-in-time restore.
          schema:
            type: string
            format: date-time
        - name: use_bucket
          in: query
          required: false
          schema:
            type: string
        - name: use_prefix
          in: query
          required: false
          schema:
            type: string
        - name: use_endpoint
          in: query
          required: false
          schema:
            type: string
            format: uri
      responses:
        "200":
          description: Backup information returned.
          content:
            application/json:
              schema:
                type: object

components:
  schemas:
    TaskResponse:
      type: object
      properties:
        id:
          type: integer
          format: uint64
          description: The task ID.
        status:
          type: string
          enum: [pending, running, completed, failed]
          description: Current status of the task.
      required:
        - id
        - status

    ErrorResponse:
      type: object
      properties:
        error:
          type: string
          description: Error message.
      required:
        - error
```
