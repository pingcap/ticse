## Native Backup and Restore

This document introduces the critical code path of **Native Backup and Restore** in the order of feature processing procedure.

### Backup

*todo: add details about backup process*

### Restore Keyspace

#### Frontend

The restore can be initiated through [cse-ctl](https://github.com/tidbcloud/cloud-storage-engine/tree/cloud-engine/cmd/cse-ctl) (command line interface, see `cse-ctl::execute_restore_command`) or [tikv-worker](https://github.com/tidbcloud/cloud-storage-engine/tree/cloud-engine/cmd/tikv-worker) (HTTP interface, see `tikv-worker::native_br`).

#### Client Side

The client-side codes required for restoring a keyspace are located in  [`native_br::restore_keyspace`](https://github.com/tidbcloud/cloud-storage-engine/blob/cloud-engine/components/native_br/src/restore_keyspace.rs).

#### Server Side

*Note: Restoring a keyspace at the server-side is accomplished at the region level and is referred to as **restore shard**.*

1. On Request

  - CSE offers a status service interface `/restore-shard` to accept restore requests (see `StatusServer::restore_shard`).

  - On receiving a request from interface `/restore-shard`, the status service will send `send_causal_msg` with `CasualMessage::RestoreShard` to `rfstore`.

  - `PeerFsm` manages `CasualMessage::RestoreShard` in `PeerMsgHandler::on_restore_shard`, validates the request, then proposes a Raft command with a changeset that contains the field `ChangeSet::restore_shard`.

2. On Committed

  - After the Raft command is committed, preprocess the changeset through `Peer::preprocess_restore_shard` (e.g. updating `data_sequence` as per the Raft index).

3. Apply

  - Apply the changeset to `ShardMeta` through `ShardMeta::apply_restore_shard`. Then pause the applying of `custom_log` and spawn a thread to prepare the changeset.

  - Prepare the changeset by load tables in `EngineCore::prepare_change_set`.

  - Apply the changeset to `kvengine` through `EngineCore::apply_restore_shard`.
  
4. On applied

  - Unpause the applying of `custom_log`, update shard version of `Applier` in `Applier::handle_apply_change_set_result`, and send the apply result through `ExecResult::RestoreShard` using `PeerMsg::ApplyResult`.

  - After `custom_log` is applied (with no change to `mem-table`), the request callback is invoked to notify client-side that shard has been restored (in `Applier::handle_apply_result`).

  - `ExecResult::RestoreShard` is processed in `StoreMsgHandle::on_restore_shard_result`, modifying local region version and notifying PD about the new region version.
