Conflict resolution for 709d6ab96ce6bcee15c89df2d437dfc0a4ee59d1

Summary:
- Kept Dfs-based fetch of backup meta and integrated OfflinePd for keyspace metadata in backup queries.
- Updated list/get backup handlers to use new fetch_backup_details signature and avoid PD calls.
- Merged offline_pd import updates in packing.rs to include KeyspaceMeta.

Files touched:
- components/cloud_worker/src/native_br.rs
- components/native_br/src/packing.rs
