// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

// use kvengine::ShardMeta;
// use kvproto::{
//     metapb,
//     raft_cmdpb::{CustomRequest, RaftCmdRequest},
//     raft_serverpb::MergeState,
// };
// use raft_proto::{
//     eraftpb,
//     eraftpb::{Entry, HardState},
// };
// use rfengine::{raft_state_key, KV_ENGINE_META_KEY};
// use tikv_util::{info, warn};
//
// use crate::store::{
//     build_split_pb, check_region_epoch, get_peer_id_by_store_id,
// get_preprocess_cmd,     is_engine_meta_log, rlog, split_gen_new_region_metas,
// ApplyMsg, Peer, PeerTag,     PreprocessContext, RaftState, RegionIdVer,
// RAFT_INIT_LOG_INDEX, };

// pub struct PeerPreprocessor<'a> {
//     preprocessed_index: &'a mut u64,
//     region: &'a mut metapb::Region,
//     preprocessed_region: &'a mut Option<metapb::Region>,
//     peer: &'a mut metapb::Peer,
//     shard_meta: &'a Option<ShardMeta>,
//     last_committed_split_idx: &'a mut u64,
// }
//
// impl<'a> PeerPreprocessor<'a> {
//     pub fn new_from_peer(peer: &'a mut Peer) -> Self {
//         Self {
//             preprocessed_index: &mut peer.preprocessed_index,
//             region: &mut peer.mut_store().region,
//             preprocessed_region: &mut peer.mut_store().preprocessed_region,
//             peer: &mut peer.peer,
//             shard_meta: &mut peer.mut_store().shard_meta,
//             last_committed_split_idx: &mut peer.last_committed_split_idx,
//         }
//     }
//
//     fn get_preprocessed_region(&self) -> &metapb::Region {
//         self.preprocessed_region
//             .as_ref()
//             .unwrap_or_else(|| self.region)
//     }
//
//     fn store_id(&self) -> u64 {
//         self.peer.store_id
//     }
//
//     fn region_id(&self) -> u64 {
//         self.region.get_id()
//     }
//
//     fn peer_id(&self) -> u64 {
//         self.peer.get_id()
//     }
//
//     fn tag(&self) -> PeerTag {
//         PeerTag::new(self.store_id(), RegionIdVer::from_region(&self.region))
//     }
//
//     fn parent_id(&self) -> Option<u64> {
//         self.shard_meta
//             .as_ref()
//             .and_then(|m| m.parent.as_ref())
//             .map(|p| p.id)
//     }
//
//     fn engine_meta(&self) -> &ShardMeta {
//         self.shard_meta.as_ref().unwrap()
//     }
//
//     fn mut_engine_meta(&mut self) -> &mut ShardMeta {
//         self.shard_meta.as_mut().unwrap()
//     }
//
//     pub fn preprocess_committed_entry(
//         &mut self,
//         ctx: &mut PreprocessContext,
//         pos: usize,
//         entry: &Entry,
//     ) -> bool {
//         if *self.preprocessed_index > 0 && entry.index <=
// *self.preprocessed_index {             return false;
//         }
//         let mut no_kv = entry.data.is_empty();
//         if let Some(cmd) = get_preprocess_cmd(entry) {
//             no_kv = true;
//             if cmd.has_custom_request() {
//                 let custom_req = cmd.get_custom_request();
//                 if is_engine_meta_log(custom_req.get_data()) {
//                     self.preprocess_change_set(ctx, entry, custom_req);
//                 }
//             } else {
//                 if let Err(err) = check_region_epoch(&cmd,
// self.get_preprocessed_region(), false) {
// warn!("preprocess pending admin failed {:?}", err);
// return false;                 }
//                 let admin = cmd.get_admin_request();
//                 if admin.has_splits() {
//                     self.preprocess_pending_splits(ctx, entry, &cmd);
//                 } else if admin.has_prepare_merge() {
//                     self.preprocess_prepare_merge(ctx, entry, &cmd);
//                 } else if admin.has_rollback_merge() {
//                     if pos != 0 {
//                         // rollback merge need to insert an
// ApplyMsg::PrepareRollbackMerge to pause                         // the
// applier. Split the committed entries to ensure all the previous
// // entries are applied before the pause.                         return true;
//                     }
//                     self.preprocess_rollback_merge(ctx, entry, &cmd);
//                 } else if admin.has_commit_merge() {
//                     if pos != 0 {
//                         // commit merge need to insert an
// ApplyMsg::PrepareCommitMerge which pause                         // the
// applier, if it's not the first entry it will also pause the
// // previously applied entries.                         // So split the
// committed entries to ensure all the previous entries are
// // applied before the pause.                         return true;
//                     }
//                     self.preprocess_commit_merge(ctx, entry, &cmd);
//                 }
//             }
//         } else if entry.entry_type != eraftpb::EntryType::EntryNormal {
//             self.preprocess_conf_change(ctx, entry);
//             no_kv = true;
//         }
//         if no_kv {
//             self.try_advance_meta(ctx, entry);
//         }
//         *self.preprocessed_index = entry.index;
//         false
//     }
//
//     fn preprocess_change_set(
//         &mut self,
//         ctx: &mut PreprocessContext,
//         entry: &Entry,
//         custom_req: &CustomRequest,
//     ) {
//         let custom_log =
// rlog::CustomRaftLog::new_from_data(custom_req.get_data());         let mut cs
// = custom_log.get_change_set().unwrap();         cs.set_sequence(entry.
// get_index());         let peer_id = self.peer_id();
//         let region_id = self.region_id();
//         let tag = self.tag();
//         let opt_parent_id = self.parent_id();
//         let shard_meta = self.engine_meta();
//         let mut rejected = false;
//         if shard_meta.ver != cs.get_shard_ver() {
//             rejected = true;
//             warn!(
//                 "shard meta not match";
//                 "region" => tag,
//                 "shard_meta_ver" => shard_meta.ver,
//                 "version" => cs.get_shard_ver(),
//             );
//         } else if shard_meta.is_duplicated_change_set(&mut cs) {
//             rejected = true;
//             warn!(
//                 "shard meta is duplicated change set";
//                 "region" => tag,
//                 "seq" => cs.get_sequence(),
//             );
//         }
//         if let Some(kv) = ctx.kv.as_ref() {
//             kv.meta_committed(&cs, rejected);
//         }
//         if rejected {
//             return;
//         }
//         if cs.has_restore_shard() {
//             self.preprocess_restore_shard(ctx, entry, &mut cs);
//         }
//         let shard_meta = self.mut_engine_meta();
//         shard_meta.apply_change_set(&cs);
//         info!(
//             "shard meta apply change set {:?}", &cs;
//             "region" => tag,
//         );
//         ctx.raft_wb.set_state(
//             peer_id,
//             region_id,
//             KV_ENGINE_META_KEY,
//             &shard_meta.marshal(),
//         );
//         if cs.has_initial_flush() || cs.has_snapshot() ||
// cs.has_restore_shard() {             if let Some(parent_id) = opt_parent_id {
//                 ctx.remove_dependent(parent_id, self.region_id);
//             }
//         }
//         ctx.apply_msgs.msgs.push(ApplyMsg::PrepareChangeSet(cs));
//     }
//
//     fn preprocess_pending_splits(
//         &mut self,
//         ctx: &mut PreprocessContext,
//         entry: &Entry,
//         req: &RaftCmdRequest,
//     ) {
//         if let Err(err) = check_region_epoch(req,
// self.get_preprocessed_region(), false) {             warn!("{} preprocess
// pending split failed {:?}", self.tag(), err);             return;
//         }
//         let regions = split_gen_new_region_metas(
//             self.store_id(),
//             self.get_preprocessed_region(),
//             req.get_admin_request().get_splits(),
//         )
//         .unwrap();
//         *self.last_committed_split_idx = entry.index;
//         let split = build_split_pb(self.region_id, &regions, entry.term);
//         let shard_meta = self.mut_engine_meta();
//         let new_metas = shard_meta.apply_split(
//             &split,
//             entry.index,
//             RAFT_INIT_LOG_INDEX,
//             ctx.cfg.enable_inner_key_offset,
//         );
//         let mut cs = shard_meta.to_change_set();
//         cs.set_split(split);
//         cs.set_sequence(entry.index);
//         ctx.apply_msgs.msgs.push(ApplyMsg::PendingSplit(cs));
//         for (new_meta, new_region) in new_metas.iter().zip(regions.iter()) {
//             let new_peer_id = get_peer_id_by_store_id(new_region,
// self.peer.store_id).unwrap();             if new_meta.id == self.region_id {
//                 self.update_meta_on_version_change(ctx, new_meta, new_region,
// None);             } else {
//                 let raft = &ctx.raft;
//                 // The peer has been created or destroyed.
//                 if load_last_peer_state(raft, new_peer_id).is_some()
//                     || ctx.destroying.contains(&new_region.id)
//                     // The new region may restore snapshot in the same batch,
// so we should check                     // raft_wb too.
//                     || ctx
//                     .raft_wb
//                     .get_state(new_peer_id, new_region.id,
// KV_ENGINE_META_KEY)                     .is_some()
//                 {
//                     info!(
//                         "{} avoid write region meta for region {:?}",
//                         self.tag(),
//                         new_region,
//                     );
//                     continue;
//                 }
//                 write_peer_state(
//                     &mut ctx.raft_wb,
//                     new_peer_id,
//                     new_region,
//                     PeerState::Normal,
//                     None,
//                 );
//                 write_engine_meta(&mut ctx.raft_wb, new_peer_id, new_meta);
//                 let region_version =
// new_region.get_region_epoch().get_version();
// write_initial_raft_state(                     &mut ctx.raft_wb,
//                     new_peer_id,
//                     new_region.get_id(),
//                     region_version,
//                 );
//             }
//             ctx.raft.add_dependent(self.region_id, new_region.get_id());
//         }
//     }
// }
