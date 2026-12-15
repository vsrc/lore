// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Removal of chosen entries from a store, and the reclaim of the bytes nothing references.
//!
//! The store doesn't know what is reachable: the caller decides it, from [`ContentIndex`], and
//! names what to keep. Unlike eviction, [`LocalImmutableStore::remove_entries`] takes only what the
//! caller names, whatever the store's caps, and [`LocalImmutableStore::reclaim`] evicts nothing.
//!
//! The order a caller follows is to remove the entries, which changes memory only, check what is
//! left, flush the index durably, and reclaim. [`LocalImmutableStore::discard_changes`] returns the
//! store to what is on disk at any point before the flush. A process that ends between the flush
//! and the end of the reclaim leaves unreferenced bytes, which the next reclaim takes.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic;

use lore_error_set::prelude::*;
use smallvec::SmallVec;

use super::GROUP_COUNT;
use super::GrowVec;
use super::ImmutableStoreEntry;
use super::LocalImmutableStore;
use super::PayloadLocation;
use super::Rewrite;
use crate::Context;
use crate::FlushOptions;
use crate::FragmentFlags;
use crate::Hash;
use crate::Partition;
use crate::immutable_store::ImmutableStore;
use crate::immutable_store::StoreError;
use crate::local::store_lock::Intent;

/// What a partition holds for one hash, whatever the context.
#[derive(Clone, Debug, Default)]
pub struct HeldContent {
    /// An entry holds the payload.
    pub payload: bool,
    /// Every entry is a tombstone, so the content was obliterated.
    pub obliterated: bool,
    /// The newest last access of the entries, in seconds since the Unix epoch.
    pub last_access: u64,
    /// Size of the content, in bytes.
    pub size: u64,
    /// One context for each distinct payload that is a list of fragments.
    pub lists: SmallVec<[Context; 1]>,
}

/// What a store holds, by partition and hash.
pub type ContentIndex = HashMap<(Partition, Hash), HeldContent>;

/// What a partition stores, and what of it a removal takes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PartitionUsage {
    /// Entries, tombstones included.
    pub entries: usize,
    /// Bytes of the payloads its entries reference, each counted once. A payload that several
    /// partitions share counts in each.
    pub bytes: u64,
    /// Entries the removal takes.
    pub removed_entries: usize,
    /// Bytes of the payloads that no entry of any partition references after the removal. A payload
    /// that several partitions lose counts in one of them only.
    pub removed_bytes: u64,
}

/// What [`LocalImmutableStore::reclaim`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reclaimed {
    /// Size of the packfiles before, in bytes.
    pub size_before: u64,
    /// Size of the packfiles after, in bytes.
    pub size_after: u64,
    /// Packfiles left as they were, as a payload in them could not be moved.
    pub kept_packfiles: usize,
}

/// Whether `entry` is a tombstone.
pub fn is_tombstone(entry: &ImmutableStoreEntry) -> bool {
    entry.data.flags & FragmentFlags::PayloadObliterated.bits() != 0
}

impl LocalImmutableStore {
    /// Calls `visit` with every entry of the store, the entries of one hash one after the other.
    ///
    /// # Errors
    ///
    /// [`StoreError`] if the store can't be claimed or a bucket can't be loaded.
    pub async fn visit_entries(
        &self,
        mut visit: impl FnMut(&ImmutableStoreEntry),
    ) -> Result<(), StoreError> {
        let _hold = self.hold(Intent::Read).await?;
        self.deserialize_all_buckets()
            .await
            .forward::<StoreError>("loading the store's index")?;
        for group in &self.group {
            for bucket_index in 0..group.bucket_count.load(atomic::Ordering::Relaxed) {
                let bucket = group.bucket(bucket_index).read().await;
                for index in bucket.sorted_index.iter() {
                    visit(&bucket.entry[*index as usize]);
                }
            }
        }
        Ok(())
    }

    /// What the store holds, by partition and hash.
    ///
    /// # Errors
    ///
    /// As [`Self::visit_entries`].
    pub async fn content_index(&self) -> Result<ContentIndex, StoreError> {
        let mut index = ContentIndex::new();
        let mut hash = Hash::default();
        let mut listed: Vec<(Partition, PayloadLocation)> = vec![];
        self.visit_entries(|entry| {
            if entry.address.hash != hash {
                hash = entry.address.hash;
                listed.clear();
            }
            let held = index
                .entry((entry.partition, hash))
                .or_insert_with(|| HeldContent {
                    obliterated: true,
                    ..Default::default()
                });
            held.last_access = held.last_access.max(Self::load_last_access(&entry.data));
            if is_tombstone(entry) {
                return;
            }
            held.obliterated = false;
            if entry.data.pack_file == 0 {
                return;
            }
            held.payload = true;
            held.size = entry.data.size_content;
            if entry.data.flags & FragmentFlags::PayloadFragmented.bits() != 0 {
                let list = (entry.partition, PayloadLocation::of(&entry.data));
                if !listed.contains(&list) {
                    listed.push(list);
                    held.lists.push(entry.address.context);
                }
            }
        })
        .await?;
        Ok(index)
    }

    /// What each partition stores, and what removing the entries `keep` refuses takes from it.
    ///
    /// # Errors
    ///
    /// As [`Self::visit_entries`].
    pub async fn usage(
        &self,
        keep: impl Fn(&ImmutableStoreEntry) -> bool,
    ) -> Result<HashMap<Partition, PartitionUsage>, StoreError> {
        let mut usage = HashMap::new();
        let mut run: Vec<PayloadUse> = vec![];
        let mut hash = None;
        self.visit_entries(|entry| {
            if hash != Some(entry.address.hash) {
                count_removed_payloads(&mut run, &mut usage);
                hash = Some(entry.address.hash);
            }
            let kept = keep(entry);
            let partition: &mut PartitionUsage = usage.entry(entry.partition).or_default();
            partition.entries += 1;
            partition.removed_entries += usize::from(!kept);
            if entry.data.pack_file == 0 {
                return;
            }
            let location = PayloadLocation::of(&entry.data);
            let size = u64::from(entry.data.size_payload);
            if let Some(payload) = run.iter_mut().find(|payload| payload.location == location) {
                payload.kept |= kept;
                if !payload.partitions.contains(&entry.partition) {
                    payload.partitions.push(entry.partition);
                    partition.bytes += size;
                }
            } else {
                partition.bytes += size;
                run.push(PayloadUse {
                    location,
                    size,
                    kept,
                    partitions: SmallVec::from_slice(&[entry.partition]),
                });
            }
        })
        .await?;
        count_removed_payloads(&mut run, &mut usage);
        Ok(usage)
    }

    /// Removes the entries `keep` refuses, in memory, leaving no tombstone, and answers how many.
    /// Nothing reaches the disk until the store is flushed.
    ///
    /// # Errors
    ///
    /// [`StoreError`] if the store can't be claimed or a bucket can't be loaded, before anything is
    /// removed.
    pub async fn remove_entries(
        &self,
        keep: impl Fn(&ImmutableStoreEntry) -> bool,
    ) -> Result<usize, StoreError> {
        let _hold = self.hold(Intent::Write).await?;
        self.deserialize_all_buckets()
            .await
            .forward::<StoreError>("loading the store's index")?;
        let mut removed = 0;
        for group in &self.group {
            for bucket_index in 0..group.bucket_count.load(atomic::Ordering::Relaxed) {
                let mut bucket = group.bucket(bucket_index).write().await;
                if bucket.entry.iter().all(&keep) {
                    continue;
                }
                let mut sorted_index = GrowVec::new();
                let mut entries = GrowVec::new();
                for index in bucket.sorted_index.iter() {
                    let entry = bucket.entry[*index as usize];
                    if keep(&entry) {
                        sorted_index.push(entries.len() as u32);
                        entries.push(entry);
                    }
                }
                removed += bucket.entry.len() - entries.len();
                bucket.sorted_index = sorted_index;
                bucket.entry = entries;
                group.dirty[bucket_index].store(true, atomic::Ordering::Relaxed);
            }
        }
        Ok(removed)
    }

    /// Drops every change not yet flushed, so that the store holds what is on disk.
    ///
    /// # Errors
    ///
    /// [`StoreError`] if the store can't be claimed or read.
    pub async fn discard_changes(&self) -> Result<(), StoreError> {
        let _hold = self.hold(Intent::Read).await?;
        self.refresh()
            .await
            .forward::<StoreError>("reloading the store from disk")
    }

    /// Rewrites every packfile that holds bytes no entry references, however few, and answers the
    /// packfile sizes before and after. Flushes the index durably first, so that no index file
    /// left on disk points into a packfile it rewrites. Groups are done one at a time, so the disk
    /// needs room for what one group keeps in those packfiles.
    ///
    /// # Errors
    ///
    /// [`StoreError`] if the store can't be claimed or loaded, or at the first group whose files
    /// can't be read or written. Nothing an entry references is lost.
    pub async fn reclaim(self: &Arc<Self>) -> Result<Reclaimed, StoreError> {
        let _hold = self.hold(Intent::Write).await?;
        self.deserialize_all_buckets()
            .await
            .forward::<StoreError>("loading the store's index")?;
        Arc::clone(self).flush(FlushOptions::SYNC_DATA).await?;
        let _permit = self
            .compaction
            .acquire()
            .await
            .internal("holding compaction off")?;

        let mut reclaimed = Reclaimed {
            size_before: self.measure_packstores().await as u64,
            ..Default::default()
        };
        if let Some(path) = self.path.as_ref() {
            for group_index in 0..GROUP_COUNT {
                reclaimed.kept_packfiles += self.reclaim_group(group_index, path).await?;
            }
        }
        reclaimed.size_after = self.measure_packstores().await as u64;
        Ok(reclaimed)
    }

    /// Rewrites the packfiles of a group that hold unreferenced bytes, and answers how many it
    /// had to keep. The steps and their order are those of [`Self::compact_group_packfiles`],
    /// without its eviction and limits. As there, a rewrite that a fan-out interrupts ends the
    /// group's pass, as the remaining packfiles would be read against a layout it replaced.
    async fn reclaim_group(
        self: &Arc<Self>,
        group_index: usize,
        path: &Arc<std::path::PathBuf>,
    ) -> Result<usize, StoreError> {
        let group = &self.group[group_index];
        if !Self::group_loaded(group).await || group.fan_out_uncommitted() {
            return Err(StoreError::internal(format!(
                "Group {group_index} isn't fully loaded and written"
            )));
        }
        let sizes = group
            .packstore
            .sizes()
            .await
            .forward::<StoreError>("reading the packfile sizes")?;
        group.payload_gate.drain().await;
        let referenced = Self::referenced_sizes(group, sizes.len()).await;
        let reclaimable: Vec<u32> = (1u32..)
            .zip(sizes.iter().zip(&referenced))
            .filter(|(_, (size, referenced))| referenced < size)
            .map(|(packfile, _)| packfile)
            .collect();
        if reclaimable.is_empty() {
            return Ok(0);
        }

        group
            .packstore
            .stop_writes(&reclaimable)
            .await
            .forward::<StoreError>("closing the packfiles to rewrite")?;
        group.payload_gate.drain().await;

        let mut kept = vec![];
        let mut failure = None;
        for (position, &packfile) in reclaimable.iter().enumerate() {
            match self.rewrite_packfile(group_index, path, packfile).await {
                Ok(Rewrite::Truncated(_)) => {}
                Ok(Rewrite::Referenced) => kept.push(packfile),
                Ok(Rewrite::Interrupted) => {
                    kept.extend(&reclaimable[position..]);
                    break;
                }
                Err(err) => {
                    kept.extend(&reclaimable[position..]);
                    failure = Some(err);
                    break;
                }
            }
        }
        group.packstore.restart_writes(&kept).await;
        match failure {
            Some(err) => Err(err),
            None => Ok(kept.len()),
        }
    }
}

/// A payload of one hash, and who references it.
struct PayloadUse {
    location: PayloadLocation,
    size: u64,
    kept: bool,
    partitions: SmallVec<[Partition; 2]>,
}

/// Counts the payloads of `run` that no kept entry references as removed, each in the first
/// partition that held it, and empties `run`.
fn count_removed_payloads(
    run: &mut Vec<PayloadUse>,
    usage: &mut HashMap<Partition, PartitionUsage>,
) {
    for payload in run.drain(..) {
        if !payload.kept
            && let Some(partition) = payload.partitions.first()
        {
            usage.entry(*partition).or_default().removed_bytes += payload.size;
        }
    }
}
