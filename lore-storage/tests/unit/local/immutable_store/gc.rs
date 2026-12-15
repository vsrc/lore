// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Removing chosen entries, and reclaiming what they referenced.

use std::path::Path;
use std::sync::Arc;

use lore_base::test_util::TempDir;
use lore_storage::Address;
use lore_storage::Context;
use lore_storage::FlushOptions;
use lore_storage::Fragment;
use lore_storage::FragmentFlags;
use lore_storage::Partition;
use lore_storage::hash::hash_slice;
use lore_storage::immutable_store::ImmutableStore;
use lore_storage::local::immutable_store::ImmutableStoreSettings;
use lore_storage::local::immutable_store::LocalImmutableStore;
use lore_storage::local::immutable_store::gc::PartitionUsage;

use crate::store_fixture::payloads_in_one_group;

async fn open(dir: &Path) -> Arc<LocalImmutableStore> {
    LocalImmutableStore::new(
        Some(dir.to_path_buf()),
        ImmutableStoreSettings {
            protect_local_fragment: false,
            isolate_partitions: true,
            reuse_state_across_holds: true,
            ..Default::default()
        },
    )
    .await
    .expect("the store opens")
}

fn partition(id: u8) -> Partition {
    Partition::from([id; 16])
}

/// Stores `payload` in `partition` under the context `context`, with `flags`.
async fn put(
    store: &Arc<LocalImmutableStore>,
    partition: Partition,
    context: u8,
    payload: &[u8],
    flags: u32,
) -> Address {
    let address = Address {
        hash: hash_slice(payload),
        context: Context::from([context; 16]),
    };
    Arc::clone(store)
        .put(
            partition,
            address,
            Fragment {
                flags,
                size_payload: payload.len() as u32,
                size_content: payload.len() as u64,
            },
            Some(bytes::Bytes::copy_from_slice(payload)),
            false,
        )
        .await
        .expect("the payload stores");
    address
}

async fn reads_back(
    store: &Arc<LocalImmutableStore>,
    partition: Partition,
    address: Address,
    payload: &[u8],
) -> bool {
    Arc::clone(store)
        .get(partition, address)
        .await
        .is_ok_and(|found| found.payload.is_some_and(|read| read == payload))
}

/// One payload of twenty is less than compaction bothers with.
#[tokio::test]
async fn reclaims_a_small_part_of_a_group_and_keeps_the_rest() {
    let dir = TempDir::new("gc-reclaim-");
    let store = open(dir.path()).await;
    let (_, payloads) = payloads_in_one_group(20);
    let mut addresses = vec![];
    for payload in &payloads {
        addresses.push(put(&store, partition(1), 1, payload, 0).await);
    }

    let removed = store
        .remove_entries(|entry| entry.address != addresses[7])
        .await
        .expect("the entry goes");
    let reclaimed = store.reclaim().await.expect("the reclaim succeeds");

    assert_eq!(removed, 1);
    assert_eq!(
        reclaimed.size_before - reclaimed.size_after,
        payloads[7].len() as u64
    );
    drop(store);
    let store = open(dir.path()).await;
    for (index, (address, payload)) in addresses.iter().zip(&payloads).enumerate() {
        assert_eq!(
            reads_back(&store, partition(1), *address, payload).await,
            index != 7
        );
    }
    let again = store.reclaim().await.expect("the reclaim succeeds");
    assert_eq!(again.size_before, again.size_after);
}

/// A removed payload can be stored again, as no tombstone is left.
#[tokio::test]
async fn stores_removed_content_again() {
    let dir = TempDir::new("gc-again-");
    let store = open(dir.path()).await;
    let address = put(&store, partition(1), 1, b"content", 0).await;
    store.remove_entries(|_| false).await.expect("it goes");
    store.reclaim().await.expect("the reclaim succeeds");
    assert!(!reads_back(&store, partition(1), address, b"content").await);

    put(&store, partition(1), 1, b"content", 0).await;

    assert!(reads_back(&store, partition(1), address, b"content").await);
}

#[tokio::test]
async fn discarding_changes_brings_removed_entries_back() {
    let dir = TempDir::new("gc-discard-");
    let store = open(dir.path()).await;
    let address = put(&store, partition(1), 1, b"content", 0).await;
    Arc::clone(&store)
        .flush(FlushOptions::SYNC_DATA)
        .await
        .expect("the store flushes");
    store.remove_entries(|_| false).await.expect("it goes");
    assert!(!reads_back(&store, partition(1), address, b"content").await);

    store.discard_changes().await.expect("the store reloads");

    assert!(reads_back(&store, partition(1), address, b"content").await);
    drop(store);
    let store = open(dir.path()).await;
    assert!(reads_back(&store, partition(1), address, b"content").await);
}

/// Bytes count as removed only once no partition references them.
#[tokio::test]
async fn usage_counts_shared_payloads_once() {
    let dir = TempDir::new("gc-usage-");
    let store = open(dir.path()).await;
    let (first, second) = (partition(1), partition(2));
    put(&store, first, 1, b"shared", 0).await;
    put(&store, first, 2, b"shared", 0).await;
    put(&store, second, 1, b"shared", 0).await;
    put(&store, second, 1, b"own", 0).await;

    let kept_by_first = store
        .usage(|entry| entry.partition == first)
        .await
        .expect("the usage reads");
    assert_eq!(
        kept_by_first[&second],
        PartitionUsage {
            entries: 2,
            bytes: 9,
            removed_entries: 2,
            removed_bytes: 3,
        }
    );
    assert_eq!(
        kept_by_first[&first],
        PartitionUsage {
            entries: 2,
            bytes: 6,
            removed_entries: 0,
            removed_bytes: 0,
        }
    );

    let all_removed = store.usage(|_| false).await.expect("the usage reads");
    let removed: u64 = all_removed.values().map(|usage| usage.removed_bytes).sum();
    assert_eq!(removed, 9);
}

#[tokio::test]
async fn the_index_tells_lists_from_content() {
    let dir = TempDir::new("gc-index-");
    let store = open(dir.path()).await;
    let content = put(&store, partition(1), 1, b"content", 0).await;
    let list = put(
        &store,
        partition(1),
        1,
        &[0; 40],
        FragmentFlags::PayloadFragmented.bits(),
    )
    .await;

    let index = store.content_index().await.expect("the index reads");

    assert_eq!(index.len(), 2);
    assert!(index[&(partition(1), content.hash)].lists.is_empty());
    let held = &index[&(partition(1), list.hash)];
    assert_eq!(held.lists.as_slice(), [list.context]);
    assert!(held.payload && !held.obliterated);
    assert!(!index.contains_key(&(partition(2), content.hash)));
}
