// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The walk over what revisions keep alive.

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::Address;
use lore_base::types::Context;
use lore_base::types::Hash;
use lore_revision::immutable;
use lore_revision::metadata::Metadata;
use lore_revision::node::Node;
use lore_revision::node::ROOT_NODE;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::Collection;
use lore_revision::state::State;
use lore_revision::state::collect_fragments;
use lore_revision::state::reachable::ReachabilityWalk;
use lore_revision::util::request_tracker::StoreRequestTracker;
use lore_storage::ImmutableStore;
use lore_storage::MutableStore;
use lore_storage::local::immutable_store::ImmutableStoreSettings;
use lore_storage::local::immutable_store::LocalImmutableStore;

use super::set_file_metadata;
use crate::helper::in_memory;

/// Content that is stored as `size` / 64 KiB fragments or more, different for each `seed`.
fn content(seed: &str, size: usize) -> Bytes {
    let mut bytes = Vec::with_capacity(size + 32);
    for block in 0..size.div_ceil(32) {
        bytes.extend_from_slice(blake3::hash(format!("{seed} {block}").as_bytes()).as_bytes());
    }
    bytes.into()
}

async fn write(repository: &Arc<RepositoryContext>, content: Bytes) -> Address {
    immutable::write(
        repository.clone(),
        Context::from(uuid::Uuid::now_v7()),
        content,
        lore_storage::WriteOptions::default(),
    )
    .await
    .expect("the content writes")
}

/// The hashes a push of `revision` to a server that holds nothing collects.
async fn collected(repository: &Arc<RepositoryContext>, revision: Hash) -> BTreeSet<Hash> {
    collect_fragments(
        repository.clone(),
        State::new(),
        in_memory::revision_state(repository, revision).await,
        Collection::All,
        Arc::new(StoreRequestTracker::default()),
    )
    .await
    .expect("the fragments collect")
    .into_iter()
    .map(|address| address.hash)
    .collect()
}

/// Every kind of reference a push collects, the walk reaches too, for every revision. So content a
/// later format adds to the collector fails this until the walk follows it.
#[tokio::test]
async fn reaches_exactly_what_a_push_of_each_revision_collects() {
    let execution = crate::helper::setup_test_execution();
    LORE_CONTEXT
        .scope(execution, async {
            let immutable = LocalImmutableStore::new(None, ImmutableStoreSettings::default())
                .await
                .expect("the store opens");
            let mutable: Arc<dyn MutableStore> = lore_storage::local::mutable_store::create(
                None::<&str>,
                lore_storage::MutableStoreSettings::default(),
                Arc::clone(&immutable) as Arc<dyn ImmutableStore>,
            )
            .await
            .expect("the store opens");
            let repository = in_memory::repository(
                Arc::clone(&immutable) as Arc<dyn ImmutableStore>,
                Arc::clone(&mutable),
            );
            let branch = in_memory::branch_id();

            let mut revisions = vec![];
            let mut parent = Hash::default();
            for number in 0..4 {
                let state = if parent.is_zero() {
                    State::new()
                } else {
                    in_memory::revision_state(&repository, parent).await
                };
                // More nodes than one block holds.
                let directory = in_memory::add(
                    &state,
                    repository.clone(),
                    ROOT_NODE,
                    in_memory::directory(&format!("d{number}")),
                    &format!("d{number}"),
                )
                .await;
                for file in 0..300 {
                    let size = if file == 0 { 1_000_000 } else { 64 };
                    let name = format!("f{file}");
                    let address =
                        write(&repository, content(&format!("{number} {file}"), size)).await;
                    let node = Node {
                        size: size as u64,
                        address,
                        ..in_memory::file(&name)
                    };
                    in_memory::add(&state, repository.clone(), directory, node, &name).await;
                }
                let thumbnail = write(&repository, content(&format!("thumb {number}"), 64)).await;
                let mut metadata = Metadata::new();
                metadata
                    .set_address("thumbnail", thumbnail)
                    .expect("the value sets");
                let metadata = metadata
                    .serialize(repository.clone())
                    .await
                    .expect("the metadata stores");
                set_file_metadata(&state, &repository, 0, 1 + number, metadata).await;
                parent = in_memory::commit(&repository, &state, parent, branch).await;
                revisions.push((parent, thumbnail));
            }

            let mut expected = BTreeSet::new();
            for (revision, thumbnail) in &revisions {
                let collected = collected(&repository, *revision).await;
                assert!(collected.contains(&thumbnail.hash));
                expected.extend(collected);
            }
            let index = immutable.content_index().await.expect("the index reads");
            let mut walk = ReachabilityWalk::new(
                Arc::clone(&immutable) as Arc<dyn ImmutableStore>,
                mutable,
                &index,
            );
            walk.add_revision(repository.id, parent);
            walk.run().await.expect("the walk completes");

            assert!(walk.missing().is_empty());
            assert_eq!(walk.revision_count(), revisions.len());
            let reached: BTreeSet<Hash> = walk.reached().iter().map(|(_, hash)| *hash).collect();
            assert_eq!(reached, expected);
        })
        .await;
}

/// What the local store records as durable is new to no push, and to a recovery it all is: the
/// remote may have collected it since.
#[tokio::test]
async fn a_recovery_collects_what_is_recorded_as_durable() {
    let execution = crate::helper::setup_test_execution();
    LORE_CONTEXT
        .scope(execution, async {
            let immutable = LocalImmutableStore::new(
                None,
                ImmutableStoreSettings {
                    implicit_durable_stored: true,
                    ..Default::default()
                },
            )
            .await
            .expect("the store opens");
            let mutable = lore_storage::local::mutable_store::create(
                None::<&str>,
                lore_storage::MutableStoreSettings::default(),
                Arc::clone(&immutable) as Arc<dyn ImmutableStore>,
            )
            .await
            .expect("the store opens");
            let repository =
                in_memory::repository(Arc::clone(&immutable) as Arc<dyn ImmutableStore>, mutable);
            let state = State::new();
            let node = Node {
                size: 1_000_000,
                address: write(&repository, content("file", 1_000_000)).await,
                ..in_memory::file("file")
            };
            in_memory::add(&state, repository.clone(), ROOT_NODE, node, "file").await;
            let revision =
                in_memory::commit(&repository, &state, Hash::default(), in_memory::branch_id())
                    .await;

            let mut counts = vec![];
            for collection in [Collection::New, Collection::Recovery, Collection::All] {
                let collected = collect_fragments(
                    repository.clone(),
                    State::new(),
                    in_memory::revision_state(&repository, revision).await,
                    collection,
                    Arc::default(),
                )
                .await
                .expect("the fragments collect");
                counts.push(collected.len());
            }

            assert_eq!(counts[0], 0);
            assert!(counts[1] > 1);
            assert_eq!(counts[1], counts[2]);
        })
        .await;
}
