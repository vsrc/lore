// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The upload of a history the remote collected, with file content this instance dropped once the
//! remote held it.

use std::sync::Arc;

use lore_base::types::Address;
use lore_revision::branch::push::recover::upload_missing_history;
use lore_transport::test_util::MemoryPeer;

use crate::merge_squash::FeatureBranch;
use crate::merge_squash::Fixture;
use crate::merge_squash::feature_branch;
use crate::merge_squash::run_offline;

/// Drops the content of `path` at `revision` from the local store, as a push that left the remote
/// holding it does. Answers its address.
async fn drop_content(fixture: &Fixture, revision: lore_base::types::Hash, path: &str) -> Address {
    let address = fixture
        .state(revision)
        .await
        .find_node(fixture.repository.clone(), path)
        .await
        .expect("the revision holds the file")
        .address;
    fixture
        .repository
        .immutable_store()
        .obliterate(fixture.repository.id, address, Arc::default())
        .await
        .expect("dropping the content");
    address
}

/// Uploads the history of `feature_latest` to an empty peer. Answers the peer and the path found
/// gone.
async fn upload(held: &FeatureBranch) -> (Arc<MemoryPeer>, Option<String>) {
    let peer = MemoryPeer::new();
    let gone = upload_missing_history(
        &held.fixture.repository,
        held.feature,
        &Arc::new(peer.session(held.fixture.repository.id)),
        None,
        vec![held.feature_latest],
    )
    .await
    .expect("the upload must not fail");
    (peer, gone.map(|gone| gone.path))
}

/// Content missing from both stores is taken from the working file that still holds it.
#[tokio::test]
async fn content_gone_from_both_stores_comes_from_the_working_tree() {
    run_offline(|| async {
        let held = feature_branch().await;
        held.fixture.write_file("keep.txt", b"kept\n");
        let keep = drop_content(&held.fixture, held.feature_latest, "keep.txt").await;

        let (peer, gone) = upload(&held).await;

        assert_eq!(gone, None);
        assert!(
            peer.held(&keep)
                .is_some_and(|(_, payload)| payload.is_some()),
            "the peer must hold the file's content"
        );
        assert!(
            peer.held(&Address::zero_context_hash(held.feature_latest))
                .is_some()
        );
    })
    .await;
}

/// A working file that changed or is missing holds the content no more: the upload names the file,
/// and sends nothing of the revision that needs it.
#[tokio::test]
async fn a_changed_or_missing_working_file_leaves_the_content_gone() {
    run_offline(|| async {
        for content in [Some(&b"changed\n"[..]), None] {
            let held = feature_branch().await;
            if let Some(content) = content {
                held.fixture.write_file("keep.txt", content);
            }
            let keep = drop_content(&held.fixture, held.feature_latest, "keep.txt").await;

            let (peer, gone) = upload(&held).await;

            assert_eq!(gone.as_deref(), Some("keep.txt"));
            assert_eq!(peer.held(&keep).map(drop), None);
            assert!(
                peer.held(&Address::zero_context_hash(held.feature_latest))
                    .is_none(),
                "the peer must not hold a revision whose content is gone"
            );
        }
    })
    .await;
}

/// A history the local store holds whole needs no working file.
#[tokio::test]
async fn a_history_held_locally_is_uploaded_from_the_store() {
    run_offline(|| async {
        let held = feature_branch().await;

        let (peer, gone) = upload(&held).await;

        assert_eq!(gone, None);
        assert!(
            peer.held(&Address::zero_context_hash(held.base)).is_some(),
            "the peer must hold the whole history"
        );
    })
    .await;
}
