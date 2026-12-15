// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Branch deletes made without the remote, and their replay once the remote is reached.

#![allow(clippy::disallowed_methods)] // Test fixtures write to the filesystem outside the repo write-token discipline.

use std::sync::Arc;

use lore_base::error::Disconnected;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::BranchId;
use lore_base::types::Hash;
use lore_revision::branch;
use lore_revision::branch::BranchLatestStatus;
use lore_revision::branch::delete;
use lore_revision::branch::delete::queue;
use lore_revision::branch::delete::queue::QueuedDelete;
use lore_revision::branch::merge::MergeScope;
use lore_revision::filter::Filter;
use lore_revision::interface::LoreEvent;
use lore_revision::interface::LoreGlobalArgs;
use lore_revision::repository::DOT_LORE;
use lore_revision::repository::RemoteState;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryPaths;
use lore_transport::Connection;
use lore_transport::ProtocolError;

use crate::helper::recorded;
use crate::merge_squash::FeatureBranch;
use crate::merge_squash::Fixture;
use crate::merge_squash::feature_branch;
use crate::merge_squash::run_offline;
use crate::paged_remote::PagedRemote;

/// [`feature_branch`] on an instance with a remote, which holds both branches as they are.
async fn synced_feature_branch() -> FeatureBranch {
    let held = feature_branch().await;
    configure_remote(&held.fixture);
    sync(&held.fixture, held.fixture.main_branch_id, held.base).await;
    sync(&held.fixture, held.feature, held.feature_latest).await;
    held
}

pub(crate) fn configure_remote(fixture: &Fixture) {
    let path = fixture.repo_path.join(DOT_LORE).join("config.toml");
    let held = std::fs::read_to_string(&path).unwrap_or_default();
    std::fs::write(
        &path,
        format!("remote_url = \"lore://detached.invalid\"\n{held}"),
    )
    .expect("writing the configuration");
}

/// Records that the remote holds `branch` at `latest`, its local latest.
async fn sync(fixture: &Fixture, branch: BranchId, latest: Hash) {
    let repository = fixture.repository.clone();
    branch::store_last_sync(repository.clone(), branch, latest).await;
    branch::store_latest(
        repository,
        branch,
        latest,
        latest,
        BranchLatestStatus::Convergent,
    )
    .await
    .expect("recording the synchronized latest");
}

/// Deletes the branch `feature` offline, answering the `queued` field of each event sent.
async fn delete_offline(fixture: &Fixture) -> Vec<u8> {
    let (deleted, events) = recorded(
        LoreGlobalArgs::default().set_offline(),
        Box::pin(delete::delete(
            fixture.repository.clone(),
            &fixture.write_token,
            "feature",
            Hash::default(),
        )),
    )
    .await;
    deleted.expect("the offline delete failed");
    events
        .iter()
        .filter_map(|event| match event {
            LoreEvent::BranchDelete(data) => Some(data.queued),
            _ => None,
        })
        .collect()
}

/// What a replay reported of each recorded delete.
#[derive(Debug, PartialEq, Eq)]
enum Reported {
    Deleted,
    Waits,
    Rejected,
}

/// Replays the recorded deletes of `fixture` with `remote` as its remote.
async fn replay(
    fixture: &Fixture,
    remote: &Arc<PagedRemote>,
    globals: LoreGlobalArgs,
) -> Vec<Reported> {
    let held = &fixture.repository;
    let context = Arc::new(RepositoryContext::new_with_state(
        Some(RepositoryPaths::new(
            fixture.repo_path.clone(),
            fixture.repo_path.join(DOT_LORE),
        )),
        held.immutable_store(),
        held.mutable_store.clone(),
        held.id,
        held.instance_id,
        RemoteState::Connected(Connection::detached_revision(
            Vec::new(),
            Ok(()),
            held.id,
            remote.clone(),
        )),
        Arc::<Filter>::default(),
        None,
    ));
    let (replayed, events) = recorded(globals, queue::replay(context, &fixture.write_token)).await;
    replayed.expect("the replay failed");
    events
        .iter()
        .filter_map(|event| match event {
            LoreEvent::BranchDelete(_) => Some(Reported::Deleted),
            LoreEvent::BranchDeleteHeld(data) if data.rejected != 0 => Some(Reported::Rejected),
            LoreEvent::BranchDeleteHeld(_) => Some(Reported::Waits),
            _ => None,
        })
        .collect()
}

async fn queued(fixture: &Fixture) -> Vec<QueuedDelete> {
    queue::queued(&fixture.repository)
        .await
        .expect("reading the recorded deletes")
}

async fn is_live(fixture: &Fixture, branch: BranchId) -> bool {
    branch::archives_locally(fixture.repository.clone(), branch)
        .await
        .expect("reading the local branch")
}

/// An offline delete archives the branch at once and records the latest revision the instance
/// knows the remote to hold. The next replay purges it there, expecting that revision.
#[tokio::test]
async fn an_offline_delete_goes_to_the_remote_on_the_next_replay() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            feature,
            feature_latest,
            ..
        } = synced_feature_branch().await;

        assert_eq!(delete_offline(&fixture).await, [1]);
        assert!(!is_live(&fixture, feature).await);
        assert_eq!(
            queued(&fixture).await,
            [QueuedDelete {
                branch: feature,
                name: "feature".to_string(),
                latest: feature_latest,
            }]
        );

        let remote = Arc::new(PagedRemote::new(feature, feature_latest));
        assert_eq!(
            replay(&fixture, &remote, LoreGlobalArgs::default()).await,
            [Reported::Deleted]
        );
        assert_eq!(remote.purges(), [(feature, false, feature_latest)]);
        assert_eq!(queued(&fixture).await, []);
        assert_eq!(
            replay(&fixture, &remote, LoreGlobalArgs::default()).await,
            [],
            "a delete is sent once"
        );
    })
    .await;
}

/// A remote that refuses the delete as the branch moved ends it. One that can't be reached leaves
/// it recorded.
#[tokio::test]
async fn a_moved_branch_drops_the_delete_and_a_lost_connection_keeps_it() {
    run_offline(|| async {
        for (refusal, reported, kept) in [
            (
                ProtocolError::internal("the request failed: Branch moved since the preview"),
                Reported::Rejected,
                0,
            ),
            (ProtocolError::from(Disconnected), Reported::Waits, 1),
        ] {
            let FeatureBranch {
                fixture,
                feature,
                feature_latest,
                ..
            } = synced_feature_branch().await;
            delete_offline(&fixture).await;

            let remote =
                Arc::new(PagedRemote::new(feature, feature_latest).refusing_purges(refusal));
            assert_eq!(
                replay(&fixture, &remote, LoreGlobalArgs::default()).await,
                [reported]
            );
            assert_eq!(queued(&fixture).await.len(), kept);
        }
    })
    .await;
}

/// While main holds a squash of the branch that isn't pushed, the delete waits and asks the remote
/// for nothing. Once main is synchronized it goes.
#[tokio::test]
async fn a_delete_waits_until_the_work_taken_from_the_branch_is_pushed() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            feature,
            feature_latest,
            ..
        } = synced_feature_branch().await;
        let squashed = fixture
            .squash(feature, "squash feature", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");
        delete_offline(&fixture).await;

        let remote = Arc::new(PagedRemote::new(feature, feature_latest));
        assert_eq!(
            replay(&fixture, &remote, LoreGlobalArgs::default()).await,
            [Reported::Waits]
        );
        assert_eq!(remote.purges(), []);

        sync(&fixture, fixture.main_branch_id, squashed).await;
        assert_eq!(
            replay(&fixture, &remote, LoreGlobalArgs::default()).await,
            [Reported::Deleted]
        );
    })
    .await;
}

/// Unpushed work that took nothing from the branch doesn't hold its delete back.
#[tokio::test]
async fn unrelated_unpushed_work_does_not_hold_the_delete_back() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            feature,
            feature_latest,
            ..
        } = synced_feature_branch().await;
        fixture.write_file("unrelated.txt", b"unrelated\n");
        fixture.stage_and_commit("unrelated").await;
        delete_offline(&fixture).await;

        let remote = Arc::new(PagedRemote::new(feature, feature_latest));
        assert_eq!(
            replay(&fixture, &remote, LoreGlobalArgs::default()).await,
            [Reported::Deleted]
        );
    })
    .await;
}

/// A dry run, and a replay under `--offline`, send nothing and keep the delete.
#[tokio::test]
async fn a_dry_run_and_an_offline_replay_keep_the_delete() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            feature,
            feature_latest,
            ..
        } = synced_feature_branch().await;
        delete_offline(&fixture).await;

        let remote = Arc::new(PagedRemote::new(feature, feature_latest));
        let dry_run = LoreGlobalArgs {
            dry_run: 1,
            ..Default::default()
        };
        for globals in [dry_run, LoreGlobalArgs::default().set_offline()] {
            assert_eq!(replay(&fixture, &remote, globals).await, []);
        }
        assert_eq!(remote.purges(), []);
        assert_eq!(queued(&fixture).await.len(), 1);
    })
    .await;
}

/// An instance without a remote has nothing to tell one, so the delete is only local.
#[tokio::test]
async fn a_delete_in_an_instance_without_a_remote_is_not_recorded() {
    run_offline(|| async {
        let FeatureBranch {
            fixture, feature, ..
        } = feature_branch().await;

        assert_eq!(delete_offline(&fixture).await, [0]);
        assert!(!is_live(&fixture, feature).await);
        assert_eq!(queued(&fixture).await, []);
    })
    .await;
}

/// Without the remote, a preview counts the revisions no other local branch holds and says it is
/// local. A branch merged into another loses nothing.
#[tokio::test]
async fn an_offline_preview_counts_from_the_local_store() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            feature,
            feature_latest,
            ..
        } = synced_feature_branch().await;

        let preview = || async {
            let previewed = LORE_CONTEXT
                .scope(
                    crate::helper::test_execution_with(LoreGlobalArgs::default().set_offline()),
                    delete::preview(fixture.repository.clone(), "feature"),
                )
                .await
                .expect("the preview failed");
            (
                previewed.local,
                previewed.latest,
                previewed.unmerged_revisions,
                previewed.unpushed_revisions,
            )
        };
        assert_eq!(preview().await, (true, feature_latest, 2, 0));

        fixture.merge(feature, "merge feature").await;
        assert_eq!(preview().await, (true, feature_latest, 0, 0));
        assert!(is_live(&fixture, feature).await);
        assert_eq!(queued(&fixture).await, []);
    })
    .await;
}
