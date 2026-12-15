// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! A merge that isn't pushed yet, rewritten as a squash merge.

use lore_base::types::Hash;
use lore_base::types::TypedBytes as _;
use lore_revision::branch;
use lore_revision::branch::merge::MergeError;
use lore_revision::branch::merge::MergeScope;
use lore_revision::branch::merge::to_squash::merge_to_squash;
use lore_revision::change::FileAction;
use lore_revision::instance;
use lore_revision::metadata;
use lore_revision::metadata::Metadata;
use lore_revision::node::NodeDelta;

use crate::branch_delete_queue::configure_remote;
use crate::merge_squash::FeatureBranch;
use crate::merge_squash::Fixture;
use crate::merge_squash::feature_branch;
use crate::merge_squash::run_offline;

impl Fixture {
    async fn to_squash(&self, merge: Hash) -> Result<Hash, MergeError> {
        merge_to_squash(self.repository.clone(), &self.write_token, merge).await
    }

    async fn squashed_from(&self, revision: Hash) -> Option<Hash> {
        Metadata::deserialize(
            self.repository.clone(),
            self.state(revision).await.metadata_hash(),
        )
        .await
        .expect("reading the metadata")
        .get_hash(metadata::SQUASHED_FROM)
        .ok()
    }

    async fn holds(&self, revision: Hash, path: &str) -> bool {
        self.state(revision)
            .await
            .find_node(self.repository.clone(), path)
            .await
            .is_ok()
    }

    /// The changes the delta of `revision` records, as the path, the action and the flags.
    async fn delta(&self, revision: Hash) -> Vec<(String, u16, u16)> {
        let state = self.state(revision).await;
        let parent = self.state(state.parent_self()).await;
        let delta = state
            .delta_block(self.repository.clone())
            .await
            .expect("reading the delta")
            .to_aligned::<NodeDelta>();
        let mut changes = Vec::new();
        for entry in delta.as_type_slice::<NodeDelta>() {
            let tree = if entry.action == FileAction::Delete as u16 {
                &parent
            } else {
                &state
            };
            let path = tree
                .node_path(self.repository.clone(), entry.node)
                .await
                .expect("reading a delta path");
            changes.push((path, entry.action, entry.flags));
        }
        changes.sort_unstable();
        changes
    }

    async fn current(&self) -> Hash {
        instance::load_current_anchor_boxed(&self.repository)
            .await
            .expect("reading the current revision")
            .0
    }
}

/// Every squash merge records the revision it squashed, which isn't a parent.
#[tokio::test]
async fn a_squash_merge_records_the_revision_it_squashed() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            feature_latest,
        } = feature_branch().await;
        assert_eq!(fixture.squashed_from(base).await, None);

        let squashed = fixture
            .squash(feature, "squash", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");

        assert_eq!(fixture.squashed_from(squashed).await, Some(feature_latest));
    })
    .await;
}

/// The merge becomes a revision with its first parent alone, its files and its message, and
/// records what it merged. The working tree stays, with a local change in it.
#[tokio::test]
async fn the_latest_merge_turns_into_a_squash() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            feature_latest,
        } = feature_branch().await;
        let merge = fixture.merge(feature, "merge feature").await;
        assert_eq!(fixture.state(merge).await.parents(), [base, feature_latest]);
        fixture.write_file("base.txt", b"local change\n");

        let squashed = fixture
            .to_squash(Hash::default())
            .await
            .expect("the merge must turn into a squash");

        let state = fixture.state(squashed).await;
        assert_eq!(state.parents(), [base, Hash::default()]);
        assert!(!state.is_merge() && !state.is_squash());
        assert_eq!(
            fixture.message_of(squashed).await.as_deref(),
            Some("merge feature")
        );
        assert_eq!(fixture.squashed_from(squashed).await, Some(feature_latest));
        assert!(fixture.holds(squashed, "keep.txt").await);
        assert!(!fixture.holds(squashed, "drop.txt").await);
        assert_eq!(fixture.current().await, squashed);
        assert_eq!(
            branch::load_latest(fixture.repository.clone(), fixture.main_branch_id)
                .await
                .expect("reading the latest"),
            squashed
        );
        assert_eq!(
            fixture.read_file("base.txt").as_deref(),
            Some(&b"local change\n"[..])
        );
        let next = fixture.stage_and_commit("after").await;
        assert_eq!(
            fixture.state(next).await.parents(),
            [squashed, Hash::default()]
        );
    })
    .await;
}

/// The squash records the same changes, made by itself, as a merge that was a squash from the
/// start.
#[tokio::test]
async fn the_squash_records_the_changes_a_squash_merge_does() {
    run_offline(|| async {
        let recorded = async |to_squash: bool| {
            let FeatureBranch {
                fixture, feature, ..
            } = feature_branch().await;
            let revision = if to_squash {
                let merge = fixture.merge(feature, "squash").await;
                fixture.to_squash(merge).await.expect("rewriting the merge")
            } else {
                fixture
                    .squash(feature, "squash", false, MergeScope::MainOnly)
                    .await
                    .expect("squash merge failed")
            };
            fixture.delta(revision).await
        };
        assert_eq!(recorded(true).await, recorded(false).await);
    })
    .await;
}

/// After a reset, which forgets the last synchronized revision, a merge the remote may hold is
/// refused while the remote can't be asked.
#[tokio::test]
async fn a_merge_that_may_be_pushed_is_refused_without_the_remote() {
    run_offline(|| async {
        let FeatureBranch {
            fixture, feature, ..
        } = feature_branch().await;
        configure_remote(&fixture);
        let merge = fixture.merge(feature, "merge feature").await;
        branch::store_last_sync(
            fixture.repository.clone(),
            fixture.main_branch_id,
            Hash::default(),
        )
        .await;

        let refused = fixture.to_squash(merge).await;

        assert!(
            refused
                .as_ref()
                .is_err_and(|err| err.to_string().contains("server has to be reached")),
            "{refused:?}"
        );
        assert_eq!(fixture.current().await, merge);
    })
    .await;
}

/// Local revisions after the merge are written again on the squash, a later merge among them with
/// the second parent it had.
#[tokio::test]
async fn later_revisions_are_kept_on_top_of_the_squash() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            ..
        } = feature_branch().await;
        let other = fixture.create_branch("other").await;
        fixture.write_file("other.txt", b"other\n");
        let other_latest = fixture.stage_and_commit("other").await;
        fixture.delete_file("other.txt");
        fixture.switch_to(fixture.main_branch_id, base).await;

        let merge = fixture.merge(feature, "merge feature").await;
        fixture.write_file("later.txt", b"later\n");
        fixture.delete_file("base.txt");
        fixture.stage_and_commit("later").await;
        fixture.merge(other, "merge other").await;

        let latest = fixture
            .to_squash(merge)
            .await
            .expect("the merge must turn into a squash");

        let merged_other = fixture.state(latest).await;
        assert_eq!(merged_other.parent_other(), other_latest);
        assert_eq!(
            fixture.message_of(latest).await.as_deref(),
            Some("merge other")
        );
        let later = merged_other.parent_self();
        assert_eq!(fixture.message_of(later).await.as_deref(), Some("later"));
        assert_eq!(fixture.state(later).await.parent_other(), Hash::default());
        let squashed = fixture.state(later).await.parent_self();
        assert_eq!(
            fixture.state(squashed).await.parents(),
            [base, Hash::default()]
        );
        for (revision, held) in [
            (squashed, [true, true, false, false]),
            (later, [false, true, true, false]),
            (latest, [false, true, true, true]),
        ] {
            let mut found = Vec::new();
            for path in ["base.txt", "keep.txt", "later.txt", "other.txt"] {
                found.push(fixture.holds(revision, path).await);
            }
            assert_eq!(found, held, "revision {revision}");
        }
    })
    .await;
}

/// A revision that isn't a merge, one that is synchronized, and a branch with staged changes are
/// refused, and the branch stays as it was.
#[tokio::test]
async fn what_cannot_turn_into_a_squash_is_refused() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            feature_latest,
        } = feature_branch().await;

        for (revision, what) in [(base, "no merge"), (feature_latest, "another branch's")] {
            let refused = fixture.to_squash(revision).await;
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|err| err.is_invalid_arguments()),
                "{what}: {refused:?}"
            );
        }

        let merge = fixture.merge(feature, "merge feature").await;
        fixture.write_file("staged.txt", b"staged\n");
        fixture.stage().await;
        let refused = fixture.to_squash(merge).await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|err| err.to_string().contains("staged")),
            "staged changes: {refused:?}"
        );
        assert_eq!(fixture.current().await, merge);

        let latest = fixture.commit("after").await;
        branch::store_last_sync(fixture.repository.clone(), fixture.main_branch_id, merge).await;
        let refused = fixture.to_squash(merge).await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|err| err.is_invalid_arguments()),
            "a pushed merge: {refused:?}"
        );
        assert_eq!(fixture.current().await, latest);
    })
    .await;
}
