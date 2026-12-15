// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! What purging a branch loses, and the removal of its keys.

use std::sync::Arc;

use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::BranchId;
use lore_base::types::Hash;
use lore_revision::branch;
use lore_revision::branch::purge;
use lore_revision::commit::commit_in_memory_revision;
use lore_revision::node::ROOT_NODE;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::State;

use crate::helper::in_memory;

/// Commits `count` revisions on `branch` from `parent`, each adding a file named after `name`, and
/// answers them in order.
async fn line(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    name: &str,
    parent: Hash,
    count: usize,
) -> Vec<Hash> {
    let mut revisions = Vec::with_capacity(count);
    let mut current = parent;
    for index in 0..count {
        let state = if current.is_zero() {
            State::new()
        } else {
            in_memory::revision_state(repository, current).await
        };
        let file = format!("{name}{index}.txt");
        in_memory::add(
            &state,
            repository.clone(),
            ROOT_NODE,
            in_memory::file(&file),
            &file,
        )
        .await;
        current = in_memory::commit(repository, &state, current, branch).await;
        revisions.push(current);
    }
    revisions
}

/// Commits a revision of `branch` on `parent` that merges `other` as its second parent.
async fn merge(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    parent: Hash,
    other: Hash,
) -> Hash {
    let state = in_memory::revision_state(repository, parent).await;
    commit_in_memory_revision(
        repository.clone(),
        &in_memory::token(),
        state,
        in_memory::metadata_on(branch),
        parent,
        other,
        branch,
    )
    .await
    .expect("committing the merge must succeed")
}

macro_rules! in_repository {
    (|$repository:ident| $body:expr) => {{
        let (immutable, mutable, execution) = crate::helper::test_store_create()
            .await
            .expect("creating the stores");
        LORE_CONTEXT
            .scope(execution, async move {
                let $repository = in_memory::repository(immutable, mutable);
                $body
            })
            .await
    }};
}

#[tokio::test]
async fn preview_counts_the_revisions_no_other_branch_reaches() {
    in_repository!(|repository| {
        let main = in_memory::branch_id();
        let feature = in_memory::branch_id();
        let base = line(&repository, main, "base", Hash::default(), 1).await[0];
        let revisions = line(&repository, feature, "feature", base, 2).await;

        let preview = purge::preview(repository.clone(), feature, revisions[1])
            .await
            .expect("the preview");

        assert_eq!(preview.unmerged_revisions, 2);
        assert!(preview.freed_bytes > 0, "{preview:?}");
    });
}

#[tokio::test]
async fn preview_of_a_branch_merged_normally_loses_nothing() {
    in_repository!(|repository| {
        let main = in_memory::branch_id();
        let feature = in_memory::branch_id();
        let base = line(&repository, main, "base", Hash::default(), 1).await[0];
        let revisions = line(&repository, feature, "feature", base, 2).await;
        merge(&repository, main, base, revisions[1]).await;

        let preview = purge::preview(repository.clone(), feature, revisions[1])
            .await
            .expect("the preview");

        assert_eq!(preview, purge::PurgePreview::default());
    });
}

#[tokio::test]
async fn preview_counts_only_what_a_partial_merge_left_out() {
    in_repository!(|repository| {
        let main = in_memory::branch_id();
        let feature = in_memory::branch_id();
        let base = line(&repository, main, "base", Hash::default(), 1).await[0];
        let revisions = line(&repository, feature, "feature", base, 3).await;
        merge(&repository, main, base, revisions[0]).await;

        let preview = purge::preview(repository.clone(), feature, revisions[2])
            .await
            .expect("the preview");

        assert_eq!(preview.unmerged_revisions, 2);
        assert!(preview.freed_bytes > 0, "{preview:?}");
    });
}

/// An archived branch has a latest and no name, and keeps what it reaches as a live one does.
#[tokio::test]
async fn preview_counts_an_archived_branch_as_retained() {
    in_repository!(|repository| {
        let main = in_memory::branch_id();
        let feature = in_memory::branch_id();
        let archived = in_memory::branch_id();
        let base = line(&repository, main, "base", Hash::default(), 1).await[0];
        let revisions = line(&repository, feature, "feature", base, 2).await;
        line(&repository, archived, "archived", revisions[1], 1).await;

        let preview = purge::preview(repository.clone(), feature, revisions[1])
            .await
            .expect("the preview");

        assert_eq!(preview, purge::PurgePreview::default());
    });
}

#[tokio::test]
async fn preview_of_a_branch_with_no_revisions_loses_nothing() {
    in_repository!(|repository| {
        let preview = purge::preview(repository.clone(), in_memory::branch_id(), Hash::default())
            .await
            .expect("the preview");

        assert_eq!(preview, purge::PurgePreview::default());
    });
}

#[tokio::test]
async fn remove_keys_makes_the_branch_disappear() {
    in_repository!(|repository| {
        let main = in_memory::branch_id();
        let feature = in_memory::branch_id();
        let base = line(&repository, main, "base", Hash::default(), 1).await[0];
        branch::create(
            repository.clone(),
            &in_memory::token(),
            feature,
            "feature",
            branch::personal_category(),
            "creator",
            1,
            vec![lore_base::types::BranchPoint {
                branch: main,
                revision: base,
            }],
            false,
            false,
        )
        .await
        .expect("creating the branch");
        let revision = line(&repository, feature, "feature", base, 1).await[0];
        assert_eq!(
            branch::load_latest(repository.clone(), feature).await.ok(),
            Some(revision)
        );
        branch::metadata(repository.clone(), feature)
            .await
            .expect("the branch has metadata");

        purge::remove_keys(repository.clone(), feature)
            .await
            .expect("removing the keys");

        let latest = branch::load_latest(repository.clone(), feature).await;
        assert!(latest.is_err_and(|err| err.is_branch_not_found()));
        assert!(branch::metadata(repository.clone(), feature).await.is_err());
        // The main branch is untouched.
        assert_eq!(
            branch::load_latest(repository.clone(), main).await.ok(),
            Some(base)
        );
    });
}
