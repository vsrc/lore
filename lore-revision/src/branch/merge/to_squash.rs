// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Turns a merge that isn't pushed yet into a squash merge.
//!
//! A merge keeps the history it brings in, so a push of it needs every revision of that history on
//! the remote. Once the merged branch was deleted and collected there, and this instance doesn't
//! hold it whole either, the merge can't be pushed any more. The files it merged are still here,
//! and a squash merge needs nothing else.

use std::collections::HashSet;
use std::sync::Arc;

use lore_error_set::prelude::*;

use super::MergeError;
use crate::branch;
use crate::commit;
use crate::commit::LoreRevisionCommitRevisionEventData;
use crate::errors::*;
use crate::event::LoreEvent;
use crate::filter::FilterMode;
use crate::fs::filesystem_provider::with_operation;
use crate::lore::BranchId;
use crate::lore::Hash;
use crate::lore::execution_context;
use crate::metadata;
use crate::metadata::Metadata;
use crate::node::ROOT_NODE;
use crate::repository::RepositoryContext;
use crate::repository::RepositoryWriteToken;
use crate::state;
use crate::state::State;
use crate::util::path::RelativePath;

fn refused(reason: impl Into<String>) -> MergeError {
    InvalidArguments {
        reason: reason.into(),
    }
    .into()
}

async fn read(
    repository: &Arc<RepositoryContext>,
    revision: Hash,
) -> Result<Arc<State>, MergeError> {
    State::deserialize(repository.clone(), revision)
        .await
        .forward_with::<MergeError, _>(|| format!("reading revision {revision}"))
}

/// Rewrites `merge`, a merge on the current branch that isn't pushed, as a squash merge: one
/// revision with the same files and its first parent alone, which records the revision it merged as
/// [`metadata::SQUASHED_FROM`]. The local revisions after it are rewritten onto it, each with the
/// files, metadata and second parent it had. A zero `merge` names the latest revision. The working
/// tree stays as it is, and the last revision rewritten becomes the branch's local latest and the
/// current revision. Answers that revision. A dry run makes the checks alone, and answers the
/// latest.
///
/// Every rewritten revision is compared with the one it replaces before anything is published, so a
/// failure leaves the branch as it was.
///
/// # Errors
///
/// `InvalidArguments` where `merge` isn't an unpushed merge on the branch, the instance isn't on
/// the branch's latest revision, or changes are staged. `NotSupported` for a repository with links,
/// as for a squash merge.
pub async fn merge_to_squash(
    repository: Arc<RepositoryContext>,
    token: &RepositoryWriteToken,
    merge: Hash,
) -> Result<Hash, MergeError> {
    commit::complete_interrupted_commit(&repository)
        .await
        .forward::<MergeError>("completing an interrupted commit")?;
    let (current, branch) = crate::instance::load_current_anchor(&repository)
        .await
        .forward::<MergeError>("loading the current revision")?;
    let latest = branch::load_latest(repository.clone(), branch)
        .await
        .forward::<MergeError>("loading the branch's latest revision")?;
    if current != latest {
        return Err(refused(
            "the current revision isn't the latest of the branch; sync first",
        ));
    }
    reject_staged_changes(&repository, current).await?;
    let merge = if merge.is_zero() { latest } else { merge };
    let line = unpushed_line(&repository, branch, latest, merge).await?;
    reject_pushed(&repository, branch, &line[0]).await?;
    reject_links(&repository, &line).await?;
    if execution_context().globals().dry_run() {
        return Ok(latest);
    }

    let mut parent = line[0].parent_self();
    let mut rewritten = Vec::with_capacity(line.len());
    for original in &line {
        let squash = original.revision() == merge;
        let state = rewrite(&repository, token, original, parent, squash).await?;
        parent = state.revision();
        rewritten.push(state);
    }

    commit::store_branch_latest_and_make_current(repository.clone(), latest, parent, branch, None)
        .await
        .forward::<MergeError>("storing the branch's latest revision")?;
    with_operation(repository.file_system(), async |operation| {
        state::rebase_staged_anchor(repository.clone(), &operation, parent, false, true)
            .await
            .forward::<MergeError>("keeping the local changes")
    })
    .await?;
    commit::clear_commit_intent(&repository)
        .await
        .forward::<MergeError>("clearing the commit intent")?;

    for state in rewritten {
        LoreEvent::RevisionCommitRevision(LoreRevisionCommitRevisionEventData {
            repository: repository.id,
            branch,
            revision: state.revision(),
            revision_number: state.revision_number(),
            parent: state.parent_self(),
            parent_other: state.parent_other(),
        })
        .send();
    }
    Ok(parent)
}

async fn reject_staged_changes(
    repository: &Arc<RepositoryContext>,
    current: Hash,
) -> Result<(), MergeError> {
    let staged = crate::instance::load_staged_revision(repository)
        .await
        .forward::<MergeError>("loading the staged revision")?
        .unwrap_or_default();
    if staged.is_zero() || staged == current {
        return Ok(());
    }
    let staged = State::deserialize_staged(repository.clone(), staged, current)
        .await
        .forward::<MergeError>("reading the staged revision")?;
    if staged
        .node_has_staged_children(repository.clone(), ROOT_NODE)
        .await
        .forward::<MergeError>("reading the staged changes")?
    {
        return Err(refused("changes are staged; commit or unstage them first"));
    }
    Ok(())
}

/// The revisions from `merge` to `latest` along first parents, oldest first, none of them pushed.
async fn unpushed_line(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    latest: Hash,
    merge: Hash,
) -> Result<Vec<Arc<State>>, MergeError> {
    let synced = branch::load_last_sync(repository.clone(), branch)
        .await
        .unwrap_or_default();
    let mut line = Vec::new();
    let mut revision = latest;
    loop {
        if revision.is_zero() || revision == synced {
            return Err(refused(format!(
                "{merge} isn't a revision of the current branch that is still to be pushed"
            )));
        }
        let state = read(repository, revision).await?;
        let parent = state.parent_self();
        line.push(state);
        if revision == merge {
            break;
        }
        revision = parent;
    }
    line.reverse();
    if line[0].parent_other().is_zero() {
        return Err(refused(format!("revision {merge} isn't a merge")));
    }
    Ok(line)
}

/// Refuses `merge` where the remote holds it on `branch`. The branch's line of first parents alone
/// doesn't tell after a reset, which forgets the last synchronized revision.
async fn reject_pushed(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    merge: &Arc<State>,
) -> Result<(), MergeError> {
    let mut held = vec![branch::load_stored_last_sync(repository.clone(), branch).await];
    let mut known = !held[0].is_zero();
    if let Ok(remote) = repository.remote().await {
        match branch::load_remote_latest(remote, repository.id, branch).await {
            Ok(latest) => {
                held.push(latest);
                known = true;
            }
            Err(err) if err.is_branch_not_found() => known = true,
            Err(err) => return Err(err.forward("loading the remote branch latest")),
        }
    }
    let has_remote = branch::delete::queue::has_remote(repository)
        .forward::<MergeError>("reading the repository configuration")?;
    if has_remote && !known {
        return Err(refused(
            "the server has to be reached to tell whether the merge is pushed",
        ));
    }

    let mut visited = HashSet::new();
    while let Some(revision) = held.pop() {
        if revision == merge.revision() {
            return Err(refused(format!("{revision} is pushed already")));
        }
        if revision.is_zero() || !visited.insert(revision) {
            continue;
        }
        let state = read(repository, revision).await?;
        // A revision is numbered above both its parents.
        if state.revision_number() > merge.revision_number() {
            held.extend([state.parent_self(), state.parent_other()]);
        }
    }
    Ok(())
}

/// Refuses a line of which a revision, or the one it starts on, has links: a link's pin is settled
/// by both parents of a merge.
async fn reject_links(
    repository: &Arc<RepositoryContext>,
    line: &[Arc<State>],
) -> Result<(), MergeError> {
    let base = read(repository, line[0].parent_self()).await?;
    for state in line.iter().chain([&base]) {
        let mounts =
            state::collect_link_mounts_below(state, repository, ROOT_NODE, &RelativePath::new())
                .await
                .forward::<MergeError>("reading the link mounts")?;
        if !mounts.is_empty() {
            return Err(NotSupported {
                operation: "a squash merge of a repository with links".to_string(),
            }
            .into());
        }
    }
    Ok(())
}

/// The changes from `from` to `to`, unfiltered.
async fn changes(
    repository: &Arc<RepositoryContext>,
    from: Arc<State>,
    to: Arc<State>,
) -> Result<Vec<crate::change::NodeChange>, MergeError> {
    state::diff_collect(
        repository.clone(),
        from,
        repository.clone(),
        to,
        None,
        FilterMode::empty(),
    )
    .await
    .forward::<MergeError>("comparing two revisions")
}

/// Writes `original` again as a revision on `parent`, which holds the files `original`'s first
/// parent does, with `original`'s files. A `squash` drops the second parent and records it in the
/// metadata. The file history is recorded anew, as `original`'s names the revisions replaced.
async fn rewrite(
    repository: &Arc<RepositoryContext>,
    token: &RepositoryWriteToken,
    original: &Arc<State>,
    parent: Hash,
    squash: bool,
) -> Result<Arc<State>, MergeError> {
    let source = original.parent_other();
    let original_parent = read(repository, original.parent_self()).await?;
    let mut merged = changes(repository, original_parent, original.clone()).await?;

    let state = read(repository, parent).await?;
    state.mark_dirty();
    state.set_parent_self(parent);
    state.set_parent_other(if squash { Hash::default() } else { source });
    state::apply_tree_changes(repository.clone(), state.clone(), original, &mut merged)
        .await
        .forward_any::<MergeError>("applying the merged changes")?;
    commit::record_rewritten_tree(repository.clone(), state.clone(), !source.is_zero())
        .await
        .forward::<MergeError>("recording the merged changes")?;

    let mut metadata = original.metadata_hash();
    if squash {
        let mut squashed = if metadata.is_zero() {
            Metadata::new()
        } else {
            Metadata::deserialize(repository.clone(), metadata)
                .await
                .forward::<MergeError>("reading the merge's metadata")?
        };
        squashed
            .set_hash(metadata::SQUASHED_FROM, source)
            .forward::<MergeError>("recording the squashed revision")?;
        metadata = squashed
            .serialize(repository.clone())
            .await
            .forward::<MergeError>("writing the squash merge's metadata")?;
    }
    state.set_metadata_hash(metadata);

    let revision = state
        .serialize_committed(repository.clone(), token)
        .await
        .forward::<MergeError>("writing the rewritten revision")?;
    let written = read(repository, revision).await?;
    if !changes(repository, original.clone(), written.clone())
        .await?
        .is_empty()
    {
        return Err(MergeError::internal(format!(
            "revision {} rewritten as {revision} doesn't hold the same files",
            original.revision()
        )));
    }
    Ok(written)
}
