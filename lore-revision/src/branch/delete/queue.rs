// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Branch deletes made without the remote, which wait in the instance for the next push or sync.
//!
//! [`preview`] counts what a delete loses from the local store alone. [`add`] archives the branch
//! locally and records the delete with the latest revision this instance knows the remote to hold.
//! [`replay`], after a push or a sync, sends each recorded delete once no local work that came from
//! the branch is left to push, so the content that work needs is on the remote's kept branches
//! first. The remote refuses a delete of a branch that has moved on since, and the refusal ends the
//! recorded delete.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use futures::StreamExt;
use lore_base::error::BranchNotFound;
use lore_base::error::NoRemote;
use lore_error_set::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use super::DeletePreview;
use super::MAX_UNPUSHED_WALK;
use super::MOVED;
use crate::branch;
use crate::branch::BranchError;
use crate::event::LoreEvent;
use crate::interface::LoreString;
use crate::lore::BranchId;
use crate::lore::Hash;
use crate::lore_debug;
use crate::metadata;
use crate::metadata::Metadata;
use crate::repository;
use crate::repository::RepositoryContext;
use crate::repository::RepositoryWriteToken;
use crate::runtime::execution_context;
use crate::state::State;

/// The file in the instance's `.lore` directory that holds the recorded deletes.
const FILE: &str = "branch-deletes.toml";

/// Event data reported for a recorded delete that a push or a sync didn't carry out.
#[repr(C)]
#[derive(Clone, PartialEq, Serialize, bitcode::Encode, bitcode::Decode, lore_macro::WireSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoreBranchDeleteHeldEventData {
    /// Name of the branch.
    pub name: LoreString,
    /// Why the branch wasn't deleted.
    pub reason: LoreString,
    /// Set where the delete was dropped and the branch stays on the remote, clear where the delete
    /// waits for the next push or sync.
    pub rejected: u8,
}

/// A delete recorded without the remote.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct QueuedDelete {
    /// The branch to delete.
    pub branch: BranchId,
    /// The name it had.
    pub name: String,
    /// The latest revision the instance knew the remote to hold on the branch. The delete is
    /// refused where the remote holds another.
    pub latest: Hash,
}

#[derive(Serialize, Deserialize, Default, Debug)]
struct Queue {
    #[serde(default)]
    deletes: Vec<QueuedDelete>,
}

fn path(repository: &RepositoryContext) -> Result<PathBuf, BranchError> {
    repository
        .dot_dir_path()
        .map(|path| path.join(FILE))
        .map_err(|_in_memory| BranchError::from(NoRemote))
}

async fn load(repository: &RepositoryContext) -> Result<Queue, BranchError> {
    crate::util::config::load(path(repository)?)
        .await
        .forward::<BranchError>("Failed to read the queued branch deletes")
}

async fn save(
    repository: &RepositoryContext,
    _token: &RepositoryWriteToken,
    queue: &Queue,
) -> Result<(), BranchError> {
    crate::util::config::save_strict(queue, path(repository)?)
        .await
        .forward::<BranchError>("Failed to write the queued branch deletes")
}

/// The deletes the instance holds for the next push or sync, in the order they were made.
pub async fn queued(repository: &RepositoryContext) -> Result<Vec<QueuedDelete>, BranchError> {
    load(repository).await.map(|queue| queue.deletes)
}

/// Whether the instance is set up with a remote, reachable or not.
pub(in crate::branch) fn has_remote(repository: &RepositoryContext) -> Result<bool, BranchError> {
    let dot_path = repository
        .dot_dir_path()
        .map_err(|_in_memory| BranchError::from(NoRemote))?;
    let config = repository::load_repository_config_from_dot_dir(dot_path)
        .forward::<BranchError>("Failed to read the repository configuration")?;
    Ok(config.remote_url.is_some_and(|url| !url.is_empty()))
}

/// The latest revision of `branch` this instance knows the remote to hold: its last synchronized
/// one, or the local latest where that is known to be on the remote's history. A branch never
/// pushed answers its branch point.
async fn known_remote_latest(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
) -> Result<Hash, BranchError> {
    let synced = branch::load_stored_last_sync(repository.clone(), branch).await;
    if !synced.is_zero() {
        return Ok(synced);
    }
    if !branch::load_latest_divergent(repository.clone(), branch).await?
        && let Ok(latest) = branch::load_latest_local(repository.clone(), branch).await
        && !latest.is_zero()
    {
        return Ok(latest);
    }
    branch::load_last_sync(repository.clone(), branch).await
}

/// The live branches of the local store other than `branch`, each with its local latest.
async fn other_branches(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
) -> Result<Vec<(BranchId, Hash)>, BranchError> {
    let mut listed = std::pin::pin!(branch::list(repository.clone()).await?);
    let mut others = Vec::new();
    while let Some(other) = listed.next().await {
        if other == branch {
            continue;
        }
        let latest = branch::load_latest_local(repository.clone(), other)
            .await
            .unwrap_or_default();
        if !latest.is_zero() {
            others.push((other, latest));
        }
    }
    Ok(others)
}

/// The revisions both parents of `revision` name, or `None` where its state can't be read.
async fn parents(repository: &Arc<RepositoryContext>, revision: Hash) -> Option<[Hash; 2]> {
    match State::deserialize(repository.clone(), revision).await {
        Ok(state) => Some([state.parent_self(), state.parent_other()]),
        Err(err) => {
            lore_debug!("Cannot read local revision {revision}: {err}");
            None
        }
    }
}

/// The revisions reachable from `tips` through both parents. A revision that can't be read is in
/// the answer and ends the walk through it.
async fn reachable(repository: &Arc<RepositoryContext>, tips: Vec<Hash>) -> HashSet<Hash> {
    let mut visited = HashSet::new();
    let mut pending = tips;
    while let Some(revision) = pending.pop() {
        if !revision.is_zero() && visited.insert(revision) {
            pending.extend(parents(repository, revision).await.into_iter().flatten());
        }
    }
    visited
}

/// What deleting `branch` loses, as far as the local store knows: the revisions no other live local
/// branch reaches, and those never pushed. A revision that can't be read ends the walk through it,
/// so on a partly fetched history more revisions count as lost, not fewer. The bytes freed aren't
/// known and answer zero.
pub(super) async fn preview(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    name: String,
) -> Result<DeletePreview, BranchError> {
    let latest = known_remote_latest(repository, branch).await?;
    let tips = other_branches(repository, branch)
        .await?
        .into_iter()
        .map(|(_, latest)| latest)
        .collect();
    let retained = reachable(repository, tips).await;

    let mut lost: HashSet<Hash> = HashSet::new();
    let local = branch::load_latest_local(repository.clone(), branch)
        .await
        .unwrap_or_default();
    let mut pending = vec![latest, local];
    while let Some(revision) = pending.pop() {
        if !revision.is_zero() && !retained.contains(&revision) && lost.insert(revision) {
            pending.extend(parents(repository, revision).await.into_iter().flatten());
        }
    }

    Ok(DeletePreview {
        name,
        latest,
        unmerged_revisions: lost.len() as u64,
        freed_bytes: 0,
        unpushed_revisions: super::unpushed(repository, branch, latest).await,
        local: true,
    })
}

/// Deletes `branch` without the remote: archives it locally and, where the instance has a remote,
/// records the delete for [`replay`]. The recorded delete holds `expected_latest`, or where that is
/// zero the latest the instance knows the remote to hold. Answers whether a delete was recorded.
///
/// The record is written before the branch is archived, so a command that stops between the two
/// leaves a live branch, for which [`replay`] drops the record, rather than a delete that is lost.
pub(super) async fn add(
    repository: &Arc<RepositoryContext>,
    token: &RepositoryWriteToken,
    branch: BranchId,
    name: &str,
    expected_latest: Hash,
) -> Result<bool, BranchError> {
    let queues = has_remote(repository)?;
    if !branch::archives_locally(repository.clone(), branch).await? {
        return Err(BranchError::from(BranchNotFound {
            branch: name.to_string(),
        }));
    }
    if queues {
        let latest = if expected_latest.is_zero() {
            known_remote_latest(repository, branch).await?
        } else {
            expected_latest
        };
        let mut queue = load(repository).await?;
        queue.deletes.retain(|delete| delete.branch != branch);
        queue.deletes.push(QueuedDelete {
            branch,
            name: name.to_string(),
            latest,
        });
        save(repository, token, &queue).await?;
    }
    branch::archive_local(repository.clone(), branch).await?;
    Ok(queues)
}

/// Drops the recorded delete of `branch`, if there is one.
pub(super) async fn remove(
    repository: &Arc<RepositoryContext>,
    token: &RepositoryWriteToken,
    branch: BranchId,
) -> Result<(), BranchError> {
    if repository.dot_dir_path().is_err() {
        return Ok(());
    }
    let mut queue = load(repository).await?;
    let held = queue.deletes.len();
    queue.deletes.retain(|delete| delete.branch != branch);
    if queue.deletes.len() != held {
        save(repository, token, &queue).await?;
    }
    Ok(())
}

/// The revisions a deleted branch added: from its latest back along first parents to its branch
/// point. `None` where they can't all be read.
async fn revisions_of(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    latest: Hash,
) -> Option<HashSet<Hash>> {
    let metadata = branch::metadata_local(repository.clone(), branch)
        .await
        .ok()?;
    let base = branch::stack(&metadata).first()?.revision;
    let local = branch::load_latest_local(repository.clone(), branch)
        .await
        .unwrap_or_default();
    let mut revisions = HashSet::new();
    for tip in [latest, local] {
        let mut revision = tip;
        while !revision.is_zero() && revision != base && revisions.insert(revision) {
            if revisions.len() as u64 > MAX_UNPUSHED_WALK {
                return None;
            }
            revision = parents(repository, revision).await?[0];
        }
    }
    Some(revisions)
}

/// The revisions a squash merge, a cherry-pick, a revert or a restore took its changes from, which
/// aren't parents.
async fn taken_from(repository: &Arc<RepositoryContext>, state: &State) -> Vec<Hash> {
    if state.metadata_hash().is_zero() {
        return Vec::new();
    }
    let Ok(metadata) = Metadata::deserialize(repository.clone(), state.metadata_hash()).await
    else {
        return Vec::new();
    };
    [
        metadata::SQUASHED_FROM,
        metadata::CHERRY_PICKED_FROM,
        metadata::REVERTED_FROM,
        metadata::RESTORED_FROM,
    ]
    .into_iter()
    .filter_map(|key| metadata.get_hash(key).ok())
    .collect()
}

/// Whether `latest` merged, squashed, cherry-picked or continues one of `revisions`, with the
/// history in `kept` left out. A history that can't be read answers that it did.
async fn builds_on(
    repository: &Arc<RepositoryContext>,
    latest: Hash,
    kept: &HashSet<Hash>,
    revisions: &HashSet<Hash>,
) -> bool {
    let mut seen = HashSet::new();
    let mut pending = vec![latest];
    while let Some(revision) = pending.pop() {
        if revision.is_zero() || kept.contains(&revision) || !seen.insert(revision) {
            continue;
        }
        if revisions.contains(&revision) || seen.len() as u64 > MAX_UNPUSHED_WALK {
            return true;
        }
        let state = match State::deserialize(repository.clone(), revision).await {
            Ok(state) => state,
            Err(err) => {
                lore_debug!("Cannot read local revision {revision}: {err}");
                return true;
            }
        };
        if taken_from(repository, &state)
            .await
            .iter()
            .any(|source| revisions.contains(source))
        {
            return true;
        }
        pending.extend([state.parent_self(), state.parent_other()]);
    }
    false
}

/// The name of a live local branch that holds work the remote doesn't have yet and that came from
/// revisions only the branch `delete` deletes holds on the remote.
async fn waits_for(
    repository: &Arc<RepositoryContext>,
    delete: &QueuedDelete,
) -> Result<Option<String>, BranchError> {
    let others = other_branches(repository, delete.branch).await?;
    let mut unpushed = Vec::new();
    let mut synced = Vec::new();
    for (other, latest) in others {
        if branch::load_latest_divergent(repository.clone(), other).await? {
            unpushed.push((other, latest));
            synced.push(branch::load_stored_last_sync(repository.clone(), other).await);
        } else {
            synced.push(latest);
        }
    }
    if unpushed.is_empty() {
        return Ok(None);
    }

    let kept = reachable(repository, synced).await;
    let lost = revisions_of(repository, delete.branch, delete.latest)
        .await
        .map(|revisions| &revisions - &kept);
    for (other, latest) in unpushed {
        let needs = match &lost {
            Some(lost) if lost.is_empty() => false,
            Some(lost) => builds_on(repository, latest, &kept, lost).await,
            None => true,
        };
        if needs {
            return Ok(Some(branch::display_name(repository.clone(), other).await));
        }
    }
    Ok(None)
}

/// What became of a recorded delete.
enum Outcome {
    /// The remote no longer holds the branch.
    Deleted,
    /// The delete waits for the next push or sync.
    Waits(String),
    /// The delete is dropped and the branch stays on the remote.
    Rejected(String),
}

/// Whether a delete the remote failed with `err` can go through unchanged later.
fn passes_later(err: &BranchError) -> bool {
    err.is_disconnected()
        || err.is_cancelled()
        || err.is_slow_down()
        || err.is_maintenance()
        || err.is_not_authenticated()
        || err.is_no_remote()
}

async fn send(
    repository: &Arc<RepositoryContext>,
    delete: &QueuedDelete,
) -> Result<Outcome, BranchError> {
    if branch::archives_locally(repository.clone(), delete.branch).await? {
        return Ok(Outcome::Rejected(
            "the branch was used again after the delete".into(),
        ));
    }
    if let Some(name) = waits_for(repository, delete).await? {
        return Ok(Outcome::Waits(format!(
            "branch {name} has changes from it that aren't pushed yet"
        )));
    }

    let revision = repository
        .remote()
        .await
        .forward::<BranchError>("Failed to connect to remote")?
        .revision(repository.id)
        .await
        .forward::<BranchError>("Failed to connect to remote revision service")?;
    // A zero latest asks the remote for no check, so a branch known to hold nothing is checked here.
    if delete.latest.is_zero() {
        match revision.branch_query(Some(delete.branch), None).await {
            Ok(held) if held.latest.is_zero() => {}
            Ok(_) => return Ok(Outcome::Rejected(moved())),
            Err(err) if err.is_not_found() => return Ok(Outcome::Deleted),
            Err(err) => return Err(err.forward("Failed to query the branch on remote")),
        }
    }
    let purged = revision
        .branch_purge(delete.branch, false, delete.latest)
        .await;
    branch::forget_remote(repository.id, delete.branch);
    match purged {
        Ok(answer) if answer.purged => Ok(Outcome::Deleted),
        Ok(_) => Ok(Outcome::Waits("the remote didn't delete it".into())),
        Err(err) if err.is_not_found() => Ok(Outcome::Deleted),
        Err(err) if err.to_string().contains(MOVED) => Ok(Outcome::Rejected(moved())),
        Err(err) => Err(err.forward("Failed to delete branch on remote")),
    }
}

fn moved() -> String {
    "the branch changed on the remote after the last sync".into()
}

/// Sends the recorded deletes to the remote, after a push or a sync of `repository`. Sends
/// [`LoreEvent::BranchDelete`] for each branch deleted, and [`LoreEvent::BranchDeleteHeld`] for each
/// one that waits or that the remote refused, whose record is dropped. Does nothing in a dry run,
/// and without a remote.
///
/// # Errors
///
/// A failed read or write of the recorded deletes. A delete that fails is reported, not an error:
/// the push or sync before it went through.
pub async fn replay(
    repository: Arc<RepositoryContext>,
    token: &RepositoryWriteToken,
) -> Result<(), BranchError> {
    let context = execution_context();
    let globals = context.globals();
    if globals.dry_run()
        || globals.local()
        || globals.offline()
        || repository.dot_dir_path().is_err()
    {
        return Ok(());
    }
    let mut queue = load(&repository).await?;
    if queue.deletes.is_empty() {
        return Ok(());
    }
    for delete in std::mem::take(&mut queue.deletes) {
        let outcome = send(&repository, &delete).await.unwrap_or_else(|err| {
            if passes_later(&err) {
                Outcome::Waits(err.to_string())
            } else {
                Outcome::Rejected(err.to_string())
            }
        });
        let name = LoreString::from(&delete.name);
        match outcome {
            Outcome::Deleted => {
                LoreEvent::BranchDelete(super::LoreBranchDeleteEventData { name, queued: 0 })
                    .send();
            }
            Outcome::Waits(reason) => {
                queue.deletes.push(delete);
                LoreEvent::BranchDeleteHeld(LoreBranchDeleteHeldEventData {
                    name,
                    reason: reason.into(),
                    rejected: 0,
                })
                .send();
            }
            Outcome::Rejected(reason) => {
                LoreEvent::BranchDeleteHeld(LoreBranchDeleteHeldEventData {
                    name,
                    reason: reason.into(),
                    rejected: 1,
                })
                .send();
            }
        }
    }
    save(&repository, token, &queue).await
}
