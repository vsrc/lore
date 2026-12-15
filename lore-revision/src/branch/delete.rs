// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The client side of `lore branch delete`: a branch removed for good, which stops keeping content
//! on the server.
//!
//! [`preview`] asks the remote what deleting the branch would lose and what the local store never
//! pushed. [`delete`] purges the branch at the remote and archives it locally.

use std::future::Future;
use std::sync::Arc;

use lore_base::error::BranchAdvanced;
use lore_base::error::NoRemote;
use lore_error_set::prelude::*;
use lore_transport::ProtocolError;
use serde::Serialize;

use super::BranchError;
use crate::branch;
use crate::errors::*;
use crate::event::LoreEvent;
use crate::interface::LoreString;
use crate::lore::BranchId;
use crate::lore::Hash;
use crate::lore_debug;
use crate::lore_warn;
use crate::repository::RepositoryContext;
use crate::runtime::execution_context;
use crate::state::State;

/// The most local revisions [`preview`] walks to count those never pushed.
pub const MAX_UNPUSHED_WALK: u64 = 10_000;

/// The text of the refusal the remote answers a delete of a branch that moved since its preview.
const MOVED: &str = "Branch moved since the preview";

/// Event data reported by a preview of a branch delete.
#[repr(C)]
#[derive(Clone, PartialEq, Serialize, bitcode::Encode, bitcode::Decode, lore_macro::WireSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoreBranchDeletePreviewEventData {
    /// Name of the branch.
    pub name: LoreString,
    /// Latest revision of the branch on the remote, to pass as the expected latest of the delete.
    pub latest: Hash,
    /// Revisions that only the branch holds: no other branch reaches them.
    pub unmerged_revisions: u64,
    /// Estimated bytes the remote frees by deleting the branch.
    pub freed_bytes: u64,
    /// Revisions the local store holds on the branch that the remote doesn't: never pushed. They
    /// stay on this machine. The count stops at a limit.
    pub unpushed_revisions: u64,
}

/// Event data reported when a branch is deleted.
#[repr(C)]
#[derive(Clone, PartialEq, Serialize, bitcode::Encode, bitcode::Decode, lore_macro::WireSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoreBranchDeleteEventData {
    /// Name of the deleted branch.
    pub name: LoreString,
}

/// What [`preview`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeletePreview {
    /// The name of the branch.
    pub name: String,
    /// The latest revision of the branch on the remote.
    pub latest: Hash,
    /// Revisions only the branch holds.
    pub unmerged_revisions: u64,
    /// Estimated bytes the delete frees on the remote.
    pub freed_bytes: u64,
    /// Local revisions of the branch the remote doesn't hold.
    pub unpushed_revisions: u64,
}

/// A branch to delete, resolved, with the remote that deletes it.
struct Target {
    id: BranchId,
    revision: Arc<dyn lore_transport::Revision>,
}

/// Resolves `branch` and makes the checks a delete and its preview share: the branch is not the
/// current one of this instance, is not protected, the default branch or one without a branch
/// point, and a remote is there to delete it on.
async fn target(repository: &Arc<RepositoryContext>, branch: &str) -> Result<Target, BranchError> {
    let status = branch::resolve(repository.clone(), branch).await?;
    if status.deleted {
        return Err(BranchError::from(BranchNotFound {
            branch: branch.to_string(),
        }));
    }
    let id = status.id;

    if let Ok((_revision, current)) = crate::instance::load_current_anchor(repository).await
        && current == id
    {
        return Err(BranchError::from(DeleteCurrent {
            branch: branch.to_string(),
        }));
    }

    let context = execution_context();
    let globals = context.globals();
    if globals.local() || globals.offline() {
        let mut error = BranchError::from(NoRemote);
        error.push_context("branch delete needs the remote, and --local or --offline is set");
        return Err(error);
    }

    branch::archivable_metadata(repository, id).await?;

    let connection = repository
        .remote()
        .await
        .forward::<BranchError>("Failed to connect to remote")?;
    let revision = connection
        .revision(repository.id)
        .await
        .forward::<BranchError>("Failed to connect to remote revision service")?;
    Ok(Target { id, revision })
}

/// The error of a purge the remote refused, as the branch's own errors say it.
fn purge_error(err: ProtocolError, branch: &str) -> BranchError {
    if err.is_not_found() {
        return BranchError::BranchNotFound(
            BranchNotFound {
                branch: branch.to_string(),
            }
            .chain_err_from(err, "branch missing on remote"),
        );
    }
    if err.to_string().contains(MOVED) {
        return BranchError::from(BranchAdvanced {
            reason: "the branch moved since the preview, so nothing was deleted".into(),
        });
    }
    let result: Result<(), ProtocolError> = Err(err);
    result
        .forward::<BranchError>("Failed to delete branch on remote")
        .expect_err("an error was forwarded")
}

/// Counts the revisions from `local_latest` back along first parents until `remote_latest`, a zero
/// parent or `limit` revisions, with `parent_of` answering a revision's first parent, or `None`
/// where it can't be read.
pub async fn count_unpushed<Parent: Future<Output = Option<Hash>>>(
    local_latest: Hash,
    remote_latest: Hash,
    limit: u64,
    mut parent_of: impl FnMut(Hash) -> Parent,
) -> u64 {
    let mut count = 0;
    let mut revision = local_latest;
    while !revision.is_zero() && revision != remote_latest && count < limit {
        count += 1;
        match parent_of(revision).await {
            Some(parent) => revision = parent,
            None => break,
        }
    }
    count
}

/// The revisions of `branch` the local store holds that `remote_latest` doesn't reach. Zero where
/// the local store has no latest for the branch.
async fn unpushed(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    remote_latest: Hash,
) -> u64 {
    let local_latest = match branch::load_latest_local(repository.clone(), branch).await {
        Ok(latest) => latest,
        Err(err) => {
            lore_debug!("No local latest of branch {branch}: {err}");
            return 0;
        }
    };
    count_unpushed(local_latest, remote_latest, MAX_UNPUSHED_WALK, |revision| {
        let repository = repository.clone();
        async move {
            match State::deserialize(repository, revision).await {
                Ok(state) => Some(state.parent_self()),
                Err(err) => {
                    lore_debug!("Cannot read local revision {revision}: {err}");
                    None
                }
            }
        }
    })
    .await
}

/// Reports what deleting `branch` would lose: the revisions only it holds and the bytes the remote
/// would free, as the remote counts them, and the local revisions never pushed. Sends
/// [`LoreEvent::BranchDeletePreview`] and changes nothing.
///
/// # Errors
///
/// `DeleteCurrent` for the current branch, `DeleteProtected` and `DeleteDefault` as an archive
/// refuses them, `NoRemote` where there is no remote, and `NotSupported` from a remote that
/// predates the purge.
pub async fn preview(
    repository: Arc<RepositoryContext>,
    branch: &str,
) -> Result<DeletePreview, BranchError> {
    let target = target(&repository, branch).await?;
    let outcome = target
        .revision
        .branch_purge(target.id, true, Hash::default())
        .await
        .map_err(|err| purge_error(err, branch))?;

    let name = if outcome.record.name.is_empty() {
        branch.to_string()
    } else {
        outcome.record.name.clone()
    };
    let found = DeletePreview {
        name,
        latest: outcome.record.latest,
        unmerged_revisions: outcome.unmerged_revisions,
        freed_bytes: outcome.freed_bytes,
        unpushed_revisions: unpushed(&repository, target.id, outcome.record.latest).await,
    };
    LoreEvent::BranchDeletePreview(LoreBranchDeletePreviewEventData {
        name: found.name.clone().into(),
        latest: found.latest,
        unmerged_revisions: found.unmerged_revisions,
        freed_bytes: found.freed_bytes,
        unpushed_revisions: found.unpushed_revisions,
    })
    .send();
    Ok(found)
}

/// Deletes `branch` for good: the remote purges it, which refuses where the branch's latest
/// isn't `expected_latest` (zero checks nothing), then the local branch record is archived, if the
/// local store holds one. Sends [`LoreEvent::BranchDelete`]. A dry run checks and changes nothing,
/// and sends no event.
///
/// # Errors
///
/// As [`preview`], and `BranchAdvanced` where the branch moved since `expected_latest`.
pub async fn delete(
    repository: Arc<RepositoryContext>,
    branch: &str,
    expected_latest: Hash,
) -> Result<(), BranchError> {
    let target = target(&repository, branch).await?;
    if execution_context().globals().dry_run() {
        return Ok(());
    }

    let outcome = target
        .revision
        .branch_purge(target.id, false, expected_latest)
        .await
        .map_err(|err| purge_error(err, branch));
    branch::forget_remote(repository.id, target.id);
    let outcome = outcome?;
    if !outcome.purged {
        return Err(BranchError::internal(
            "the remote answered a branch delete without deleting the branch",
        ));
    }

    // The purge can't be undone, so a local archive that fails doesn't fail the delete.
    match branch::archives_locally(repository.clone(), target.id).await {
        Ok(true) => match branch::archive_local(repository.clone(), target.id).await {
            Ok(_) => {}
            Err(err) if err.is_branch_not_found() => {}
            Err(err) => {
                lore_warn!("Branch {branch} is deleted on the remote, but not locally: {err}");
            }
        },
        Ok(false) => {}
        Err(err) => {
            lore_warn!("Branch {branch} is deleted on the remote, but not locally: {err}");
        }
    }

    let name = if outcome.record.name.is_empty() {
        branch.to_string()
    } else {
        outcome.record.name
    };
    LoreEvent::BranchDelete(LoreBranchDeleteEventData { name: name.into() }).send();
    Ok(())
}
