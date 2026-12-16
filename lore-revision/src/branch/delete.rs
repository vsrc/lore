// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The client side of `lore branch delete`: a branch removed for good, which stops keeping content
//! on the server.
//!
//! [`preview`] asks the remote what deleting the branch would lose and what the local store never
//! pushed. [`delete`] purges the branch at the remote and archives it locally. Without the remote,
//! both work from the local store, and [`queue`] holds the delete for the next push or sync.

use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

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
use crate::repository::RepositoryWriteToken;
use crate::runtime::execution_context;
use crate::state::State;

pub mod queue;

/// The most local revisions [`preview`] walks to count those never pushed.
pub const MAX_UNPUSHED_WALK: u64 = 10_000;

/// How long [`within_reach`] waits for the remote to answer. A connection that drops reconnects for
/// minutes before it fails, which a program that stays open would wait for.
const REACH_TIMEOUT: Duration = Duration::from_secs(5);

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
    /// Set where the remote wasn't reached, so the counts are what the local store knows: the
    /// latest is the last one synchronized and the freed bytes aren't known.
    pub local: u8,
}

/// Event data reported when a branch is deleted.
#[repr(C)]
#[derive(Clone, PartialEq, Serialize, bitcode::Encode, bitcode::Decode, lore_macro::WireSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoreBranchDeleteEventData {
    /// Name of the deleted branch.
    pub name: LoreString,
    /// Set where the remote wasn't reached: the branch is gone locally, and the next push or sync
    /// deletes it on the remote.
    pub queued: u8,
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
    /// Whether the counts come from the local store, without the remote.
    pub local: bool,
}

/// A branch to delete, resolved, with the remote that deletes it.
struct Target {
    id: BranchId,
    /// The name of the branch.
    name: String,
    /// `None` where the remote isn't reached: `--local` or `--offline` is set, no remote is
    /// configured or the connection failed.
    revision: Option<Arc<dyn lore_transport::Revision>>,
}

/// Resolves `branch` and makes the checks a delete and its preview share: the branch is not the
/// current one of this instance, is not protected, the default branch or one without a branch
/// point. Without the remote the branch must be in the local store, of an instance on disk, which
/// can hold the delete.
async fn target(repository: &Arc<RepositoryContext>, branch: &str) -> Result<Target, BranchError> {
    let status = branch::resolve(repository.clone(), branch).await?;
    let id = status.id;
    // The local store also reads as deleted where it only lacks the branch's name, as on a dry
    // run, which keeps nothing of what it looks up. The remote knows.
    if status.deleted
        && (reach(repository).await?.is_none() || !branch::holds_remotely(repository, id).await?)
    {
        return Err(BranchError::from(BranchNotFound {
            branch: branch.to_string(),
        }));
    }

    if let Ok((_revision, current)) = crate::instance::load_current_anchor(repository).await
        && current == id
    {
        return Err(BranchError::from(DeleteCurrent {
            branch: branch.to_string(),
        }));
    }

    let (_, _, metadata) = branch::archivable_metadata(repository, id).await?;
    let name = branch::name(&metadata).unwrap_or(branch).to_string();
    let revision = reach(repository).await?;
    if revision.is_none() && repository.dot_dir_path().is_err() {
        let mut error = BranchError::from(NoRemote);
        error.push_context("a repository in memory can't hold a branch delete for later");
        return Err(error);
    }
    Ok(Target { id, name, revision })
}

/// `repository` where its remote answers a query of `branch` within [`REACH_TIMEOUT`] or there is no
/// remote to ask, and otherwise `repository` without its remote. Every read that misses the local
/// store goes to the remote, so a connection that dropped would hold up each of them.
async fn within_reach(repository: Arc<RepositoryContext>, branch: &str) -> Arc<RepositoryContext> {
    let context = execution_context();
    let globals = context.globals();
    if globals.local() || globals.offline() {
        return repository;
    }
    let answer = async {
        // Opening the repository starts a session on a connection kept from an earlier command,
        // and waits here for that connection to reconnect.
        let connection = repository.remote().await?;
        let revision = connection.revision(repository.id).await?;
        match BranchId::from_str(branch) {
            Ok(id) => revision.branch_query(Some(id), None).await,
            Err(_) => revision.branch_query(None, Some(branch)).await,
        }
    };
    match tokio::time::timeout(REACH_TIMEOUT, answer).await {
        Ok(Err(err)) if err.is_disconnected() => {
            lore_debug!("Branch delete without the remote: {err}");
            repository.to_offline_context()
        }
        // Any other answer, a refusal too, comes from a remote that is there, or there is none.
        Ok(_) => repository,
        Err(_elapsed) => {
            lore_debug!("Branch delete without the remote: it doesn't answer");
            repository.to_offline_context()
        }
    }
}

/// The remote's revision service, or `None` where there is no remote to reach now.
async fn reach(
    repository: &Arc<RepositoryContext>,
) -> Result<Option<Arc<dyn lore_transport::Revision>>, BranchError> {
    let context = execution_context();
    let globals = context.globals();
    if globals.local() || globals.offline() {
        return Ok(None);
    }
    let connected = match repository.remote().await {
        Ok(connection) => connection.revision(repository.id).await,
        Err(err) => Err(err),
    };
    match connected {
        Ok(revision) => Ok(Some(revision)),
        Err(err) if err.is_no_remote() || err.is_disconnected() => {
            lore_debug!("Branch delete without the remote: {err}");
            Ok(None)
        }
        Err(err) => Err(err.forward("Failed to connect to remote")),
    }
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
/// would free, as the remote counts them, and the local revisions never pushed. Where the remote
/// can't be reached, the local store answers ([`queue`]). Sends
/// [`LoreEvent::BranchDeletePreview`] and changes nothing.
///
/// # Errors
///
/// `DeleteCurrent` for the current branch, `DeleteProtected` and `DeleteDefault` as an archive
/// refuses them, and `NotSupported` from a remote that predates the purge. `NoRemote` without the
/// remote for a repository in memory.
pub async fn preview(
    repository: Arc<RepositoryContext>,
    branch: &str,
) -> Result<DeletePreview, BranchError> {
    let repository = within_reach(repository, branch).await;
    let target = target(&repository, branch).await?;
    let found = if let Some(revision) = target.revision {
        let outcome = revision
            .branch_purge(target.id, true, Hash::default())
            .await
            .map_err(|err| purge_error(err, branch))?;
        DeletePreview {
            name: if outcome.record.name.is_empty() {
                target.name
            } else {
                outcome.record.name.clone()
            },
            latest: outcome.record.latest,
            unmerged_revisions: outcome.unmerged_revisions,
            freed_bytes: outcome.freed_bytes,
            unpushed_revisions: unpushed(&repository, target.id, outcome.record.latest).await,
            local: false,
        }
    } else {
        queue::preview(&repository, target.id, target.name).await?
    };
    LoreEvent::BranchDeletePreview(LoreBranchDeletePreviewEventData {
        name: found.name.clone().into(),
        latest: found.latest,
        unmerged_revisions: found.unmerged_revisions,
        freed_bytes: found.freed_bytes,
        unpushed_revisions: found.unpushed_revisions,
        local: found.local.into(),
    })
    .send();
    Ok(found)
}

/// Deletes `branch` for good: the remote purges it, which refuses where the branch's latest
/// isn't `expected_latest` (zero checks nothing), then the local branch record is archived, if the
/// local store holds one. Where the remote can't be reached, the local branch is archived at once
/// and the delete is recorded for the next push or sync ([`queue::replay`]). Sends
/// [`LoreEvent::BranchDelete`]. A dry run checks and changes nothing, and sends no event.
///
/// # Errors
///
/// As [`preview`], and `BranchAdvanced` where the branch moved since `expected_latest`.
pub async fn delete(
    repository: Arc<RepositoryContext>,
    token: &RepositoryWriteToken,
    branch: &str,
    expected_latest: Hash,
) -> Result<(), BranchError> {
    let repository = within_reach(repository, branch).await;
    let target = target(&repository, branch).await?;
    if execution_context().globals().dry_run() {
        return Ok(());
    }
    let Some(revision) = target.revision else {
        let queued =
            queue::add(&repository, token, target.id, &target.name, expected_latest).await?;
        LoreEvent::BranchDelete(LoreBranchDeleteEventData {
            name: target.name.into(),
            queued: queued.into(),
        })
        .send();
        return Ok(());
    };

    let outcome = revision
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

    if let Err(err) = queue::remove(&repository, token, target.id).await {
        lore_warn!("Branch {branch} is deleted, but its queued delete wasn't dropped: {err}");
    }

    let name = if outcome.record.name.is_empty() {
        target.name
    } else {
        outcome.record.name
    };
    LoreEvent::BranchDelete(LoreBranchDeleteEventData {
        name: name.into(),
        queued: 0,
    })
    .send();
    Ok(())
}
