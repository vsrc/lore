// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! What purging a branch loses, and the removal of its keys.
//!
//! A purged branch no longer keeps the revisions only it reaches, and the content they reference,
//! alive. [`preview`] reports that loss for a branch of one repository, and [`remove_keys`] drops
//! the keys that keep the branch.

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use futures::StreamExt;
use lore_error_set::prelude::*;
use tokio_stream::wrappers::UnboundedReceiverStream;

use super::BranchError;
use super::LATEST;
use super::METADATA;
use super::mutable_delete;
use super::mutable_key;
use crate::lore::Address;
use crate::lore::BranchId;
use crate::lore::Hash;
use crate::repository::RepositoryContext;
use crate::state::Collection;
use crate::state::State;
use crate::state::collect_fragments;
use crate::store::KeyType;
use crate::store::ReadConsistency;
use crate::store::StoreMatch;
use crate::util::request_tracker::StoreRequestTracker;

/// What purging a branch loses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PurgePreview {
    /// The revisions that only the branch reaches. No other branch of the repository, live or
    /// archived, reaches them.
    pub unmerged_revisions: u64,
    /// The estimated stored bytes of the fragments only those revisions reference. It can count
    /// content that older retained history reaches, and it doesn't see another repository's use
    /// of the same payload.
    pub freed_bytes: u64,
}

/// What purging `branch`, whose latest revision is `latest`, loses in `repository`.
///
/// The retained tips are the latest revision of every other branch in the repository, archived
/// ones included. The lost revisions are those reachable from `latest` through both parents that
/// no retained tip reaches. The boundary is the retained tips and the retained parents of the lost
/// revisions, and the freed bytes are the stored size of the fragments the lost revisions
/// reference and the boundary does not.
pub async fn preview(
    repository: Arc<RepositoryContext>,
    branch: BranchId,
    latest: Hash,
) -> Result<PurgePreview, BranchError> {
    if latest.is_zero() {
        return Ok(PurgePreview::default());
    }

    let tips = retained_tips(&repository, branch).await?;
    let retained = reachable(&repository, tips.iter().copied()).await?;

    // Walk from the branch and stop at what the retained tips reach, which also reaches
    // everything below it.
    let mut lost: HashSet<Hash> = HashSet::new();
    let mut boundary: HashSet<Hash> = tips;
    let mut pending = vec![latest];
    while let Some(revision) = pending.pop() {
        if revision.is_zero() {
            continue;
        }
        if retained.contains(&revision) {
            boundary.insert(revision);
            continue;
        }
        if !lost.insert(revision) {
            continue;
        }
        let state = State::deserialize(repository.clone(), revision)
            .await
            .forward::<BranchError>("Failed to read a revision of the branch")?;
        pending.push(state.parent_self());
        pending.push(state.parent_other());
    }

    let unmerged_revisions = lost.len() as u64;
    if lost.is_empty() {
        return Ok(PurgePreview::default());
    }

    let boundary_fragments = fragments_of(&repository, boundary.iter().copied()).await?;
    let lost_fragments = fragments_of(&repository, lost.iter().copied()).await?;
    let mut freed_bytes = 0u64;
    for address in lost_fragments.difference(&boundary_fragments) {
        freed_bytes = freed_bytes.saturating_add(stored_size(&repository, *address).await);
    }

    Ok(PurgePreview {
        unmerged_revisions,
        freed_bytes,
    })
}

/// Removes the latest and metadata keys of `branch`, as the teardown of a repository does for each
/// of its branches. After it the branch is in neither the live nor the archived listing and can't
/// be restored. The name mapping is left as it is: archiving the branch releases it.
pub async fn remove_keys(
    repository: Arc<RepositoryContext>,
    branch: BranchId,
) -> Result<(), BranchError> {
    for function in [LATEST, METADATA] {
        mutable_delete(repository.clone(), function, branch).await?;
    }
    Ok(())
}

/// The latest revision of every branch of `repository` but `branch`, the zero one left out.
async fn retained_tips(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
) -> Result<HashSet<Hash>, BranchError> {
    let (key, key_type) = mutable_key(repository.salt(), LATEST, repository.id, branch);
    let target_key = repository
        .read_mutable_store()
        .stored_typed_key(key, key_type);
    let listed = repository
        .read_mutable_store()
        .list(
            repository.id,
            KeyType::BranchLatestPointer,
            ReadConsistency::Strong,
        )
        .await
        .forward::<BranchError>("Failed to list the branch latest entries")?;
    let entries: Vec<(Hash, Hash)> = UnboundedReceiverStream::new(listed.channel())
        .collect()
        .await;
    Ok(entries
        .into_iter()
        .filter(|(key, latest)| *key != target_key && !latest.is_zero())
        .map(|(_, latest)| latest)
        .collect())
}

/// The revisions reachable from `tips` through both parents, the tips included.
async fn reachable(
    repository: &Arc<RepositoryContext>,
    tips: impl Iterator<Item = Hash>,
) -> Result<HashSet<Hash>, BranchError> {
    let mut visited = HashSet::new();
    let mut pending: Vec<Hash> = tips.collect();
    while let Some(revision) = pending.pop() {
        if revision.is_zero() || !visited.insert(revision) {
            continue;
        }
        let state = State::deserialize(repository.clone(), revision)
            .await
            .forward::<BranchError>("Failed to read a retained revision")?;
        pending.push(state.parent_self());
        pending.push(state.parent_other());
    }
    Ok(visited)
}

/// The addresses of the fragments the states of `revisions` reference, each state read whole.
async fn fragments_of(
    repository: &Arc<RepositoryContext>,
    revisions: impl Iterator<Item = Hash>,
) -> Result<BTreeSet<Address>, BranchError> {
    let mut addresses = BTreeSet::new();
    for revision in revisions {
        let state = State::deserialize(repository.clone(), revision)
            .await
            .forward::<BranchError>("Failed to read a revision for its fragments")?;
        let collected = collect_fragments(
            repository.clone(),
            State::new(),
            state,
            Collection::All,
            Arc::new(StoreRequestTracker::default()),
        )
        .await
        .forward::<BranchError>("Failed to collect the fragments of a revision")?;
        addresses.extend(collected);
    }
    Ok(addresses)
}

/// The stored size of the payload at `address`, zero where the store can't describe it.
async fn stored_size(repository: &Arc<RepositoryContext>, address: Address) -> u64 {
    match repository
        .immutable_store()
        .get_metadata(repository.id, address)
        .await
    {
        Ok(found) if found.match_made != StoreMatch::MatchNone => {
            u64::from(found.fragment.size_payload)
        }
        _ => 0,
    }
}
