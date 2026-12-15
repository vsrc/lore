// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The upload of revisions the remote collected after their branch was deleted, while a local
//! branch still builds on them.
//!
//! A client keeps no file content the remote holds, as its working tree has the files. So the
//! content missing from both stores is read from the working tree again, where a file still holds
//! exactly what the revision recorded. Where none does, the content is gone, and the push stops
//! with [`Gone`] before the remote takes anything that refers to it.

use std::collections::HashSet;
use std::sync::Arc;

use lore_error_set::prelude::*;
use lore_storage::FragmentFlags;
use lore_storage::FragmentReference;
use lore_storage::TypedBytes;
use lore_storage::WriteOptions;
use lore_transport::StorageSession;
use serde::Serialize;

use super::PushError;
use super::PushTarget;
use super::push_query;
use super::upload_revision_fragments;
use crate::errors::*;
use crate::event::LoreEvent;
use crate::filter::FilterMode;
use crate::fs::filesystem_provider::InstanceOperation;
use crate::fs::filesystem_provider::with_operation;
use crate::immutable;
use crate::interface::LoreString;
use crate::lore::Address;
use crate::lore::BranchId;
use crate::lore::Hash;
use crate::lore::RepositoryId;
use crate::lore::execution_context;
use crate::lore_debug;
use crate::repository::RepositoryContext;
use crate::state;
use crate::state::Collection;
use crate::state::State;
use crate::state::block::NodeIDExt;
use crate::store::StoreMatch;
use crate::util::path::RelativePath;

/// Event data reported when a push stops because content it needs is on neither side: the remote
/// collected it after its branch was deleted, and this instance no longer has it.
#[repr(C)]
#[derive(Clone, PartialEq, Serialize, bitcode::Encode, bitcode::Decode, lore_macro::WireSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoreBranchPushContentGoneEventData {
    /// The repository being pushed.
    pub repository: RepositoryId,
    /// The branch being pushed.
    pub branch: BranchId,
    /// The revision whose content is gone.
    pub revision: Hash,
    /// The path of a file of the revision whose content is gone, empty where the revision itself
    /// is.
    pub path: LoreString,
    /// The local merge that brings in the revision, or zero where no merge does. A squash merge in
    /// its place needs only the merged files, not the revision.
    pub merge: Hash,
}

/// Content a push needs that neither the remote nor this instance has.
#[lore_macro::test_pub]
pub(super) struct Gone {
    revision: Hash,
    path: String,
}

/// The error of a push of `target` that needs `gone`, which `merge` brings in where it isn't zero.
/// Sends [`LoreEvent::BranchPushContentGone`].
pub(super) fn content_gone(target: &PushTarget, merge: Hash, gone: Gone) -> PushError {
    LoreEvent::BranchPushContentGone(LoreBranchPushContentGoneEventData {
        repository: target.repository.id,
        branch: target.branch,
        revision: gone.revision,
        path: gone.path.clone().into(),
        merge,
    })
    .send();
    let what = if gone.path.is_empty() {
        format!("revision {}", gone.revision)
    } else {
        format!("{} at revision {}", gone.path, gone.revision)
    };
    let mut error = PushError::from(PayloadNotFound {
        hash: gone.revision.into(),
    });
    error.push_context(format!(
        "the remote no longer holds {what}, and neither does this instance"
    ));
    error
}

fn is_absent(err: &PushError) -> bool {
    err.is_not_found() || err.is_address_not_found() || err.is_payload_not_found()
}

/// Upload those of `revisions` and of their ancestors that the peer no longer holds, as after it
/// collected a deleted branch, oldest first. The walk ends at each revision the peer holds, which
/// it holds with everything the revision reaches. Answers the first content found gone, with
/// nothing of that revision or a later one uploaded.
#[lore_macro::test_pub]
pub(super) async fn upload_missing_history(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    storage: &Arc<StorageSession>,
    max_query_batch: Option<usize>,
    revisions: Vec<Hash>,
) -> Result<Option<Gone>, PushError> {
    let push_stats = execution_context().push_stats().clone();
    let mut visited = HashSet::new();
    let mut missing = vec![];
    let mut asked = revisions;
    loop {
        asked.retain(|revision| !revision.is_zero() && visited.insert(*revision));
        if asked.is_empty() {
            break;
        }
        let addresses = asked.drain(..).map(Address::zero_context_hash).collect();
        let answer = push_query(storage.clone(), addresses, max_query_batch, &push_stats).await?;
        for address in answer.absent {
            let state = State::deserialize(repository.clone(), address.hash)
                .await
                .forward_with::<PushError, _>(|| {
                    format!("reading revision {}, which the remote lacks", address.hash)
                });
            let state = match state {
                Ok(state) => state,
                Err(err) if is_absent(&err) => {
                    lore_debug!("Revision {} is gone: {err}", address.hash);
                    return Ok(Some(Gone {
                        revision: address.hash,
                        path: String::new(),
                    }));
                }
                Err(err) => return Err(err),
            };
            asked.extend([state.parent_self(), state.parent_other()]);
            missing.push(state);
        }
    }

    missing.sort_by_key(|state| state.revision_number());
    for state in &missing {
        lore_debug!("Uploading revision {} again", state.revision());
        if let Some(gone) =
            upload_again(repository, branch, storage, max_query_batch, state).await?
        {
            return Ok(Some(gone));
        }
    }
    Ok(None)
}

/// Upload what `state` adds to its first parent, whatever the local store records as durable on
/// the peer, with the content the local store lacks read from the working tree.
pub(super) async fn upload_again(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    storage: &Arc<StorageSession>,
    max_query_batch: Option<usize>,
    state: &Arc<State>,
) -> Result<Option<Gone>, PushError> {
    let uploaded = async {
        if let Some(path) = restore_files(repository, storage, max_query_batch, state).await? {
            return Ok(Some(path));
        }
        upload_revision_fragments(
            repository,
            branch,
            storage,
            max_query_batch,
            state,
            false,
            Collection::Recovery,
        )
        .await
        .map(|()| None)
    }
    .await;
    let path = match uploaded {
        Ok(None) => return Ok(None),
        Ok(Some(path)) => path,
        // Part of the revision's own tree.
        Err(err) if is_absent(&err) => {
            lore_debug!("Revision {} is gone in part: {err}", state.revision());
            String::new()
        }
        Err(err) => return Err(err),
    };
    Ok(Some(Gone {
        revision: state.revision(),
        path,
    }))
}

/// Puts the content of the files `state` adds to its first parent back into the local store, where
/// neither the peer nor the local store holds it, from the files of the working tree that still
/// hold exactly that content. Answers the path of the first file whose content is gone.
async fn restore_files(
    repository: &Arc<RepositoryContext>,
    storage: &Arc<StorageSession>,
    max_query_batch: Option<usize>,
    state: &Arc<State>,
) -> Result<Option<String>, PushError> {
    let parent = State::deserialize(repository.clone(), state.parent_self())
        .await
        .forward::<PushError>("deserializing parent state")?;
    let changes = state::diff_collect(
        repository.clone(),
        parent,
        repository.clone(),
        state.clone(),
        None,
        FilterMode::empty(),
    )
    .await
    .forward::<PushError>("reading the files of a revision to upload again")?;

    let mut files = Vec::new();
    for change in &changes {
        // A linked repository pushes its own content.
        if !change.belongs_to(repository.id) || !change.to.mapping.node.is_valid_node_id() {
            continue;
        }
        let node = change
            .to
            .get_node()
            .await
            .forward::<PushError>("reading a file of a revision to upload again")?;
        if node.is_file() && !node.address.hash.is_zero() {
            files.push((change.path().clone(), node.address));
        }
    }
    let push_stats = execution_context().push_stats().clone();
    let addresses = files.iter().map(|(_, address)| *address).collect();
    let absent: HashSet<Address> =
        push_query(storage.clone(), addresses, max_query_batch, &push_stats)
            .await?
            .absent
            .into_iter()
            .collect();

    for (path, address) in files {
        if !absent.contains(&address) {
            continue;
        }
        let lacking = lacking_locally(repository, address).await?;
        if lacking.is_empty() || restore_file(repository, &path, address).await {
            continue;
        }
        let answer = push_query(storage.clone(), lacking, max_query_batch, &push_stats).await?;
        if !answer.absent.is_empty() {
            return Ok(Some(path.as_str().to_string()));
        }
    }
    Ok(None)
}

/// The addresses of the content at `address`, its own and those of the fragments it lists, whose
/// payload the local store lacks. A list it lacks hides the fragments below it.
async fn lacking_locally(
    repository: &Arc<RepositoryContext>,
    address: Address,
) -> Result<Vec<Address>, PushError> {
    let mut lacking = Vec::new();
    let mut pending = vec![address];
    while let Some(address) = pending.pop() {
        if address.hash.is_zero() {
            continue;
        }
        let held = repository
            .immutable_store()
            .get_metadata(repository.id, address)
            .await
            .ok()
            .filter(|held| {
                held.match_made != StoreMatch::MatchNone
                    && held.fragment.flags & FragmentFlags::PayloadStoredLocal != 0
            });
        let Some(held) = held else {
            lacking.push(address);
            continue;
        };
        if held.fragment.flags & FragmentFlags::PayloadFragmented == 0 {
            continue;
        }
        let (_, list) = immutable::load_raw(
            repository.clone(),
            address,
            immutable::read_options_from_repository(repository),
        )
        .await
        .forward::<PushError>("reading a fragment list to upload again")?;
        let list = list.to_aligned::<FragmentReference>();
        pending.extend(
            list.as_type_slice::<FragmentReference>()
                .iter()
                .map(|reference| Address {
                    context: address.context,
                    hash: reference.hash,
                }),
        );
    }
    Ok(lacking)
}

/// Stores the content of the file at `path` in the working tree locally as `address`, where it is
/// exactly that content. Answers whether it is. A file that is missing, changed or unreadable, and
/// content a virtual filesystem serves from the store, isn't.
async fn restore_file(
    repository: &Arc<RepositoryContext>,
    path: &RelativePath,
    address: Address,
) -> bool {
    if repository.path().is_none() || repository.is_link() || repository.is_layer() {
        return false;
    }
    let stored = with_operation(repository.file_system(), async |operation| {
        let source = operation
            .content_source(path)
            .await
            .forward_any::<PushError>("naming a file to upload again")?;
        if immutable::virtual_immutable(&source).is_some() {
            return Ok(false);
        }
        // Hashed first, so that a changed file leaves nothing behind in the store.
        let hash = immutable::hash_file(repository.clone(), &source)
            .await
            .forward_any::<PushError>("hashing a file to upload again")?;
        if hash != address.hash {
            return Ok(false);
        }
        let (stored, _) = immutable::write_from_file(
            repository.clone(),
            &source,
            address.context,
            WriteOptions::default().no_remote_write().with_keep_local(),
        )
        .await
        .forward_any::<PushError>("storing a file to upload again")?;
        Ok::<bool, PushError>(stored == address)
    })
    .await;
    match stored {
        Ok(stored) => {
            lore_debug!("Content {address} from the working file {path}: {stored}");
            stored
        }
        Err(err) => {
            lore_debug!("Cannot read {path} for content {address}: {err}");
            false
        }
    }
}
