// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Everything a set of revisions and content keeps alive in a store.
//!
//! A [`ReachabilityWalk`] follows each revision it is given through both parents to the first
//! revision, and collects what each of them references: the state, the node and name blocks, the
//! file and revision metadata, the content of every file, and the revisions its links are pinned
//! to, in the repositories those belong to. Content that is a list of fragments brings the
//! fragments the list names.
//!
//! A hash is reached for its whole partition, whatever the context, as a read in the partition is
//! served from an entry of any context.
//!
//! Unlike [`super::collect_fragments`], which a push uses, the walk never passes over something it
//! can't read: a block or list that can't be read is an error, and content the store doesn't hold
//! is in [`ReachabilityWalk::missing`]. What it reached is complete only without either.
//!
//! A server takes a revision it holds to be complete: it checks a pushed merge only for what
//! neither parent has. A store must therefore not keep a revision without what it references, not
//! even one that only an upload in progress names. [`ReachabilityWalk::run_held`] walks those too.
//! Only a revision that a metadata value something live holds names, or a published key, stays as
//! it is, as content it needs.
//!
//! Blocks that several revisions share are read once, so the cost follows the distinct content
//! rather than the number of revisions times their files.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use futures::StreamExt;
use lore_base::types::TypedBytes as _;
use lore_error_set::prelude::*;
use lore_storage::ImmutableStore;
use lore_storage::MutableStore;
use lore_storage::local::immutable_store::gc::ContentIndex;
use zerocopy::FromBytes as _;

use super::Collection;
use super::State;
use super::StateData;
use super::StateError;
use super::block::BLOCK_NODE_COUNT;
use super::block::NodeBlock;
use super::block::NodeFileMetadataBlockData;
use super::collect_file_metadata_blocks;
use super::collect_fragments;
use super::collect_metadata_address_refs;
use super::collect_name_fragments;
use super::collect_node_blocks;
use super::collect_state_fragments;
use super::no_link_traversal;
use crate::immutable;
use crate::lore::Address;
use crate::lore::FragmentReference;
use crate::lore::Hash;
use crate::lore::RepositoryId;
use crate::metadata::Metadata;
use crate::repository::RepositoryContext;
use crate::util::request_tracker::StoreRequestTracker;

/// Lists of fragments read from the store at once.
const PARALLEL_LIST_READS: usize = 64;

/// Content, as the partition holding it and its hash.
pub type Content = (RepositoryId, Hash);

/// A link pinned to a revision the store doesn't hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AbsentPin {
    /// The repository holding the link.
    pub repository: RepositoryId,
    /// The repository it links to.
    pub linked: RepositoryId,
    /// The revision it is pinned to.
    pub revision: Hash,
}

/// A walk over what revisions and content keep alive, see the [module](self).
pub struct ReachabilityWalk<'a> {
    immutable: Arc<dyn ImmutableStore>,
    mutable: Arc<dyn MutableStore>,
    held: &'a ContentIndex,
    contexts: HashMap<RepositoryId, Arc<RepositoryContext>>,
    reached: HashSet<Content>,
    missing: BTreeSet<Content>,
    absent_pins: BTreeSet<AbsentPin>,
    revisions: HashSet<Content>,
    node_blocks: HashSet<Content>,
    /// File metadata blocks, each with the node block that says which of its nodes are in use.
    metadata_blocks: HashSet<(Content, Hash)>,
    /// Node metadata whose values were followed.
    node_metadata: HashSet<Content>,
    pending_revisions: Vec<Content>,
    /// Content that may be a revision, for [`Self::run_held`].
    named: HashSet<Content>,
    pending_lists: Vec<(RepositoryId, Address)>,
}

impl<'a> ReachabilityWalk<'a> {
    /// A walk over the stores, where `held` is what `immutable` holds.
    pub fn new(
        immutable: Arc<dyn ImmutableStore>,
        mutable: Arc<dyn MutableStore>,
        held: &'a ContentIndex,
    ) -> Self {
        Self {
            immutable,
            mutable,
            held,
            contexts: HashMap::new(),
            reached: HashSet::new(),
            missing: BTreeSet::new(),
            absent_pins: BTreeSet::new(),
            revisions: HashSet::new(),
            node_blocks: HashSet::new(),
            metadata_blocks: HashSet::new(),
            node_metadata: HashSet::new(),
            pending_revisions: vec![],
            named: HashSet::new(),
            pending_lists: vec![],
        }
    }

    /// Whether the store holds `hash` in `repository`, with its payload.
    pub fn holds(&self, repository: RepositoryId, hash: Hash) -> bool {
        self.held
            .get(&(repository, hash))
            .is_some_and(|held| held.payload)
    }

    /// Adds `revision` of `repository`, and everything it reaches, to the next [`Self::run`].
    pub fn add_revision(&mut self, repository: RepositoryId, revision: Hash) {
        self.pending_revisions.push((repository, revision));
    }

    /// Adds the content `hash` of `repository`, with its fragments, to the next [`Self::run`].
    /// Where it is a revision, [`Self::run_held`] walks it.
    pub fn add_content(&mut self, repository: RepositoryId, hash: Hash) {
        self.reach(repository, hash);
        self.named.insert((repository, hash));
    }

    /// Adds the metadata `hash` of `repository`, and the content its values name, to the next
    /// [`Self::run`], and answers the metadata.
    ///
    /// # Errors
    ///
    /// [`StateError`] if the metadata can't be read.
    pub async fn add_metadata(
        &mut self,
        repository: RepositoryId,
        hash: Hash,
    ) -> Result<Metadata, StateError> {
        self.reach(repository, hash);
        let metadata = Metadata::deserialize(self.context(repository), hash)
            .await
            .forward_with::<StateError, _>(|| {
                format!("reading metadata {hash} of repository {repository}")
            })?;
        let mut references = vec![];
        collect_metadata_address_refs(&metadata, &mut references)?;
        for reference in references {
            self.add_content(repository, reference.hash);
        }
        Ok(metadata)
    }

    /// Walks everything added so far.
    ///
    /// # Errors
    ///
    /// [`StateError`] at the first revision, block, metadata or list that can't be read. What was
    /// reached is then incomplete.
    pub async fn run(&mut self) -> Result<(), StateError> {
        loop {
            self.expand_lists().await?;
            let Some((repository, revision)) = self.pending_revisions.pop() else {
                return Ok(());
            };
            if revision.is_zero() || !self.revisions.insert((repository, revision)) {
                continue;
            }
            self.walk_revision(repository, revision)
                .await
                .forward_with::<StateError, _>(|| {
                    format!("reading revision {revision} of repository {repository}")
                })?;
        }
    }

    /// Reaches `recent`, content that nothing references yet, with its fragments, and walks the
    /// revisions in it and in the content added before. Call it after [`Self::run`] and after a
    /// look at [`Self::missing`], to which this adds: an upload that stopped part way leaves a
    /// revision without everything it references.
    ///
    /// Such an incomplete revision of `recent` isn't reached itself, nor is one that descends from
    /// it. What it references is, so that the upload can go on.
    ///
    /// # Errors
    ///
    /// As [`Self::run`], except for a revision that references something the store doesn't hold.
    pub async fn run_held(
        &mut self,
        recent: impl IntoIterator<Item = Content>,
    ) -> Result<(), StateError> {
        let complete = self.revisions.clone();
        let required = self.named.clone();
        for (repository, hash) in recent {
            if !self.reached.contains(&(repository, hash)) {
                self.add_content(repository, hash);
            }
        }

        let mut walked = vec![];
        loop {
            self.expand_lists().await?;
            for content in std::mem::take(&mut self.named) {
                if self.is_revision(content).await? {
                    self.pending_revisions.push(content);
                }
            }
            let Some(content) = self.pending_revisions.pop() else {
                break;
            };
            let (repository, revision) = content;
            if !self.holds(repository, revision) || !self.revisions.insert(content) {
                continue;
            }
            walked.push(content);
            let visited = self.walk_revision(repository, revision).await;
            absent_as_none(visited).forward_with::<StateError, _>(|| {
                format!("reading revision {revision} of repository {repository}")
            })?;
        }
        self.drop_incomplete(walked, complete, &required).await
    }

    /// Takes the revisions of `walked` that aren't complete, or that descend from one that isn't,
    /// out of what was reached, except for those in `required`. The revisions in `complete` are.
    async fn drop_incomplete(
        &mut self,
        walked: Vec<Content>,
        mut complete: HashSet<Content>,
        required: &HashSet<Content>,
    ) -> Result<(), StateError> {
        let mut states = vec![];
        for content in walked {
            let context = self.context(content.0);
            states.push((content, State::deserialize(context, content.1).await?));
        }
        // Parents come before their descendants.
        states.sort_by_key(|(_, state)| state.revision_number());
        for (content, state) in states {
            let parents = [state.parent_self(), state.parent_other()]
                .iter()
                .all(|&parent| parent.is_zero() || complete.contains(&(content.0, parent)));
            if parents && self.holds_tree(content.0, state).await? {
                complete.insert(content);
            } else if !required.contains(&content) {
                self.reached.remove(&content);
            }
        }
        Ok(())
    }

    /// Whether the store holds everything that `state` of `repository` references itself.
    async fn holds_tree(
        &mut self,
        repository: RepositoryId,
        state: Arc<State>,
    ) -> Result<bool, StateError> {
        let collected = collect_fragments(
            self.context(repository),
            State::new(),
            state,
            Collection::All,
            Arc::new(StoreRequestTracker::default()),
        )
        .await;
        let Some(addresses) = absent_as_none(collected)? else {
            return Ok(false);
        };
        Ok(addresses.iter().all(|address| {
            self.held
                .get(&(repository, address.hash))
                .is_some_and(|held| held.payload || held.obliterated)
        }))
    }

    /// Whether `content`, where the store holds it, is a revision.
    async fn is_revision(&mut self, content: Content) -> Result<bool, StateError> {
        let (repository, hash) = content;
        let revision_size = size_of::<StateData>() as u64;
        if !self
            .held
            .get(&content)
            .is_some_and(|held| held.payload && held.size == revision_size)
        {
            return Ok(false);
        }
        let context = self.context(repository);
        let options = immutable::read_options_from_repository(&context);
        let bytes = immutable::read(context, Address::zero_context_hash(hash), None, options)
            .await
            .forward_with::<StateError, _>(|| {
                format!("reading content {hash} of repository {repository}")
            })?;
        Ok(StateData::read_from_bytes(&bytes).is_ok_and(|data| data.has_state_magic()))
    }

    /// What the walk reached.
    pub fn reached(&self) -> &HashSet<Content> {
        &self.reached
    }

    /// Referenced content the store doesn't hold. Content that was obliterated isn't missing.
    pub fn missing(&self) -> &BTreeSet<Content> {
        &self.missing
    }

    /// The links pinned to revisions the store doesn't hold, which the walk couldn't follow.
    pub fn absent_pins(&self) -> &BTreeSet<AbsentPin> {
        &self.absent_pins
    }

    /// How many revisions the walk visited.
    pub fn revision_count(&self) -> usize {
        self.revisions.len()
    }

    fn context(&mut self, repository: RepositoryId) -> Arc<RepositoryContext> {
        Arc::clone(self.contexts.entry(repository).or_insert_with(|| {
            Arc::new(RepositoryContext::new_server_context(
                Arc::clone(&self.immutable),
                Arc::clone(&self.mutable),
                repository,
                no_link_traversal(),
            ))
        }))
    }

    /// Reaches `hash`, and queues the lists it is stored as.
    fn reach(&mut self, repository: RepositoryId, hash: Hash) {
        if hash.is_zero() || !self.reached.insert((repository, hash)) {
            return;
        }
        match self.held.get(&(repository, hash)) {
            Some(held) if held.payload => {
                self.pending_lists.extend(
                    held.lists
                        .iter()
                        .map(|&context| (repository, Address { hash, context })),
                );
            }
            Some(held) if held.obliterated => {}
            _ => {
                self.missing.insert((repository, hash));
            }
        }
    }

    /// Reads the queued lists and reaches the fragments they name, down to the last list.
    async fn expand_lists(&mut self) -> Result<(), StateError> {
        while !self.pending_lists.is_empty() {
            let lists: Vec<_> = std::mem::take(&mut self.pending_lists)
                .into_iter()
                .map(|(repository, address)| (self.context(repository), address))
                .collect();
            let mut reads = futures::stream::iter(lists)
                .map(|(repository, address)| async move {
                    let fragments = read_list(Arc::clone(&repository), address).await?;
                    Ok::<_, StateError>((repository.id, fragments))
                })
                .buffer_unordered(PARALLEL_LIST_READS);
            while let Some(read) = reads.next().await {
                let (repository, fragments) = read?;
                for fragment in fragments {
                    self.reach(repository, fragment);
                }
            }
        }
        Ok(())
    }

    /// Reaches what `revision` itself references, and queues its parents and pinned revisions.
    async fn walk_revision(
        &mut self,
        repository: RepositoryId,
        revision: Hash,
    ) -> Result<(), StateError> {
        let context = self.context(repository);
        let state = State::deserialize(Arc::clone(&context), revision).await?;
        self.add_revision(repository, state.parent_self());
        self.add_revision(repository, state.parent_other());

        for address in collect_state_fragments(Arc::clone(&context), Arc::clone(&state)).await? {
            self.reach(repository, address.hash);
        }
        if !state.metadata_hash().is_zero() {
            self.add_metadata(repository, state.metadata_hash()).await?;
        }
        for link in state.link_list(Arc::clone(&context)).await? {
            if link.signature.is_zero() {
                continue;
            }
            if self.holds(link.repository, link.signature) {
                self.add_revision(link.repository, link.signature);
            } else {
                self.absent_pins.insert(AbsentPin {
                    repository,
                    linked: link.repository,
                    revision: link.signature,
                });
            }
        }

        let node_blocks = collect_node_blocks(Arc::clone(&context), Arc::clone(&state)).await?;
        self.walk_node_blocks(&context, &state, &node_blocks)
            .await?;
        self.walk_metadata_blocks(&context, &state, &node_blocks)
            .await
    }

    /// Reaches the node blocks not seen before, their name tables, and the content of the files in
    /// them.
    ///
    /// A block can hold a file no directory leads to, whose content a push never sent. Content the
    /// store doesn't hold is therefore missing only if the tree of `state` leads to it.
    async fn walk_node_blocks(
        &mut self,
        context: &Arc<RepositoryContext>,
        state: &Arc<State>,
        node_blocks: &[Address],
    ) -> Result<(), StateError> {
        let repository = context.id;
        let mut unnamed = vec![];
        let mut absent = HashSet::new();
        for (block_index, address) in node_blocks.iter().enumerate() {
            if address.hash.is_zero() || self.node_blocks.contains(&(repository, address.hash)) {
                continue;
            }
            self.reach(repository, address.hash);
            unnamed.push(*address);
            let block = state.block(Arc::clone(context), block_index).await?;
            for hash in file_contents(&block) {
                if self.held.contains_key(&(repository, hash)) {
                    self.reach(repository, hash);
                } else {
                    absent.insert(hash);
                }
            }
        }
        let blocks: Vec<Content> = unnamed
            .iter()
            .map(|address| (repository, address.hash))
            .collect();
        for address in collect_name_fragments(Arc::clone(context), unnamed).await? {
            self.reach(repository, address.hash);
        }
        // Only now, so that a block whose names can't be read isn't passed over in a later revision.
        self.node_blocks.extend(blocks);
        if absent.is_empty() {
            return Ok(());
        }
        let in_tree = collect_fragments(
            Arc::clone(context),
            State::new(),
            Arc::clone(state),
            Collection::All,
            Arc::new(StoreRequestTracker::default()),
        )
        .await?;
        for address in in_tree {
            if absent.contains(&address.hash) {
                self.reach(repository, address.hash);
            }
        }
        Ok(())
    }

    /// Reaches the file metadata blocks not seen before, and the metadata of their nodes in use
    /// with the content its values name.
    async fn walk_metadata_blocks(
        &mut self,
        context: &Arc<RepositoryContext>,
        state: &Arc<State>,
        node_blocks: &[Address],
    ) -> Result<(), StateError> {
        let repository = context.id;
        let metadata_blocks =
            collect_file_metadata_blocks(Arc::clone(context), Arc::clone(state)).await?;
        for (block_index, address) in metadata_blocks.iter().enumerate() {
            let node_block = node_blocks
                .get(block_index)
                .map_or(Hash::default(), |block| block.hash);
            let visited = ((repository, address.hash), node_block);
            if address.hash.is_zero() || self.metadata_blocks.contains(&visited) {
                continue;
            }
            self.reach(repository, address.hash);
            let metadata_block = NodeFileMetadataBlockData::read_box_from_immutable_compat(
                Arc::clone(context),
                *address,
                true,
            )
            .await
            .forward::<StateError>("reading a file metadata block")?;
            let block = state.block(Arc::clone(context), block_index).await?;
            for hash in metadata_in_use(&block, &metadata_block) {
                if !self.node_metadata.contains(&(repository, hash)) {
                    self.add_metadata(repository, hash).await?;
                    self.node_metadata.insert((repository, hash));
                }
            }
            self.metadata_blocks.insert(visited);
        }
        Ok(())
    }
}

/// `read` as `None` if it failed as the store doesn't hold something.
fn absent_as_none<T>(read: Result<T, StateError>) -> Result<Option<T>, StateError> {
    match read {
        Ok(read) => Ok(Some(read)),
        Err(err)
            if err.is_not_found() || err.is_address_not_found() || err.is_payload_not_found() =>
        {
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// The content of each file in use in `block`.
fn file_contents(block: &NodeBlock) -> Vec<Hash> {
    let block = block.read();
    (0..BLOCK_NODE_COUNT)
        .filter(|&index| {
            let node = block.node(index);
            node.is_file() && !node.address.hash.is_zero() && block.is_node_in_use(index)
        })
        .map(|index| block.node(index).address.hash)
        .collect()
}

/// The metadata `metadata_block` holds for the nodes in use in `block`.
fn metadata_in_use(block: &NodeBlock, metadata_block: &NodeFileMetadataBlockData) -> Vec<Hash> {
    let block = block.read();
    metadata_block
        .node
        .iter()
        .enumerate()
        .filter(|(index, node)| !node.metadata.is_zero() && block.is_node_in_use(*index))
        .map(|(_, node)| node.metadata)
        .collect()
}

/// The fragments the list at `address` names.
async fn read_list(
    repository: Arc<RepositoryContext>,
    address: Address,
) -> Result<Vec<Hash>, StateError> {
    let options = immutable::read_options_from_repository(&repository);
    let id = repository.id;
    let (_, list) = immutable::load_raw(repository, address, options)
        .await
        .forward_with::<StateError, _>(|| {
            format!("reading the fragment list {address} of repository {id}")
        })?;
    if list.is_empty() || list.len() % size_of::<FragmentReference>() != 0 {
        return Err(StateError::internal(format!(
            "The fragment list {address} of repository {id} has an invalid size"
        )));
    }
    let list = list.to_aligned::<FragmentReference>();
    Ok(list
        .as_type_slice::<FragmentReference>()
        .iter()
        .map(|fragment| fragment.hash)
        .collect())
}
