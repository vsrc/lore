// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Garbage collection of a server's local stores.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::test_util::TempDir;
use lore_revision::branch;
use lore_revision::branch::BranchLatestStatus;
use lore_revision::commit::commit_in_memory_revision;
use lore_revision::immutable;
use lore_revision::link::LinkFlags;
use lore_revision::lore::BranchId;
use lore_revision::lore::RepositoryId;
use lore_revision::metadata::Metadata;
use lore_revision::node::Node;
use lore_revision::node::ROOT_NODE;
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryMetadata;
use lore_revision::state::Collection;
use lore_revision::state::State;
use lore_revision::state::collect_fragments;
use lore_revision::test_util::in_memory;
use lore_server::gc::GcArgs;
use lore_server::gc::GcReport;
use lore_server::gc::collect;
use lore_server::gc::collect_at;
use lore_server::gc::parse_window;
use lore_storage::Address;
use lore_storage::Context;
use lore_storage::FlushOptions;
use lore_storage::Hash;
use lore_storage::ImmutableStore;
use lore_storage::KeyType;
use lore_storage::MutableStore;
use lore_storage::StoreObliterateStats;
use lore_storage::local::immutable_store::ImmutableStoreSettings;
use lore_storage::local::immutable_store::LocalImmutableStore;

/// A run that frees everything unreferenced, however recent.
const NOW: GcArgs = GcArgs {
    dry_run: false,
    safety_window: Duration::ZERO,
};

/// The stores of a server, on disk.
struct Server {
    immutable: Arc<LocalImmutableStore>,
    mutable: Arc<dyn MutableStore>,
}

fn mutable_settings() -> lore_storage::MutableStoreSettings {
    lore_storage::MutableStoreSettings {
        authoritative: true,
        ..Default::default()
    }
}

impl Server {
    async fn open(dir: &Path) -> Self {
        let immutable = LocalImmutableStore::new(
            Some(dir.to_path_buf()),
            ImmutableStoreSettings {
                protect_local_fragment: false,
                implicit_durable_stored: true,
                isolate_partitions: true,
                reuse_state_across_holds: true,
                ..Default::default()
            },
        )
        .await
        .expect("the immutable store opens");
        let mutable = lore_storage::local::mutable_store::create(
            Some(dir),
            mutable_settings(),
            Arc::clone(&immutable) as Arc<dyn ImmutableStore>,
        )
        .await
        .expect("the mutable store opens");
        Self { immutable, mutable }
    }

    /// Writes everything to disk and closes the stores.
    async fn close(self) {
        Arc::clone(&self.immutable)
            .flush(FlushOptions::SYNC_DATA)
            .await
            .expect("the immutable store flushes");
        Arc::clone(&self.mutable)
            .flush(FlushOptions::SYNC_DATA)
            .await
            .expect("the mutable store flushes");
    }

    /// A context on a partition no name maps to.
    fn partition(&self, id: RepositoryId) -> Arc<RepositoryContext> {
        in_memory::repository_in(
            Arc::clone(&self.immutable) as Arc<dyn ImmutableStore>,
            Arc::clone(&self.mutable),
            id,
        )
    }

    /// A new repository named `name`.
    async fn repository(&self, name: &str) -> Arc<RepositoryContext> {
        let id = RepositoryId::from(uuid::Uuid::now_v7());
        let context = self.partition(id);
        let metadata = repository::metadata_store(
            context.clone(),
            RepositoryMetadata {
                name: name.to_string(),
                ..Default::default()
            },
        )
        .await
        .expect("the repository metadata stores");
        repository::metadata_store_hash(context.clone(), metadata)
            .await
            .expect("the metadata pointer stores");
        repository::bind_name_to_id(context.clone(), name, id)
            .await
            .expect("the name binds");
        context
    }

    /// Removes what the server removes when a repository is deleted.
    async fn delete_repository(&self, context: &Arc<RepositoryContext>, name: &str) {
        repository::unbind_name_to_id(context.clone(), name, context.id)
            .await
            .expect("the name unbinds");
        repository::metadata_store_hash(context.clone(), Hash::default())
            .await
            .expect("the metadata pointer clears");
    }

    async fn collect(&self, args: &GcArgs) -> anyhow::Result<GcReport> {
        collect(Arc::clone(&self.immutable), Arc::clone(&self.mutable), args).await
    }

    async fn collect_now(&self) -> GcReport {
        self.collect(&NOW).await.expect("the collection succeeds")
    }

    async fn held(&self) -> BTreeSet<(RepositoryId, Hash)> {
        self.immutable
            .content_index()
            .await
            .expect("the index reads")
            .into_keys()
            .collect()
    }
}

/// Content of `size` bytes that doesn't compress, different for each `seed`.
fn content(seed: &str, size: usize) -> Bytes {
    let mut bytes = Vec::with_capacity(size + 32);
    let mut block = 0u64;
    while bytes.len() < size {
        bytes.extend_from_slice(blake3::hash(format!("{seed} {block}").as_bytes()).as_bytes());
        block += 1;
    }
    bytes.truncate(size);
    bytes.into()
}

async fn write(repository: &Arc<RepositoryContext>, content: &Bytes) -> Address {
    immutable::write(
        repository.clone(),
        Context::from(uuid::Uuid::now_v7()),
        content.clone(),
        lore_storage::WriteOptions::default(),
    )
    .await
    .expect("the content writes")
}

async fn readable(repository: &Arc<RepositoryContext>, address: Address, content: &Bytes) -> bool {
    immutable::read(
        repository.clone(),
        address,
        None,
        immutable::read_options_from_repository(repository),
    )
    .await
    .is_ok_and(|read| read == content)
}

/// Commits a revision of `branch` on `parent` that adds a file holding `content`, and answers the
/// revision and the content's address.
async fn commit_file(
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    parent: Hash,
    name: &str,
    content: &Bytes,
) -> (Hash, Address) {
    let address = write(repository, content).await;
    let state = state_on(repository, parent).await;
    let node = Node {
        size: content.len() as u64,
        address,
        ..in_memory::file(name)
    };
    in_memory::add(&state, repository.clone(), ROOT_NODE, node, name).await;
    let revision = in_memory::commit(repository, &state, parent, branch).await;
    (revision, address)
}

async fn state_on(repository: &Arc<RepositoryContext>, parent: Hash) -> Arc<State> {
    if parent.is_zero() {
        State::new()
    } else {
        in_memory::revision_state(repository, parent).await
    }
}

async fn delete_branch(repository: &Arc<RepositoryContext>, branch: BranchId) {
    branch::purge::remove_keys(repository.clone(), branch)
        .await
        .expect("the branch keys go");
}

/// Runs `$body` with a [`Server`] in a new directory.
macro_rules! with_server {
    (|$server:ident, $dir:ident| $body:expr) => {{
        let $dir = TempDir::new("server-gc-");
        let execution =
            lore_server::util::setup_execution("test", String::default(), String::default());
        Box::pin(LORE_CONTEXT.scope(execution, async {
            let $server = Server::open($dir.path()).await;
            $body
        }))
        .await
    }};
}

const FILE: usize = 100_000;
/// Large enough to be stored as a list of fragments.
const LARGE_FILE: usize = 3_000_000;

#[tokio::test]
async fn frees_a_deleted_branch_and_keeps_the_rest() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let (main, feature) = (in_memory::branch_id(), in_memory::branch_id());
        let kept = content("kept", LARGE_FILE);
        let freed = content("freed", LARGE_FILE);
        let (base, kept_at) =
            commit_file(&repository, main, Hash::default(), "kept.bin", &kept).await;
        let (_, freed_at) = commit_file(&repository, feature, base, "freed.bin", &freed).await;
        delete_branch(&repository, feature).await;

        let report = server.collect_now().await;

        let usage = report.repositories[&repository.id].usage;
        assert!(usage.removed_bytes >= LARGE_FILE as u64, "{usage:?}");
        let reclaimed = report.reclaimed.expect("the run wasn't a dry run");
        assert_eq!(
            reclaimed.size_before - reclaimed.size_after,
            usage.removed_bytes,
            "{reclaimed:?}"
        );
        assert_eq!(reclaimed.kept_packfiles, 0);

        let id = repository.id;
        drop(repository);
        server.close().await;
        let server = Server::open(dir.path()).await;
        let repository = server.partition(id);
        assert!(readable(&repository, kept_at, &kept).await);
        assert!(!readable(&repository, freed_at, &freed).await);
        assert!(!server.held().await.contains(&(id, freed_at.hash)));

        let again = server.collect_now().await;
        assert_eq!(again.total().removed_entries, 0);
    });
}

/// Less than a tenth of the stored bytes is reclaimed too.
#[tokio::test]
async fn frees_a_small_part_of_the_store() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let (main, feature) = (in_memory::branch_id(), in_memory::branch_id());
        let (base, _) = commit_file(
            &repository,
            main,
            Hash::default(),
            "kept.bin",
            &content("kept", LARGE_FILE),
        )
        .await;
        commit_file(&repository, feature, base, "f.bin", &content("f", 10_000)).await;
        delete_branch(&repository, feature).await;

        let report = server.collect_now().await;

        let reclaimed = report.reclaimed.expect("the run wasn't a dry run");
        assert_eq!(
            reclaimed.size_before - reclaimed.size_after,
            report.total().removed_bytes
        );
        assert!(report.total().removed_bytes >= 10_000);
    });
}

/// A branch with a latest revision and no name is an archived one.
#[tokio::test]
async fn keeps_an_archived_branch() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let archived = in_memory::branch_id();
        let file = content("archived", FILE);
        let (_, address) =
            commit_file(&repository, archived, Hash::default(), "a.bin", &file).await;

        let report = server.collect_now().await;

        assert!(report.total().removed_bytes < FILE as u64, "{report:?}");
        assert!(readable(&repository, address, &file).await);
    });
}

#[tokio::test]
async fn keeps_the_history_of_a_merged_branch_after_its_delete() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let (main, feature) = (in_memory::branch_id(), in_memory::branch_id());
        let (base, _) = commit_file(
            &repository,
            main,
            Hash::default(),
            "base.bin",
            &content("base", FILE),
        )
        .await;
        let file = content("merged", FILE);
        let (other, address) = commit_file(&repository, feature, base, "m.bin", &file).await;
        commit_in_memory_revision(
            repository.clone(),
            &in_memory::token(),
            in_memory::revision_state(&repository, base).await,
            in_memory::metadata_on(main),
            base,
            other,
            main,
        )
        .await
        .expect("the merge commits");
        delete_branch(&repository, feature).await;

        server.collect_now().await;

        assert!(readable(&repository, address, &file).await);
        in_memory::revision_state(&repository, other).await;
    });
}

/// Payloads are shared between repositories, entries aren't.
#[tokio::test]
async fn frees_a_deleted_repository_but_not_what_another_shares_with_it() {
    with_server!(|server, dir| {
        let deleted = server.repository("deleted").await;
        let other = server.repository("other").await;
        let shared = content("shared", FILE);
        let own = content("own", FILE);
        let branch = in_memory::branch_id();
        let (first, _) =
            commit_file(&deleted, branch, Hash::default(), "shared.bin", &shared).await;
        let (_, own_at) = commit_file(&deleted, branch, first, "own.bin", &own).await;
        let (_, shared_at) = commit_file(
            &other,
            in_memory::branch_id(),
            Hash::default(),
            "shared.bin",
            &shared,
        )
        .await;
        server.delete_repository(&deleted, "deleted").await;

        let report = server.collect_now().await;

        let usage = report.unknown[&deleted.id];
        assert_eq!(usage.removed_entries, usage.entries);
        assert!(usage.removed_bytes >= FILE as u64);
        assert!(usage.removed_bytes < 2 * FILE as u64, "{usage:?}");
        assert!(readable(&other, shared_at, &shared).await);
        assert!(!readable(&deleted, own_at, &own).await);
    });
}

/// A delete that stopped after the name went leaves a repository that still has metadata.
#[tokio::test]
async fn keeps_a_repository_without_a_name() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let file = content("kept", FILE);
        let (_, address) = commit_file(
            &repository,
            in_memory::branch_id(),
            Hash::default(),
            "kept.bin",
            &file,
        )
        .await;
        repository::unbind_name_to_id(repository.clone(), "game", repository.id)
            .await
            .expect("the name unbinds");

        server.collect_now().await;

        assert!(readable(&repository, address, &file).await);
    });
}

#[tokio::test]
async fn keeps_unreferenced_content_within_the_safety_window() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let uploading = content("uploading", LARGE_FILE);
        let address = write(&repository, &uploading).await;

        let report = server
            .collect(&GcArgs {
                safety_window: Duration::from_secs(60),
                ..NOW
            })
            .await
            .expect("the collection succeeds");

        assert!(report.recent > 1, "{report:?}");
        assert_eq!(report.total().removed_entries, 0);
        assert!(readable(&repository, address, &uploading).await);

        server.collect_now().await;
        assert!(!readable(&repository, address, &uploading).await);
    });
}

/// Commits two revisions that no branch holds, the first outside of [`SHORT`] and the second within
/// it, and answers the second, and the address of the file that the first one added.
async fn old_and_recent(repository: &Arc<RepositoryContext>, old: &Bytes) -> (Hash, Address) {
    let branch = in_memory::branch_id();
    let (first, address) = commit_file(repository, branch, Hash::default(), "old.bin", old).await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    let (second, _) =
        commit_file(repository, branch, first, "new.bin", &content("new", FILE)).await;
    delete_branch(repository, branch).await;
    (second, address)
}

const SHORT: GcArgs = GcArgs {
    dry_run: false,
    safety_window: Duration::from_secs(4),
};

/// A server takes a revision it holds to be complete, as when a pushed merge names it.
#[tokio::test]
async fn keeps_what_a_revision_within_the_safety_window_reaches() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let file = content("old", LARGE_FILE);
        let (recent, old_at) = old_and_recent(&repository, &file).await;

        server
            .collect(&SHORT)
            .await
            .expect("the collection succeeds");

        in_memory::revision_state(&repository, recent).await;
        assert!(readable(&repository, old_at, &file).await);
    });
}

/// An upload that stopped part way leaves a revision without everything it references. The server
/// would take it to be complete if it stayed. Its parent is complete.
#[tokio::test]
async fn drops_an_incomplete_revision_within_the_safety_window() {
    with_server!(|server, dir| {
        // Each repository lacks another one of the items that its recent revision adds.
        const ITEMS: usize = 5;
        let file = content("old", FILE);
        let mut uploads = vec![];
        for item in 0..ITEMS {
            let repository = server.repository(&format!("game {item}")).await;
            let file = file.clone();
            uploads.push(async move {
                let (recent, old_at) = old_and_recent(&repository, &file).await;
                (repository, recent, old_at)
            });
        }
        let uploads = futures::future::join_all(uploads).await;
        let mut parents = vec![];
        for (item, (repository, recent, _)) in uploads.iter().enumerate() {
            let state = in_memory::revision_state(repository, *recent).await;
            let parent = state.parent_self();
            parents.push(parent);
            let added = collect_fragments(
                repository.clone(),
                in_memory::revision_state(repository, parent).await,
                state,
                Collection::All,
                Arc::default(),
            )
            .await
            .expect("the revision reads");
            let lost = added
                .iter()
                .filter(|address| address.hash != *recent)
                .nth(item)
                .expect("the revision adds that many items")
                .hash;
            let id = repository.id;
            server
                .immutable
                .remove_entries(|entry| entry.partition != id || entry.address.hash != lost)
                .await
                .expect("the entry goes");
        }

        server
            .collect(&SHORT)
            .await
            .expect("the collection succeeds");

        let held = server.held().await;
        for (item, (repository, recent, old_at)) in uploads.iter().enumerate() {
            assert!(!held.contains(&(repository.id, *recent)), "without {item}");
            assert!(held.contains(&(repository.id, parents[item])));
            assert!(readable(repository, *old_at, &file).await);
        }
    });
}

#[tokio::test]
async fn a_dry_run_reports_and_changes_nothing() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        write(&repository, &content("unreferenced", FILE)).await;
        let held = server.held().await;
        let size = server.immutable.packstore_total_size().await;

        let report = server
            .collect(&GcArgs {
                dry_run: true,
                ..NOW
            })
            .await
            .expect("the dry run succeeds");

        assert!(report.total().removed_bytes >= FILE as u64);
        assert!(report.reclaimed.is_none());
        assert_eq!(server.held().await, held);
        assert_eq!(server.immutable.packstore_total_size().await, size);
    });
}

/// A file no revision of the store can serve must stop the run, as the index may be damaged.
#[tokio::test]
async fn stops_when_kept_content_is_missing() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let branch = in_memory::branch_id();
        let (first, lost) = commit_file(
            &repository,
            branch,
            Hash::default(),
            "lost.bin",
            &content("lost", FILE),
        )
        .await;
        commit_file(&repository, branch, first, "b.bin", &content("b", FILE)).await;
        write(&repository, &content("unreferenced", FILE)).await;
        server
            .immutable
            .remove_entries(|entry| entry.address.hash != lost.hash)
            .await
            .expect("the entry goes");
        let held = server.held().await;

        server
            .collect(&NOW)
            .await
            .expect_err("missing content stops the run");

        assert_eq!(server.held().await, held);
    });
}

/// As [`stops_when_kept_content_is_missing`], for one fragment of a file.
#[tokio::test]
async fn stops_when_a_fragment_of_kept_content_is_missing() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let before = server.held().await;
        let address = write(&repository, &content("large", LARGE_FILE)).await;
        let fragment = *server
            .held()
            .await
            .iter()
            .find(|held| !before.contains(held) && held.1 != address.hash)
            .expect("the content is stored as fragments");
        let state = State::new();
        let node = Node {
            size: LARGE_FILE as u64,
            address,
            ..in_memory::file("large.bin")
        };
        in_memory::add(&state, repository.clone(), ROOT_NODE, node, "large.bin").await;
        in_memory::commit(&repository, &state, Hash::default(), in_memory::branch_id()).await;
        server.collect_now().await;
        server
            .immutable
            .remove_entries(|entry| entry.address.hash != fragment.1)
            .await
            .expect("the entry goes");

        server
            .collect(&NOW)
            .await
            .expect_err("a missing fragment stops the run");
    });
}

/// The index of another server, or an empty one, must not make everything garbage.
#[tokio::test]
async fn stops_when_the_store_knows_no_repository() {
    with_server!(|server, dir| {
        let stray = server.partition(RepositoryId::from(uuid::Uuid::now_v7()));
        let file = content("stray", FILE);
        let address = write(&stray, &file).await;

        server
            .collect(&NOW)
            .await
            .expect_err("a store without repositories isn't collected");

        assert!(readable(&stray, address, &file).await);
    });
}

#[tokio::test]
async fn keeps_the_revision_a_link_is_pinned_to() {
    with_server!(|server, dir| {
        let linking = server.repository("linking").await;
        let linked = server.repository("linked").await;
        let file = content("linked", FILE);
        let branch = in_memory::branch_id();
        let (pin, address) = commit_file(&linked, branch, Hash::default(), "l.bin", &file).await;
        let newer = content("newer", FILE);
        let (_, newer_at) = commit_file(&linked, branch, pin, "n.bin", &newer).await;
        delete_branch(&linked, branch).await;
        commit_link(&linking, linked.id, pin).await;

        server.collect_now().await;

        assert!(readable(&linked, address, &file).await);
        assert!(!readable(&linked, newer_at, &newer).await);
    });
}

/// A link into a repository of another server has nothing here to keep, and one into a repository
/// of this server that has lost the revision has.
#[tokio::test]
async fn stops_at_a_lost_pin_only_in_a_repository_it_holds() {
    with_server!(|server, dir| {
        let linking = server.repository("linking").await;
        let elsewhere = RepositoryId::from(uuid::Uuid::now_v7());
        commit_link(&linking, elsewhere, Hash::from_u64(7)).await;
        let report = server.collect_now().await;
        assert_eq!(report.dangling.len(), 1);

        let linked = server.repository("linked").await;
        commit_link(&linking, linked.id, Hash::from_u64(8)).await;
        server
            .collect(&NOW)
            .await
            .expect_err("a lost pin stops the run");
    });
}

async fn commit_link(repository: &Arc<RepositoryContext>, linked: RepositoryId, pin: Hash) {
    let state = State::new();
    let node = in_memory::add(
        &state,
        repository.clone(),
        ROOT_NODE,
        in_memory::link_node("link", linked, pin),
        "link",
    )
    .await;
    state
        .link_add(
            repository.clone(),
            linked,
            BranchId::default(),
            pin,
            node,
            LinkFlags::NoFlags,
        )
        .await
        .expect("the link registers");
    in_memory::commit(repository, &state, Hash::default(), in_memory::branch_id()).await;
}

/// Whether a repository owns the partition or not.
#[tokio::test]
async fn keeps_content_published_under_a_key() {
    with_server!(|server, dir| {
        server.repository("game").await;
        let partition = server.partition(RepositoryId::from(uuid::Uuid::now_v7()));
        let published = content("published", LARGE_FILE);
        let stray = content("stray", FILE);
        let published_at = write(&partition, &published).await;
        let stray_at = write(&partition, &stray).await;
        Arc::clone(&server.mutable)
            .store(
                partition.id,
                Hash::from_u64(1),
                published_at.hash,
                KeyType::Resolve,
            )
            .await
            .expect("the key stores");

        let report = server.collect_now().await;

        assert!(report.unknown.contains_key(&partition.id));
        assert!(readable(&partition, published_at, &published).await);
        assert!(!readable(&partition, stray_at, &stray).await);
    });
}

/// The tombstone is what keeps obliterated content from being stored again.
#[tokio::test]
async fn keeps_tombstones_and_runs_with_obliterated_content() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let (main, deleted) = (in_memory::branch_id(), in_memory::branch_id());
        let (base, kept) =
            commit_file(&repository, main, Hash::default(), "k", &content("k", FILE)).await;
        let (_, unreferenced) =
            commit_file(&repository, deleted, base, "u", &content("u", FILE)).await;
        delete_branch(&repository, deleted).await;
        for address in [kept, unreferenced] {
            Arc::clone(&server.immutable)
                .obliterate(
                    repository.id,
                    address,
                    Arc::new(StoreObliterateStats::default()),
                )
                .await
                .expect("the content obliterates");
        }

        server.collect_now().await;

        let index = server
            .immutable
            .content_index()
            .await
            .expect("the index reads");
        for address in [kept, unreferenced] {
            assert!(index[&(repository.id, address.hash)].obliterated);
        }
    });
}

/// Stores `metadata` as that of `branch`, and answers its hash.
async fn store_branch_metadata(
    server: &Server,
    repository: &Arc<RepositoryContext>,
    branch: BranchId,
    metadata: Metadata,
) -> Hash {
    let hash = metadata
        .serialize(repository.clone())
        .await
        .expect("the metadata stores");
    let (key, key_type) =
        branch::mutable_key(repository.salt(), branch::METADATA, repository.id, branch);
    Arc::clone(&server.mutable)
        .store(repository.id, key, hash, key_type)
        .await
        .expect("the key stores");
    hash
}

/// The metadata of a branch, and a file a value of it names.
#[tokio::test]
async fn keeps_what_branch_metadata_names() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let branch = in_memory::branch_id();
        let icon = content("icon", FILE);
        let icon_at = write(&repository, &icon).await;
        let mut metadata = Metadata::new();
        metadata
            .set_address("icon", icon_at)
            .expect("the value sets");
        let hash = store_branch_metadata(&server, &repository, branch, metadata).await;

        server.collect_now().await;

        assert!(readable(&repository, icon_at, &icon).await);
        assert!(server.held().await.contains(&(repository.id, hash)));
    });
}

/// A published revision keeps its history, as any other does.
#[tokio::test]
async fn keeps_what_a_revision_in_metadata_reaches() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let deleted = in_memory::branch_id();
        let file = content("named", FILE);
        let (first, address) =
            commit_file(&repository, deleted, Hash::default(), "named.bin", &file).await;
        let (named, _) =
            commit_file(&repository, deleted, first, "b.bin", &content("b", FILE)).await;
        delete_branch(&repository, deleted).await;
        let branch = in_memory::branch_id();
        let mut metadata = Metadata::new();
        metadata
            .set_address("reviewed", Address::zero_context_hash(named))
            .expect("the value sets");
        store_branch_metadata(&server, &repository, branch, metadata).await;

        server.collect_now().await;

        assert!(readable(&repository, address, &file).await);
    });
}

/// A client creates a branch before it uploads the revision the branch starts at, so a push that
/// stopped there leaves a branch that names a revision the store never held. A lost revision of a
/// branch that has pushed ones still stops the run.
#[tokio::test]
async fn runs_with_a_branch_whose_first_push_never_arrived() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let branch = in_memory::branch_id();
        let absent = Hash::hash_buffer(b"never uploaded");
        let mut metadata = Metadata::new();
        metadata
            .set_context(branch::ID, branch)
            .expect("the id sets");
        metadata
            .set_context(branch::PARENT_DEPRECATED, in_memory::branch_id())
            .expect("the parent sets");
        metadata
            .set_hash(branch::BRANCH_POINT_DEPRECATED, absent)
            .expect("the branch point sets");
        store_branch_metadata(&server, &repository, branch, metadata).await;
        let move_to = async |previous: Hash, latest: Hash| {
            branch::store_latest(
                repository.clone(),
                branch,
                previous,
                latest,
                BranchLatestStatus::Convergent,
            )
            .await
            .expect("the branch moves");
        };
        move_to(Hash::default(), absent).await;

        let report = server.collect_now().await;

        assert!(
            report
                .dangling
                .iter()
                .any(|note| note.contains(&absent.to_string())),
            "{report:?}"
        );

        move_to(absent, Hash::hash_buffer(b"lost")).await;
        server
            .collect(&NOW)
            .await
            .expect_err("a lost latest revision stops the run");
    });
}

/// A branch moved back keeps only what it still reaches.
#[tokio::test]
async fn frees_revisions_a_branch_was_moved_back_from() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        let branch = in_memory::branch_id();
        let (first, _) = commit_file(
            &repository,
            branch,
            Hash::default(),
            "a",
            &content("a", FILE),
        )
        .await;
        let file = content("b", FILE);
        let (second, address) = commit_file(&repository, branch, first, "b", &file).await;
        branch::store_latest(
            repository.clone(),
            branch,
            second,
            first,
            BranchLatestStatus::Convergent,
        )
        .await
        .expect("the branch moves");

        server.collect_now().await;

        assert!(!readable(&repository, address, &file).await);
    });
}

#[tokio::test]
async fn collects_stores_by_path_only_while_nothing_uses_them() {
    with_server!(|server, dir| {
        let repository = server.repository("game").await;
        write(&repository, &content("unreferenced", FILE)).await;
        drop(repository);
        let held = Arc::clone(&server.immutable)
            .hold_for_command()
            .await
            .expect("the store claims");

        collect_at(dir.path(), dir.path(), mutable_settings(), &NOW)
            .await
            .expect_err("a store in use isn't collected");

        drop(held);
        server.close().await;
        let report = collect_at(dir.path(), dir.path(), mutable_settings(), &NOW)
            .await
            .expect("the collection succeeds");
        assert!(report.total().removed_bytes >= FILE as u64);

        let absent = dir.path().join("absent");
        collect_at(&absent, &absent, mutable_settings(), &NOW)
            .await
            .expect_err("a path without a store isn't collected");
        assert!(!absent.exists());
    });
}

#[test]
fn parses_a_safety_window() {
    assert_eq!(parse_window("0s"), Ok(Duration::ZERO));
    assert_eq!(parse_window("90s"), Ok(Duration::from_secs(90)));
    assert_eq!(parse_window("30m"), Ok(Duration::from_secs(1800)));
    assert_eq!(parse_window("2h"), Ok(Duration::from_secs(7200)));
    assert_eq!(parse_window("1d"), Ok(Duration::from_secs(86400)));
    for invalid in ["", "2", "h", "-1h", "2 h", "2é", "99999999999999999999d"] {
        assert!(parse_window(invalid).is_err(), "{invalid}");
    }
}
