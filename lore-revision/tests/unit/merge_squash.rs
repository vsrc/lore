// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
// A squash merge: a branch merge that commits as one revision with the merged tree and the first
// parent only.
//
// Each test drives the production merge and commit, and reads the resulting revision's parents,
// tree and metadata back off its state.

#![allow(clippy::disallowed_methods)] // Test fixtures write to the filesystem outside the repo write-token discipline.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use lore_base::types::Hash;
use lore_revision::branch;
use lore_revision::branch::merge::MergeError;
use lore_revision::branch::merge::MergeScope;
use lore_revision::branch::merge::MergeStartOptions;
use lore_revision::branch::merge::MergeType;
use lore_revision::commit;
use lore_revision::commit::CommitOptions;
use lore_revision::file;
use lore_revision::interface::LoreArray;
use lore_revision::interface::LoreString;
use lore_revision::lore::BranchId;
use lore_revision::lore::LORE_CONTEXT;
use lore_revision::lore::RepositoryId;
use lore_revision::lore::runtime;
use lore_revision::metadata;
use lore_revision::metadata::Metadata;
use lore_revision::metadata::MetadataInherit;
use lore_revision::node::NodeFlags;
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryWriteToken;
use lore_revision::stage;
use lore_revision::stage::StageOptions;
use lore_revision::state::State;

use crate::helper::*;

/// `merge_start_squash` reads the remote unless `globals.offline` is set.
async fn offline_execution() -> Arc<lore_revision::interface::ExecutionContext> {
    let _ = test_store_create().await.expect("Failed to create stores");
    let execution = Arc::new(lore_revision::interface::ExecutionContext::new_client(
        lore_revision::interface::LoreGlobalArgs::default().set_offline(),
        lore_revision::relay::EventDispatcher::no_dispatch(),
    ));
    execution.set_user_id("operator@example.com").await;
    execution
}

/// Runs the future `test` makes in the Lore runtime with an offline execution context. The future
/// is boxed here, as the merge and commit futures it holds are large.
pub(crate) async fn run_offline<T, F>(test: T)
where
    T: FnOnce() -> F,
    F: Future<Output = ()> + Send + 'static,
{
    let execution = offline_execution().await;
    runtime()
        .spawn(LORE_CONTEXT.scope(execution, Box::pin(test())))
        .await
        .expect("test task panicked");
}

pub(crate) struct Fixture {
    pub(crate) repository: Arc<RepositoryContext>,
    pub(crate) write_token: RepositoryWriteToken,
    pub(crate) repo_path: PathBuf,
    pub(crate) main_branch_id: BranchId,
    _tempdir: TempDir,
}

impl Fixture {
    pub(crate) async fn new() -> Self {
        let repository_id = RepositoryId::from(uuid::Uuid::now_v7());
        let tempdir = generate_tempdir();
        let repo_path = tempdir.to_path_buf();
        std::fs::create_dir_all(repo_path.as_path()).expect("Create repo directory failed");

        let main_branch_id = BranchId::from(uuid::Uuid::now_v7());
        let write_token = repository::RepositoryWriteToken::acquire(repo_path.as_path()).await;
        let repository = repository::create_local(
            repo_path.as_path(),
            &write_token,
            repository_id,
            main_branch_id,
            branch::DEFAULT_DEFAULT_NAME.to_string(),
            repository::RepositoryConfig::default(),
            false,
        )
        .await
        .expect("Failed to initialize repository");

        Self {
            repository,
            write_token,
            repo_path,
            main_branch_id,
            _tempdir: tempdir,
        }
    }

    pub(crate) fn write_file(&self, relative: &str, content: &[u8]) {
        let mut file =
            std::fs::File::create(self.repo_path.join(relative)).expect("Failed to create file");
        file.write_all(content).expect("Failed to write file");
    }

    pub(crate) fn delete_file(&self, relative: &str) {
        let _ = std::fs::remove_file(self.repo_path.join(relative));
    }

    pub(crate) fn read_file(&self, relative: &str) -> Option<Vec<u8>> {
        std::fs::read(self.repo_path.join(relative)).ok()
    }

    pub(crate) async fn stage_and_commit(&self, message: &str) -> Hash {
        self.stage().await;
        self.commit(message).await
    }

    pub(crate) async fn stage(&self) {
        file::stage::stage(
            self.repository.clone(),
            &self.write_token,
            LoreArray::from_vec(vec![LoreString::from(&self.repo_path)]),
            StageOptions {
                case_change: stage::StageCaseChange::Error,
                node_flags: NodeFlags::NoFlags,
                file_id: None,
                no_children: false,
                scan: true,
            },
        )
        .await
        .expect("Failed to stage repository");
    }

    pub(crate) async fn commit(&self, message: &str) -> Hash {
        self.try_commit(message)
            .await
            .expect("Failed to commit revision")
    }

    pub(crate) async fn try_commit(&self, message: &str) -> Result<Hash, commit::CommitError> {
        commit::commit_boxed(
            self.repository.clone(),
            &self.write_token,
            CommitOptions {
                message: message.to_string(),
                link_messages: std::collections::HashMap::new(),
                link: None,
                layer_messages: std::collections::HashMap::new(),
                layer: None,
            },
        )
        .await
    }

    /// Main and a branch `feature` that both change `shared.txt` from `base`, so that a merge
    /// of `feature` into main conflicts. Answers the branch and main's latest revision.
    pub(crate) async fn conflicting_branch(&self) -> (BranchId, Hash) {
        self.write_file("shared.txt", b"base\n");
        let base = self.stage_and_commit("base").await;

        let feature = self.create_branch("feature").await;
        self.write_file("shared.txt", b"feature\n");
        self.stage_and_commit("feature edit").await;

        self.switch_to(self.main_branch_id, base).await;
        self.write_file("shared.txt", b"main\n");
        (feature, self.stage_and_commit("main edit").await)
    }

    pub(crate) fn shared_path(&self) -> LoreArray<LoreString> {
        LoreArray::from_vec(vec![LoreString::from(&self.repo_path.join("shared.txt"))])
    }

    pub(crate) async fn create_branch(&self, name: &str) -> BranchId {
        branch::create::create(
            self.repository.clone(),
            &self.write_token,
            name.to_string(),
            None,
            String::new(),
            None,
            false,
        )
        .await
        .expect("Failed to create branch");
        let (_revision, branch_id) =
            lore_revision::instance::load_current_anchor_boxed(&self.repository)
                .await
                .expect("Failed to load current anchor after branch create");
        branch_id
    }

    pub(crate) async fn switch_to(&self, branch_id: BranchId, revision: Hash) {
        lore_revision::instance::store_current_anchor_branch(&self.repository, branch_id)
            .await
            .expect("Failed to store anchor branch");
        lore_revision::instance::store_current_anchor(&self.repository, revision)
            .await
            .expect("Failed to store anchor revision");
    }

    pub(crate) async fn squash(
        &self,
        branch: BranchId,
        message: &str,
        no_commit: bool,
        scope: MergeScope,
    ) -> Result<Hash, MergeError> {
        Box::pin(branch::merge::merge_start_squash(
            self.repository.clone(),
            &self.write_token,
            branch,
            MergeStartOptions {
                message: message.to_string(),
                link_messages: std::collections::HashMap::new(),
                no_commit,
                scope,
                inherit_metadata: MetadataInherit::default(),
            },
        ))
        .await
    }

    pub(crate) async fn merge(&self, branch: BranchId, message: &str) -> Hash {
        Box::pin(branch::merge::merge_start(
            self.repository.clone(),
            &self.write_token,
            branch,
            MergeStartOptions {
                message: message.to_string(),
                link_messages: std::collections::HashMap::new(),
                no_commit: false,
                scope: MergeScope::MainOnly,
                inherit_metadata: MetadataInherit::default(),
            },
        ))
        .await
        .expect("merge failed")
    }

    pub(crate) async fn state(&self, revision: Hash) -> Arc<State> {
        State::deserialize(self.repository.clone(), revision)
            .await
            .expect("Failed to deserialize revision state")
    }

    pub(crate) async fn staged(&self) -> Option<Arc<State>> {
        let (_current, staged, _branch) =
            State::deserialize_current_and_staged(self.repository.clone())
                .await
                .expect("Failed to deserialize current and staged state");
        staged
    }

    pub(crate) async fn message_of(&self, revision: Hash) -> Option<String> {
        let hash = self.state(revision).await.metadata_hash();
        if hash.is_zero() {
            return None;
        }
        Metadata::deserialize(self.repository.clone(), hash)
            .await
            .expect("Failed to deserialize revision metadata")
            .get_string(metadata::MESSAGE)
            .ok()
            .map(str::to_string)
    }
}

/// Main at `base`, and a branch `feature` on top of it whose two revisions add `keep.txt` and
/// `drop.txt`, then delete `drop.txt` again. The working tree is back on main at `base`.
pub(crate) struct FeatureBranch {
    pub(crate) fixture: Fixture,
    pub(crate) base: Hash,
    pub(crate) feature: BranchId,
    pub(crate) feature_latest: Hash,
}

pub(crate) async fn feature_branch() -> FeatureBranch {
    let fixture = Fixture::new().await;
    fixture.write_file("base.txt", b"base\n");
    let base = fixture.stage_and_commit("base").await;

    let feature = fixture.create_branch("feature").await;
    fixture.write_file("keep.txt", b"kept\n");
    fixture.write_file("drop.txt", b"dropped\n");
    fixture.stage_and_commit("add keep and drop").await;
    fixture.delete_file("drop.txt");
    let feature_latest = fixture.stage_and_commit("delete drop").await;

    fixture.switch_to(fixture.main_branch_id, base).await;
    fixture.delete_file("keep.txt");
    FeatureBranch {
        fixture,
        base,
        feature,
        feature_latest,
    }
}

/// The squash revision holds the branch's final tree, has main as its only parent, and keeps no
/// merge or squash flag.
#[tokio::test]
async fn a_squash_merge_commits_the_final_tree_on_the_first_parent_only() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            ..
        } = feature_branch().await;

        let squashed = fixture
            .squash(feature, "squash feature", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");

        let state = fixture.state(squashed).await;
        assert_eq!(state.parents(), [base, Hash::default()]);
        assert!(!state.is_merge() && !state.is_squash());
        assert_eq!(
            fixture.read_file("keep.txt").as_deref(),
            Some(&b"kept\n"[..])
        );
        assert_eq!(fixture.read_file("drop.txt"), None);
        assert_eq!(
            fixture.message_of(squashed).await.as_deref(),
            Some("squash feature")
        );
    })
    .await;
}

/// Without a message, the squash revision's message names the source branch's latest revision,
/// which it doesn't link to.
#[tokio::test]
async fn a_squash_merge_without_a_message_names_the_squashed_revision() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            feature,
            feature_latest,
            ..
        } = feature_branch().await;

        let squashed = fixture
            .squash(feature, "", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");

        let message = fixture.message_of(squashed).await.unwrap_or_default();
        assert!(
            message.contains(&feature_latest.to_string()),
            "the message must name the squashed revision: {message}"
        );
    })
    .await;
}

/// `MergeScope::All` on a repository with no links squashes the main repository.
#[tokio::test]
async fn a_squash_merge_of_a_repository_without_links_merges_the_whole_scope() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            ..
        } = feature_branch().await;

        let squashed = fixture
            .squash(feature, "squash", false, MergeScope::All)
            .await
            .expect("squash merge failed");

        assert_eq!(
            fixture.state(squashed).await.parents(),
            [base, Hash::default()]
        );
    })
    .await;
}

/// With `no_commit`, the staged state is a branch merge with both parents and the squash flag.
/// The commit that follows drops the second parent, and without a message names the squashed
/// revision.
#[tokio::test]
async fn a_squash_staged_without_commit_commits_as_a_squash() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            feature_latest,
        } = feature_branch().await;

        fixture
            .squash(feature, "", true, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");

        let staged = fixture
            .staged()
            .await
            .expect("the squash must stage a state");
        assert_eq!(staged.parents(), [base, feature_latest]);
        assert!(staged.is_squash());
        assert_eq!(
            branch::merge::get_merge_type(&staged),
            MergeType::BranchMerge
        );

        let committed = fixture.commit("").await;
        let state = fixture.state(committed).await;
        assert_eq!(state.parents(), [base, Hash::default()]);
        assert!(!state.is_squash());
        let message = fixture.message_of(committed).await.unwrap_or_default();
        assert!(
            message.contains(&feature_latest.to_string()),
            "the message must name the squashed revision: {message}"
        );
    })
    .await;
}

/// Main and the branch change the same file. The squash stops on the conflict as a branch merge
/// does, is resolved as one, and still commits with the first parent only.
#[tokio::test]
async fn a_squash_with_a_conflict_resolves_and_commits_as_a_squash() {
    run_offline(|| async {
        let fixture = Fixture::new().await;
        let (feature, main_latest) = fixture.conflicting_branch().await;

        fixture
            .squash(feature, "", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");

        let staged = fixture
            .staged()
            .await
            .expect("the conflict must stage a state");
        assert!(staged.is_conflict() && staged.is_squash());
        assert_eq!(
            branch::merge::get_merge_type(&staged),
            MergeType::BranchMerge
        );

        branch::merge::merge_resolve_theirs(
            fixture.repository.clone(),
            &fixture.write_token,
            fixture.shared_path(),
        )
        .await
        .expect("resolving the conflict failed");

        let committed = fixture.commit("squash feature").await;
        assert_eq!(
            fixture.state(committed).await.parents(),
            [main_latest, Hash::default()]
        );
        assert_eq!(
            fixture.read_file("shared.txt").as_deref(),
            Some(&b"feature\n"[..])
        );
    })
    .await;
}

/// A squash resolved to the tree main already holds changes nothing, so its commit is refused as
/// an empty one, where a branch merge would commit for its second parent. The squash stays staged
/// for an abort.
#[tokio::test]
async fn a_squash_that_changes_nothing_does_not_commit() {
    run_offline(|| async {
        let fixture = Fixture::new().await;
        let (feature, _main_latest) = fixture.conflicting_branch().await;

        fixture
            .squash(feature, "", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");
        branch::merge::merge_resolve_mine(
            fixture.repository.clone(),
            &fixture.write_token,
            fixture.shared_path(),
        )
        .await
        .expect("resolving the conflict failed");

        let error = fixture
            .try_commit("squash feature")
            .await
            .expect_err("a squash that changes nothing must not commit");
        assert!(error.is_nothing_staged(), "unexpected error: {error}");
        assert!(
            fixture
                .staged()
                .await
                .is_some_and(|staged| staged.is_squash())
        );
        branch::merge::merge_abort(fixture.repository.clone(), MergeType::BranchMerge)
            .await
            .expect("aborting the squash failed");
    })
    .await;
}

/// A restarted squash re-runs the merge of a path and stays a squash.
#[tokio::test]
async fn a_restarted_squash_stays_a_squash() {
    run_offline(|| async {
        let fixture = Fixture::new().await;
        let (feature, main_latest) = fixture.conflicting_branch().await;

        fixture
            .squash(feature, "", false, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");
        branch::merge::merge_resolve_theirs(
            fixture.repository.clone(),
            &fixture.write_token,
            fixture.shared_path(),
        )
        .await
        .expect("resolving the conflict failed");
        branch::merge::merge_restart(
            fixture.repository.clone(),
            &fixture.write_token,
            fixture.shared_path(),
        )
        .await
        .expect("restarting the squash failed");

        let staged = fixture
            .staged()
            .await
            .expect("the restart must keep the staged state");
        assert!(staged.is_conflict() && staged.is_squash());

        branch::merge::merge_resolve_theirs(
            fixture.repository.clone(),
            &fixture.write_token,
            fixture.shared_path(),
        )
        .await
        .expect("resolving the conflict again failed");
        let committed = fixture.commit("squash feature").await;
        assert_eq!(
            fixture.state(committed).await.parents(),
            [main_latest, Hash::default()]
        );
    })
    .await;
}

/// An aborted squash leaves no staged merge, so the next merge of the branch is an ordinary one.
#[tokio::test]
async fn an_aborted_squash_leaves_no_squash_behind() {
    run_offline(|| async {
        let FeatureBranch {
            fixture,
            base,
            feature,
            feature_latest,
        } = feature_branch().await;

        fixture
            .squash(feature, "", true, MergeScope::MainOnly)
            .await
            .expect("squash merge failed");
        branch::merge::merge_abort(fixture.repository.clone(), MergeType::BranchMerge)
            .await
            .expect("aborting the squash failed");
        assert!(
            fixture
                .staged()
                .await
                .is_none_or(|staged| !staged.is_squash())
        );

        let merged = fixture.merge(feature, "merge feature").await;
        assert_eq!(
            fixture.state(merged).await.parents(),
            [base, feature_latest]
        );
    })
    .await;
}

/// A branch merged into itself reconciles divergent history, which needs both parents.
#[tokio::test]
async fn a_branch_does_not_squash_into_itself() {
    run_offline(|| async {
        let fixture = Fixture::new().await;
        fixture.write_file("base.txt", b"base\n");
        fixture.stage_and_commit("base").await;

        let error = fixture
            .squash(fixture.main_branch_id, "", false, MergeScope::MainOnly)
            .await
            .expect_err("a squash of a branch into itself must be refused");
        assert!(error.is_not_supported(), "unexpected error: {error}");
    })
    .await;
}

/// A linked repository merges with its own staged state and commit, which a squash doesn't
/// reach.
#[tokio::test]
async fn a_link_scoped_squash_is_refused() {
    run_offline(|| async {
        let FeatureBranch {
            fixture, feature, ..
        } = feature_branch().await;

        let error = fixture
            .squash(feature, "", false, MergeScope::Link("linked".to_string()))
            .await
            .expect_err("a link-scoped squash must be refused");
        assert!(error.is_not_supported(), "unexpected error: {error}");
        assert!(
            fixture
                .staged()
                .await
                .is_none_or(|staged| !staged.is_merge())
        );
    })
    .await;
}
