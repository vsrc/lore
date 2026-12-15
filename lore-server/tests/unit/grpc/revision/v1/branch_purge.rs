// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::collections::HashSet;
use std::sync::Arc;

use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::Hash;
use lore_proto::lore::revision::v1::BranchListRequest;
use lore_proto::lore::revision::v1::BranchPurgeRequest;
use lore_revision::branch;
use lore_revision::branch::protect;
use lore_revision::lore::BranchId;
use lore_revision::lore::RepositoryId;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::allow_all_repositories;
use lore_server::grpc::get_write_token;
use lore_server::grpc::revision::v1::branch_list;
use lore_server::grpc::revision::v1::branch_purge::*;
use lore_server::hooks::HookDispatcher;
use lore_telemetry::InstrumentProvider;
use lore_transport::grpc::REPOSITORY_ID_KEY;
use opentelemetry::KeyValue;
use rand::random;
use tokio_stream::StreamExt;
use tonic::Request;

use crate::notification::testing::MockNotificationSender;
use crate::store::test_support::test_store_create;
use crate::util::test_support::create_test_branch;

#[derive(Clone)]
struct TestInstrumentProvider {}

impl InstrumentProvider for TestInstrumentProvider {
    fn namespace(&self) -> &'static str {
        "test"
    }
    fn labels(&self) -> &[KeyValue] {
        &[]
    }
}

fn make_request(
    repository: RepositoryId,
    branch: BranchId,
    preview: bool,
    expected_latest: Option<Hash>,
) -> Request<BranchPurgeRequest> {
    let mut request = Request::new(BranchPurgeRequest {
        id: branch.into(),
        preview,
        expected_latest: expected_latest.map_or_default(Into::into),
    });
    request.metadata_mut().insert_bin(
        REPOSITORY_ID_KEY,
        tonic::metadata::BinaryMetadataValue::from_bytes(repository.data()),
    );
    request
}

/// The ids the branch listing of `repository` holds, with the archived ones when `include_deleted`
/// is set.
async fn listed_ids(
    immutable_store: &Arc<dyn lore_storage::ImmutableStore>,
    mutable_store: &Arc<dyn lore_storage::MutableStore>,
    repository: RepositoryId,
    include_deleted: bool,
) -> HashSet<Vec<u8>> {
    let mut request = Request::new(BranchListRequest {
        creator: None,
        include_deleted,
    });
    request.metadata_mut().insert_bin(
        REPOSITORY_ID_KEY,
        tonic::metadata::BinaryMetadataValue::from_bytes(repository.data()),
    );
    let response = branch_list::handler(
        request,
        immutable_store.clone(),
        mutable_store.clone(),
        &None, /* no forwarded requests */
        branch_list::DEFAULT_BRANCH_LIST_CONCURRENCY,
        &super::branch_list::unshared_reads(),
    )
    .await
    .expect("the listing starts");
    response
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| {
            item.expect("a listed branch")
                .branch
                .expect("a branch")
                .id
                .to_vec()
        })
        .collect()
}

mod direct_handling {
    use super::*;

    #[tokio::test]
    async fn preview_changes_nothing() {
        let repository = random::<RepositoryId>();
        let branch_id = BranchId::from(uuid::Uuid::now_v7());
        let (immutable_store, mutable_store, execution) =
            test_store_create().await.expect("Failed to create stores");
        // No expectations: a notification of a delete fails the test.
        let notification_sender = Arc::new(MockNotificationSender::new());

        Box::pin(LORE_CONTEXT.scope(execution.clone(), async move {
            let repository_context = Arc::new(RepositoryContext::new_server_context(
                immutable_store.clone(),
                mutable_store.clone(),
                repository,
                allow_all_repositories(),
            ));
            let latest = create_test_branch(repository_context.clone(), branch_id).await;

            let response = handler(
                make_request(repository, branch_id, true, Some(latest)),
                &crate::util::test_support::allow_all_authorizer(),
                immutable_store.clone(),
                mutable_store.clone(),
                notification_sender,
                &Arc::new(HookDispatcher::empty()),
                &TestInstrumentProvider {},
            )
            .await
            .expect("the preview")
            .into_inner();

            assert!(!response.purged);
            // The branch sits on the revision the default branch holds, so nothing is lost.
            assert_eq!(response.unmerged_revisions, 0);
            assert_eq!(response.freed_bytes, 0);
            let record = response.branch.expect("a branch");
            assert!(!record.deleted);
            assert_eq!(record.name, "test-name");
            assert_eq!(record.latest, bytes::Bytes::from(latest));

            assert!(
                listed_ids(&immutable_store, &mutable_store, repository, false)
                    .await
                    .contains(branch_id.data().as_slice())
            );
            assert_eq!(
                branch::load_latest(repository_context.clone(), branch_id)
                    .await
                    .ok(),
                Some(latest)
            );
            branch::metadata(repository_context, branch_id)
                .await
                .expect("the branch keeps its metadata");
        }))
        .await;
    }

    #[tokio::test]
    async fn purge_removes_the_branch_from_every_listing() {
        let repository = random::<RepositoryId>();
        let branch_id = BranchId::from(uuid::Uuid::now_v7());
        let (immutable_store, mutable_store, execution) =
            test_store_create().await.expect("Failed to create stores");
        let mut notification_sender = MockNotificationSender::new();
        notification_sender
            .expect_branch_deleted()
            .times(1)
            .return_once(|_, _| ());
        let notification_sender = Arc::new(notification_sender);

        Box::pin(LORE_CONTEXT.scope(execution.clone(), async move {
            let repository_context = Arc::new(RepositoryContext::new_server_context(
                immutable_store.clone(),
                mutable_store.clone(),
                repository,
                allow_all_repositories(),
            ));
            let latest = create_test_branch(repository_context.clone(), branch_id).await;
            let id = branch_id.data().to_vec();
            assert!(
                listed_ids(&immutable_store, &mutable_store, repository, true)
                    .await
                    .contains(&id)
            );

            let response = handler(
                make_request(repository, branch_id, false, Some(latest)),
                &crate::util::test_support::allow_all_authorizer(),
                immutable_store.clone(),
                mutable_store.clone(),
                notification_sender,
                &Arc::new(HookDispatcher::empty()),
                &TestInstrumentProvider {},
            )
            .await
            .expect("the purge")
            .into_inner();

            assert!(response.purged);
            let record = response.branch.expect("a branch");
            assert!(record.deleted);
            assert_eq!(record.name, "test-name");
            assert_eq!(record.latest, bytes::Bytes::from(latest));

            assert!(
                !listed_ids(&immutable_store, &mutable_store, repository, false)
                    .await
                    .contains(&id)
            );
            assert!(
                !listed_ids(&immutable_store, &mutable_store, repository, true)
                    .await
                    .contains(&id)
            );
            assert!(
                branch::metadata(repository_context.clone(), branch_id)
                    .await
                    .is_err()
            );
            assert!(
                branch::load_latest(repository_context, branch_id)
                    .await
                    .is_err_and(|err| err.is_branch_not_found())
            );
        }))
        .await;
    }

    #[tokio::test]
    async fn protected_branch_is_refused_also_on_a_preview() {
        let repository = random::<RepositoryId>();
        let branch_id = BranchId::from(uuid::Uuid::now_v7());
        let (immutable_store, mutable_store, execution) =
            test_store_create().await.expect("Failed to create stores");

        Box::pin(LORE_CONTEXT.scope(execution.clone(), async move {
            let repository_context = Arc::new(RepositoryContext::new_server_context(
                immutable_store.clone(),
                mutable_store.clone(),
                repository,
                allow_all_repositories(),
            ));
            create_test_branch(repository_context.clone(), branch_id).await;
            protect(repository_context, branch_id)
                .await
                .expect("should protect");

            for preview in [true, false] {
                let err = handler(
                    make_request(repository, branch_id, preview, None),
                    &crate::util::test_support::allow_all_authorizer(),
                    immutable_store.clone(),
                    mutable_store.clone(),
                    Arc::new(MockNotificationSender::new()),
                    &Arc::new(HookDispatcher::empty()),
                    &TestInstrumentProvider {},
                )
                .await
                .expect_err("a protected branch is refused");
                assert_eq!(err.code(), tonic::Code::FailedPrecondition);
            }
        }))
        .await;
    }

    #[tokio::test]
    async fn branch_without_a_branch_point_is_refused_also_on_a_preview() {
        let repository = random::<RepositoryId>();
        let branch_id = BranchId::from(uuid::Uuid::now_v7());
        let (immutable_store, mutable_store, execution) =
            test_store_create().await.expect("Failed to create stores");

        Box::pin(LORE_CONTEXT.scope(execution.clone(), async move {
            let repository_context = Arc::new(RepositoryContext::new_server_context(
                immutable_store.clone(),
                mutable_store.clone(),
                repository,
                allow_all_repositories(),
            ));
            branch::create(
                repository_context,
                &get_write_token(),
                branch_id,
                "root-branch",
                branch::default_category(),
                "test-creator",
                1,
                vec![],
                false,
                false,
            )
            .await
            .expect("Could not create root branch");

            for preview in [true, false] {
                let err = handler(
                    make_request(repository, branch_id, preview, None),
                    &crate::util::test_support::allow_all_authorizer(),
                    immutable_store.clone(),
                    mutable_store.clone(),
                    Arc::new(MockNotificationSender::new()),
                    &Arc::new(HookDispatcher::empty()),
                    &TestInstrumentProvider {},
                )
                .await
                .expect_err("the default branch is refused");
                assert_eq!(err.code(), tonic::Code::FailedPrecondition);
            }
        }))
        .await;
    }

    #[tokio::test]
    async fn moved_branch_is_refused() {
        let repository = random::<RepositoryId>();
        let branch_id = BranchId::from(uuid::Uuid::now_v7());
        let (immutable_store, mutable_store, execution) =
            test_store_create().await.expect("Failed to create stores");

        Box::pin(LORE_CONTEXT.scope(execution.clone(), async move {
            let repository_context = Arc::new(RepositoryContext::new_server_context(
                immutable_store.clone(),
                mutable_store.clone(),
                repository,
                allow_all_repositories(),
            ));
            create_test_branch(repository_context.clone(), branch_id).await;

            let err = handler(
                make_request(repository, branch_id, false, Some(Hash::from_u64(7))),
                &crate::util::test_support::allow_all_authorizer(),
                immutable_store.clone(),
                mutable_store.clone(),
                Arc::new(MockNotificationSender::new()),
                &Arc::new(HookDispatcher::empty()),
                &TestInstrumentProvider {},
            )
            .await
            .expect_err("a moved branch is refused");
            assert_eq!(err.code(), tonic::Code::FailedPrecondition);
            assert!(err.message().contains("moved"), "{err}");
            branch::metadata(repository_context, branch_id)
                .await
                .expect("the branch is untouched");
        }))
        .await;
    }

    #[tokio::test]
    async fn unknown_branch_is_not_found() {
        let repository = random::<RepositoryId>();
        let (immutable_store, mutable_store, execution) =
            test_store_create().await.expect("Failed to create stores");

        Box::pin(LORE_CONTEXT.scope(execution.clone(), async move {
            let err = handler(
                make_request(repository, BranchId::from(uuid::Uuid::now_v7()), true, None),
                &crate::util::test_support::allow_all_authorizer(),
                immutable_store.clone(),
                mutable_store.clone(),
                Arc::new(MockNotificationSender::new()),
                &Arc::new(HookDispatcher::empty()),
                &TestInstrumentProvider {},
            )
            .await
            .expect_err("an unknown branch is not found");
            assert_eq!(err.code(), tonic::Code::NotFound);
        }))
        .await;
    }
}
