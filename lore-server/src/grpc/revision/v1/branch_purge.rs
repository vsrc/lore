// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::sync::Arc;

use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::Hash;
use lore_proto::lore::revision::v1::BranchPurgeRequest;
use lore_proto::lore::revision::v1::BranchPurgeResponse;
use lore_revision::branch;
use lore_revision::branch::purge;
use lore_revision::lore::BranchId;
use lore_revision::notification::NotificationSender;
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::no_link_traversal;
use lore_telemetry::InstrumentProvider;
use lore_telemetry::tracing::fields::BRANCH_ID;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tracing::debug;
use tracing::info;
use tracing::warn;

use super::branch_record::build_branch;
use crate::authnz::repository_authorizer::Action;
use crate::authnz::repository_authorizer::RepositoryAuthorizer;
use crate::grpc::BranchWriteFollowUp;
use crate::grpc::FilterSlowDownExt;
use crate::grpc::ServerResultExt;
use crate::grpc::check_request_cancelled;
use crate::grpc::delete_branch_detached;
use crate::grpc::forwarded_requests::CallerContext;
use crate::grpc::hook_error_to_status;
use crate::grpc::require_action;
use crate::grpc::run_detached;
use crate::hooks::HookContext;
use crate::hooks::HookDispatcher;
use crate::hooks::HookPoint;
use crate::hooks::context::METADATA_BRANCH_NAME;
use crate::hooks::context::METADATA_IS_SERVICE_ACCOUNT;
use crate::util::setup_execution;

/// `lore.revision.v1.RevisionService.BranchPurge` handler.
///
/// Archives the branch as `BranchDelete` does, then removes its latest and metadata keys, so the
/// branch no longer keeps content alive and can't be restored. With `preview` set it changes
/// nothing and reports what the purge would lose. The protected branch, the default branch and a
/// branch without a branch point are refused with `FailedPrecondition`, a preview included, and
/// so is a branch whose latest differs from a non-empty `expected_latest`.
///
/// The request is always handled by this server, even where `BranchDelete` is forwarded to
/// another: forwarding the purge isn't supported.
#[tracing::instrument(name = "BranchPurge::v1::handle", skip_all)]
pub async fn handler(
    request: Request<BranchPurgeRequest>,
    authorizer: &Arc<dyn RepositoryAuthorizer>,
    immutable_store: Arc<dyn lore_storage::ImmutableStore>,
    mutable_store: Arc<dyn lore_storage::MutableStore>,
    notification_sender: Arc<dyn NotificationSender>,
    hook_dispatcher: &Arc<HookDispatcher>,
    instrument_provider: &(impl InstrumentProvider + Clone + Send + 'static),
) -> Result<Response<BranchPurgeResponse>, Status> {
    require_action(authorizer, &request, Action::Write).await?;
    let caller_context = CallerContext::from_original_request(&request)?;
    let req = request.into_inner();

    let repository_id = caller_context.repository_id;
    let user_id = caller_context.user_id;
    let is_service_account = caller_context.is_service_account;
    let correlation_id = caller_context.correlation_id;
    let branch_id = BranchId::from(req.id);
    let preview = req.preview;
    let expected_latest = if req.expected_latest.is_empty() {
        None
    } else if req.expected_latest.len() == size_of::<Hash>() {
        Some(Hash::from(&req.expected_latest))
    } else {
        return Err(Status::invalid_argument("expected_latest is not a hash"));
    };

    let execution = setup_execution(module_path!(), correlation_id.clone(), user_id.clone());
    let repository = Arc::new(RepositoryContext::new_server_context(
        immutable_store,
        mutable_store,
        repository_id,
        no_link_traversal(),
    ));

    LORE_CONTEXT
        .scope(execution, async move {
            let pre_metadata = branch::metadata(repository.clone(), branch_id)
                .await
                .filter_slow_down()?
                .map_err(|_err| Status::not_found(format!("Branch {branch_id} not found")))?;

            if branch::protected(&pre_metadata) {
                info!({BRANCH_ID} = %branch_id, "Branch is delete-protected");
                return Err(Status::failed_precondition("Branch is delete protected"));
            }
            if let Ok(repository_metadata) = repository::metadata_hash(repository.clone()).await
                && let Ok(repository_metadata) =
                    repository::metadata(repository.clone(), repository_metadata).await
                && repository_metadata.default_branch == branch_id
            {
                info!({BRANCH_ID} = %branch_id, "Cannot purge default branch");
                return Err(Status::failed_precondition("Branch is the default branch"));
            }
            if branch::stack(&pre_metadata).is_empty() {
                info!({BRANCH_ID} = %branch_id, "Cannot purge a branch without a branch point");
                return Err(Status::failed_precondition("Branch is the default branch"));
            }

            let latest = branch::load_latest(repository.clone(), branch_id)
                .await
                .filter_slow_down()?
                .map_err(|err| Status::internal(err.to_string()))?;
            if let Some(expected) = expected_latest
                && expected != latest
            {
                return Err(Status::failed_precondition(
                    "Branch moved since the preview",
                ));
            }

            // Read before the purge: it removes the metadata.
            let metadata_hash = branch::metadata_hash(repository.clone(), branch_id)
                .await
                .filter_slow_down()?
                .map_err(|err| Status::internal(err.to_string()))?;

            if preview {
                let lost = purge::preview(repository.clone(), branch_id, latest)
                    .await
                    .filter_slow_down()?
                    .map_err(|err| Status::internal(err.to_string()))?;
                return Ok(Response::new(BranchPurgeResponse {
                    branch: Some(build_branch(
                        branch_id,
                        &pre_metadata,
                        metadata_hash,
                        false,
                        latest,
                    )),
                    unmerged_revisions: lost.unmerged_revisions,
                    freed_bytes: lost.freed_bytes,
                    purged: false,
                }));
            }

            let hook_ctx = HookContext::builder()
                .correlation_id(correlation_id)
                .hook_point(HookPoint::BranchDelete)
                .repository(repository_id)
                .user(user_id)
                .branch(branch_id)
                .metadata(
                    METADATA_BRANCH_NAME,
                    branch::name(&pre_metadata).unwrap_or_default(),
                )
                .metadata(METADATA_IS_SERVICE_ACCOUNT, is_service_account.to_string())
                .build();

            hook_dispatcher
                .dispatch_pre(HookPoint::BranchDelete, &hook_ctx)
                .await
                .map_err(hook_error_to_status)?;

            debug!({BRANCH_ID} = %branch_id, "Purging branch");

            check_request_cancelled()?;
            match delete_branch_detached(
                repository.clone(),
                branch_id,
                BranchWriteFollowUp {
                    notification_sender,
                    hook_dispatcher: hook_dispatcher.clone(),
                    hook_context: hook_ctx,
                    instrument_provider: instrument_provider.clone(),
                },
            )
            .await?
            .filter_slow_down()?
            {
                Ok(()) => debug!({BRANCH_ID} = %branch_id, "Branch archived"),
                // An archived branch has no name left to release, and its keys are still to go.
                Err(err) if err.is_branch_not_found() => {
                    info!({BRANCH_ID} = %branch_id, "Branch already archived");
                }
                Err(err) if err.is_delete_protected() => {
                    return Err(Status::failed_precondition("Branch is delete protected"));
                }
                Err(err) if err.is_delete_current() => {
                    return Err(Status::failed_precondition(
                        "Branch is currently checked out",
                    ));
                }
                Err(err) if err.is_delete_default() => {
                    return Err(Status::failed_precondition("Branch is the default branch"));
                }
                Err(err) => {
                    warn!({BRANCH_ID} = %branch_id, error = ?err, "Failed to archive branch");
                    return Err(Status::internal(err.to_string()));
                }
            }

            // The keys come off in a task that runs to its end, so a request dropped between the
            // two writes doesn't leave a branch that has a latest and no metadata.
            run_detached("branch purge", {
                let repository = repository.clone();
                async move { purge::remove_keys(repository, branch_id).await }
            })
            .await?
            .warn_map_err(|err| Status::internal(err.to_string()))?;

            Ok(Response::new(BranchPurgeResponse {
                branch: Some(build_branch(
                    branch_id,
                    &pre_metadata,
                    metadata_hash,
                    true,
                    latest,
                )),
                unmerged_revisions: 0,
                freed_bytes: 0,
                purged: true,
            }))
        })
        .await
}
