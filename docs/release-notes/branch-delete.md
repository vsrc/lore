---
type: feature
---

- `lore-client`: `lore branch delete <branch>` deletes a branch for good, where `lore branch archive` keeps it and
  the content it holds. It reports how many revisions no other branch holds and about how many bytes the server
  frees, and how many local revisions were never pushed, which stay on this machine. A branch whose revisions all
  sit in other branches is deleted without asking. Otherwise the command asks first, or with `--force` goes ahead,
  and without a terminal fails and suggests `--force`. The current branch, a protected branch, the default branch and
  a server that predates the command are refused, and a branch that moved since the report isn't deleted.
- `lore-capi`: new `lore_branch_delete` and `lore_branch_delete_async` preview a branch delete or run it. They send
  `LORE_EVENT_BRANCH_DELETE_PREVIEW` with the branch's latest revision, the revisions only it holds, the estimated
  bytes freed and the local revisions never pushed, or `LORE_EVENT_BRANCH_DELETE` once the branch is deleted.
  `expected_latest` makes the delete fail if the branch moved on from the previewed revision.
- `lore-server`: new `BranchPurge` RPC removes a branch for good, so that it no longer keeps the content only it
  reached, and refuses the protected branch, the default branch and a branch that moved since the preview. Its
  preview reports the revisions only the branch holds and an estimate of the bytes freed.
