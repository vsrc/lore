---
type: feature
---

- `lore-client`: `lore branch delete` works without the server. The branch is deleted on this machine at once, and
  the next `lore push` or `lore sync` that succeeds deletes it on the server. While a local branch holds changes taken
  from it that aren't pushed yet, by a merge, a squash merge or a cherry-pick, the delete waits for them. A branch that
  changed on the server since the last sync isn't deleted there, and the command says so.
- `lore-capi`: `lore_branch_delete` without the remote archives the local branch and holds the delete for the next
  `lore_branch_push` or `lore_revision_sync`, where it failed with `LORE_ERROR_CODE_NO_REMOTE`. `local` in
  `lore_branch_delete_preview_event_data_t` and `queued` in `lore_branch_delete_event_data_t` report it, and the new
  `LORE_EVENT_BRANCH_DELETE_HELD` reports a delete that still waits or that the remote refused. A remote connected
  earlier that doesn't answer within five seconds counts as not reached.
