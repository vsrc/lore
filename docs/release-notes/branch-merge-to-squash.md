---
type: feature
---

- `lore-client`: Added `lore branch merge to-squash [revision]`, which turns a merge that isn't pushed yet into a
  squash merge with the same files and keeps the local commits after it. `lore push` offers it where the merge needs
  older versions of files that are gone, because the branch it merged was deleted and the server freed its content.
- `lore-capi`: Added `lore_branch_merge_to_squash` and `lore_branch_merge_to_squash_async`. A push that needs content
  neither side has any more sends the new `LORE_EVENT_BRANCH_PUSH_CONTENT_GONE` before it fails, with the revision, the
  file and the local merge that needs it.
- `lore-revision`: A squash merge records the revision it squashed in the metadata key `squashed-from`.
