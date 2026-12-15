---
type: breaking
---

- `lore-client`: Added `lore branch merge --squash` and `lore branch merge start --squash`. The merge
  commits as one revision whose only parent is the current branch, so the source branch's history
  isn't kept. Conflicts, `resolve`, `restart` and `abort` work as for any merge. Committed without
  a message, the revision names the squashed branch and revision. A squash that changes nothing
  doesn't commit. Not available for a repository with links.
- `lore-capi`: `lore_branch_merge_start_args_t` has a new `squash` field. Rebuild against the new
  `lore.h` and set `squash` to 0 for an ordinary merge.
