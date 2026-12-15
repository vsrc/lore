---
type: feature
---

- `lore-client`: Added `lore branch merge --squash` and `lore branch merge start --squash`. The merge
  commits as one revision whose only parent is the current branch, so the source branch's history
  isn't kept. Conflicts, `resolve`, `restart` and `abort` work as for any merge. Committed without
  a message, the revision names the squashed branch and revision. A squash that changes nothing
  doesn't commit. Not available for a repository with links.
- `lore-capi`: Added `lore_branch_merge_squash` and `lore_branch_merge_squash_async`, which take
  `lore_branch_merge_squash_args_t` and start a squash merge with the same events as
  `lore_branch_merge_start`. Existing structs are unchanged.
