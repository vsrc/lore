---
type: fix
---

- `lore-client`: `lore branch delete --dry-run` finds a branch that only the server holds, instead of failing with
  "branch not found" in a clone that never had the branch checked out.
