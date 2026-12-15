---
type: fix
---

- Pushing a branch, a merge of it, or a branch that starts on it now uploads revisions again that the server held before
  and has freed since with `loreserver gc`. The content comes from the local store, where `cache_payloads` keeps it,
  or from the files of the working tree that still hold exactly it. Where it is in neither, the push fails, names the
  file and leaves the branch on the server as it was. The client relied on its record of what it had uploaded, and the
  push failed with "Address not found". The server answers a push whose revision, or a parent of it, it doesn't hold
  as it does one with a missing fragment, so that the client uploads it, rather than as a push to a missing branch.
