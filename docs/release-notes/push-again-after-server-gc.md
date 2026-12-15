---
type: fix
---

- Pushing a branch, a merge of it, or a branch that starts on it now uploads revisions again that the server held before
  and has freed since with `loreserver gc`, as long as the client kept their content, as it does with
  `cache_payloads`. The client relied on its record of what it had uploaded, and the push failed with "Address not
  found". The server answers a push whose revision, or a parent of it, it doesn't hold as it does one with a missing
  fragment, so that the client uploads it, rather than as a push to a missing branch.
