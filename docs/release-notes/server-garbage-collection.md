---
type: feature
---

- `lore-server`: `loreserver gc` frees the stored content that no live or archived branch of any repository reaches,
  such as what a deleted branch or a deleted repository left behind. It works on the local stores of the
  configuration with the server stopped, and refuses a store in use. `--dry-run` reports what each repository stores
  and what a run would free, and changes nothing. Unreferenced content written or read within the last two hours is
  kept, which `--safety-window` changes. A run that finds content it has to keep missing or unreadable stops before
  it changes anything.
