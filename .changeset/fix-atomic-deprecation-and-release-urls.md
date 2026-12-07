---
default: patch
---

# Fix atomic deprecation warnings and versionless release archive names

Replaced deprecated `Atomic::fetch_update` calls with `try_update` in `coordinator-storage-mergecolumns` and `coordinator-exec`, and removed the version tag from GitHub release archive filenames so `/releases/latest/download/coordinator-db-<target>.tar.gz` URLs stay stable across releases.
