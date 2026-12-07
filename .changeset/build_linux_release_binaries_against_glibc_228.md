---
default: patch
---

# Build Linux release binaries against glibc 2.28

Updated the GitHub Actions release workflow to build Linux `x86_64` and `aarch64` release binaries inside `manylinux_2_28` containers and verify that no `GLIBC` symbols newer than `2.28` are linked, fixing `GLIBC_2.39 not found` startup errors on older Linux distributions.
