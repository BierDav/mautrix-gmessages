# BierDav/mautrix-gmessages

A fork of [mautrix/gmessages](https://github.com/mautrix/gmessages) that
carries a few stability patches for one self-hosted deployment.

- **Fork branch:** `patched` (default, protected). Upstream's `main` is mirrored
  as-is on `main`.
- **Follows:** upstream `main`, merged in by [fork-kit](https://github.com/BierDav/fork-kit)
  through one sync PR (`fork-kit/sync` → `patched`). The sync runs centrally
  from `BierDav/fork-kit`'s `sync-forks.yml`; this repository holds only the
  guard (`.github/workflows/fork-kit.yml`).
- **Patch ledger:** `.fork-kit.toml`. Every source patch is listed there with
  the files it owns and its tests.
- **Releases:** `.github/workflows/fork-release.yml`. Pull requests into
  `patched` run the Go tests and build the image for amd64 and arm64 without
  publishing. Every push to `patched` publishes
  `ghcr.io/bierdav/mautrix-gmessages:<upstream-version>-fork.<n>` (plus
  `sha-<commit>` and `latest`) and a GitHub release of the same name.
  `<upstream-version>` is the newest upstream tag contained in the commit, e.g.
  `0.2611.0` for main after `v0.2611.0`; `<n>` counts up per upstream version.
  The image is built from upstream's own `Dockerfile`.

## Repository settings (owner)

- Default branch `patched`; allow auto-merge and merge commits.
- Ruleset on `patched`: pull request required, required checks
  `Go tests`, `Build & smoke-test (amd64)`, `Build & smoke-test (arm64)` and
  `fork-kit/hold`; no force pushes or deletions.
- Settings → Actions → Workflow permissions: read-only `GITHUB_TOKEN`
  (the release jobs request `packages: write` and `contents: write` themselves).
