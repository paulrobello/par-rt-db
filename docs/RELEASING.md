# Releasing par-rt-db

Releases are lockstep, push-to-main publishes. A push to `main` starts
`.github/workflows/release.yml`, which verifies the tree, publishes the version
the tree declares, and creates the matching `vX.Y.Z` tag and GitHub release.
This mirrors the owner's deploy-on-push services (green CI on `main` is the
ship event).

## Table of Contents

- [What is published](#what-is-published)
- [One-time registry setup](#one-time-registry-setup)
- [Normal release flow](#normal-release-flow)
- [CI job order](#ci-job-order)
- [Idempotency and partial-publish recovery](#idempotency-and-partial-publish-recovery)
- [Deploy after release](#deploy-after-release)
- [Registry verification](#registry-verification)
- [Related documentation](#related-documentation)

**The publish chain is armed by the repository variable `ENABLE_AUTO_PUBLISH`.**
Until it is set to `true` (Settings → Secrets and variables → Actions →
Variables), the publish, Swift tag-check, and GitHub-release jobs skip on
every push — verification still runs, main stays green, and nothing ships.
Arming is the owner's v1-declaration action; it also presumes the one-time
registry credentials below are in place.

## What is published

| Artifact | Destination | Release behavior |
| --- | --- | --- |
| `par-rt-db-core`, then `par-rt-db-client` | crates.io | Core is published first because the client has a path dependency on it. |
| `@parcom/par-rt-db` | npm | Built from `ts-client`, published with npm provenance. Stable versions carry the `latest` dist-tag; prereleases carry `rc`. |
| `par-rt-db` | PyPI | Built with uv and published through a PyPI trusted publisher. |
| `rtdb` CLI | GitHub Release assets | Binary-only archives: `linux-x86_64` and `darwin-arm64`. |
| `ParRtDbClient`, `ParRtDbUI` | Git tags via SwiftPM | Not a registry package. The repository root `Package.swift` is the package manifest. |
| Go client | Git tag for the nested module | `go-client/vX.Y.Z` points to the same commit as `vX.Y.Z` starting with 1.0.1. |

`server` and `rtdb-cli` are not registry packages (`publish = false`). The CLI
is distributed only as the GitHub Release binaries above. `kotlin-client` is
also unpublished: its `build.gradle.kts` version exists only so the lockstep
check below can prove it agrees — consume it from a checkout (see
[`kotlin-client/README.md`](../kotlin-client/README.md)).

Swift consumers use the repository's root package and an exact semantic version
without the `v` prefix:

```swift
.package(url: "https://github.com/paulrobello/par-rt-db", exact: "X.Y.Z")
```

The `X.Y.Z` resolution maps to the repository's `vX.Y.Z` tag. Swift has no
separate registry publication step.

## One-time registry setup

Perform these steps once, before the first real release. They were completed
for `v1.0.0`; repeat one only when a credential or publisher is lost or
reconfigured:

1. The first npm upload used a short-lived granular token. For subsequent
   releases, configure the GitHub Actions trusted publisher on
   `@parcom/par-rt-db` for `paulrobello/par-rt-db`, workflow filename
   `release.yml`, no environment, with direct publish permission.
   The workflow uses OIDC and does not read `NPM_TOKEN`.
2. Create a crates.io API token with publish permission and store it as the
   repository Actions secret `CARGO_REGISTRY_TOKEN`. The workflow sends a
   descriptive User-Agent when querying crates.io.
3. On PyPI, before the first upload creates `par-rt-db`, open the account's
   **Publishing** settings and add a **pending publisher** for owner
   `paulrobello`, repository `par-rt-db`, and workflow
   `release.yml` (filename only). Leave the GitHub **Environment** field
   blank: `publish-pypi` declares no environment, so configuring one would
   make the OIDC subject mismatch. No PyPI API secret is needed; the publish
   job requests the GitHub OIDC identity token.
4. Ensure GitHub Actions can create releases by leaving the workflow's
   `contents: write` permission on the `github-release` job. Other jobs remain
   read-only (the npm and PyPI jobs additionally request only `id-token: write`).

## Normal release flow

All eight versioned manifests must agree before releasing:

- `server/Cargo.toml`, `rust-client/Cargo.toml`, `cli/Cargo.toml`, and
  `core/Cargo.toml`
- `ts-client/package.json` and `dashboard/package.json`
- `python-client/pyproject.toml`
- `kotlin-client/build.gradle.kts` (lockstep-only — see above)

1. Bump those manifests, the workspace core dependency in `Cargo.toml`, and
   `VERSION` in `ts-client/src/index.ts` to the next version in one commit. Swift has no
   manifest version; its version is represented by the tag. Regenerate the
   lockfiles after bumping (`cargo build` for `Cargo.lock`; `bun install` from
   the repo root for the bun workspace lockfile, which records the workspace
   package versions; `uv lock` in `python-client/` for `uv.lock`, which records
   the package's own version) and include them in the same commit. Gradle has
   no committed lockfile, so the Kotlin manifest needs no regeneration step.
2. Move the matching entries from `CHANGELOG.md`'s `[Unreleased]` section to a
   `## [X.Y.Z] - YYYY-MM-DD` section and update comparison links.
   `make changelog-check` (part of `make checkall`) must pass first: every
   user-visible commit since the previous tag carries a SHA citation or a
   `Changelog:` trailer. The new `vX.Y.Z` tag becomes the check's base once it
   exists, so the next cycle starts from zero; until then
   update `scripts/changelog-baseline.sha` to the verified pre-cut HEAD after
   confirming coverage and before moving the entries.
3. Run `make checkall` (which includes `make publish-check`) and fix every
   failure. The publish check dry-runs crates, validates the npm tarball, and
   checks the Python distributions.
4. Commit the manifests and CHANGELOG together, for example:
   `release: vX.Y.Z`.

   Pushing that commit to `main` is the event that starts the release
   workflow. A push to `main` is an outward-facing action — it requires the
   owner's explicit confirmation per the standing push policy, and it now
   doubles as release approval (it publishes whatever version the tree
   declares, if that version is not already out). The pipeline creates the
   `vX.Y.Z` tag itself when it creates the GitHub release. No manual tag is needed.

The workflow's `paths-ignore` skips pushes that change only `**/*.md`,
`.github/**`, or `.cargo/audit.toml`, so a docs-only or CI-only push never
starts a release. `workflow_dispatch` ignores that filter and is the recovery
trigger for a partial publish (see below).

An `-rc` version such as `X.Y.Z-rc.1` follows the same path and is
recommended for the first real publication. Prerelease handling is derived
from the version string:

- **npm** uses `--tag rc` for prereleases and `--tag latest` for stable
  versions. On the first public upload npm assigned both tags to the RC.
  Check `npm view @parcom/par-rt-db dist-tags` after promotion to confirm
  that `latest` points at the stable version.
- **GitHub** marks the release `--prerelease` for `-rc` tags.
- **crates.io / PyPI** need no special handling: consumers must request a
  prerelease version explicitly, so nothing resolves to it implicitly.

## CI job order

The workflow is bounded by job timeouts and runs in this order:

1. `verify` checks out `main`, installs the normal Rust/Bun/uv dependencies,
   runs `make test-fast` and `make publish-check`, and resolves the release
   version from the tree. The full `make checkall-ci` runs locally before push.
2. After verification, `publish-crates`, `publish-npm` and `publish-pypi` run independently.
3. `cli-binaries` builds the two platform archives in parallel.
4. `github-release` waits for the publish jobs and both binary builds,
   extracts the matching CHANGELOG section, then creates or updates the
   GitHub release and its `vX.Y.Z` tag at the released commit.
5. `swift-version-check` waits for `github-release` to create the tag, then
   resolves the exact version from a fresh Swift package.

## Idempotency and partial-publish recovery

Every publish operation checks for the exact tree version before uploading. A
successful rerun therefore skips an existing crate/npm/PyPI version. GitHub
release reruns upload only missing CLI archives and preserve existing files.

If a job fails after a partial publish, do not bump the version merely to work
around the failure:

- **Crates:** rerun the workflow. The core guard skips core if it succeeded;
  the client then publishes after the guard. If crates.io is still processing a
  package, wait until its version is visible before rerunning.
- **npm:** fix the trusted publisher, package metadata, or build issue and rerun. The exact
  npm registry HTTP guard skips an already published version (its dist-tag is left
  untouched).
- **PyPI:** fix trusted-publisher/OIDC or distribution metadata configuration and
  rerun. The guard probes the per-version endpoint
  `https://pypi.org/pypi/par-rt-db/<version>/json` (HTTP 200 means the version
  exists), so it skips any already-published version — including an older
  prerelease that is no longer the latest release. A failed upload can be
  retried without creating a second version.
- **Swift:** rerun the workflow after fixing the package contents. The
  pipeline creates the `vX.Y.Z` tag when it creates the GitHub release; a
  created tag must not be moved — use a new version if its contents need
  correction.
- **CLI/GitHub release:** rerun after fixing the build or permissions. The
  binary artifacts are rebuilt. Only missing assets are uploaded.

Never delete or move a pushed tag. If a published artifact is genuinely bad,
follow the registry's yank/deprecation process and release the next lockstep
version.

## Deploy after release

Deploy per [`deploy/README.md`](../deploy/README.md) if this release ships to
the operator's instance. The deployed binary's version label comes from
`CARGO_PKG_VERSION` automatically (`/healthz` reports `version` and the
deployed commit sha only on an admin-authenticated request; unauthenticated
responses omit both); there is no deploy-script version to update.

## Registry verification

Check both crates, npm's dist-tag and PyPI's wheel and source archive before
promoting an RC. PyPI normalizes `1.0.0-rc.1` to `1.0.0rc1`. Rerun the same
release and compare registry checksums and GitHub asset IDs. Update client
installation examples from RC pins to stable versions on promotion.

## Related documentation

- [`CHANGELOG.md`](../CHANGELOG.md) for the release notes the GitHub release
  job extracts.
- [`deploy/README.md`](../deploy/README.md) for deploying a release.
- [`CONTRIBUTING.md`](../CONTRIBUTING.md) for the pull request checklist,
  including the changelog convention.
