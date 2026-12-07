# ENH-056 — CHANGELOG coverage gate

> Source: 2026-12-06 `/opus-audit`. Card tag `enhancement`, `audit-2026-12-06`.
> Root-causes DOC-101, the third cycle of the same CHANGELOG backfill (DOC-001 in 2026-07,
> DOC-003 on 2026-11-13, DOC-101 now).

## Goal

Make it impossible to land a user-visible change on `main` without either a CHANGELOG line or
an explicit, reviewable opt-out. A local `make checkall` leg fails when a commit since the last
release tag looks user-visible (`feat`, `fix`, `security`, `perf`, `deps` subjects, or a
`!` breaking marker) but is neither referenced in `CHANGELOG.md` `[Unreleased]` nor marked
`Changelog: skip` in its message trailer.

## Current-state context

- `CHANGELOG.md` follows Keep a Changelog. Its entries cite short SHAs in backticks, e.g.
  `` (QA-008, `6a81591`) ``. That convention is what the gate keys on.
- Releases are lockstep (`docs/RELEASING.md`). The version is `0.1.0`, and the release tag
  pattern is in `.github/workflows/release.yml`. If no tag exists yet, the check falls back to a
  baseline SHA recorded in the script.
- Commit subjects are mostly Conventional Commits: `feat(server):`, `fix(server):`, `docs:`,
  `tests:`, `ci(release):`, `chore(deps):`, `refactor(server):`.
- Similar drift scripts already exist under `scripts/` (`env-drift-check.sh`,
  `version-lockstep-check.sh`) and are wired into `checkall` at `Makefile:712`.
- CI checks out the repo with default depth (`actions/checkout`, `ci.yml:89`), so the history
  the check needs may be missing there. The check is local-only by design, like
  `hostname-leak-check`, or else it needs `fetch-depth: 0`. Decide which in step 5.
- The rule "CI must stay lean" applies. This check runs in milliseconds, so it may run in CI.

## Implementation steps

1. Write `scripts/changelog-coverage-check.sh` (bash, `set -euo pipefail`, `cd "$(dirname "$0")/.."`):
   1. Find the baseline: `base=$(git describe --tags --abbrev=0 --match 'v*' 2>/dev/null || cat scripts/changelog-baseline.sha)`.
   2. Create `scripts/changelog-baseline.sha` containing `7bbc8ac`, the audit HEAD. Every commit up to it is covered by DOC-101's backfill, so the gate starts green.
   3. List candidates: `git log --format='%h%x09%s%x09%(trailers:key=Changelog,valueonly)' "$base"..HEAD`, using `--no-merges`.
   4. A commit is user-visible if its subject matches `^(feat|fix|perf|security|deps)(\(.+\))?!?:`, or `^chore\(deps\)`, or contains `!:`.
   5. A commit is covered if its trailer value is `skip`, or if `CHANGELOG.md`'s `[Unreleased]` section (the text between `## [Unreleased]` and the next `## [`) contains its short SHA. Use the 7-character prefix and accept longer forms.
   6. Print every uncovered commit as `<sha> <subject>`, then a two-line remedy: add an entry citing `` `<sha>` ``, or amend with a `Changelog: skip` trailer for internal-only changes. Exit 1.
2. Add the Make target `changelog-check: ; @scripts/changelog-coverage-check.sh` and put it in the `checkall` prerequisite list beside `env-drift-check`, early, because it is cheap.
3. Document the convention in `CONTRIBUTING.md` (PR checklist) and `docs/RELEASING.md`:
   - user-visible commits cite their SHA in `[Unreleased]`;
   - internal-only commits carry `Changelog: skip`;
   - the release cut resets the baseline, because the new tag becomes the base.
4. Teach the gate one legitimate shape. A CHANGELOG entry written in the same commit cannot
   cite that commit's own SHA, because the SHA is unknown until after the commit. Support this
   by also accepting the trailer `Changelog: <section>`, e.g. `Changelog: Added`, as covered
   when the same commit's diff touches `CHANGELOG.md`. Check that with
   `git show --name-only --format= <sha> | grep -qx CHANGELOG.md`. Most commits will use this
   form, and later SHA citations are optional.
5. CI: add `fetch-depth: 0` to the gate job's checkout only if the job runs `checkall`. If it
   does not, record in the Makefile comment that the check is local-only, as
   `hostname-leak-check` is.
6. Add `scripts/changelog-coverage-check.test.sh`, a self-test in a temp repo:
   - an uncovered `feat:` fails;
   - `Changelog: skip` passes;
   - a SHA citation passes;
   - a same-commit `Changelog: Added` that touches CHANGELOG.md passes;
   - a `docs:` commit is ignored.

   Wire it into `checkall` as `changelog-check-selftest`.

## Files to touch

- `scripts/changelog-coverage-check.sh` (new)
- `scripts/changelog-coverage-check.test.sh` (new)
- `scripts/changelog-baseline.sha` (new)
- `Makefile` (new targets plus the `checkall` prerequisite)
- `CONTRIBUTING.md`, `docs/RELEASING.md`
- `.github/workflows/ci.yml` (only per step 5)

## Verify

1. `make changelog-check` passes on a clean tree once DOC-101's backfill has landed. Before
   that it lists exactly the DOC-101 commits, which is a useful cross-check.
2. `make changelog-check-selftest` passes all five cases.
3. A scratch branch with an empty `feat(server): x` commit makes `make changelog-check` exit 1
   and print that SHA. Amending with `Changelog: skip` makes it exit 0.
4. `make checkall` is green with the new legs, and the `checkall` prerequisite line contains
   `changelog-check`.

## Rollback

Remove the two targets from the `checkall` prerequisites. The scripts are self-contained and
can stay. The change touches no runtime code.
