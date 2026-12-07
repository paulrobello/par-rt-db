#!/usr/bin/env bash
# Self-test for changelog-coverage-check.sh: builds a throwaway repo and
# asserts the five coverage cases.
set -euo pipefail

script="$(cd "$(dirname "$0")" && pwd)/changelog-coverage-check.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

mkdir -p "$tmp/scripts"
cd "$tmp"
git init -q .
git config user.email t@example.com
git config user.name t
git config commit.gpgsign false
printf '## [Unreleased]\n\n## [0.1.0] - 2026-01-01\n' > CHANGELOG.md
git add -A && git commit -qm 'chore: init'
git rev-parse --short=7 HEAD > scripts/changelog-baseline.sha
git add -A && git commit -qm 'chore: baseline'
git rev-parse --short=7 HEAD > scripts/changelog-baseline.sha

run() { CHANGELOG_CHECK_ROOT="$tmp" "$script" >"$tmp/out" 2>&1; }

fail() { echo "FAIL: $1" >&2; cat "$tmp/out" >&2; exit 1; }
expect_pass() { run || fail "$1 (expected pass)"; }
expect_fail() { if run; then fail "$1 (expected fail)"; fi; }

expect_pass "no commits since baseline"

git commit -q --allow-empty -m 'docs: reword readme'
expect_pass "docs commit is ignored"

git commit -q --allow-empty -m 'feat(server): new thing'
expect_fail "uncovered feat"
grep -q 'feat(server): new thing' "$tmp/out" || fail "uncovered feat not listed"

git commit -q --amend --allow-empty -m 'feat(server): new thing' -m 'Changelog: skip'
expect_pass "Changelog: skip"

git commit -q --allow-empty -m 'fix(server): cited'
sha=$(git rev-parse --short=7 HEAD)
expect_fail "fix not yet cited"
printf '## [Unreleased]\n\n- Fixed a thing (`%s`)\n\n## [0.1.0] - 2026-01-01\n' "$sha" > CHANGELOG.md
git add -A && git commit -qm 'docs(changelog): cite'
expect_pass "SHA citation in [Unreleased]"

printf '## [Unreleased]\n\n- Fixed a thing (`%s`)\n- Added another\n\n## [0.1.0] - 2026-01-01\n' "$sha" > CHANGELOG.md
git add -A && git commit -qm 'feat(server): same-commit entry' -m 'Changelog: Added'
expect_pass "same-commit Changelog: Added touching CHANGELOG.md"

git commit -q --allow-empty -m 'feat(server): trailer without entry' -m 'Changelog: Added'
expect_fail "Changelog: Added without a CHANGELOG.md change"

echo "changelog-check-selftest: all cases passed"
