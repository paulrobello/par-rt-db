#!/usr/bin/env bash
# Self-test for doc-path-check.py against fixture docs in a throwaway repo.
set -euo pipefail

checker="$(cd "$(dirname "$0")" && pwd)/doc-path-check.py"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

cd "$tmp"
git init -q .
mkdir -p server/src/txn docs/opus docs/superpowers/plans scripts
printf 'fn a() {}\nfn b() {}\nfn c() {}\n' > server/src/txn/mod.rs
printf '[package]\n' > server/Cargo.toml

run() { git add -A >/dev/null; python3 -I "$checker" --root "$tmp" >"$tmp/out" 2>&1; }
fail() { echo "FAIL: $1" >&2; cat "$tmp/out" >&2; exit 1; }
expect_pass() { run || fail "$1 (expected pass)"; }
expect_fail() { if run; then fail "$1 (expected fail)"; fi; }

printf 'See `server/src/txn/mod.rs:2` and `txn/mod.rs`.\n' > README.md
expect_pass "repo-relative and server-relative paths resolve"

printf 'See `server/src/gone.rs`.\n' > README.md
expect_fail "missing path"
grep -q 'README.md:1: missing path server/src/gone.rs' "$tmp/out" || fail "missing path not reported"

printf 'See `server/src/txn/mod.rs:99`.\n' > README.md
expect_fail "line number beyond end of file"

printf 'See `server/src/gone.rs` <!-- doc-path: example -->\n' > README.md
expect_pass "inline example marker"

printf 'See `server/src/gone.rs`.\n' > README.md
printf 'README.md\tserver/src/gone.rs\n' > scripts/doc-path-allow.txt
expect_pass "allowlist entry"
rm scripts/doc-path-allow.txt

printf 'Old `server/src/gone.rs`.\n' > docs/opus/plan.md
printf 'Old `server/src/gone.rs`.\n' > docs/superpowers/plans/p.md
printf 'Old `server/src/gone.rs`.\n' > AUDIT-2026.md
printf '# README\n' > README.md
printf '## [Unreleased]\n\n## [0.1.0]\n\nOld `server/src/gone.rs`.\n' > CHANGELOG.md
expect_pass "excluded directories, AUDIT files and released CHANGELOG sections"

printf '## [Unreleased]\n\nNew `server/src/gone.rs`.\n' > CHANGELOG.md
expect_fail "missing path inside CHANGELOG [Unreleased]"

echo "doc-path-check-selftest: all cases passed"
