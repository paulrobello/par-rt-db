#!/usr/bin/env bash
# ENH-056: fail when a user-visible commit since the last release is neither
# recorded in CHANGELOG.md's [Unreleased] section nor opted out.
#
# User-visible = a feat/fix/perf/security/deps subject (any scope, optional `!`),
# a chore(deps) subject, or any subject carrying a `!:` breaking marker.
# A commit is covered when any of these holds:
#   - its `Changelog:` trailer is `skip` (internal-only change);
#   - its `Changelog:` trailer names a section (e.g. `Changelog: Added`) and the
#     same commit touches CHANGELOG.md (an entry cannot cite its own SHA);
#   - its 7-character SHA appears in the [Unreleased] section.
#
# Baseline: scripts/changelog-baseline.sha records the commit up to which the
# CHANGELOG is known complete. The newest release tag replaces it once the tag
# contains that commit, so a release cut resets the base automatically.
# Local-only by design (like hostname-leak-check): CI's drift job does not run
# `checkall` and checks out shallow history.
set -euo pipefail

cd "${CHANGELOG_CHECK_ROOT:-$(dirname "$0")/..}"

base=$(tr -d '[:space:]' < scripts/changelog-baseline.sha)
if tag=$(git describe --tags --abbrev=0 --match 'v*' 2>/dev/null) \
	&& git merge-base --is-ancestor "$base" "$tag" 2>/dev/null; then
	base=$tag
fi

unreleased_file=$(mktemp)
trap 'rm -f "$unreleased_file"' EXIT
# grep a file, not a pipe: `grep -q` exits at the first match, and under
# `set -o pipefail` the writer's SIGPIPE on a >pipe-buffer stream makes the
# matched pipeline fail nondeterministically.
awk '/^## \[Unreleased\]/{on=1; next} /^## \[/{on=0} on' CHANGELOG.md > "$unreleased_file"

user_visible='^(feat|fix|perf|security|deps)(\([^)]*\))?!?:|^chore\(deps\)|!:'
uncovered=()

while IFS=$'\t' read -r sha subject; do
	[ -n "$sha" ] || continue
	printf '%s\n' "$subject" | grep -Eq "$user_visible" || continue

	trailer=$(git log -1 --format='%(trailers:key=Changelog,valueonly)' "$sha" | head -n1 | tr -d '[:space:]' | tr '[:upper:]' '[:lower:]')
	if [ "$trailer" = "skip" ]; then
		continue
	fi
	if [ -n "$trailer" ] && git show --name-only --format= "$sha" | grep -qx CHANGELOG.md; then
		continue
	fi
	if grep -qF "${sha:0:7}" "$unreleased_file"; then
		continue
	fi
	uncovered+=("${sha:0:7} $subject")
done < <(git log --no-merges --format='%H%x09%s' "$base"..HEAD)

if [ "${#uncovered[@]}" -gt 0 ]; then
	echo "changelog-check: ${#uncovered[@]} user-visible commit(s) since $base are not covered by CHANGELOG.md:" >&2
	printf '  %s\n' "${uncovered[@]}" >&2
	echo "  Fix: add an [Unreleased] entry citing the short SHA in backticks, or put a" >&2
	echo "  'Changelog: <section>' trailer in the commit that edits CHANGELOG.md, or amend with 'Changelog: skip' for internal-only changes." >&2
	exit 1
fi
echo "changelog-check: every user-visible commit since $base is covered"
