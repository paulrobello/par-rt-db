#!/usr/bin/env bash
# Fails when the installed swiftformat or swiftlint is not the pinned version.
# Usage: swift-tool-versions-check.sh <swiftformat-version> <swiftlint-version>
# The pins live in the Makefile (SWIFTFORMAT_VERSION / SWIFTLINT_VERSION) and
# in ci.yml's `swift` job; a mismatch makes local and CI format differently.
set -euo pipefail

cd "$(dirname "$0")/.."

want_format=${1:?usage: $0 <swiftformat-version> <swiftlint-version>}
want_lint=${2:?usage: $0 <swiftformat-version> <swiftlint-version>}

status=0
check() {
	local tool=$1 want=$2 have
	if ! have=$("$tool" --version 2>/dev/null); then
		echo "swift-tool-versions-check: $tool not installed (pinned $want)" >&2
		status=1
		return
	fi
	if [ "$have" != "$want" ]; then
		echo "swift-tool-versions-check: $tool is $have, pinned version is $want" >&2
		status=1
	fi
}

check swiftformat "$want_format"
check swiftlint "$want_lint"

if [ "$status" -ne 0 ]; then
	echo "  Install the pinned releases (see the Makefile's Swift pin comment) so local and CI agree." >&2
	exit 1
fi
echo "swift-tool-versions-check: swiftformat $want_format, swiftlint $want_lint"
