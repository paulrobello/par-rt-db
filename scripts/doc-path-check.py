#!/usr/bin/env python3
"""ENH-057: fail when a living markdown doc cites a source path that does not exist.

A backticked span that is exactly a file path (optionally `:LINE[-LINE]` and
`::symbol`) must resolve to a file present in the working tree and tracked or untracked-unignored against, in order: the repo root,
the doc's own directory, the doc's package root, `server/src/` and the doc
package's `src/`. A doc outside any package (README, CLAUDE.md, docs/) also
tries every package root and `<package>/src/`. When `:LINE` is given the file must have at least that many
lines. Bare filenames (no `/`) pass when any tracked file has that basename;
`--strict` reports them when they match nothing at all.

Excluded: AUDIT*.md, docs/fable/, docs/opus/, docs/superpowers/, .superpowers/,
node_modules, and every CHANGELOG.md section except [Unreleased] (released
entries are history). Fenced code blocks are skipped. Mark a deliberate
reference to a nonexistent path with `<!-- doc-path: example -->` on the same
line, or list it in scripts/doc-path-allow.txt (`doc-glob<TAB>path` per line,
`#` comments).
"""

from __future__ import annotations

import argparse
import fnmatch
import os
import re
import subprocess
import sys

EXT = "rs|ts|tsx|py|go|swift|kt|kts|sh|yml|yaml|toml|json|sql"
SPAN = re.compile(
    r"`([A-Za-z0-9_./-]+\.(?:%s))(?::(\d+)(?:-(\d+))?)?(?:::[A-Za-z_][A-Za-z0-9_:]*)?`" % EXT
)
MARKER = "<!-- doc-path: example -->"
EXCLUDED_PREFIXES = ("docs/fable/", "docs/opus/", "docs/superpowers/", ".superpowers/")
# Kotlin docs cite files relative to the dev.parrtdb package directories.
EXTRA_ROOTS = (
    "kotlin-client/src/main/kotlin/dev/parrtdb",
    "kotlin-client/src/test/kotlin/dev/parrtdb",
)
MANIFESTS = ("Cargo.toml", "package.json", "pyproject.toml", "go.mod", "Package.swift", "build.gradle.kts")


def git_files(root: str, *flags: str) -> list[str]:
    out = subprocess.run(
        ["git", "-C", root, "ls-files", *flags, "-z"], check=True, capture_output=True, text=True
    ).stdout
    return [p for p in out.split("\0") if p and os.path.exists(os.path.join(root, p))]


def is_excluded(doc: str) -> bool:
    base = os.path.basename(doc)
    return (
        doc.startswith(EXCLUDED_PREFIXES)
        or (base.startswith("AUDIT") and base.endswith(".md"))
        or "node_modules/" in doc
    )


def load_allow(root: str) -> list[tuple[str, str]]:
    path = os.path.join(root, "scripts", "doc-path-allow.txt")
    entries: list[tuple[str, str]] = []
    if not os.path.exists(path):
        return entries
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.rstrip("\n")
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            parts = line.split("\t")
            if len(parts) >= 2:
                entries.append((parts[0].strip(), parts[1].strip()))
    return entries


def doc_lines(root: str, doc: str):
    """Yield (lineno, text) for scannable lines: no fences, CHANGELOG [Unreleased] only."""
    in_fence = False
    in_unreleased = doc != "CHANGELOG.md"
    with open(os.path.join(root, doc), encoding="utf-8", errors="replace") as fh:
        for n, line in enumerate(fh, 1):
            if doc == "CHANGELOG.md" and line.startswith("## ["):
                in_unreleased = line.startswith("## [Unreleased]")
            if line.lstrip().startswith(("```", "~~~")):
                in_fence = not in_fence
                continue
            if in_fence or not in_unreleased:
                continue
            yield n, line


class Resolver:
    def __init__(self, root: str, files: list[str]) -> None:
        self.root = root
        self.fileset = set(files)
        self.basenames = {os.path.basename(f) for f in files}
        self._lines: dict[str, int] = {}
        self.packages = {
            f.split("/", 1)[0] for f in files if "/" in f and f.rsplit("/", 1)[1] in MANIFESTS and f.count("/") == 1
        }

    def package_root(self, doc: str) -> str | None:
        top = doc.split("/", 1)[0] if "/" in doc else None
        if top and any(f"{top}/{m}" in self.fileset for m in MANIFESTS):
            return top
        return None

    def resolve(self, doc: str, cand: str) -> str | None:
        doc_dir = os.path.dirname(doc)
        pkg = self.package_root(doc)
        bases = ["", doc_dir]
        if pkg:
            bases += [pkg, f"{pkg}/src"]
        bases.append("server/src")
        bases += EXTRA_ROOTS
        if not pkg:
            # Root-level docs name per-package files by package-relative path
            # ("rust `tests/wire_corpus.rs`, python `test_x.py`"); try each package.
            for top in sorted(self.packages):
                bases += [top, f"{top}/src"]
        for base in bases:
            p = os.path.normpath(os.path.join(base, cand))
            if p in self.fileset:
                return p
        return None

    def line_count(self, path: str) -> int:
        if path not in self._lines:
            with open(os.path.join(self.root, path), "rb") as fh:
                self._lines[path] = sum(1 for _ in fh)
        return self._lines[path]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    ap.add_argument("--strict", action="store_true", help="report unmatched bare filenames")
    args = ap.parse_args()
    root = os.path.abspath(args.root)

    # Docs scanned: tracked only. Targets resolved: tracked plus new untracked files,
    # minus anything deleted or renamed away in the working tree.
    tracked = git_files(root, "--cached")
    files = sorted(set(tracked) | set(git_files(root, "--others", "--exclude-standard")))
    res = Resolver(root, files)
    allow = load_allow(root)
    failures: list[str] = []

    for doc in sorted(f for f in tracked if f.endswith(".md") and not is_excluded(f)):
        for n, line in doc_lines(root, doc):
            if MARKER in line:
                continue
            for m in SPAN.finditer(line):
                cand, lo, hi = m.group(1), m.group(2), m.group(3)
                if cand.startswith("/"):
                    continue
                if any(fnmatch.fnmatch(doc, g) and cand == p for g, p in allow):
                    continue
                target = res.resolve(doc, cand)
                if target is None:
                    if "/" not in cand:
                        if cand in res.basenames or not args.strict:
                            continue
                    failures.append(f"{doc}:{n}: missing path {cand}")
                    continue
                top = int(hi or lo) if lo else 0
                if top and res.line_count(target) < top:
                    failures.append(
                        f"{doc}:{n}: line {top} beyond end of {target} ({res.line_count(target)} lines): {cand}"
                    )

    if failures:
        print("\n".join(failures), file=sys.stderr)
        print(
            f"doc-path-check: {len(failures)} stale source path(s). Fix the doc, mark the line "
            f"with '{MARKER}', or allowlist it in scripts/doc-path-allow.txt.",
            file=sys.stderr,
        )
        return 1
    print("doc-path-check: every cited source path resolves")
    return 0


if __name__ == "__main__":
    sys.exit(main())
