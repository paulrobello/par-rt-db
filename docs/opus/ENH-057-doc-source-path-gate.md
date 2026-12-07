# ENH-057 — Documentation source-path drift gate

> Source: 2026-12-06 `/opus-audit`. Card tags `enhancement`, `audit-2026-12-06`.
> Root-causes DOC-102. Stale `server/src/<module>.rs` paths survived two sweeps (DOC-001 in
> 2026-07, DOC-001 on 2026-11-13), because each sweep fixed only the files it named.

## Goal

Fail `make checkall` when a living doc cites a repository source path that does not exist.
Every later module split then forces the doc fix into the same change.

## Current-state context

- Docs cite source paths in backticks, in three forms:
  - `` `server/src/txn/mod.rs:43` `` (repo-relative)
  - `` `committer/arms/mutate.rs` `` (relative to `server/src/`, a convention stated per file,
    e.g. in CHANGELOG.md's header and the server/README intro)
  - `` `txn.rs::MAX_STEPS` `` (path plus symbol)
- parsight `doc_links mode=broken` catches markdown *links*, not backticked code spans, which
  is why DOC-102's paths went unflagged until an audit read them.
- Historical documents must be excluded: `AUDIT*.md`, `docs/fable/`, `docs/opus/`,
  `docs/superpowers/` (specs and plans are frozen history), and CHANGELOG released sections.
  FEATURE_MATRIX per-row "as shipped" notes are a policy choice: DOC-102 either updates them or
  adds a header saying they are as-shipped. Run this gate after DOC-102 lands, so it starts green.
- Similar script gates exist in `scripts/*.sh` and are wired into `Makefile:712`.

## Implementation steps

1. Write `scripts/doc-path-check.py`. It is a Python 3 stdlib-only script run with
   `uv run --no-project` or `python3`. Python is used because the matching logic is not
   comfortable in bash.
   1. Inputs: every tracked `*.md` file (`git ls-files '*.md'`), minus the excluded globs above,
      minus anything under `node_modules`.
   2. For each backticked span, extract candidates with the regex
      `` `([A-Za-z0-9_./-]+\.(rs|ts|tsx|py|go|swift|kt|kts|sh|yml|yaml|toml|json|sql))(:\d+(-\d+)?)?(::[A-Za-z_][A-Za-z0-9_:]*)?` ``.
   3. Resolve each candidate against these roots, in order, and treat it as valid if any root
      resolves to a tracked file:
      - the repo root;
      - the doc's own directory;
      - the doc's package root (`server/`, `ts-client/`, and so on, for docs inside a package);
      - `server/src/` (the server-relative convention);
      - `<package>/src/` for client READMEs.
   4. Bare filenames with no `/` (e.g. `` `notify.rs` ``) are ambiguous. Accept them if any
      tracked file has that basename, and report them only with `--strict`.
   5. When `:LINE` is present, also check that the file has at least that many lines. This
      catches truncation drift cheaply. Do not check symbol names in the first version.
   6. Print `doc:line: missing path <candidate>` for each failure, and exit 1 if any failed.
   7. Support an allowlist file `scripts/doc-path-allow.txt` (one `doc-glob<TAB>path` per line)
      for deliberate references to files that do not exist, such as the example in
      `docs/DOCUMENTATION_STYLE_GUIDE.md` that is marked `<!-- doc-path: example -->`. Also honor
      an inline `<!-- doc-path: example -->` marker on the same line.
2. Add the Make target `doc-path-check` and put it in the `checkall` prerequisites after
   `cli-docs-check`.
3. Add `scripts/doc-path-check.test.sh` with fixture docs in a temp dir:
   - a missing path fails;
   - a server-relative path resolves;
   - a too-large line number fails;
   - an example marker passes;
   - an excluded directory is skipped.

   Wire it in as `doc-path-check-selftest`.
4. Document the rule in `CONTRIBUTING.md`: moving or splitting a module means running
   `make doc-path-check`, and the gate lists every doc to fix.
5. First run, after DOC-102: fix any residual hits, or allowlist them with a reason.

## Files to touch

- `scripts/doc-path-check.py` (new)
- `scripts/doc-path-check.test.sh` (new)
- `scripts/doc-path-allow.txt` (new, possibly empty)
- `Makefile`, `CONTRIBUTING.md`

## Verify

1. On the tree after DOC-102, `make doc-path-check` exits 0.
2. Temporarily rename `server/src/notify.rs` to `notify2.rs` in a scratch checkout, without
   committing. `make doc-path-check` must exit 1 and list `docs/ARCHITECTURE.md` and the other
   docs citing `notify.rs`. Revert afterwards.
3. `make doc-path-check-selftest` passes all fixtures.
4. `make checkall` is green, and its prerequisite line includes `doc-path-check`.
5. The runtime is under 2 s: `time make doc-path-check`.

## Rollback

Drop the targets from `checkall`. No runtime code is touched.
