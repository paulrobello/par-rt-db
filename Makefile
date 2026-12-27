COMPOSE_DEV = docker compose -f docker-compose.dev.yml
export RTDB_TEST_DATABASE_URL ?= postgres://rtdb:rtdb@127.0.0.1:55434/rtdb
DEPLOY_HOST ?= root@docker-host.example.com
DEPLOY_PATH = /docker/par-rt-db
# Public healthz URL the deploy target verifies after the rollout. The default
# is the scrubbed placeholder; operators override it (or DEPLOY_HOST) locally —
# never commit real hostnames (see the hostname-leak-check gate).
DEPLOY_PUBLIC_URL ?= https://rtdb.example.com/healthz
# Short sha of the working-tree HEAD, baked into /healthz on deploy. Passed as
# a shell env on the remote `docker compose up` (shell env overrides .env) so
# the build arg — and thus the deployed binary's git_commit label — always tracks
# the commit being deployed, without touching docker-host's .env.
DEPLOY_COMMIT := $(shell git rev-parse --short HEAD)
# Gate cache key for checkall-cached. A clean tree keys on its committed
# content hash (exact reuse); a DIRTY tree gets a unique-per-invocation key so
# uncommitted working-tree content can never reuse — or poison — a cached
# verdict (deploys normally ship committed trees; gating a dirty tree always
# runs the full gate).
GATE_KEY := $(shell key=$$(git rev-parse 'HEAD^{tree}' 2>/dev/null); test -z "$$(git status --porcelain 2>/dev/null)" || key="$$key-dirty-$$(date +%s)"; echo "$$key")
GATE_STAMP = target/.gate-tree

# swift-client needs the Swift 6 toolchain; this repo's gate only carries one
# on Darwin (the ubuntu CI image has no Swift). Every swift line in the
# aggregate sweeps is guarded by this test: it runs on the Mac (and the
# macos-latest CI job), and echoes a loud skip on Linux so the ubuntu gate
# stays green without silently dropping the package.
SWIFT_OS := $(shell uname -s)
SWIFT_SKIP := @echo "Skipping swift-client (non-Darwin host)"
SWIFT_IF_DARWIN = $(if $(filter Darwin,$(SWIFT_OS)),$(1),$(SWIFT_SKIP))
SWIFT_CLIENT_IF_DARWIN = $(if $(filter Darwin,$(SWIFT_OS)),cd swift-client && $(1),$(SWIFT_SKIP))

# One retry, twice: Maven Central (and plugins.gradle.org, which proxies it)
# intermittently 429s fresh CI runners fetching pinned artifacts — the jacoco
# agent (run 49478234170), the kotlin-gradle-plugins-bom (run 49618563418,
# configure-phase resolution failures included, which no task-level retry
# catches). The outage window is seconds to minutes, so back off 60s then 120s
# and retry the whole gradle invocation. Every kotlin-client gradle leg in the
# composite targets and per-package targets goes through this helper; a bare
# inline call bypasses the retry.
define kgradle
	cd kotlin-client && { ./gradlew --no-watch-fs --console=plain $(1) || \
	  (sleep 60 && ./gradlew --no-watch-fs --console=plain $(1)) || \
	  (sleep 120 && ./gradlew --no-watch-fs --console=plain $(1)); }
endef

# Pinned Swift tool versions (the scanner-version convention: cargo-audit 0.22.2,
# pip-audit 2.10.1, govulncheck v1.8.0 are pinned the same way). A newer
# swiftformat reformats code the pinned one accepts (0.64.x rewrote six files
# in e3dad42), so local and CI must run the SAME release. CI installs these
# exact releases from the upstream release zips (.github/workflows/ci.yml,
# `swift` job, which carries the SHA-256 of each zip); `swift-tool-versions-check`
# fails fmt-check and lint when the installed tool differs. Bump deliberately:
# update both values here, the versions and checksums in ci.yml, then re-run
# `make fmt` in swift-client/ and commit any reformatting.
#   swiftformat 0.64.8  https://github.com/nicklockwood/SwiftFormat/releases/tag/0.64.8
#   swiftlint   0.65.1  https://github.com/realm/SwiftLint/releases/tag/0.65.1
SWIFTFORMAT_VERSION = 0.64.8
SWIFTLINT_VERSION = 0.65.1

.PHONY: clean build test lint fmt fmt-check typecheck checkall checkall-ci checkall-cached dev-db-up dev-db-down dev-db-clean dev-db-clean-check dev-db-startup-check \
	pre-commit pre-commit-update ts-dist-preflight ts-client-build ts-client-install dashboard-install \
	dashboard-test \
	python-client-install python-client-test python-client-lint python-client-fmt \
	python-client-typecheck python-client-checkall rust-client-check-features rtdb-cli deploy \
	env-drift-check dockerfile-stub-check backup-persistence-check offsite-backup-check publish-check cli-docs cli-docs-check \
	swift-tool-versions-check changelog-check changelog-check-selftest doc-path-check doc-path-check-selftest \
	rust-client-doc ts-client-doc python-client-doc swift-client-doc docs-api server-doc \
	host-reserve host-release host-reservation-check \
	go-client-install go-client-fmt go-client-fmt-check go-client-lint go-client-test \
	go-client-typecheck go-client-checkall gen-error-codes gen-error-codes-ts \
	gen-error-codes-ts-check gen-error-codes-rust gen-error-codes-rust-check \
	gen-spec-index-column-types gen-spec-index-column-types-check \
	gen-spec-computed-stamping gen-spec-computed-stamping-check \
	gen-spec-pagination gen-spec-pagination-check \
	gen-spec-validation gen-spec-validation-check \
	gen-spec-cursor-encoding gen-spec-cursor-encoding-check \
	gen-spec-patch-semantics gen-spec-patch-semantics-check \
	gen-spec-aggregate-terminals gen-spec-aggregate-terminals-check \
	gen-spec-search-modes gen-spec-search-modes-check \
	gen-spec-filter-operators gen-spec-filter-operators-check \
	gen-spec-counter-ops gen-spec-counter-ops-check \
	hostname-leak-check \
	kotlin-client-install kotlin-client-build kotlin-client-lint kotlin-client-typecheck \
	kotlin-client-test kotlin-client-checkall \
	swift-client-build swift-client-test swift-client-lint swift-client-fmt \
	swift-client-fmt-check swift-client-typecheck swift-client-checkall \
	swift-client-deps audit-deps \
	coverage coverage-fast coverage-rust coverage-ts coverage-dashboard coverage-python coverage-go coverage-kotlin coverage-swift \
	bench-micro bench bench-baseline \
	grind-start grind-start-anthropic grind-start-zai grind-start-grok grind-start-codex \
	grind-start-omp grind-stop grind-clean-logs


# The dashboard's typecheck/build resolve `@parcom/par-rt-db` from ts-client's
# gitignored `dist/` (workspace link + exports.types). Build it first so the
# gate never fails on a fresh or stale checkout.
ts-client-build:
	cd ts-client && bun run build

# Remove generated build output while preserving installed dependencies.
clean:
	cargo clean
	rm -rf ts-client/dist dashboard/dist dashboard/node_modules/.cache swift-client/.build .build
build: ts-client-build go-client-install
	cd core && cargo build
	cd server && cargo build
	cd rust-client && cargo build --all-features
	cd cli && cargo build --all-features
	cd dashboard && bun run build
	$(call kgradle,build -x test)
	$(call SWIFT_IF_DARWIN,swift build)

# Fails when the installed swiftformat/swiftlint differ from the pinned
# versions above (Darwin only, like every other swift line).
swift-tool-versions-check:
	$(call SWIFT_IF_DARWIN,./scripts/swift-tool-versions-check.sh $(SWIFTFORMAT_VERSION) $(SWIFTLINT_VERSION))

fmt:
	cargo fmt --all
	cd ts-client && bun run fmt
	cd dashboard && bun run fmt
	cd python-client && uv run ruff format .
	cd go-client && gofmt -w .
	$(call SWIFT_CLIENT_IF_DARWIN,swiftformat .)

fmt-check: swift-tool-versions-check
	cargo fmt --all -- --check
	cd ts-client && bun run fmt-check
	cd dashboard && bun run fmt-check
	cd python-client && uv run ruff format --check .
	cd go-client && test -z "$$(gofmt -l .)" || { echo 'gofmt needed:'; gofmt -l .; exit 1; }
	$(call SWIFT_CLIENT_IF_DARWIN,swiftformat --lint .)

# ARC-014: one workspace-level clippy invocation instead of four per-crate
# `cd X && cargo clippy` invocations. --all-features was already applied to
# every crate individually (core/server/rust-client/cli), so this is a
# behavior-preserving consolidation, not a new feature combination.
lint: swift-tool-versions-check
	cargo clippy --workspace --all-targets --all-features -- -D warnings
	cd ts-client && bun run lint
	cd dashboard && bun run lint
	cd python-client && uv run ruff check .
	cd go-client && go vet ./...
	cd go-client && go vet -tags live ./...
	$(call kgradle,compileKotlin compileTestKotlin)
	$(call SWIFT_CLIENT_IF_DARWIN,swiftlint --strict)

# ARC-014: workspace-level typecheck. The former `cargo check --workspace
# --all-targets --all-features` here was pure duplication: `make lint` runs
# clippy over the identical scope, and clippy is check + lints, so it already
# fails on everything check would fail on. What remains is the non-Rust
# typecheckers plus the Swift build, which clippy does not cover.
typecheck: ts-dist-preflight ts-client-build
	cd ts-client && bun run typecheck
	cd dashboard && bun run typecheck
	cd python-client && uv run pyright
	cd go-client && go vet ./...
	$(call kgradle,compileKotlin compileTestKotlin)
	$(call SWIFT_IF_DARWIN,swift build)

# Starts Postgres and nothing else: the dev database is shared across sessions,
# so a test-shaped name never proves a database is unused.
dev-db-up:
	$(COMPOSE_DEV) up -d --wait

dev-db-startup-check:
	./scripts/dev-db-startup-check.sh

dev-db-down:
	$(COMPOSE_DEV) down

# Drops every test-shaped schema and row on the shared dev Postgres, including
# those of a test run in another session. Run it by hand, only when no tests are
# active. Killed test runs leave schemas behind, and a large pile of them stalls
# merge_test. Requires psql on PATH and the dev Postgres up (make dev-db-up).
dev-db-clean:
	psql "$(RTDB_TEST_DATABASE_URL)" -f scripts/dev-db-clean.sql

# ENH-051: SwiftPM has no advisory database, so the Swift ecosystem's audit is
# a dependency *listing* only — the tree lands in the log for eyeball review.
# Darwin-guarded like every other swift line, so audit-deps passes on Linux.
swift-client-deps:
	$(call SWIFT_IF_DARWIN,swift package show-dependencies --format json)

# ENH-051: supply-chain audit across all six ecosystems. Needs the network
# (advisory databases), so it stays out of `checkall`; run by hand and by the
# weekly `deps-audit-weekly` CI job. Scanner versions are pinned: bump each one
# deliberately, after checking the release notes.
audit-deps: swift-client-deps
	@mkdir -p target
	@echo "=== [1/5] Rust: cargo audit (pinned 0.22.2) ==="
	cargo audit --version
	cargo audit --deny warnings
	@echo "=== [2/5] ts-client: bun audit ==="
	cd ts-client && bun audit
	@echo "=== [3/5] dashboard: bun audit ==="
	cd dashboard && bun audit
	@echo "=== [4/5] python-client: pip-audit (pinned 2.10.1) ==="
	@# --no-emit-project drops the `-e .` self-entry pip-audit cannot parse;
	@# --no-deps + --disable-pip: the export is already a fully resolved,
	@# exact-pinned set, and pip-audit's pip-resolution mode builds a venv via
	@# ensurepip, which crashes (SIGABRT) under uv-managed CPython 3.14.
	cd python-client && uv export --frozen --no-hashes --no-emit-project > ../target/requirements-audit.txt
	uvx pip-audit@2.10.1 --strict --no-deps --disable-pip -r target/requirements-audit.txt
	@echo "=== [5/5] go-client: govulncheck (golang.org/x/vuln v1.8.0) ==="
	@# GOTOOLCHAIN=auto lets the go.mod toolchain pin (go1.27.5, the first
	@# stdlib with GO-2026-7049/7051/7052 patched) apply even where the
	@# environment sets GOTOOLCHAIN=local — CI runners ship older Go and the
	@# pin was inert there (run 49442870832 measured the failure).
	cd go-client && GOTOOLCHAIN=auto go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 ./...

# ARC-014: one workspace-level `cargo test` instead of four per-crate
# invocations. --all-features is REQUIRED, not optional: rust-client declares
# six [[test]] targets behind `required-features` (golden_vector,
# query_combinations, semantics_corpus, hot_config_test, ws_integration,
# http_integration). Without the flag cargo silently SKIPS those targets, which
# would disable the wire-corpus parity enforcement that every client mirror
# depends on. The flag also enables the server's `otel` feature, which only
# compiles the OTLP layer — RTDB_OTEL_ENABLED still gates it at runtime, so a
# feature-compiled test binary makes zero OTLP calls.
# nextest runs each test in its own process with per-test retry quotas, so a
# known-flaky test doesn't force a full gate rerun (retries configured in
# .config/nextest.toml). Falls back to `cargo test` when the binary is absent
# locally. Doctests are skipped by nextest, but the workspace's doc tests are all `ignore`-marked (7 ignored, 0 run under
# `cargo test --doc`), so nothing is lost.
NEXTEST := $(shell command -v cargo-nextest >/dev/null 2>&1 && echo yes)
.PHONY: test-fast
test-fast:
	cargo test --locked -p par-rt-db-core --lib
	cd ts-client && bun run test tests/smoke.test.ts tests/golden-vector.test.ts
	cd dashboard && bunx vitest run src/lib/format.test.ts src/lib/errors.test.ts
	cd python-client && uv run pytest -q tests/test_public_exports.py tests/test_golden_vector.py

test: dev-db-up
ifeq ($(NEXTEST),yes)
	cargo nextest run --workspace --all-features
else
	cargo test --workspace --all-features
endif
	cd ts-client && bun run test
	cd dashboard && bun run test
	cd python-client && uv run pytest -q
	cd go-client && go test ./...
	$(call kgradle,test)
	$(call SWIFT_IF_DARWIN,swift test)

# ENH-050: measured line coverage; never part of `checkall`. The
# coverage-python/go/kotlin/swift/rust legs additionally enforce their engine
# floors (ENH-054). `make coverage` runs every package's suite under its coverage
# tool and leaves machine-readable reports at:
#   target/coverage/rust.lcov  target/coverage/python.lcov  target/coverage/go.out
#   ts-client/coverage/lcov.info  dashboard/coverage/lcov.info
# The Rust leg runs the server integration suite, so it needs the dev Postgres
# (dev-db-up prerequisite), and mirrors `test:`'s nextest branch. `cargo
# llvm-cov report --summary-only` re-prints the summary from the run's
# profiling data without re-executing anything.
coverage: coverage-rust coverage-ts coverage-dashboard coverage-python coverage-go coverage-kotlin coverage-swift

# The CI-lean set (coverage-weekly job): no Rust, no dev Postgres — every leg
# finishes in seconds. The instrumented Rust leg is local-only by policy: CI
# carries no long-running suites (Paul, 2026-10-12).
coverage-fast: coverage-ts coverage-dashboard coverage-python coverage-go

# ENH-054: engine coverage floors (docs/coverage-floors.md) — measured line
# coverage (statements for the go leg) over each client-mirror in-memory
# engine directory at floor setup
# (2026-11-14), minus a small ratchet step. Ratchet-only: never lower a floor
# to get a leg green; raising one after genuine test improvements is the point.
ENGINE_FLOOR_GO := 78.0
ENGINE_FLOOR_PYTHON := 89.0
ENGINE_FLOOR_KOTLIN := 90.0
ENGINE_FLOOR_SWIFT := 83.0
# ENGINE_FLOOR_TS has no Makefile variable: ts-client's floor lives as a vitest
# glob threshold in ts-client/vitest.config.ts (its single source of truth).
ENGINE_FLOOR_RUST := 87.0

coverage-rust: dev-db-up
	@mkdir -p target/coverage
# ENH-050: one exclusion, deliberate. merge_test's stale-registry regression
# guard is a DIFFERENTIAL wall-clock assert (with_stale < baseline + 3s);
# instrumentation multiplies each merge_users pass into minutes, so a 3-second
# delta can never hold under llvm-cov (820s try, 2026-10-12). The guard stays
# fully active in `make test` / checkall.
ifeq ($(NEXTEST),yes)
	cargo llvm-cov nextest --workspace --all-features -E 'not test(merge_users_skips_stale_registry_rows_without_paying_a_committer_spawn)' --lcov --output-path target/coverage/rust.lcov
else
	cargo llvm-cov --workspace --all-features --lcov --output-path target/coverage/rust.lcov -- --skip merge_users_skips_stale_registry_rows_without_paying_a_committer_spawn
endif
	cargo llvm-cov report --summary-only
# ENH-054: rust-client in_memory engine floor. Floor = measured 89.5
# (2026-11-14 `make coverage-rust`, 4662/5208 lines) minus a ratchet step,
# same convention as the other engines. Ratchet-only: never lower a floor to
# get a leg green; raising one after genuine test improvements is the point.
# Parses the same rust.lcov llvm-cov already writes; the lcov handler is
# exercised by the python leg.
	./scripts/coverage-floor-check.sh lcov target/coverage/rust.lcov rust-client/src/in_memory $(ENGINE_FLOOR_RUST)

coverage-ts:
	cd ts-client && bun run coverage

coverage-dashboard:
	cd dashboard && bun run coverage

coverage-python:
	@mkdir -p target/coverage
	cd python-client && uv run pytest --cov=par_rt_db --cov-report=lcov:../target/coverage/python.lcov --cov-report=term
	./scripts/coverage-floor-check.sh lcov target/coverage/python.lcov par_rt_db/in_memory $(ENGINE_FLOOR_PYTHON)

coverage-go:
	@mkdir -p target/coverage
	cd go-client && go test -coverprofile=../target/coverage/go.out ./...
	cd go-client && go tool cover -func=../target/coverage/go.out > ../target/coverage/go-func.txt
	@tail -1 target/coverage/go-func.txt
	./scripts/coverage-floor-check.sh go target/coverage/go.out inmemory/ $(ENGINE_FLOOR_GO)

# ENH-054: local-only legs (gradle + a full instrumented swift test run don't
# fit CI's lean-coverage budget; the fast legs above ride CI's coverage-weekly
# job as before). coverage-kotlin runs `jacocoTestReport`, which depends on
# test, so the report leg never skips the tests that feed it.
coverage-kotlin:
	@mkdir -p target/coverage
	$(call kgradle,jacocoTestReport)
	./scripts/coverage-floor-check.sh kover kotlin-client/build/reports/jacoco/test/jacocoTestReport.xml dev.parrtdb.inmemory $(ENGINE_FLOOR_KOTLIN)

coverage-swift:
	@mkdir -p target/coverage
	$(call SWIFT_IF_DARWIN,cd swift-client && swift test --enable-code-coverage)
	$(call SWIFT_IF_DARWIN,xcrun llvm-cov export -summary-only -instr-profile .build/debug/codecov/default.profdata .build/debug/ParRtDbClientTests.xctest/Contents/MacOS/ParRtDbClientTests > target/coverage/swift-llvm-cov.json)
	$(call SWIFT_IF_DARWIN,./scripts/coverage-floor-check.sh llvmcov target/coverage/swift-llvm-cov.json Sources/ParRtDbClient/InMemory $(ENGINE_FLOOR_SWIFT))

go-client-install:
	cd go-client && go mod download

ts-client-install:
	cd ts-client && bun install
	cd ts-client/docs-toolchain && bun install --frozen-lockfile
dashboard-install:
	bun install
	cd dashboard && bun install

dashboard-test:
	cd dashboard && bun run test

python-client-install:
	# `--all-extras` installs the optional `http` (httpx) and `ws` (websockets)
	# dependencies alongside the default `dev` group, so pyright can resolve the
	# imports those surfaces use during `make python-client-typecheck`.
	cd python-client && uv sync --all-extras

python-client-test:
	cd python-client && uv run pytest -q

python-client-lint:
	cd python-client && uv run ruff check .

python-client-fmt:
	cd python-client && uv run ruff format .

python-client-typecheck:
	cd python-client && uv run pyright

python-client-checkall: python-client-fmt python-client-lint python-client-typecheck python-client-test

# gofmt is Go's formatter; `go vet` doubles as the typecheck analog (it
# type-checks every package). The dep guard re-asserts the stdlib-only rule:
# coder/websocket may only appear in wsclient's dependency tree.
go-client-fmt:
	cd go-client && gofmt -w .

go-client-fmt-check:
	cd go-client && test -z "$$(gofmt -l .)" || { echo 'gofmt needed:'; gofmt -l .; exit 1; }

go-client-lint:
	cd go-client && go vet ./...
	cd go-client && go vet -tags live ./...
	cd go-client && go list -deps . ./wire ./dsl ./errors ./httpclient ./inmemory | grep -q coder/websocket && { echo 'stdlib-only package transitively imports coder/websocket'; exit 1; } || true

go-client-typecheck: go-client-install
	cd go-client && go vet ./...

go-client-test:
	cd go-client && go test -race ./...

go-client-checkall: go-client-fmt-check go-client-lint go-client-typecheck go-client-test

# ARC-001: regenerate the Go client's error-code tables (errors-package
# const block, httpStatus map, AllCodes; root-package Code* aliases) from
# wire-corpus/error-codes.json — the canonical table the server regenerates
# from server/src/error.rs::ErrorCode. Run after any ErrorCode
# add/remove/status change, in the same change.
# go-client/wire/error_codes_test.go fails the gate when the committed
# table disagrees with the fixture.
gen-error-codes:
	cd go-client && go generate .

# ARC-001 follow-up: the same generate/check pattern for the two remaining
# hand-maintained error-code lists — ts-client's `ALL_ERROR_CODES` (generated
# into src/errors_gen.ts) and rust-client's corpus table (generated into
# src/error_codes_gen.rs). Run after any ErrorCode add/remove/status change,
# in the same change. The -check legs in checkall fail when the committed
# generated file disagrees with the fixture (ts-client's wire-corpus test and
# rust-client's exhaustive-match test stay as belt-and-suspenders).
gen-error-codes-ts:
	cd ts-client && bun internal/gen-errorcodes.ts

gen-error-codes-ts-check:
	@tmpdir=$$(mktemp -d); \
	if (cd ts-client && bun internal/gen-errorcodes.ts --out "$$tmpdir/errors_gen.ts") \
		&& diff -u ts-client/src/errors_gen.ts "$$tmpdir/errors_gen.ts"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "ts-client/src/errors_gen.ts is stale — run 'make gen-error-codes-ts' and commit the result" >&2; \
		exit $$status; \
	fi

gen-error-codes-rust:
	cd rust-client && cargo run --quiet --bin gen-error-codes

gen-error-codes-rust-check:
	@tmpdir=$$(mktemp -d); \
	if (cd rust-client && cargo run --quiet --bin gen-error-codes -- --out "$$tmpdir/error_codes_gen.rs") \
		&& diff -u rust-client/src/error_codes_gen.rs "$$tmpdir/error_codes_gen.rs"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "rust-client/src/error_codes_gen.rs is stale — run 'make gen-error-codes-rust' and commit the result" >&2; \
		exit $$status; \
	fi

# ENH-052 family 1: wire-corpus/spec/index-column-types.json — the FieldType
# -> Postgres column-type decision table, generated from
# server/src/schema/value.rs::indexed_column_type (see server/src/spec_corpus.rs).
# Run after any FieldType/indexColumnType mapping change, in the same change.
# The -check leg in checkall fails when the committed fixture disagrees with a
# fresh generation.
gen-spec-index-column-types:
	cd server && cargo run --quiet --bin gen-spec-index-column-types

gen-spec-index-column-types-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-index-column-types -- --out "$$tmpdir/index-column-types.json") \
		&& diff -u wire-corpus/spec/index-column-types.json "$$tmpdir/index-column-types.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/index-column-types.json is stale — run 'make gen-spec-index-column-types' and commit the result" >&2; \
		exit $$status; \
	fi

# ENH-052 family 2: wire-corpus/spec/computed-stamping.json — the computed-field
# stamping decision table (ENH-028), generated from
# server/src/txn/stamp.rs::stamp_computed + value_expr.rs::eval_value_expr
# (see server/src/spec_corpus.rs). Run after any ValueExpr/stamping semantics
# change, in the same change. The -check leg in checkall fails when the
# committed fixture disagrees with a fresh generation.
gen-spec-computed-stamping:
	cd server && cargo run --quiet --bin gen-spec-computed-stamping

gen-spec-computed-stamping-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-computed-stamping -- --out "$$tmpdir/computed-stamping.json") \
		&& diff -u wire-corpus/spec/computed-stamping.json "$$tmpdir/computed-stamping.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/computed-stamping.json is stale — run 'make gen-spec-computed-stamping' and commit the result" >&2; \
		exit $$status; \
	fi

# ENH-052 family 3: wire-corpus/spec/aggregate-terminals.json — the aggregate
# terminal decision table (count/sum/avg/min/max over row sets and groups),
# generated from the server's reference reduction of the aggregate SQL
# semantics (see server/src/spec_corpus.rs). Run after any aggregate-terminal
# semantics change, in the same change. The -check leg in checkall fails when
# the committed fixture disagrees with a fresh generation.
gen-spec-aggregate-terminals:
	cd server && cargo run --quiet --bin gen-spec-aggregate-terminals

gen-spec-aggregate-terminals-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-aggregate-terminals -- --out "$$tmpdir/aggregate-terminals.json") \
		&& diff -u wire-corpus/spec/aggregate-terminals.json "$$tmpdir/aggregate-terminals.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/aggregate-terminals.json is stale — run 'make gen-spec-aggregate-terminals' and commit the result" >&2; \
		exit $$status; \
	fi

# ENH-052 family 4: wire-corpus/spec/pagination.json — the btree
# keyset-pagination decision table, generated from the server's reference walk
# of the paginate SQL semantics (see server/src/spec_corpus/pagination.rs).
# Run after any paginate/cursor semantics change, in the same change. The
# -check leg in checkall fails when the committed fixture disagrees with a
# fresh generation.
gen-spec-pagination:
	cd server && cargo run --quiet --bin gen-spec-pagination

gen-spec-pagination-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-pagination -- --out "$$tmpdir/pagination.json") \
		&& diff -u wire-corpus/spec/pagination.json "$$tmpdir/pagination.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/pagination.json is stale — run 'make gen-spec-pagination' and commit the result" >&2; \
		exit $$status; \
	fi

# ENH-052 family 5: wire-corpus/spec/validation.json — the push-schema
# validation decision table, generated by running the server's own
# SchemaDef::validate over the input matrix
# (server/src/spec_corpus/spec_corpus_validation_rows.json; see
# server/src/spec_corpus/validation.rs). Run after any push-validation rule
# change, in the same change. The -check leg in checkall fails when the
# committed fixture disagrees with a fresh generation.
gen-spec-validation:
	cd server && cargo run --quiet --bin gen-spec-validation

gen-spec-validation-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-validation -- --out "$$tmpdir/validation.json") \
		&& diff -u wire-corpus/spec/validation.json "$$tmpdir/validation.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/validation.json is stale — run 'make gen-spec-validation' and commit the result" >&2; \
		exit $$status; \
	fi

gen-spec-cursor-encoding:
	cd server && cargo run --quiet --bin gen-spec-cursor-encoding

gen-spec-cursor-encoding-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-cursor-encoding -- --out "$$tmpdir/cursor-encoding.json") \
		&& diff -u wire-corpus/spec/cursor-encoding.json "$$tmpdir/cursor-encoding.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/cursor-encoding.json is stale — run 'make gen-spec-cursor-encoding' and commit the result" >&2; \
		exit $$status; \
	fi

gen-spec-patch-semantics:
	cd server && cargo run --quiet --bin gen-spec-patch-semantics

gen-spec-patch-semantics-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-patch-semantics -- --out "$$tmpdir/patch-semantics.json") \
		&& diff -u wire-corpus/spec/patch-semantics.json "$$tmpdir/patch-semantics.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/patch-semantics.json is stale — run 'make gen-spec-patch-semantics' and commit the result" >&2; \
		exit $$status; \
	fi

gen-spec-search-modes:
	cd server && cargo run --quiet --bin gen-spec-search-modes

gen-spec-search-modes-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-search-modes -- --out "$$tmpdir/search-modes.json") \
		&& diff -u wire-corpus/spec/search-modes.json "$$tmpdir/search-modes.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/search-modes.json is stale — run 'make gen-spec-search-modes' and commit the result" >&2; \
		exit $$status; \
	fi

gen-spec-filter-operators:
	cd server && cargo run --quiet --bin gen-spec-filter-operators

gen-spec-filter-operators-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-filter-operators -- --out "$$tmpdir/filter-operators.json") \
		&& diff -u wire-corpus/spec/filter-operators.json "$$tmpdir/filter-operators.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/filter-operators.json is stale — run 'make gen-spec-filter-operators' and commit the result" >&2; \
		exit $$status; \
	fi

gen-spec-counter-ops:
	cd server && cargo run --quiet --bin gen-spec-counter-ops

gen-spec-counter-ops-check:
	@tmpdir=$$(mktemp -d); \
	if (cd server && cargo run --quiet --bin gen-spec-counter-ops -- --out "$$tmpdir/counter-ops.json") \
		&& diff -u wire-corpus/spec/counter-ops.json "$$tmpdir/counter-ops.json"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "wire-corpus/spec/counter-ops.json is stale — run 'make gen-spec-counter-ops' and commit the result" >&2; \
		exit $$status; \
	fi

# Kotlin/JVM client. The Gradle wrapper pins Gradle itself; the only host
# requirement is a JDK 17+ (CI installs Temurin 21). Compiler warnings are
# errors (build.gradle.kts), so compile doubles as lint and typecheck, and the
# Gradle `test` task runs the semantics corpus, golden vector and wire corpus
# with zero skips (SemanticsCorpusTest fails if any case skips kotlin).
kotlin-client-install:
	cd kotlin-client && ./gradlew --console=plain --version

kotlin-client-build:
	$(call kgradle,build -x test)

kotlin-client-lint:
	$(call kgradle,compileKotlin compileTestKotlin)

kotlin-client-typecheck: kotlin-client-lint

kotlin-client-test:
	$(call kgradle,test)

kotlin-client-checkall: kotlin-client-lint kotlin-client-test

# Darwin-guarded (see SWIFT_IF_DARWIN at the top): `swift build` doubles as
# typecheck — the Swift compiler has no separate check-only surface in SPM.
swift-client-build:
	$(call SWIFT_IF_DARWIN,swift build)

swift-client-test:
	$(call SWIFT_IF_DARWIN,swift test)

swift-client-lint: swift-tool-versions-check
	$(call SWIFT_CLIENT_IF_DARWIN,swiftlint --strict)

swift-client-fmt: swift-tool-versions-check
	$(call SWIFT_CLIENT_IF_DARWIN,swiftformat .)

# Check-only twin of swift-client-fmt: the gate fails on unformatted Swift
# instead of silently applying the format. Must run before the applying fmt in
# swift-client-checkall — a check after the apply could never fail — matching
# the root checkall, which carries fmt-check with no apply step at all.
swift-client-fmt-check: swift-tool-versions-check
	$(call SWIFT_CLIENT_IF_DARWIN,swiftformat --lint .)

swift-client-typecheck:
	$(call SWIFT_IF_DARWIN,swift build)

swift-client-checkall: swift-client-fmt-check swift-client-fmt swift-client-lint swift-client-typecheck swift-client-test

# ARC-110: verify the rust-client library AND its test targets compile under
# every meaningful feature combination, not only --all-features. The [[test]]
# required-features in rust-client/Cargo.toml gate the test binaries; this loop
# catches a regression where a test reintroduces an ungated feature import.
# Uses --manifest-path so each iteration is independent of shell cwd.
rust-client-check-features:
	@set -e; \
	for feats in "" "http" "ws" "admin" "in_memory" "http,ws" "http,in_memory" "http,ws,admin,in_memory"; do \
		if [ -z "$$feats" ]; then \
			echo "=== rust-client: cargo check --all-targets (no features) ==="; \
			cargo check --manifest-path rust-client/Cargo.toml --all-targets --no-default-features; \
		else \
			echo "=== rust-client: cargo check --all-targets --features '$$feats' ==="; \
			cargo check --manifest-path rust-client/Cargo.toml --all-targets --no-default-features --features "$$feats"; \
		fi; \
	done
	@echo "=== rust-client: cargo doc --all-features (deny warnings) ==="
	RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features --manifest-path rust-client/Cargo.toml


rust-client-doc:
	RUSTDOCFLAGS="-D warnings -D rustdoc::broken_intra_doc_links" cargo doc --no-deps --all-features --manifest-path rust-client/Cargo.toml

server-doc:
	RUSTDOCFLAGS="-D warnings -D rustdoc::broken_intra_doc_links" cargo doc --no-deps --all-features -p rtdb-server

ts-client-doc:
	cd ts-client && bun run doc

python-client-doc:
	cd python-client && uv run --all-extras pdoc par_rt_db -o docs-api --docformat google

swift-client-doc:
	$(call SWIFT_IF_DARWIN,mkdir -p swift-client/docs-api && swift package --allow-writing-to-directory swift-client/docs-api generate-documentation --target ParRtDbClient --output-path swift-client/docs-api/ParRtDbClient.doccarchive --transform-for-static-hosting --hosting-base-path par-rt-db/swift --warnings-as-errors)

docs-api: rust-client-doc ts-client-doc python-client-doc swift-client-doc server-doc

rtdb-cli:
	cd cli && cargo build --release

# ENH-025: regenerate the cli/README.md command reference (the
# cli-reference:begin/end marker region) from the CLI's own clap definitions.
# env -u: clap renders each `[env: VAR=…]` default from the live environment,
# so a dev shell with RTDB_URL exported would bake a private value into the
# committed docs — regenerate and verify against a clean RTDB_* environment.
CLI_DOCS_ENV = env -u RTDB_URL -u RTDB_DB -u RTDB_TOKEN -u RTDB_ADMIN_KEY

cli-docs:
	cd cli && $(CLI_DOCS_ENV) cargo run --quiet --bin gen-cli-docs -- README.md

# Gate half: regenerate a copy of the README and diff it against the committed
# one — any difference means the documented reference is stale.
cli-docs-check:
	@tmpdir=$$(mktemp -d); \
	cp cli/README.md "$$tmpdir/README.md"; \
	if (cd cli && $(CLI_DOCS_ENV) cargo run --quiet --bin gen-cli-docs -- "$$tmpdir/README.md") \
		&& diff -u cli/README.md "$$tmpdir/README.md"; then \
		rm -rf "$$tmpdir"; \
	else \
		status=$$?; rm -rf "$$tmpdir"; \
		echo "cli/README.md command reference is stale — run 'make cli-docs' and commit the result" >&2; \
		exit $$status; \
	fi

# Fails when a documented RTDB_* var isn't forwarded to the container by
# docker-compose.yml (compose's `environment:` block is an explicit allowlist,
# so a .env-only key silently does nothing).
env-drift-check:
	./scripts/env-drift-check.sh

# ENH-056: fail when a user-visible commit (feat/fix/perf/security/deps) since
# the last release is neither cited by short SHA in CHANGELOG.md [Unreleased]
# nor marked `Changelog: skip` (or `Changelog: <section>` in a commit that edits
# CHANGELOG.md). Baseline: scripts/changelog-baseline.sha until a release tag
# contains it. LOCAL-ONLY like hostname-leak-check: it reads git history, and
# CI's drift job runs a fixed target list on a shallow checkout, so it is not
# wired into ci.yml.
changelog-check:
	./scripts/changelog-coverage-check.sh

changelog-check-selftest:
	./scripts/changelog-coverage-check.test.sh

# ENH-057: fail when a living markdown doc cites a backticked source path (or
# `path:LINE` past end of file) that does not exist. Excludes frozen history
# (AUDIT*.md, docs/fable, docs/opus, docs/superpowers, released CHANGELOG
# sections); deliberate examples use `<!-- doc-path: example -->` or
# scripts/doc-path-allow.txt. Pure git + python3 stdlib, so it is CI-safe, but
# it stays out of ci.yml's drift job until that job's target list is revisited.
doc-path-check:
	python3 scripts/doc-path-check.py

doc-path-check-selftest:
	./scripts/doc-path-check.test.sh

# ARC-011: a `[[test]]` declared in a non-server workspace member must have a
# stub in the Dockerfile's dependency layer, or `make deploy` fails at cargo's
# manifest parse — a break `checkall` could not otherwise see.
dockerfile-stub-check:
	./scripts/dockerfile-stub-check.sh

backup-persistence-check:
	./scripts/backup-persistence-check.sh

# Proves the offsite dump copy (deploy/parrtdb-offsite-backup.sh) with stubbed
# docker, ssh and rsync: a stale, unreadable or corrupt dump is never recorded
# as shipped.
offsite-backup-check:
	./scripts/offsite-backup-check.sh

# Proves dev-db-clean.sql in a throwaway database on the dev Postgres: seeds a
# test schema, pattern-matching rows and a non-matching sentinel, runs the real
# clean, asserts the fixtures are gone and the sentinel survives. The shared
# rtdb database is only read. Runs after `test` in checkall, so the dev db is up
# and bootstrapped.
dev-db-clean-check:
	./scripts/dev-db-clean-check.sh

# SEC-007: fail when tracked files reference the operator's real infrastructure
# hostnames. The patterns live in a gitignored local file (.hostname-leak-patterns,
# one extended regex per line) so the patterns themselves are never published.
# A fresh checkout without the file skips the check (CI-safe).
hostname-leak-check:
	@if [ ! -f .hostname-leak-patterns ]; then \
		echo "hostname-leak-check: .hostname-leak-patterns not present — skipping"; \
	else \
		if ! git grep -qEf .hostname-leak-patterns -- . ; then \
			echo "hostname-leak-check: no tracked file matches the leak patterns"; \
		else \
			echo "hostname-leak-check: LEAK — tracked files reference real infrastructure hostnames:" >&2; \
			git grep -nEf .hostname-leak-patterns -- . >&2; \
			exit 1; \
		fi; \
	fi

# ARC-003: preflight for the dashboard's gitignored SDK dependency. The
# dashboard resolves @parcom/par-rt-db from ts-client/dist; when it is missing
# (fresh checkout/worktree) or stale, the gate used to fail deep inside
# dashboard typecheck with a missing-module error that reads like a code
# defect. This fails first, naming the actual cause and fix. Cheap (stat only)
# and placed before every other leg; `typecheck`'s ts-client-build prerequisite
# then rebuilds it so the same gate run proceeds on a current SDK.
ts-dist-preflight:
	./scripts/ts-dist-preflight.sh

checkall: ts-dist-preflight dev-db-startup-check env-drift-check changelog-check changelog-check-selftest dockerfile-stub-check backup-persistence-check offsite-backup-check hostname-leak-check cli-docs-check doc-path-check doc-path-check-selftest gen-error-codes-ts-check gen-error-codes-rust-check gen-spec-index-column-types-check gen-spec-computed-stamping-check \
	gen-spec-aggregate-terminals-check gen-spec-pagination-check gen-spec-validation-check gen-spec-cursor-encoding-check gen-spec-patch-semantics-check gen-spec-search-modes-check gen-spec-counter-ops-check gen-spec-filter-operators-check docs-api fmt-check lint typecheck test rust-client-check-features publish-check dev-db-clean-check
	@mkdir -p target && echo "$(GATE_KEY)" > $(GATE_STAMP)

# CI-parity gate (ARC-311). On Darwin `checkall` runs every leg of the
# push-triggered jobs in .github/workflows/ci.yml: drift (env-drift-check,
# dockerfile-stub-check, backup-persistence-check, offsite-backup-check, hostname-leak-check,
# cli-docs-check), lint (fmt-check, lint), typecheck, test, features
# (rust-client-check-features), docs (docs-api), and swift (the swift-client
# legs inside fmt-check/lint/typecheck/test) — so the CI-parity gate is
# `checkall` itself (plus local-only extras CI does not run: changelog-check,
# doc-path-check, dev-db-startup-check). The weekly jobs (coverage-weekly,
# deps-audit-weekly) are excluded by design. On a non-Darwin host the Swift
# legs skip loudly and CI's macOS `swift` job is the only coverage.
checkall-ci: checkall

# Content-addressed gate reuse for deploys: `checkall` stamps the gate key
# (committed tree hash, clean trees only) into target/.gate-tree on every green
# run, and `deploy` reuses that verdict when the key matches. A cached gate
# cannot go stale-wrong: any edit to any tracked file changes the tree hash or
# makes the tree dirty (unique key, never cached) and forces a full re-gate.
# `make checkall` always runs the full gate and refreshes the stamp.
checkall-cached:
	@if [ -f "$(GATE_STAMP)" ] && [ "$$(cat "$(GATE_STAMP)")" = "$(GATE_KEY)" ]; then \
		echo "gate: cached green for $(GATE_KEY) — run 'make checkall' to force"; \
	else \
		$(MAKE) checkall; \
	fi
# ENH-031: validate every registry artifact before a release tag — lockstep
# manifests, crates dry-runs, npm pack contents, uv build + twine check
# (scripts/publish-check.sh). PUBLISH_CHECK_ARGS passes flags through to the
# script; the release workflow's verify job runs plain `make publish-check`
# on a push-to-main (release.yml gated by vars.ENABLE_AUTO_PUBLISH), where
# publish-check has no tag checkout to pin against — NOTICEs stay notices.
publish-check:
	./scripts/publish-check.sh $(PUBLISH_CHECK_ARGS)


# ENH-033: criterion micro-benchmarks over the pure hot paths (server) and the
# in-memory engine (rust-client). No Postgres, no server process. Deliberately
# NOT part of `checkall` — too slow for the PR gate; `--all-targets` in
# `typecheck`/`lint` already keeps these compiling. HTML reports land under
# target/criterion/*/report/index.html.
bench-micro:
	cargo bench --manifest-path server/Cargo.toml
	cargo bench --manifest-path rust-client/Cargo.toml --features in_memory

# ENH-033: black-box load benchmark. Starts real rtdb-server process(es)
# against the dev Postgres, drives them with scripts/bench/load.ts, then
# unconditionally tears the server(s) down — the `trap ... EXIT` fires on
# success, failure, or the `timeout` below killing the load script, so a
# crashed run never leaves an rtdb-server process behind (verify with
# `pgrep -f rtdb-server`).
#
# Two instances (RTDB_MULTI_INSTANCE=true, same RTDB_DATABASE_URL) so
# scenario (c) can measure forward round-trip latency. Which of the two wins
# the ownership advisory lock is a race (committer/lease.rs) — this target
# does not track it, so it deliberately omits `--owner-pid` and scenario (c)
# reports forward-latency only, not takeover time (see load.ts --help and
# CONTRIBUTING.md's Benchmarks section).
bench: dev-db-up ts-client-build
	@set -e; \
	export RTDB_DATABASE_URL='postgres://rtdb:rtdb@127.0.0.1:55434/rtdb'; \
	export RTDB_ADMIN_KEY="$$(openssl rand -hex 32)"; \
	export RTDB_PUBLIC_URL='http://localhost:8300'; \
	SERVER1_PID=""; SERVER2_PID=""; \
	cleanup() { \
		[ -n "$$SERVER1_PID" ] && kill "$$SERVER1_PID" 2>/dev/null; \
		[ -n "$$SERVER2_PID" ] && kill "$$SERVER2_PID" 2>/dev/null; \
		wait "$$SERVER1_PID" "$$SERVER2_PID" 2>/dev/null; \
		true; \
	}; \
	trap cleanup EXIT; \
	echo "=== bench: building rtdb-server (release) ==="; \
	cargo build --release --manifest-path server/Cargo.toml --bin rtdb-server; \
	echo "=== bench: starting server on :8300 (owner or shadow) ==="; \
	RTDB_PORT=8300 RTDB_MULTI_INSTANCE=true RTDB_WAKE_SWEEP_INTERVAL_SECS=0 ./target/release/rtdb-server & \
	SERVER1_PID=$$!; \
	echo "=== bench: starting server on :8301 (owner or shadow) ==="; \
	RTDB_PORT=8301 RTDB_MULTI_INSTANCE=true RTDB_WAKE_SWEEP_INTERVAL_SECS=0 ./target/release/rtdb-server & \
	SERVER2_PID=$$!; \
	for port in 8300 8301; do \
		echo "=== bench: waiting for :$$port/healthz ==="; \
		ok=0; \
		for i in $$(seq 1 30); do \
			if curl -fsS "http://127.0.0.1:$$port/healthz" >/dev/null 2>&1; then ok=1; break; fi; \
			sleep 1; \
		done; \
		[ "$$ok" = 1 ] || { echo "server on :$$port never became healthy" >&2; exit 1; }; \
	done; \
	echo "=== bench: running load scenarios (5 min deadline) ==="; \
	timeout 300 bun run scripts/bench/load.ts --admin-key "$$RTDB_ADMIN_KEY"

# ENH-033: human-run only — deliberately overwrites the committed
# bench/baseline.json. Never invoked by CI or checkall.
bench-baseline: bench
	@sha=$$(git rev-parse --short HEAD); \
	result="bench/results/$$sha.json"; \
	[ -f "$$result" ] || { echo "bench-baseline: expected $$result, not found" >&2; exit 1; }; \
	cp "$$result" bench/baseline.json; \
	echo "bench-baseline: wrote bench/baseline.json from $$result"

pre-commit:
	pre-commit run --all-files

pre-commit-update:
	pre-commit autoupdate

# ==== Shared-host quiet window (run these targets on the host) ===============
RESERVATION_FILE ?= /var/tmp/par-host-reservation.json
RESERVATION_OVERRIDE ?= 0
export RESERVATION_FILE RESERVATION_OVERRIDE OWNER REASON MINUTES

# Validate JSON before interpreting the lease. Malformed/unreadable files fail
# closed; an absent file requires no extra host tools.
define HOST_RESERVE_CHECK
if [ "$$RESERVATION_OVERRIDE" = 1 ]; then \
	printf '%s\n' "host reservation: emergency override enabled" >&2; \
elif [ -e "$$RESERVATION_FILE" ]; then \
	rsv=$$(jq -ce 'select(type == "object" and (.owner | type == "string" and length > 0) and (.reason | type == "string" and length > 0) and (.until | type == "number" and . >= 0 and . == floor))' "$$RESERVATION_FILE") || { printf '%s\n' "host reservation: cannot read valid lease at $$RESERVATION_FILE" >&2; exit 1; }; \
	if printf '%s\n' "$$rsv" | jq -e --argjson now "$$(date +%s)" '.until > $$now' >/dev/null; then \
		printf '%s\n' "$$rsv" | jq -r '"host reservation: BLOCKED owner=\(.owner | tojson) reason=\(.reason | tojson) until=\(.until) (unix seconds); emergency override: RESERVATION_OVERRIDE=1"' >&2; \
		exit 1; \
	fi; \
fi
endef

host-reservation-check:
	@set -e; $(HOST_RESERVE_CHECK); printf 'host-reservation-check: no active reservation (%s)\n' "$$RESERVATION_FILE"

host-reserve:
# Refuses while a lease is active (the embedded check runs with the override
# forced off) — release the existing lease first rather than clobber it.
	@set -e; \
	case "$$OWNER" in ""|*[!A-Za-z0-9._-]*) printf '%s\n' "OWNER must contain only letters, digits, '.', '_' or '-'" >&2; exit 1;; esac; \
	case "$$MINUTES" in ""|*[!0-9]*) printf '%s\n' "MINUTES must be an integer from 1 to 1440" >&2; exit 1;; esac; \
	jq -en --arg minutes "$$MINUTES" --arg reason "$$REASON" '($$minutes | tonumber) as $$m | $$m >= 1 and $$m <= 1440 and ($$reason | length > 0)' >/dev/null || { printf '%s\n' "MINUTES must be 1..1440 and REASON must be non-empty" >&2; exit 1; }; \
	RESERVATION_OVERRIDE=0; $(HOST_RESERVE_CHECK); \
	rsv_tmp=$$(mktemp "$$RESERVATION_FILE.XXXXXX"); \
	trap 'rm -f "$$rsv_tmp"' 0; trap 'exit 1' HUP INT TERM; \
	jq -n --arg owner "$$OWNER" --arg reason "$$REASON" --arg minutes "$$MINUTES" --argjson now "$$(date +%s)" '{owner: $$owner, reason: $$reason, until: ($$now + ($$minutes | tonumber) * 60)}' >"$$rsv_tmp"; \
	chmod 644 "$$rsv_tmp"; \
	mv -f "$$rsv_tmp" "$$RESERVATION_FILE"; \
	printf 'host reservation created: %s\n' "$$RESERVATION_FILE"

host-release:
	@rm -f "$$RESERVATION_FILE"

# Cold builds under the builder's full four-CPU quota saturated the deploy
# host (load 59.6 with shared-endpoint 502s, 2026-10-16); the identical cold
# build under a two-CPU quota held load <= 11.4 with every shared endpoint
# serving. The build window therefore runs at cpu-quota 300000 (three CPUs,
# raised from 200000 for the otel feature build, Paul 2026-10-28) and the
# four-CPU steady state is restored afterwards, even when the build fails.
# Manual deploy path (break-glass; CD normally pulls the CI-built pinned
# image via /usr/local/bin/parrtdb-deploy, whose tracked source of truth is
# deploy/parrtdb-deploy.sh — keep this recipe's build env in sync with it).
deploy: checkall-cached
	rsync -az --delete --filter=':- .gitignore' --exclude .git --exclude .claude/ \
		./ $(DEPLOY_HOST):$(DEPLOY_PATH)/
	ssh $(DEPLOY_HOST) 'cd $(DEPLOY_PATH) && make host-reservation-check RESERVATION_FILE="$(RESERVATION_FILE)" RESERVATION_OVERRIDE="$(RESERVATION_OVERRIDE)" && BUILDER=par-rt-db-builder && if ! docker buildx inspect "$$BUILDER" >/dev/null 2>&1; then docker buildx create --name "$$BUILDER" --driver docker-container --driver-opt default-load=true --driver-opt cpu-quota=400000 --driver-opt cpu-period=100000 --buildkitd-config "$(DEPLOY_PATH)/deploy/buildkitd.toml"; fi && docker buildx use "$$BUILDER" && docker buildx inspect --bootstrap "$$BUILDER" >/dev/null && BK=$$(docker ps --format "{{.Names}}" | grep "^buildx_buildkit_$${BUILDER}" | head -1) && [ -n "$$BK" ] && docker update --cpu-period 100000 --cpu-quota 300000 "$$BK" && { RTDB_BUILD_COMMIT=$(DEPLOY_COMMIT) SERVER_IMAGE_TAG="sha-$(DEPLOY_COMMIT)" BUILDX_BUILDER="$$BUILDER" docker compose up -d --build && docker compose ps; EC=$$?; docker update --cpu-period 100000 --cpu-quota 400000 "$$BK" >/dev/null; exit $$EC; }'
	ssh $(DEPLOY_HOST) 'curl -fsS http://127.0.0.1:8300/healthz'
	@echo
	curl -fsS $(DEPLOY_PUBLIC_URL)
	@echo

# ==== Grind loop (~/Repos/par-grind) ========================================
# The full grind target set, pasted from par-grind's examples/Makefile.grind.
# Targets are project-agnostic — per-project knobs (prompt, model, clean
# command, post-iter check) live in the project's .grind.local.json; every
# GRIND_* env var overrides a config key. See the par-grind README's config
# table. Pasted rather than included so `make help` output stays clean
# (include + a grep-based help target renders file-prefixed lines).
#
# Invoked via `bash` on purpose: `ps` then shows `bash …/grind.sh <repo>`,
# the command shape grind's overseer recipes and probes match on. A
# shebang-direct invocation puts the script at a different ps field and reads
# as grind GONE to them.
GRIND_SH := $(HOME)/Repos/par-grind/grind.sh

# grind-start runs the z.ai backend at effort high (2026-09-12);
# grind-start-zai keeps the zai arm's default effort (xhigh).
grind-start: ## Run the grind loop against this repo (foreground; z.ai backend, effort high)
	GRIND_BACKEND=zai GRIND_EFFORT=high bash $(GRIND_SH) "$(CURDIR)"

grind-start-anthropic: ## Run the grind loop against the Anthropic backend (foreground; model opus[1m], effort high)
	GRIND_BACKEND=anthropic GRIND_MODEL=opus[1m] GRIND_EFFORT=high bash $(GRIND_SH) "$(CURDIR)"

grind-start-zai: ## Run the grind loop against the z.ai backend (foreground; needs ZAI_API_KEY)
	GRIND_BACKEND=zai bash $(GRIND_SH) "$(CURDIR)"

grind-start-grok: ## Run the grind loop against the Grok backend (foreground; needs grok CLI login)
	GRIND_BACKEND=grok bash $(GRIND_SH) "$(CURDIR)"

grind-start-codex: ## Run the grind loop against the Codex backend (foreground; needs codex CLI login)
	GRIND_BACKEND=codex bash $(GRIND_SH) "$(CURDIR)"

# The omp arm is the only one with NO default model: OMP v18 applies
# --provider during explicit model resolution, so grind.sh derives omp's
# --provider from the exact model id (glm-5.3/glm-5.3-flash -> zai,
# gpt-5.6-terra/gpt-5.6-luna -> openai-codex, grok-4.6 -> xai-oauth).
# Refuse to launch without one rather than guess a provider.
grind-start-omp: ## Run the grind loop against the OMP backend (foreground; GRIND_MODEL required — provider derived from the exact model id)
	@test -n "$(GRIND_MODEL)" || { echo "grind-start-omp: GRIND_MODEL is required, e.g. GRIND_MODEL=glm-5.3 — the omp arm derives omp's --provider from the exact model id (glm-5.3/glm-5.3-flash->zai, gpt-5.6-terra/gpt-5.6-luna->openai-codex, grok-4.6->xai-oauth)" >&2; exit 2; }
	GRIND_BACKEND=omp GRIND_MODEL="$(GRIND_MODEL)" bash $(GRIND_SH) "$(CURDIR)"

grind-stop: ## Ask a running grind loop to stop after the current iteration
	@touch .exit-grind
	@echo "wrote .exit-grind — the loop stops after the current iteration finishes"

# .exit-grind is checked only at the top of each iteration: a stop takes
# effect once the in-flight session ends, and grind removes the file itself
# on exit — a grind-stop with nothing running just clears a stale sentinel.
# grind-start runs in the FOREGROUND (it owns the terminal); grind-stop runs
# from a second shell.

# 2*/ matches only the date-named run dirs — the latest symlink, the run.jsonl
# ledger, and stdout logs live at the root and never match. The newest 2 by
# mtime are kept (the active run is always newest, and the latest symlink's
# own target is excluded from removal as a belt-and-braces guard).
grind-clean-logs: ## Delete all but the newest 2 grind run dirs (latest symlink, run.jsonl kept)
	@latest=$$(readlink .grind-logs/latest 2>/dev/null | xargs basename 2>/dev/null); \
	old=$$(ls -dt .grind-logs/2*/ 2>/dev/null | tail -n +3 | sed 's:/$$::'); \
	[ -n "$$old" ] || { echo "grind-clean-logs: nothing to remove (<= 2 run dirs)"; exit 0; }; \
	if [ -n "$$latest" ]; then old=$$(echo "$$old" | grep -v "/$$latest$$"); fi; \
	[ -n "$$old" ] || { echo "grind-clean-logs: nothing to remove"; exit 0; }; \
	echo "$$old" | sed 's/^/  removing /'; \
	echo "$$old" | xargs rm -rf; \
	echo "grind-clean-logs: $$(ls -d .grind-logs/2*/ 2>/dev/null | wc -l | tr -d ' ') run dir(s) remain"
