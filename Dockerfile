# ── Server build stage ───────────────────────────────────────────────────────
# Compiles the release binary. The server is a member of the root cargo
# workspace (ARC-117): its Cargo.toml references [workspace.dependencies] in
# the root Cargo.toml, and the single lockfile lives at the workspace root,
# so the builder needs both root manifests and all three member manifests for
# `dep.workspace = true` resolution and `--locked`. Only the server binary is
# built; rust-client/cli sources stay stubbed for the dep-cache layer and are
# never compiled (--bin rtdb-server selects server alone). The shared target/
# lands at the workspace root (/build/target).
#
# ARC-120: `rust:bookworm` (rolling tag) replaces the previous `1.90-bookworm`
# pin so the base image tracks current stable; the rust-toolchain.toml file
# copied just below is the authoritative pin and rustup (shipped in the image)
# honors it. The previous 1.90 pin had drifted from CI's `stable` and from
# local toolchains, risking green-CI / broken-image divergence.
FROM rust:bookworm AS builder
WORKDIR /build
# aws-lc-rs (reqwest 0.13 `rustls` provider) compiles C sources: cmake drives
# the build and nasm assembles the x86_64 acceleration paths. Kept above the
# COPY layers so the apt install caches independently of manifest changes.
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake nasm \
    && rm -rf /var/lib/apt/lists/*
COPY rust-toolchain.toml ./
COPY Cargo.toml Cargo.lock ./
COPY core/Cargo.toml core/Cargo.toml
COPY server/Cargo.toml server/Cargo.toml
COPY rust-client/Cargo.toml rust-client/Cargo.toml
COPY cli/Cargo.toml cli/Cargo.toml
# ARC-004: `core` is a path dependency of the server, so its REAL source has to
# be present for the dependency layer to compile — a stub lib.rs would make the
# server's `par_rt_db_core::…` paths unresolvable. It is tiny and changes
# rarely, so copying it here costs no meaningful cache invalidation.
COPY core/src core/src
# ENH-028 phase 2 / ENH-031: core/src/query_combinations.rs embeds the corpus
# copy that lives inside the core crate (`include_str!("../wire-corpus/…")` —
# the crate carries its own copy so the published .crate is self-contained;
# the canonical root wire-corpus/ is mirrored into it). It must be present
# alongside core/src in this dependency layer or `cargo build` fails with "No
# such file or directory" even though core/src itself is there.
COPY core/wire-corpus/query-combinations.json core/wire-corpus/query-combinations.json
# Dependency layer: compile the whole dependency tree once, cached unless
# Cargo.toml or Cargo.lock change. Throwaway main/lib so each member package
# parses, then build the server deps without the real source (next layer).
# The rust-client [[test]]/[[bench]] entries (ARC-110, ENH-033) name specific
# test/bench files, which cargo validates at manifest-parse time even when
# building a different member's --bin — so the stub layer must create empty
# placeholders for them.
#
# ARC-011: this list is no longer maintained by memory. `make checkall` runs
# scripts/dockerfile-stub-check.sh, which diffs the workspace's declared
# [[test]]/[[bench]] targets against the paths named here and fails on a
# missing stub. (The server's own [[test]]/[[bench]] entries need no stub:
# cargo skips target validation for the member it is building — measured, see
# the script's header.)
RUN mkdir -p server/src server/benches rust-client/src rust-client/tests rust-client/benches cli/src cli/tests \
    && echo 'fn main() {}' > server/src/main.rs \
    && echo '' > rust-client/src/lib.rs \
    && echo 'fn main() {}' > cli/src/main.rs \
    && touch rust-client/tests/golden_vector.rs rust-client/tests/query_combinations.rs \
              rust-client/tests/semantics_corpus.rs rust-client/tests/hot_config_test.rs \
              rust-client/tests/ws_integration.rs rust-client/tests/http_integration.rs \
              rust-client/tests/ws_liveness.rs \
              rust-client/benches/in_memory.rs \
              server/benches/compile_query.rs server/benches/value_expr.rs \
              server/benches/validate_doc.rs server/benches/migrate_validate.rs \
    && touch cli/tests/live.rs \
    && cargo build --release --locked --features otel --manifest-path server/Cargo.toml --bin rtdb-server \
    && rm -rf server/src
# Bake the live git sha into /healthz. The build context has no .git (rsync
# excludes it), so build.rs falls back to this arg; "unknown" if unset.
# Declared AFTER the dependency layer so a per-deploy commit change only
# recompiles the app crate, not the entire dependency tree.
ARG RTDB_BUILD_COMMIT=unknown
ENV RTDB_BUILD_COMMIT=${RTDB_BUILD_COMMIT}
COPY server/build.rs server/build.rs
COPY server/src ./server/src
# ARC-120: `server/tests` is intentionally NOT copied into the release-builder
# stage. `--bin rtdb-server` only compiles the binary, never the test targets,
# so the tests dir is dead weight here AND a test-only edit would invalidate
# this COPY layer's cache, forcing a full re-compile of the release binary.
# `--features otel` compiles the ENH-018 OTLP exporter into the shipped image;
# RTDB_OTEL_ENABLED still gates it at runtime, so the default deploy makes
# zero OTLP calls.
RUN cargo build --release --locked --features otel --manifest-path server/Cargo.toml --bin rtdb-server

# ── Dashboard build stage ────────────────────────────────────────────────────
# Bundles the operator console SPA (Vite + React + TS) and the @par-rt-db/client
# SDK it vendors via the bun workspace. Output: dashboard/dist, served
# same-origin by the server from RTDB_STATIC_DIR (Phase 6 static hosting).
FROM oven/bun:1-debian AS dashboard
WORKDIR /build
# Workspace manifests + lockfile first so dependency install is layer-cached.
COPY package.json bun.lock ./
COPY ts-client/package.json ts-client/package.json
COPY dashboard/package.json dashboard/package.json
# `--ignore-scripts`: the dashboard's `prepare` runs `build:sdk`, which needs
# ts-client source not copied until the next layer. The explicit
# `bun run build` below already builds the SDK, so skipping lifecycle scripts
# here keeps the layer-cached install independent of source.
RUN bun install --frozen-lockfile --ignore-scripts
COPY ts-client ./ts-client
COPY dashboard ./dashboard
# Same build arg the runtime stage bakes into /healthz; the vite config reads
# it so the console's version.json carries the commit prefix too (unknown →
# the timestamp-only fallback in dashboard/vite.config.ts).
ARG RTDB_BUILD_COMMIT=unknown
RUN cd dashboard && bun run build

# ── Runtime stage ────────────────────────────────────────────────────────────
# Minimal image: the release binary, CA roots (GitHub OAuth TLS), the SPA, and
# the PostgreSQL 17 `pg_dump` client for the optional managed-backup scheduler
# (RTDB_BACKUP_ENABLED). The backup task self-logs and continues if pg_dump is
# absent, but shipping it here means flipping the env flag is sufficient to
# turn backups on — no image rebuild needed.
FROM debian:bookworm-slim
ARG POSTGRES_CLIENT_VERSION=17.10-1.pgdg12+1
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl gnupg \
    && install -d -m 0755 /etc/apt/keyrings \
    && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
        | gpg --dearmor -o /etc/apt/keyrings/postgresql.gpg \
    && echo "deb [signed-by=/etc/apt/keyrings/postgresql.gpg] http://apt.postgresql.org/pub/repos/apt bookworm-pgdg main" \
        > /etc/apt/sources.list.d/postgresql.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        "postgresql-client-17=${POSTGRES_CLIENT_VERSION}" \
    && pg_dump --version | grep -q " 17\." \
    && rm -rf /var/lib/apt/lists/* \
    # SEC-136: run the server as a non-root, non-login, no-home system user.
    # Port 8300 > 1024 so no CAP_NET_BIND_SERVICE is needed; the binary and the
    # SPA dir are world-readable/executable; runtime writes go to /tmp (tmpfs)
    # and /backups (a persistent named volume in docker-compose).
    && groupadd --system --gid 10001 rtdb \
    && useradd --system --uid 10001 --gid rtdb --home-dir /app --no-create-home --shell /usr/sbin/nologin rtdb \
    && install -d -o rtdb -g rtdb -m 0700 /backups
COPY --from=builder /build/target/release/rtdb-server /usr/local/bin/rtdb-server
COPY --from=dashboard /build/dashboard/dist /app/dashboard-dist
RUN chown -R rtdb:rtdb /app
ENV RTDB_PORT=8300
# Serve the bundled SPA same-origin. Override (e.g. to "") to make it API-only.
ENV RTDB_STATIC_DIR=/app/dashboard-dist
EXPOSE 8300
USER rtdb
ENTRYPOINT ["/usr/local/bin/rtdb-server"]
