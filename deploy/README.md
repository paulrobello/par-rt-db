# Deploying par-rt-db to a Docker host

Runbook for operating par-rt-db in production: deploying and updating the
server, configuring the Cloudflare tunnel and Postgres image, monitoring and
tracing, backups and restore, and rolling back a bad deploy.

The target is a standalone Docker host (plain `docker compose`, not Swarm). Public
traffic reaches it through the host `cloudflared` tunnel, which routes
`rtdb.example.com` -> `http://localhost:8300`. No ports 80/443 are opened on the
VPS and no reverse proxy is needed — TLS is terminated at Cloudflare's edge.

## Table of contents

- [One-time DNS/tunnel wiring (already done 2026-07-21)](#one-time-dnstunnel-wiring)
- [Deploy / update](#deploy--update)
- [Host reservation (quiet window)](#host-reservation-quiet-window)
- [Topology: single instance by default; multi-instance is opt-in](#topology-single-instance-by-default-multi-instance-is-opt-in)
- [Capacity planning: the per-database write budget](#capacity-planning-the-per-database-write-budget)
- [Host machine authorization rollout](#host-machine-authorization-rollout)
- [Postgres image](#postgres-image)
- [Postgres memory under database churn](#postgres-memory-under-database-churn)
- [Database role privilege](#database-role-privilege)
- [Collation](#collation)
- [Subscription-invalidation observability](#subscription-invalidation-observability)
- [Container logs](#container-logs)
- [Monitoring](#monitoring)
- [Tracing (OpenTelemetry / OTLP, ENH-018)](#tracing-opentelemetry--otlp-enh-018)
- [Secrets (`/docker/par-rt-db/.env`, not committed)](#secrets-dockerpar-rt-dbenv-not-committed)
- [Rate limiting behind the tunnel](#rate-limiting-behind-the-tunnel)
- [Request timeouts](#request-timeouts)
- [Dashboard / SPA](#dashboard--spa)
- [Admin bootstrap (after first deploy)](#admin-bootstrap-after-first-deploy)
- [Hot config beats env](#hot-config-beats-env)
- [Backups & restore](#backups--restore)
- [Troubleshooting](#troubleshooting)
- [Rollback](#rollback)

## One-time DNS/tunnel wiring

- Proxied CNAME `rtdb.example.com` -> `<tunnel-id>.cfargotunnel.com`
  (overrides the `*.example.com` wildcard that points at another host).
- Tunnel ingress rule `rtdb.example.com` -> `http://localhost:8300` appended to
  the docker-host tunnel.
- No Cloudflare Access app — par-rt-db carries its own auth.

## Deploy / update

The default path is continuous deployment (adopted 2026-10-25, the CD recipe
established across par-hack, read-it-to-me, and par-artifacts; the pinned-image
stage added 2026-11-18, hardening card 01a1dad76dd9): every green push to
`main` that touches deploy-relevant paths runs two CI jobs. The `image` job
builds the server image on the runner (linux/amd64, native speed — this also
moves the deploy-time build CPU/IO off the production host, whose I/O ceiling
caused the 2026-11-16 episodes) and pushes it to the private GHCR package
`ghcr.io/paulrobello/par-rt-db` pinned as `sha-<full-commit>`, with `latest`
on the newest green build and `rollback` re-pointed at the previous green
build before each push (server-side manifest retag via `imagetools create`).
The `deploy` job then SSHes to the deploy host with the same forced-command
key as before and rolls that exact commit. The private key lives only in the
repo's `DEPLOY_SSH_KEY` GitHub secret; on the host it is half of a keypair
whose `authorized_keys` line restricts it to
`command="/usr/local/bin/parrtdb-deploy $SSH_ORIGINAL_COMMAND",restrict` — the
key can do nothing but run that script, and the script accepts ONLY a bare
40-hex SHA as its argument (anything else exits 2). Exactly one SSH invocation
happens per deploy. The script re-runs the deploy-path invariants: the
host-reservation lease check (an active quiet-window lease BLOCKS the deploy),
git fetch + `checkout -f <sha>` in `/docker/par-rt-db`, then pulls the
commit-pinned image (BEFORE any container stops, so a failed pull leaves the
old container serving) with the on-host buildx build (builder clamped to two
CPUs during the build and restored after, including on failure) as the
fallback when the pull fails, and a bounded `/healthz` poll (5-minute ceiling)
that fails the job if the rollout never serves. The host authenticates to
GHCR with a classic `read:packages` PAT (fine-grained tokens do not work
against the package registry; the PAT lives in parvault as
`GITHUB_READ_PACKAGES_PAT`, applied once via `docker login ghcr.io` and
persisted root-only in `/root/.docker/config.json` — the par-prd incident
pattern).

The manual path remains `make deploy` from the repo root: it gates via
`make checkall-cached` (reusing the green verdict stamped by a previous
`make checkall` for the identical tree content — any edit to a tracked file
changes the git tree hash and forces a full re-gate), then rsyncs to the
deploy host and runs
`BUILDX_BUILDER=par-rt-db-builder docker compose up -d --build` with
`RTDB_BUILD_COMMIT` and `SERVER_IMAGE_TAG` pinned to the deployed commit. See
the [`Makefile`](../Makefile) `deploy` target for the canonical commands.
Use it for out-of-band deploys (e.g. with an emergency
`RESERVATION_OVERRIDE=1`) or when the CD path is unavailable; the CD path is
authoritative for ordinary main pushes.

The deploy target bootstraps the named `par-rt-db-builder` BuildKit
`docker-container` builder if it does not already exist. The builder reads
[`buildkitd.toml`](./buildkitd.toml), which limits solver parallelism to two
steps, and is constrained to four CPUs with `cpu-quota=400000` and
`cpu-period=100000` in its steady state. `default-load=true` makes the
resulting image available to the Docker Engine used by Compose. The existing
builder is reused so deploys retain its cache and do not recreate a running
builder.

Before the image build starts, the deploy target constrains the builder
container to two CPUs (`docker update --cpu-quota 200000`) and restores the
four-CPU steady state as soon as the build exits, including on failure. A cold
Rust build at the full four-CPU quota coincided with host load 59.6 and
shared-endpoint 502s (2026-10-16); the identical cold build under the two-CPU
build window held host load at or below 11.4 with every sampled endpoint
serving. The deploy aborts before building if the builder container cannot be
resolved or constrained — it never builds unconstrained.

These limits reserve CPU capacity for the host-local `cloudflared` connector
while Rust and dashboard build steps run. Verify availability under the current
build and host workload with the monitoring procedure below. The limits bound
both BuildKit solver concurrency and the builder container's CPU share. A Docker Compose service `deploy.resources`
limit would not provide this protection because it applies only after an image
has been built.

For a live verification, run the deploy in the background and sample the host
load plus every tunnel hostname until that deploy exits. The monitor is
bounded: 540 samples at 5s covers 45 minutes, a trap tears the background
deploy down on interrupt, and the closing wait only runs once the deploy has
exited, so a hung deploy cannot block it forever:

```sh
hosts="app-1.example.com app-2.example.com app-3.example.com \
rtdb.example.com app-4.example.com app-5.example.com"
make deploy DEPLOY_HOST=root@docker-host.example.com \
  >/tmp/par-rt-db-deploy.log 2>&1 &
deploy_pid=$!
cleanup() {
  kill "$deploy_pid" 2>/dev/null || true
  wait "$deploy_pid" 2>/dev/null || true
}
trap cleanup INT TERM
# 540 samples x 5s = 45 minutes of coverage; break early once the deploy exits.
for sample in $(seq 1 540); do
  kill -0 "$deploy_pid" 2>/dev/null || break
  date -Is
  ssh root@docker-host.example.com 'uptime'
  for host in $hosts; do
    curl --fail --silent --show-error --output /dev/null \
      --write-out "$host %{http_code}\n" "https://$host/"
  done
  sleep 5
done
# Bounded finish: terminate a deploy that exceeds the 45-minute window, then
# reap it so this monitor cannot block forever.
if kill -0 "$deploy_pid" 2>/dev/null; then
  echo "monitor window elapsed; terminating deploy $deploy_pid"
  kill "$deploy_pid" 2>/dev/null || true
  wait "$deploy_pid" 2>/dev/null || true
  exit 124
fi
wait "$deploy_pid"
deploy_rc=$?
echo "deploy exited with status $deploy_rc"
exit "$deploy_rc"
```

Inspect `/tmp/par-rt-db-deploy.log` and the terminal output. The acceptance
threshold is load below 16 on every sample and HTTP 200 from
`app-2.example.com`, `app-3.example.com`, `rtdb.example.com`, and
`app-5.example.com` throughout the build window. The additional tunnel
hostnames must remain healthy too. Do not mark the mitigation verified from a
local `docker compose config` check alone.

The manual path below must use the same builder bootstrap and two-CPU build
window before `docker compose up`:

The host and path are `DEPLOY_HOST` (default `root@docker-host.example.com`)
and `DEPLOY_PATH` (`/docker/par-rt-db`) — both are `Makefile` variables;
override `DEPLOY_HOST` on the command line for a different host
(`make deploy DEPLOY_HOST=root@other-host`).

```sh
make deploy
```

The manual rsync path below is the same thing without the gate or the commit
label: it skips `checkall`, and unless you export `RTDB_BUILD_COMMIT` yourself,
`/healthz` reports `git_commit: "unknown"`. Use it only when you need to bypass
the gate intentionally. It mirrors the `Makefile`'s `deploy` target exactly:
rsync excludes everything `.gitignore` excludes (`--filter=':- .gitignore'`),
which already covers `target/`, `node_modules/`, and gitignored `.env*` files,
plus explicit `.git` and `.claude/` excludes. The `.git` rule protects both
ordinary checkout directories and linked-worktree pointer files. The `.claude/`
rule preserves the deploy host's agent metadata.

Source is synced to `/docker/par-rt-db` on the deploy host and built there (the
host is x86_64; do not `docker save` an arm64 image from a Mac).

```sh
# from the repo root on the workstation:
# Host reservation gate (see "Host reservation (quiet window)"): do not start
# this window while /var/tmp/par-host-reservation.json holds an unexpired
# lease — `make deploy` refuses; honor it here by the same convention.
# .gitignore already excludes target/, node_modules/, and .env/.env.* (which
# hold the live secrets on the deploy host) — --delete without that filter
# would wipe them out.
rsync -az --delete --filter=':- .gitignore' --exclude .git --exclude .claude/ \
  ./ root@docker-host.example.com:/docker/par-rt-db/
# on docker-host (the .env there holds the secrets, mode 600):
cd /docker/par-rt-db
BUILDER=par-rt-db-builder
if ! docker buildx inspect "$BUILDER" >/dev/null 2>&1; then
  docker buildx create --name "$BUILDER" --driver docker-container \
    --driver-opt default-load=true \
    --driver-opt cpu-quota=400000 --driver-opt cpu-period=100000 \
    --buildkitd-config /docker/par-rt-db/deploy/buildkitd.toml
fi
docker buildx use "$BUILDER"
docker buildx inspect --bootstrap "$BUILDER" >/dev/null
BK=$(docker ps --format '{{.Names}}' | grep "^buildx_buildkit_${BUILDER}" | head -1)
# Two-CPU build window (see the deploy target comment above): constrain the
# builder container before the build, restore the four-CPU steady state after.
docker update --cpu-period 100000 --cpu-quota 200000 "$BK"
BUILDX_BUILDER="$BUILDER" docker compose up -d --build
docker compose ps
docker update --cpu-period 100000 --cpu-quota 400000 "$BK"
curl -fsS http://127.0.0.1:8300/healthz | jq .
# -> {"status":"ok","started_at":..,"uptime_seconds":..,"postgres":true}
# The build fingerprint ("version"/"git_commit"/"build_timestamp") is
# admin-only (SEC-129) — omitted from unauthenticated responses so an
# anonymous prober cannot pin the deployed version. To confirm the deployed
# commit, re-run with the admin bearer:
#   curl -fsS http://127.0.0.1:8300/healthz -H "Authorization: Bearer $RTDB_ADMIN_KEY" | jq .
# -> {"status":"ok","version":"<crate-version>","git_commit":"<sha>","build_timestamp":..,
#     "started_at":..,"uptime_seconds":..,"postgres":true}
# A 503 with "status":"degraded"/"postgres":false means the server is up but
# Postgres is not — `curl -f` exits non-zero so this surfaces in scripts.
```

Then verify the public path: `curl -fsS https://rtdb.example.com/healthz | jq .`.

## Host reservation (quiet window)

The deploy host also runs workloads that need guaranteed-CPU windows (e.g.
the-cube's 30-minute full-workload capacity benchmarks). Repeated DB image
builds interrupt those measurements, so both sides honor a cooperative
reservation file: while a reservation is active, new DB image builds and
`docker compose up` runs do not start.

**File**: `/var/tmp/par-host-reservation.json` on the deploy host. A single
JSON object:

```json
{"owner": "the-cube", "reason": "co-op capacity", "until": 1769100000}
```

`until` is a unix timestamp in seconds. The reservation is **active** while
`until > now`. Semantics are deliberate:

- **Absent** file → no reservation, deploy proceeds unchanged.
- **Expired** (`until <= now`) → no reservation, deploy proceeds unchanged.
- **Malformed/unreadable** (bad JSON, missing fields, a non-positive-integer
  `until`, or the file exists but can't be parsed) → the guard **fails
  closed**: it prints one line and exits nonzero. A lease someone tried to
  file must not be silently ignored. `jq` validates before anything is
  interpreted.
- **Active** → one line naming owner, reason, and expiry, exit nonzero.

`make host-reserve` writes the file atomically (`mktemp` + `mv`, mode 644 so
a different host user can read it), so the guard never reads a half-written
file. No environment variable is involved; this is a host-local file only.

**Targets** (plain POSIX sh + `jq`; run them on the deploy host from the
rsynced tree, or anywhere with `RESERVATION_FILE` overridden):

- `make host-reserve OWNER=the-cube REASON="co-op capacity" MINUTES=45` —
  create the lease. Input validation: `OWNER` must be non-empty
  `[A-Za-z0-9._-]`; `MINUTES` must be 1..1440; `REASON` must be non-empty.
- `make host-release` — remove the lease (idempotent; the owner can release
  early, or anyone after expiry).
- `make host-reservation-check` — status/dry-run: runs the exact deploy guard
  and exits nonzero while a lease is active. `RESERVATION_FILE=/tmp/fake.json`
  points it at a fake file — that is how the guard logic is exercised locally
  without touching the host.

**Enforcement**: `make deploy` (from the workstation) rsyncs the tree, then
the deploy host runs `make host-reservation-check` from that rsynced tree
before bootstrapping the builder and before any `docker compose up` — so no
image build or container restart starts while a lease is active. When
blocked, it prints one line naming owner, reason, and expiry and exits
nonzero without building or restarting anything.
`make deploy RESERVATION_OVERRIDE=1` skips the check for genuine emergencies.

**Adoption note (the-cube)**: this is an honor-system protocol — the guard
only gates this repo's own deploy/build entrypoints (`make deploy`; the
documented manual rsync path is an intentional bypass and must respect the
file by convention). the-cube files a reservation via `make host-reserve ...`
on the host before starting a benchmark window, and must equally honor the
file: no new benchmark window may start while an unexpired reservation (e.g.
from an emergency deploy) exists. Both sides read the same host-local file;
there is no other coordination channel.

## Topology: single instance by default; multi-instance is opt-in

**The default and recommended topology is a single process.** With
`RTDB_MULTI_INSTANCE=true` (ENH-022 Stages 1–4c), every formerly in-process
concern coordinates across replicas via Postgres LISTEN/NOTIFY, and a replica
fleet is safe behind one load balancer:

| State | Status with 2 replicas |
| --- | --- |
| OAuth login state | ✅ Fixed (ENH-022 Stage 1): `state` lives in the `rtdb_auth.oauth_states` table, so a login begun on one replica completes on another. |
| Op-feed (`/admin/stream`, dashboard live writes) | ✅ Fixed (ENH-022 Stage 2): fans out across replicas via Postgres `NOTIFY` on the `rtdb_ops` channel. |
| Presence (ENH-015 "who is online") | ✅ Fixed (ENH-022 Stage 3): per-room membership gossips via the `rtdb_presence` channel with liveness-beat eviction of dead replicas. |
| Rate-limit counters | ✅ Fixed (ENH-022 Stage 4): counters live in `rtdb_auth.rate_counters`; one shared ceiling per token/db/ip regardless of replica count. |
| Write ownership | ✅ Fixed (ENH-022 Stage 4 + 4c): one replica per database holds a Postgres advisory-lock lease and runs its committer; other replicas serve reads/subscriptions and FORWARD writes to the owner over NOTIFY (or take the lease on owner death — kill -9 releases the lock at the TCP session). A lost host is detected after about 25 s. A stopped (not dead) process keeps the lease until an operator runs `SELECT pg_terminate_backend(pid)` for the backend holding the advisory lock (`pg_locks`, `locktype = 'advisory'`). |

Without the flag the server enforces the single-process default itself. It
takes one Postgres advisory lock per process, keyed on the database name and
`RTDB_PUBLIC_URL`, and holds that connection for the life of the process. A
second process on the same deployment exits with status 1 at boot and logs
`another server process already serves this deployment`; a process that loses
the lock shuts down instead of serving. The lock uses one connection outside
the pool (`docs/ARCHITECTURE.md`, "The single-instance boot guard").

The single-writer invariant is intact and must stay so: each database has
exactly one lease-holding committer, and correctness depends on that serialized
write path. Multi-instance means multiple *readers/connection-holders* plus
exactly one writer per database — non-owner writes are injected INTO the
owner's serialized turn (forwarding), never executed beside it.

When `RTDB_MULTI_INSTANCE=true`, also set `RTDB_INSTANCE_ID` to a stable,
distinct value per replica (e.g. `rtdb-a`, `rtdb-b`): NOTIFY self-dedupe works
with an auto-generated id, but a stable id makes logs and diagnostics easier to
correlate across replicas.

## Multi-instance connection budget

With `RTDB_MULTI_INSTANCE=true`, size Postgres `max_connections` for the whole
fleet before adding a replica. Each replica uses up to
`RTDB_POOL_MAX_CONNECTIONS` (default 75) in its shared pool, plus one extra
connection per database it currently owns (each ownership lease runs on its own
one-connection pool outside the shared one). The six cross-replica `LISTEN`
connections come out of the shared pool, so they reduce the pool's request
capacity instead of adding to the total.

Set `max_connections` to at least
`replicas × (RTDB_POOL_MAX_CONNECTIONS + databases owned per replica)`, plus
headroom for backups (one dedicated connection per running dump) and operator
sessions, and size the owned-databases term
for a failover, when one replica briefly owns more than its share. A pool below
roughly 10 leaves almost nothing for requests once the listeners hold their six.
Leases are held until the database's committer exits, so an instance without
`RTDB_DB_IDLE_RECLAIM_SECS` keeps every lease it ever took until restart. The
README's [Connection budget](../README.md#connection-budget) has the breakdown.

## Capacity planning: the per-database write budget

The hard scalability boundary is **per database, not per server**: every write
to one database serializes through that database's single committer turn (the
single-writer invariant above). Writes scale across databases — one committer
per db, and under multi-instance one lease-holding writer per db per fleet —
but a single hot database cannot scale writes horizontally no matter how many
replicas front it.

Measured budget (from `bench/baseline.json`, median of 3 runs against the
deployed instance, 2026-08-25; details and methodology in
[ARCHITECTURE.md's performance section](../docs/ARCHITECTURE.md#performance-characteristics)):

| Load shape | Metric | Budget |
| --- | --- | --- |
| Sustained writes, 8 concurrent writers | commits/s | ~149 |
| Sustained writes | commit latency p50 / p99 | ~43 ms / ~169 ms |
| Bulk `deleteByQuery`, 5k rows, 100 subscribers | committer-turn hold | ~3.4 s |

The turn-hold number is the one to plan around: while a bulk operation holds
the turn, **every other write to that same database queues behind it** for the
whole window. ENH-034 restructured fan-out concurrency and cut turn-hold p50
by ~27% (~2050 ms → ~1500 ms) with no commit-throughput regression, but a
multi-second bulk delete still stalls its database's writes for that span —
schedule bulk maintenance (mass deletes, big migrations, restores) off-peak or
in batches on databases with live writers.

CI deliberately runs no benchmarks (shared GitHub runners are not comparable
run to run), so throughput regressions are caught **before deploy**, not by
CI: compare a fresh `make bench-baseline` against the committed baseline with
`scripts/bench/compare.ts` (a >15% regression on any metric is the
investigation trigger). Run this from the dev machine or the deploy host
(there, against `127.0.0.1:8300` to skip the tunnel).

## Host machine authorization rollout

Host-scoped machine credentials (`hostCapability`, e.g.
`{"type":"parMeshV1","host":"macdaddy"}`; surface documented in the main
[README](../README.md#host-machine-authorization)) carry three operational
constraints:

1. **Legacy machine tokens bypass all row restrictions until you cut them
   over.** A token minted without a capability keeps its exact legacy
   unrestricted semantics — there is no automatic cutover, rotation, or
   retirement. Deploying this version enables the capability; moving consumers
   onto restricted credentials (mint with `hostCapability`, or enroll via a
   grant) and retiring the legacy tokens is an explicit operator action.
2. **All replicas must run this version before restricted credentials are
   issued.** Under `RTDB_MULTI_INSTANCE`, an older lease owner would deserialize
   a forwarded write's capability and ignore it, executing the write
   unrestricted. Upgrade every replica first; only then mint or accept
   restricted credentials. The same applies to a token's `owner` scope and
   `insertValues` rules: an owner predating either field drops it and commits
   the write without that restriction, so set them only once every replica
   runs a version that has them.
3. **The mutation replay cache is now generation v2.** Idempotency identities
   encode the structured authorization identity (`[host_capability, tables,
   key]`) instead of the legacy raw key, so old cache rows are never read by
   this generation. Upgrade all replicas in one window and quiesce client
   retries during it, or accept possible one-time double-application of
   in-flight legacy retries across the upgrade (bounded by the dedup TTL,
   five minutes by default).

## Postgres image

The compose stack uses [`pgvector/pgvector:pg17`](https://hub.docker.com/r/pgvector/pgvector)
(not bare `postgres:17`) — required for vector search (#17), which depends on
the `pgvector` extension. The server creates the extension idempotently per
database (`CREATE EXTENSION IF NOT EXISTS vector` in `db::create_database` and
in `ddl::push_schema`), so the image is the only hard dependency. Vector search
has been live in prod since 2026-07-25 (vector 0.8.5); do not downgrade this
image to bare `postgres:17`, or vector indexes will fail to compile on schema
push.

## Postgres memory under database churn

Creating and dropping databases is DDL churn on the system catalogs: each
`create-db` adds a schema with seven side tables and their indexes, each
`push-schema` adds tables and indexes, and `delete-db` drops the schema with
`CASCADE`. Nothing in the server retains a dropped database — `delete-db`
evicts the schema-cache entry, drops its subscriptions, shuts down its
committer (and the per-db tasks behind it), and evicts the quota cache — but
**Postgres keeps memory until the backend that used it exits**. A backend that
has churned through many short-lived schemas holds on to its heap, and the
pages it read or wrote stay in the page cache until the kernel needs them.

The server relies on pool recycling for the first part. The pool build does
not override sqlx's defaults, so a connection lives at most 30 minutes, and
one idle for 10 minutes is closed at the next sweep (every 10 minutes), down
to the 5-connection warm floor: no backend accumulates indefinitely, and the
connections a burst opened go away within 20 minutes of it.

Measured 2026-12-14 (adversarial round 1 RT-009) on a `pgvector/pgvector:pg17`
container capped at 1200 MiB, stock settings (`shared_buffers` 128 MiB), server
pool ceiling 75, 900 sequential create-db → push-schema (two tables, five
btree indexes, one search index, one vector index) → two inserts → delete-db
cycles — about three wire-corpus runs:

| cycles | container total | page cache | reclaimable slab | backend anon | shared buffers |
| --- | --- | --- | --- | --- | --- |
| 0 | 127 MiB | 107 MiB | 5 MiB | 13 MiB | 28 MiB |
| 300 | 312 MiB | 217 MiB | 48 MiB | 45 MiB | 36 MiB |
| 600 | 468 MiB | 318 MiB | 91 MiB | 57 MiB | 36 MiB |
| 900 | 625 MiB | 422 MiB | 133 MiB | 68 MiB | 38 MiB |

No OOM kill, zero request errors, five or six pooled backends throughout.
About 0.55 MiB accrues per cycle, and over four fifths of it is page cache
plus reclaimable slab, which the kernel reclaims under pressure. What it
cannot reclaim — backend anonymous memory, shared buffers, page tables — was
about 110 MiB after 900 cycles.

Idle afterwards, a live backend does not shrink: through 11 minutes idle after
a 40-cycle burst the six backends held their 39.6 MiB of anonymous memory
unchanged and the container stayed at 540 MiB. It goes with the backend: once
the server disconnected, `anon` fell from 46 to 17 MiB, while the page cache
stayed at 416 MiB until the kernel needs it. A high `docker stats` figure
after churn is therefore mostly cache; `anon` in the container's cgroup
`memory.stat` is the number that matters.

Size the container for the part that is not reclaimable:

- `shared_buffers` (128 MiB by default) and the lock table.
- Each live backend: 4–6 MiB fresh, about 12 MiB on the busiest backend after
  900 churn cycles. Count every backend that can be open at once:
  `RTDB_POOL_MAX_CONNECTIONS` (75 by default), the per-replica lease and
  listeners under `RTDB_MULTI_INSTANCE`, and autovacuum workers (up to
  `autovacuum_max_workers` × `autovacuum_work_mem`, 3 × 64 MiB by default).
  With the defaults that is roughly 1.2 GiB before the page cache gets any
  room, so a 1200 MiB cap has no headroom once the pool is full. Give the
  postgres container about 2 GiB, or lower `RTDB_POOL_MAX_CONNECTIONS` and
  `autovacuum_work_mem` to fit a smaller one.
- The page cache needs room for write-back as well. Under a cap that is too
  tight, a checkpoint competes with the backends for the limit and the OOM
  killer takes the largest backend (signal 9), which puts every database on
  the instance into crash recovery.

The report that opened RT-009 — postgres OOM-killed three times under a
1200 MiB cap, once per corpus run — did not reproduce in the measurement
above, with the same image and the same cap. Reaching the cap therefore takes
something that run did not have, most plausibly a full pool (tens of live
backends) or a write-back stall. If it recurs, capture these before
restarting: `docker stats`, the backend count
(`SELECT count(*) FROM pg_stat_activity`), and the container's cgroup
`memory.stat` (`anon`, `file`, `file_dirty`, `shmem`, `slab`). Those separate
"backends" (`anon`) from "write-back" (`file_dirty`) from "cache" (`file`,
reclaimable).

## Database role privilege

The server connects as whatever role `RTDB_DATABASE_URL` names, and every
statement it issues runs as that role — including the legacy raw-SQL
`evalExpr` that a root `admin_key` holder may send to
`POST /admin/db/{db}/migrate`. In the shipped Compose file that role is `rtdb`
(`POSTGRES_USER`), which the Postgres image creates as the cluster's
**bootstrap superuser**.

- **What the server does about it (IMP-001).** The legacy raw-SQL `evalExpr` is
  refused with `400 BAD_REQUEST` unless the server's role is *confined*: not a
  superuser, and holding neither `pg_read_server_files`,
  `pg_write_server_files` nor `pg_execute_server_program`. Membership counts,
  because a role's privileges are inherited by its members. The check runs on
  the migration's own connection before any of the caller's SQL, so under the
  Compose default the legacy form never executes; a dry run is refused the same
  way. The typed `ValueExpr` form needs no raw SQL and is unaffected. A
  raw-SQL statement Postgres rejects now returns `400` naming the SQLSTATE
  instead of a `500`.
- **Why the admin key is not the boundary.** The root `admin_key` is an
  application credential. `expr` is an arbitrary expression, so raw SQL run as
  a superuser reaches past the application: `pg_read_file` reads the Postgres
  container's filesystem into a document, and `lo_export` writes a file out.
  That is why the control is the role, not the SQL text.
- **Moving to a non-superuser role is a migration, not a setting.** The
  Compose default is deliberately unchanged. On an existing volume
  `POSTGRES_USER` is read only when the data directory is first initialized, so
  editing it in `docker-compose.yml` does not change the server's role. And
  pointing `RTDB_DATABASE_URL` at a lesser role breaks the server until that
  role owns what the superuser created (every tenant schema and table) and
  holds what the server needs beyond ownership: `CREATEDB` for
  `POST /admin/restore` (see Restore), `CREATE` on the database for new
  schemas, and the ability to install the `vector` and `pg_trgm` extensions —
  a non-superuser can install an extension only if its control file marks it
  `trusted`, otherwise a superuser must install it in the database first (the
  server's `CREATE EXTENSION IF NOT EXISTS` is then a no-op). Rehearse that
  migration against a restore before doing it on the live volume. Until then
  the role check above is the control that closes the raw-SQL path.

## Collation

The cluster initializes with a deterministic, versionless collation
(`POSTGRES_INITDB_ARGS: "--lc-collate=C --lc-ctype=C.UTF-8"` in the compose files):
`C` collate carries no libc version, so it cannot trigger the
collation-version-mismatch warning that `en_US.utf8` raises whenever the image's
glibc changes. ctype is `C.UTF-8` for UTF-8 charset handling. This applies to a
**fresh** (empty) data volume. **Prod was migrated to `C` on 2026-07-25**: the
original `en_US.utf8` `rtdb-pg` volume was `pg_dump`ed, wiped
(`docker compose down -v`), re-initialized, and `pg_restore`d — every schema
(`kanban`, `hackzors`, `kanban_dev`, `vecsmoke`, `rtdb_auth`) round-tripped with
matching row counts. To migrate any other existing `en_US.utf8` volume to `C`:
`pg_dump -Fc` the `rtdb` database, `docker compose down -v`, `up`, `pg_restore`
(downtime; keep the verified dump + a volume tarball as safety nets).

**`C` is load-bearing beyond the version warning.** Subscription invalidation
compares text range bounds and sort boundaries byte-wise in Rust
(`server/src/subs/read_set.rs::cmp_binds`), which matches Postgres only under a `C`
collation. On a linguistic collation (`en_US.utf8`) Postgres would order some
text differently, and a text bound could judge an inside-the-window document to
be outside — a dropped realtime update. Equality is byte-wise under any
deterministic collation, so eq-prefix matching is safe either way; only ORDER
comparisons are exposed. If a cluster must run non-`C`, enable
`RTDB_SUBS_VERIFY_SKIP_EVERY` and watch `rtdb_subs_missed_pushes_total`.

## Subscription-invalidation observability

`fan_out` skips re-running subscriptions it can prove a write didn't affect. A
wrong skip is silent (the subscriber just never hears about the change), so two
metrics exist for it on `/metrics` and `GET /admin/metrics`:

- `rtdb_subs_skips_total{class="point|indexed|ordered"}` + `rtdb_subs_reruns_total`
  — effectiveness. Always on, no cost. Shown on the dashboard metrics page.
- `rtdb_subs_missed_pushes_total` — **alert on any increase.** Non-zero means
  invalidation under-approximated. Only populated when verification is on.

`RTDB_SUBS_VERIFY_SKIP_EVERY=N` shadow-verifies 1 skip in every N: the query
runs anyway and its result is compared against the last pushed one. **It ships
on at 1000** (`.env.example` and compose agree) — set `0` to disable it, lower
it to tune (every verification costs the Postgres round-trip the skip avoided).
**Setting it in `.env` is not enough on its own** — compose's
`environment:` block is an explicit allowlist, so a new `RTDB_*` key must also
be forwarded there (this one is). After changing it, recreate the
container (`docker compose up -d server`) and confirm
`rtdb_subs_skip_verifications_total` starts climbing; if it stays 0 while skips
accumulate, the variable isn't reaching the process. A divergence logs at ERROR, increments the counter, and pushes the
corrected result (so it repairs, not just reports). Each verification costs the
Postgres round-trip the skip avoided. **Recommendation: keep a permanent
standing canary on — e.g. `RTDB_SUBS_VERIFY_SKIP_EVERY=200`** (prod has run
that setting since 2026-07-30). A skipped update is silent, so the verifier
stays valuable as a detector rather than being toggled off.
After changing invalidation logic, temporarily lower it to N=20 for a few days
and confirm `rtdb_subs_missed_pushes_total` stays 0, then return it to 200.

### Monitoring the invalidation fan-out

Beyond the missed-push alert, watch the **rerun ratio** — the share of fan-out
decisions that ended in a full table-level re-run rather than a provable skip.
Subscription re-runs execute inside the committer turn, so a database whose
re-runs dominate is one whose writes queue behind its own subscriber load
(`distinct`/`search`/`vector`/`hybrid` subscriptions — and an unwindowed
`aggregate` with no eq/range bound — stay table-level and re-run on every
write to their table; a windowed `aggregate` skips like `count`/`collect` —
see `docs/ARCHITECTURE.md`). The ratio over `/metrics`:

```promql
rate(rtdb_subs_reruns_total[5m])
  / (rate(rtdb_subs_reruns_total[5m]) + sum(rate(rtdb_subs_skips_total[5m])))
```

(`rtdb_subs_skips_total` carries a `class` label — point/indexed/ordered — so
`sum()` collapses it to match the unlabeled rerun counter; both are
instance-wide aggregates, deliberately without per-db labels to keep `/metrics`
cardinality bounded.) A value near 0 means invalidation is proving most writes
irrelevant; a sustained value above ~0.5 means re-runs dominate and writes on
that instance are paying for subscriber load. Suggested alert: **ratio > 0.5
sustained for 15m** — a capacity signal, not a correctness defect (that's
`rtdb_subs_missed_pushes_total` above).

To find *which* database is rerun-heavy (the Prometheus ratio is instance-wide),
check the per-db `rerunRatio` — `perDb[]` on `GET /admin/subscriptions` and
`perDbSubs[]` on `GET /admin/metrics`, behind the admin key (ENH-024). Each row
carries `reruns`, `skips` (the class total), and `rerunRatio` in [0, 1]; the
dashboard's Subscriptions page renders the same ratio per database and marks
anything above 0.5 in amber. Remediation levers, in order of effectiveness:

- **Narrow the subscription** — give the query an index/range read set
  (`withIndex`/`eq`/`take` bounds) instead of a table-level
  collect/count/aggregate, so writes outside the window are provably skipped.
- **Split hot tables** — move the rows a table-level subscription doesn't need
  (or the ones it does) into a separate table, so each write fans out to fewer
  subscriptions.
- **Quota caps** — `maxSubsPerDb` (via `PATCH /admin/config`; one of the ten
  hot fields, alongside `maxTablesPerDb` and `maxStorageBytesPerDb`) bounds how
  many subscriptions a database can hold, capping the worst-case fan-out per
  committer turn.

## Container logs

`docker-compose.yml` caps the `server` and `postgres` containers' `json-file`
logs at 5 files of 50 MB each (RT-072). `RUST_LOG=debug` or `trace` logs every
SQL statement (sqlx `db.statement`) and can write megabytes per second under
load, so a raised level fills that window within minutes and drops older lines.
Keep `RUST_LOG=info` (the default) and lower it again after a diagnosis.

## Monitoring

`GET /metrics` is the Prometheus scrape endpoint — plain text exposition,
aggregate-only (no per-db, no principal data). The Prometheus text branch is
admin-gated (SEC-205: the export carries `rtdb_build_info`, the exact build
identity, so it is scoped like `/admin/metrics`) — configure your scraper with
the admin bearer (`Authorization: Bearer $RTDB_ADMIN_KEY`). The SPA fallback
stays public: content-negotiated on `Accept`, a browser (`text/html`) is
served the SPA's `index.html` when `RTDB_STATIC_DIR` is set. Point a scraper
at `https://rtdb.example.com/metrics` with the bearer in its headers.

The subscription-invalidation canary above is the one alert to wire up: alert
on any increase of `rtdb_subs_missed_pushes_total` (only populated when
verification is on — prod runs `RTDB_SUBS_VERIFY_SKIP_EVERY=200`). The admin
JSON snapshot with per-db breakdowns (storage, subs, quota rejections) stays at
`GET /admin/metrics`, behind the admin key — do not scrape that from Prometheus,
since per-db labels would blow up cardinality.

Slow queries are a separate operator surface: `RTDB_SLOW_QUERY_MS` (default `0`
= off) thresholds what counts as slow, `RTDB_SLOW_QUERY_CAPACITY` bounds the
in-memory ring (default 200), and the captured rows surface via the admin API /
dashboard. `RTDB_SLOW_QUERY_LOG_PARAMS=true` also records the query's bound
parameter values — a privacy tradeoff, since params can contain user content;
it defaults to `false`. See `.env.example` for the full set.

Write-path stall signals (committer): the scrape renders
`rtdb_committer_queue_wait_us{pct="p50"|"p95"|"p99"}` — how long each write
request waited in its database's serialized committer queue (enqueue to
dequeue, microseconds) — and `rtdb_committer_queue_depth`, the last-sampled
depth of a per-db committer queue. A livelock-class slowdown shows up as the
queue-wait percentiles spiking while the read-path stage gauges
(`rtdb_auth_stage_us`/`rtdb_rate_limit_stage_us`/`rtdb_schema_stage_us`, the
P1 stall investigation's series) stay fast. Note the depth gauge freezes
rather than grows when a committer is wedged inside a single hung turn —
a flat depth with rising queue-wait p99 is the louder alarm.

The committer watchdog turns that alarm fleet-visible: it samples the queue
gauges every 10s and, when queue-wait p99 stays at wedge scale (≥5s) for six
consecutive samples, sets `rtdb_committer_degraded` (plus a
`rtdb_committer_degraded_transitions_total` counter) and adds
`degraded_reason: "committer_queue_sustained_wait"` with the live p99/depth
to `/healthz`. `/healthz` stays HTTP 200 while the watchdog flag is set —
probers and the container healthcheck keep treating the route as alive;
shedding/restart is deliberately not wired yet. Alert on
`rtdb_committer_degraded == 1` or any increase of
`rtdb_committer_degraded_transitions_total`. In multi-instance mode, also
watch `rtdb_notify_write_set_reconnects_total`: every write-set LISTEN
reconnect drops the notifications published during the gap, and the server
re-fans-out subscriptions for dbs with live subscribers to converge — a
sustained climb alongside lagging realtime clients means Postgres connection
churn is starving cross-replica invalidation. The same reconnects are counted
for every cross-replica listener as
`rtdb_listener_reconnects_total{listener="write_set|config|schema|op_feed|presence|forward"}`
(the earlier `rtdb_notify_listener_reconnects_total` series is replaced by it, and
`rtdb_notify_write_set_reconnects_total` is a deprecated alias that is removed after
one release, so move dashboards to `rtdb_listener_reconnects_total{listener="write_set"}`).
`rtdb_listener_connected{listener=...}` is 1 while a loop holds a live LISTEN
connection and 0 while it is down. Alert on `rtdb_listener_connected == 0` for 1m:
a replica whose schema, config, op-feed, presence or forward listener is down
silently misses cross-replica notifications until the loop recovers. `/healthz`
mirrors the state in its `listeners` map and adds `listener_disconnected` to
`degraded_reasons` once a loop has been down longer than
`RTDB_LISTENER_DOWN_DEGRADED_MS` (default 30000); the status stays 200. These
series and the `listeners` field exist only under `RTDB_MULTI_INSTANCE=true`.

DB-stall signals (pool): the committer watchdog cannot see the 2026-11-16
episode class — episodic host I/O degradation stalls postgres and the server's
connection pool hangs SILENTLY (the episode windows logged zero WARN/ERROR
while every request waited, and the committer gauges stayed healthy because
the committer was never wedged). The pool watchdog closes that gap: it probes
the pool every 1s with a bounded acquire+`SELECT 1` and WARN-logs every probe
past 1s (`slow probe`) or failed (`probe FAILED`, 5s bound) with pool
size/idle/open. Three consecutive bad probes (3s sustained) flip
`rtdb_pool_stalled` (+ a `rtdb_pool_stalled_transitions_total` counter) and
`/healthz` reports `degraded_reason: "pool_stalled"` — distinct from the
committer value, so consumers can attribute a flap to DB-stall rather than
transport failure. When both watchdogs fire in one episode, `degraded_reason`
holds the primary (`pool_stalled` — the pool trips first and the committer
backlog builds second) and the full list rides the additive
`degraded_reasons` array. `/healthz` also carries `pool_probe_wait_us`, the
last probe latency in microseconds; the same series are on the scrape
(`rtdb_pool_probe_wait_us`, `rtdb_pool_probe_slow_total`,
`rtdb_pool_probe_failures_total`, `rtdb_pool_stalled`). Alert on
`rtdb_pool_stalled == 1`, any increase of
`rtdb_pool_stalled_transitions_total`, or `pool_probe_wait_us` sustained
past ~2s. The prod compose sizes postgres's checkpoints against the same
evidence (`max_wal_size=4GB`, `checkpoint_timeout=15min`,
`checkpoint_completion_target=0.9`); the full episode-capture procedure,
including the two pre-existing log fingerprints (checkpoint write phases +
migration-notice reconnect bursts), lives in `docs/FLAP_CAPTURE.md`.

## Tracing (OpenTelemetry / OTLP, ENH-018)

`/metrics` answers "how much"; OTLP tracing answers "why was *this* request
slow." It is opt-in at two layers: the `otel` cargo feature must be compiled
in, and `RTDB_OTEL_ENABLED=true` must be set at runtime. The shipped
`Dockerfile` builds `--features otel`, so docker deploys carry the exporter;
source builds need the feature flag. `RTDB_OTEL_ENABLED` (default `false`)
still gates the layer at runtime, so the default deploy makes zero OTLP calls.
`docker-compose.yml` additionally forwards the standard
`OTEL_EXPORTER_OTLP_HEADERS` var — the opentelemetry-otlp crate reads it
natively (comma-separated `key=value` pairs, values URL-decoded) — which is
how a bearer-gated collector receives `authorization=Bearer <token>`:

| Var | Default | Meaning |
|---|---|---|
| `RTDB_OTEL_ENABLED` | `false` | Runtime master switch — `false` produces zero OTLP network calls even in a feature-compiled binary. |
| `RTDB_OTEL_ENDPOINT` | `http://127.0.0.1:4317` | OTLP/gRPC collector endpoint (4317 is the standard port). |
| `RTDB_OTEL_SERVICE_NAME` | `par-rt-db` | `service.name` resource attribute on every span. |
| `RTDB_OTEL_SAMPLE_RATIO` | `0.05` | Head sampler ratio in `[0.0, 1.0]`; a malformed value fails boot. |
| `OTEL_EXPORTER_OTLP_HEADERS` | *(empty)* | Standard OTLP headers var, read by the crate, not the server. Bearer-gated collectors need `authorization=Bearer <token>`. |

Point `RTDB_OTEL_ENDPOINT` at a collector (e.g. an `otel/opentelemetry-collector`
sidecar or a hosted backend). The spans worth alerting on:

- **`committer.mutate`** — carries `queue_wait_ms`, the gap between enqueue and
  dequeue in the per-db serialized queue. This is the single most useful
  per-request latency signal and the one the architecture otherwise makes
  invisible; a sustained non-zero value means writes are queuing behind the
  single writer for that database.
- **`subs.fan_out` / `subs.rerun`** — a slow subscription's re-run query blocks
  all writes to that database (it runs inside the committer turn). Per-sub
  `subs.rerun` spans (carrying `table`/`terminal`) make the offender obvious.
- **`query.execute` / `txn.execute`** — splits "the DSL is slow" vs "Postgres
  is slow".

Span attributes are bounded (`db`, `table`, `terminal`, `steps`,
`queue_wait_ms`) — never document ids, no user ids, no content — so cardinality
stays safe under the head sampler. The exporter flushes on SIGTERM, so a
`compose down` does not drop the last in-flight batch.

### Reaching the shared collector (deploy-site wiring)

A collector run by another compose project (this deployment exports to the
observability stack's LGTM collector on the same host) is reachable only after
the server container joins that stack's Docker network. That is deployment-site
topology, not repo config: compose has no optional-external-network syntax
(`required` on service networks is rejected by current compose), so the attach
lives in a host-local `docker-compose.override.yml` next to the tracked
compose file. Because the file name is gitignored, `make deploy`'s
`rsync --delete --filter=':- .gitignore'` protects it from deletion and the
CI path's `git checkout -f` leaves it alone — the attach survives both deploy
paths and every container recreation. Shape (network name and container DNS
name are deployment-site values):

```yaml
services:
  server:
    networks:
      default:
      otel-collector:
networks:
  otel-collector:
    external: true
    name: <collector-stack-network>
```

With the attach in place the collector is reachable at its container DNS name
on that network, e.g. `RTDB_OTEL_ENDPOINT=http://<collector-container>:4317`.
The bearer token itself ships in the deploy-host `.env`
(`OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer <token>`; the deploy
`.env.example` does not carry the real token).

### Enablement checklist

1. Deploy-host `.env`: set `RTDB_OTEL_ENABLED=true`, `RTDB_OTEL_ENDPOINT` to
   the collector's container DNS name on the shared network, and
   `OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer <token>`.
2. Install the `docker-compose.override.yml` network attach (shape above).
3. Deploy. On the next `compose up` the container is created with the network
   attached and otel on.
4. Verify: `docker exec` into the server container, resolve the collector
   name and TCP-connect to 4317; then confirm spans arrive (the collector
   backend should show `service.name=par-rt-db`).

### Enablement checklist (manual/local)

For a local collector: no override needed — set the four `RTDB_OTEL_*` vars,
point `RTDB_OTEL_ENDPOINT` at the local collector's published loopback port,
and `docker compose up -d` (the compose file itself has no external-network
dependency).

## Secrets (`/docker/par-rt-db/.env`, not committed)

This section covers the secrets you must provision before first boot. The
canonical reference for **every** `RTDB_*` variable (with defaults and
commentary) is [`/.env.example`](../.env.example) — this file names only the
operator-critical subset.

- `POSTGRES_PASSWORD`, `RTDB_ADMIN_KEY` — `openssl rand -hex 32`. `RTDB_ADMIN_KEY`
  is also stored in parvault for admin CLI use.
- `RTDB_GITHUB_CLIENT_ID` / `RTDB_GITHUB_CLIENT_SECRET` — from parvault
  (`RTDB_GITHUB_CLIENT_ID` / `RTDB_GITHUB_CLIENT_SECRET`).
- `RTDB_GOOGLE_CLIENT_ID` / `RTDB_GOOGLE_CLIENT_SECRET` — from parvault
  (`RTDB_GOOGLE_CLIENT_ID` / `RTDB_GOOGLE_CLIENT_SECRET`); optional, leave blank
  to disable Google login. **Both must be passed to the server in
  `docker-compose.yml`'s `environment:` block** (they are, alongside the GitHub
  pair) — the server reads them at boot, so a change needs `docker compose up -d`
  to take effect. Provider setup (callbacks, scopes, env vars for all six
  providers) is documented in [`docs/OAUTH_SETUP.md`](../docs/OAUTH_SETUP.md).
- `RTDB_AUTH_ANONYMOUS_ENABLED` (default `false`) is the server-wide gate for
  anonymous login; when it is on, each database still opts in individually via
  `GET|PATCH /admin/db/{db}/anonymous-access` (SEC-103).
- `RTDB_ALLOWED_ORIGINS` — the SPA origin(s). This is a hot setting: after
  first boot, change it with
  `PATCH /admin/config` (body `{ "allowedOrigins": ["https://spa.example.com"] }`)
  or the dashboard Settings page — the value is persisted in the `rtdb_config`
  row and overlaid onto env on every subsequent boot, so editing
  `RTDB_ALLOWED_ORIGINS` in `.env` and restarting has no effect once a PATCH
  has ever been applied. See [Hot config beats env](#hot-config-beats-env).
- `RTDB_BUILD_COMMIT` (optional) — git short sha baked into `/healthz`. Set it
  to the deployed commit before `BUILDX_BUILDER=par-rt-db-builder docker
  compose up -d --build`, e.g. `RTDB_BUILD_COMMIT=$(git rev-parse --short HEAD)`
  (run on the workstation that has `.git`, before rsync). If unset, `/healthz`
  reports `git_commit: "unknown"`.
- `RTDB_TRUSTED_PROXY` (default `false`; `docker-compose.yml` and
  `.env.example` set it `true`) — **required** behind the Cloudflare tunnel.
  When `true`, the server trusts the tunnel's forwarding headers
  (`CF-Connecting-IP` / `X-Forwarded-For` for the per-IP rate-limit key,
  `X-Forwarded-Proto` for cookie `Secure`/HSTS). Every request to
  `docker-host:8300` arrives from the local `cloudflared` process, not the
  original client, so with this `false` every request would key off the same
  peer address — collapsing per-IP rate limits onto one bucket and breaking
  `Secure`-cookie detection. Leave it `false` only for a deploy directly
  reachable without a trusted proxy in front (SEC-201).
- `RTDB_TRUSTED_PROXY_CIDRS` (default empty; boot-only) — comma-separated CIDR
  ranges allowed to be the TCP peer when the forwarding headers are honored.
  Empty keeps the headers trusted from every peer, which is right for the
  Cloudflare-tunnel deploy where every connection arrives from the local
  `cloudflared` process. Set it to the proxy's address range when the port is
  also reachable without the proxy; the server logs a `WARN` at boot while it
  is empty.
- `RTDB_COOKIE_SECURE` (default `true`) — sets the `Secure` attribute on every
  session/CSRF cookie unconditionally. Only set it `false` for local HTTP
  development (e.g. `http://localhost`); never disable it on a public deploy.

## Rate limiting behind the tunnel

Per-IP rate limiting (admin login, anonymous token mint, OAuth login begin,
public storage serve)
keys off `CF-Connecting-IP`, then the rightmost `X-Forwarded-For` hop when
that hop is a bare IP address, **only when `RTDB_TRUSTED_PROXY=true`**;
otherwise, and when the last hop is not a bare address (a proxy that appends
`ip:port`, `[v6]:port` or `unknown`), the connection peer address is the key
(see the `RTDB_TRUSTED_PROXY` bullet under
[Secrets](#secrets-dockerpar-rt-dbenv-not-committed)). Two failure modes bound
this design, and the server logs a `WARN` at boot for either:

- **Shared-bucket lockout** — proxy in front, `RTDB_TRUSTED_PROXY` unset:
  every request arrives from the proxy hop's peer address, so all clients
  collapse into one bucket per route. An attacker can exhaust the admin-login
  budget and lock operators out. The server logs a `WARN` at boot when the
  flag is unset so the posture is visible in the boot log. Production sets
  `RTDB_TRUSTED_PROXY=true` (`docker-compose.yml` and `.env.example` ship it
  `true`).
- **Forged-XFF bucket rotation** — directly reachable deploy with
  `RTDB_TRUSTED_PROXY=true`: the forwarding headers are caller-controlled, so
  a client can rotate its own bucket by varying `X-Forwarded-For`. This is why
  the flag stays boot-only and defaults `false` (SEC-201): the safe default is
  ignoring the headers unless the operator asserts a trusted hop exists.
  For `GET /auth/{provider}/begin` a second bucket keyed on the connection's
  peer address, ten times `RTDB_RATE_LIMIT_OAUTH_BEGIN_PER_IP_RPM`, bounds a
  caller that rotates the headers; behind a tunnel every user shares the
  tunnel's peer address, so that bucket is an aggregate ceiling. The server
  warns at boot while `RTDB_TRUSTED_PROXY_CIDRS` is empty.

## Request timeouts

A connection has 120 s to deliver a complete request head; this also closes a
keep-alive connection that stays idle that long, so keep a proxy's idle pool
below it (cloudflared uses 90 s). A request body may pause at most 90 s between
two chunks. An answer whose client accepts no byte for 60 s is cut off and its
connection closed, whether it is a blob download or a JSON answer of the
data-plane or admin routes, such as a large query result. That bound limits how
long one unread answer is held, not how many are held at once, and released
memory stays with the allocator, so resident size does not fall at once. None
of these bounds applies to an open WebSocket, and none is configurable.

## Dashboard / SPA

The operator dashboard (React SPA from `dashboard/`) is **baked into the server
image**, not a live-mounted volume: the `dashboard` stage in `Dockerfile` runs
the bun/vite build and copies `dist/` to `/app/dashboard-dist`, and
`RTDB_STATIC_DIR=/app/dashboard-dist` tells the server to serve it same-origin
(as the router's last-resort SPA fallback, so it never shadows `/healthz`,
`/api/*`, `/admin/*`, `/sync`, or `/auth/*`). Consequences:

- A **frontend-only change ships via the standard
  `BUILDX_BUILDER=par-rt-db-builder docker compose up -d --build`** (image
  rebuild + server container recreate) — it is NOT a hot volume you can swap
  without a rebuild.
- Same-origin serving means the dashboard needs **no `RTDB_ALLOWED_ORIGINS`
  entry** of its own.
- Unset/empty `RTDB_STATIC_DIR` (or a missing dir) ⇒ API-only, no SPA served.
  Compose distinguishes the two: a line that is **absent** from `.env` keeps
  the bundled console (`/app/dashboard-dist` is the Compose default), while an
  explicitly **empty** `RTDB_STATIC_DIR=` line selects API-only. The boot log
  states which mode the server came up in — console served, API-only because
  the knob is unset, or a WARN for API-only because the configured directory
  does not exist.

## Admin bootstrap (after first deploy)

```sh
# create a database, push its schema, mint a machine token, allowlist a user:
curl -s -X POST https://rtdb.example.com/admin/create-db \
  -H "Authorization: Bearer $RTDB_ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"name":"kanban"}'
curl -s -X POST https://rtdb.example.com/admin/push-schema \
  -H "Authorization: Bearer $RTDB_ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"db":"kanban","schema":{...}}'
curl -s -X POST https://rtdb.example.com/admin/mint-token \
  -H "Authorization: Bearer $RTDB_ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"db":"kanban","name":"cli"}'
curl -s -X POST https://rtdb.example.com/admin/allowlist \
  -H "Authorization: Bearer $RTDB_ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"db":"kanban","action":"add","email":"you@example.com"}'
```

## Hot config beats env

Ten settings (`allowedOrigins`, `sessionTtlDays`, `maxFileSize`,
`idempotencyTtlMs`, `maxTablesPerDb`, `maxStorageBytesPerDb`, `maxSubsPerDb`,
`changeLogMaxRows`, and the rate-limit ceilings `perTokenRpm`/`perDbRpm` — the
`HotConfig` fields) are runtime-mutable and
**persisted**: the first `PATCH /admin/config` writes the merged row into the
single-row `rtdb_config` table, and every boot thereafter loads that row and
overlays it onto the env-seeded defaults field by field
(`config/hot.rs` `load_hot` / `PersistedHotConfig::merge_onto`). After that
first PATCH, editing the corresponding `RTDB_*` variables in `.env` and
restarting has **no effect** — the persisted field wins.

Change these settings through `PATCH /admin/config` or the dashboard Settings
page (both validate and persist). Example:

```sh
curl -X PATCH "$RTDB_URL/admin/config" \
  -H "Authorization: Bearer $RTDB_ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"allowedOrigins": ["https://spa.example.com"], "maxSubsPerDb": 500}'
```

To fall back to env for one field, PATCH it to the value you want env to
carry (there is no "unset to env" — the row stores every field). `0` on a
quota cap means unlimited.

## Backups & restore

The server ships a full backup lifecycle: scheduled `pg_dump`, a manual async
trigger, list/download/delete, and restore into a fresh database. The operator
console surfaces all of it; the same routes are available directly as admin API
calls and are mirrored in the ts/rust/python admin clients.

### Scheduled backups

Enable the built-in managed backup loop with `RTDB_BACKUP_ENABLED=true`
(default `false`) plus `RTDB_BACKUP_CRON` (5-field UTC cron, default
`0 3 * * *`), `RTDB_BACKUP_DIR` (Compose default `/backups`), and
`RTDB_BACKUP_RETENTION` (count, default `7`; `0` keeps every dump; only
`rtdb-<stamp>.dump` files are counted and deleted). The canonical Compose file mounts
`/backups` from the persistent `rtdb-backups` named volume. Keep
`RTDB_BACKUP_DIR=/backups` for retained backups; changing it requires mounting
another persistent path. The generic server and `.env.example` default remains
`./backups`, which resolves to `/backups` in the image's default `/` working
directory. See `BackupConfig::from_env` in `server/src/config/backup.rs` and
`.env.example` for the full semantics and reference values. While backups are
enabled the cron is validated at boot: a malformed expression, or one with no
future fire time (`0 0 31 2 *`), aborts startup naming `RTDB_BACKUP_CRON`
rather than running healthy with backups that never fire. The Docker image
creates `/backups` owned by UID 10001 with mode 0700 before switching to the
non-root server user, so a newly created Compose volume is writable. The image
installs the pinned PostgreSQL 17 client (`postgresql-client-17`) so its
`pg_dump` major version matches the `pgvector/pgvector:pg17` database image,
and `GET /admin/backups` lists the dumps. PostgreSQL data persists separately
in the `rtdb-pg` named volume.

### Offsite copies

The managed loop keeps its dumps on the database host. The offsite script ships
the newest one to a second host each day. The script is
`deploy/parrtdb-offsite-backup.sh`. It refuses a dump older than 26 hours or one
that `pg_restore` cannot read to the end, compares checksums after the copy, and
keeps the newest 7 on the far side. It never prunes after a failed copy or
prunes the dump it just shipped. A dump named or written more than 5 minutes in
the future is not shipped: the newest other one ships, and the run exits
non-zero naming the bad file. A dump counts as shipped only once pruning has
succeeded, so a destination that cannot delete turns `check` red. A lock next
to the state file makes a second run fail while one is in progress.

Give each deployment its own `DEST_DIR`. The first run writes
`.par-rt-db-offsite-owner` there, holding `DEPLOYMENT_ID` (default: the host
name), and a run with a different one refuses before copying or pruning. An
existing directory without the file is adopted. After renaming the host or
moving the deployment, remove the file or set `DEPLOYMENT_ID` to what it holds.

Install it outside the deploy checkout, which every deploy resets:

```sh
install -m 755 deploy/parrtdb-offsite-backup.sh /usr/local/bin/parrtdb-offsite-backup
install -d -m 755 /etc/par-rt-db
install -m 600 deploy/offsite-backup.conf.example /etc/par-rt-db/offsite-backup.conf  # then edit
install -m 644 deploy/offsite-backup.cron /etc/cron.d/rtdb-offsite-backup
parrtdb-offsite-backup ship && parrtdb-offsite-backup check
```

Deploys do not update the installed copy, so reinstall it after changing the
script. The destination needs `rsync`, `sha256sum` and a dedicated SSH key. To
read a copy there, `pg_restore` must be version 17 or newer: older ones stop at
`unsupported version in file header`.

`parrtdb-offsite-backup check` exits non-zero when no dump from the last 26
hours has been shipped, whatever the cause: cron, the script, the network or the
server's own dump task. Run it from your monitoring. A cron job that only logs
its errors can fail for months unseen.

### Manual trigger, download, delete

- `POST /admin/backup` → `202 Accepted` — spawns one `pg_dump` **outside the
  committer** (a read; same as the cron task). Gated by an in-progress flag: a
  second call while a dump is running returns `409`.
- `GET /admin/backups` — lists existing dumps.
- `GET /admin/backups/{name}` — downloads a dump.
- `DELETE /admin/backups/{name}` → `204` — deletes a dump.

All name-bearing routes pass a path-traversal guard (`backup::validate_dump_name`).

### Schema changes vs. the backup window (serialization)

Background: on 2026-11-05 (03:00Z) the daily `pg_dump` started while tenant
schema pushes from an earlier deploy were still retrying. Each push's
`ALTER TABLE ADD COLUMN IF NOT EXISTS` queued behind the dump's ACCESS SHARE
table locks (~15s each, one 125s), every queued ALTER pinned a sqlx pool
connection, and the shared query pool exhausted — every API query 500'd for
~9 minutes while Postgres itself stayed healthy (69/100 connections, zero
lock waits). Four mechanisms now bound this, in-process plus two
advisory locks under `RTDB_MULTI_INSTANCE`
(`server/src/schema_gate.rs`, `ddl::push_schema_gated`):

1. **Unchanged-push short-circuit** — a push whose tables map already matches
   the committed schema issues NO DDL at all (no transaction, no advisory
   lock, no `meta` upsert, no schema-history row). The hours-long storm of
   clients re-pushing an unchanged schema is now free. Exception: a schema
   containing `trgm` search indexes still runs its (fast, `IF NOT EXISTS`)
   pass so a physically dropped trigram GIN keeps self-healing on re-push.
2. **Single-flight per database** — concurrent pushes to one database are
   serialized by that database's committer; every queued push re-validates
   against the winner's committed schema, so N simultaneous identical pushes
   issue at most one DDL pass (the rest short-circuit).
3. **DDL admission cap + lock timeout** — at most 2 schema-DDL passes (push,
   migrate, restore) execute server-wide; a lock wait can therefore pin at
   most 2 of the pool's connections no matter how many databases are
   mid-migration. Passes also run under a transaction-scoped
   `lock_timeout = 30s`, so a stuck ALTER answers `409 CONFLICT`
   (`database is busy; retry`; retryable) with nothing applied instead of
   holding its connection for minutes. A push waiting for a table lock holds no
   advisory lock meanwhile, so database create and the push of another database
   are not held behind it. A push/migrate that cannot get a DDL
   slot within 30s fails with `409 CONFLICT` ("schema operations are busy…
   retry") — clients should retry with backoff; the SDK push paths are
   idempotent, so a retry after a 409/lock-timeout is always safe.
4. **Backup gate (both directions)** — a starting backup (cron `pg_dump` or
   the manual trigger) first flags `backup_in_flight`, then drains the 2 DDL
   slots before reading. New CHANGED pushes during the dump defer with
   `409 CONFLICT` ("schema change deferred: a backup is in flight; retry
   after it completes"); in-flight DDL finishes before the dump starts.
   UNCHANGED re-pushes still succeed during a dump (they never need DDL
   admission). If DDL is still stuck after a 15-minute drain the backup
   proceeds anyway (an error is logged) — the admission cap, not the gate,
   is what bounds pool damage, so a wedged migration cannot postpone the
   nightly backup indefinitely.

Runbook guidance:

- Deploy-time schema pushes that add columns/indexes are safe at any hour,
  but finishing tenant schema pushes **before 02:55Z** avoids even the
   short deferral window around the default `0 3 * * *` cron.
- A `409` on `POST /admin/push-schema` or `POST /admin/db/{db}/migrate`
  with either message above means "retry", not "failed" — schedule the
  retry (the deploy tooling should treat 409-with-backoff like a
  connection error, not a hard failure).
- A `409` with code `READ_ONLY` from either route means the database is
  quiesced. Retrying does not help until the quiesce is released.
- Multi-instance: a dump on any replica defers schema changes on every replica
  (`409`), and waits for DDL already open anywhere. `RTDB_BACKUP_ENABLED` may be
  set on any replica; replicas on the same cron dump concurrently. Each running
  dump holds one extra Postgres connection.

### Restore

`POST /admin/restore` (typed body: `confirm == "<dump-name>"`) restores a dump
into a **fresh `rtdb_restored_<stamp>` Postgres database** via `createdb` +
`pg_restore --no-owner --no-privileges`. The database the server runs on is
never touched, so there are no locks or races with the writer. A dump whose
target `rtdb_restored_<stamp>` is that database (the state after a cutover to it)
is refused with `409`. A started restore goes on after the client disconnects;
the server log line `restore completed` or `restore failed` tells when it ended.
A server stop during a restore drops the target the restore had made, so no
half restored database is left to cut over to. Only `restore completed` proves
a finished restore: after a crash or a `kill -9` no cleanup runs, so check for
a leftover `rtdb_restored_<stamp>` before cutting over (the next restore of the
same dump replaces it).
When a `409` asks you to drop the target by hand, first make sure no server runs
on it.

**`CREATEDB` privilege is required on the DB role** (new — the server previously
only ran `CREATE SCHEMA`/`CREATE EXTENSION`). For the docker-compose deploy the
`POSTGRES_USER` role is a superuser and already has it; on a managed Postgres,
grant it explicitly (`ALTER ROLE "<role>" CREATEDB;`).

### Cutover runbook

Restore produces a verified `rtdb_restored_<stamp>` database alongside the live
`rtdb` one. To cut over:

1. Trigger the restore from the console (or `POST /admin/restore` with
   `confirm == "<name>"`); verify row counts in the restored DB.
2. Edit the `RTDB_DATABASE_URL:` line in `docker-compose.yml`'s `environment:`
   block to point at `rtdb_restored_<stamp>` — the URL is hardcoded in that
   block (only `${POSTGRES_PASSWORD}` is interpolated), so setting it in
   `.env` has no effect.
3. Restart the server (`docker compose up -d server`).
4. Verify the cutover: `curl -fsS localhost:8300/healthz` (or the tunnel URL)
   reports `"status":"ok"`, and one query against a row known to exist only
   in the restored data returns it.
5. Once stable, drop the old database at your discretion.

Credentials for `createdb`/`pg_restore` travel via the `PG*` env vars, never on
the argv.

The dump carries the source deployment's `rtdb_config` row (allowed origins,
quotas, rate-limit ceilings), which would override the target's env on every
boot. The restore therefore replaces the restored database's row with the live
database's own (and leaves none if the live database has none), so a cutover
never silently changes CORS origins or limits. The dump still carries the
source's Postgres role password and `rtdb_auth` rows; `POSTGRES_PASSWORD` must
match the role inside the data directory you restore a volume snapshot from.

## Troubleshooting

Common operator symptoms on the live deploy:

- **A one-off client error right after a deploy: "2xx with no JSON object
  body" or a truncated response on `/api/query`.** Known deploy transient
  (verified 2026-11-18): during the container swap, `cloudflared`'s pooled
  upstream connections to `127.0.0.1:8300` die with the old process, and for
  a ~5s window requests raced onto the dead pooled conns (`connection reset
  by peer` / `broken pipe` / `EOF` in the tunnel journal) before its pool
  healed. The server's graceful drain is not involved — in-flight requests
  the old process accepted complete normally (`shutdown_drain_ms` 30s sits
  inside `stop_grace_period` 45s); only tunnel-pool churn is affected.
  Immediate retry succeeds. Detect: `journalctl -u cloudflared --since
  '<deploy timestamp>' | grep 'Unable to reach the origin service'`.
- **`/healthz` returns 503 with `"status":"degraded"` / `"postgres":false`** —
  the server process is up but cannot reach Postgres. Check
  `docker compose ps`, the `rtdb-pg` container health, and the
  `RTDB_DATABASE_URL` line in `docker-compose.yml`'s `environment:` block.
  `curl -f` exits non-zero on the 503, so this
  surfaces in deploy/wrapper scripts.
- **A new `RTDB_*` var set in `.env` has no effect.** Compose's `environment:`
  block is an explicit allowlist — a key only present in `.env` is never passed
  to the container. Add it to `docker-compose.yml`'s `environment:` list too,
  then `docker compose up -d server`. `make env-drift-check` (first stage of
  `checkall`) catches this locally.
- **`POST /admin/restore` fails with a permission/`createdb` error.** Restore
  creates a fresh `rtdb_restored_<stamp>` database via `createdb`, so the DB
  role needs the `CREATEDB` privilege. The docker-compose `POSTGRES_USER` is a
  superuser and already has it; on managed Postgres, run
  `ALTER ROLE "<role>" CREATEDB;`.
- **The image build fails with `can't find '<name>' test at ...` during
  `make deploy`.** The Dockerfile's dependency-caching layer builds
  `rtdb-server` against stubbed sources, and Cargo validates every `[[test]]`
  target declared in a workspace member's `Cargo.toml` (except the member
  actually being built) at manifest-parse time — even one it never runs. A
  new `[[test]]` entry in, for example, `rust-client/Cargo.toml` needs a
  matching placeholder `touch <path>` in the Dockerfile's dependency layer, or
  the build fails on the deploy host, long after `make checkall` looked clean.
  `scripts/dockerfile-stub-check.sh` (wired into `make checkall` as the
  `dockerfile-stub-check` target) catches this locally: it diffs every
  declared `[[test]]` path against the `.rs` paths the Dockerfile's `touch`
  stub list names and fails with the exact missing paths when one is absent.
  Run it directly with:

  ```sh
  ./scripts/dockerfile-stub-check.sh
  ```

  Its failure output lists each missing `<member>/tests/<name>.rs` path —
  add each one to the `touch` stub list in the Dockerfile's dependency layer
  and re-run the check.
- **An env change to a hot setting has no effect after a restart.** See
  [Hot config beats env](#hot-config-beats-env): once any `PATCH /admin/config`
  has been applied, the persisted `rtdb_config` row overlays env on every boot.
  Change the value via `PATCH /admin/config` or the dashboard Settings page.
  The boot log names each overridden knob with a WARN —
  `hot knob ignored on boot … knob=RTDB_RATE_LIMIT_PER_DB_RPM env_value=555
  persisted_value=0` — so `docker logs <server> | grep 'hot knob ignored'`
  lists every env edit that is not in effect.
- **Boot fails with "RTDB_ADMIN_KEY is set to an obvious placeholder" (or the
  min-length error).** SEC-110's boot gate rejects an empty key, a key under
  16 characters, and a denylist of copy-paste placeholders
  (`changeme`, `admin`, `test-key`, …). Set a real random key (e.g. 64 hex
  chars) in the deploy `.env`.
- **Boot exits with `another server process already serves this deployment`.**
  Without `RTDB_MULTI_INSTANCE=true` one process serves a deployment: the
  server takes the single-instance lock at boot and exits with status 1 while
  another process holds it. Find the second process (`docker compose ps`, a
  stray `docker run`, a second replica) and stop it, or set
  `RTDB_MULTI_INSTANCE=true` on every replica. Until then
  `restart: unless-stopped` keeps restarting the container.
- **Boot fails on a malformed numeric env value.** Every `RTDB_*` knob parsed
  as a number (timeouts, caps, intervals) aborts startup naming the offending
  variable — fix the value in `.env`; the server does not silently fall back
  to the default. The ten hot settings' knobs are included and go further:
  any value `PATCH /admin/config` would reject (a negative
  `RTDB_IDEMPOTENCY_TTL_MS`, a `0` session TTL, a `maxFileSize` over the
  2 GiB ceiling) fails startup the same way.
- **Boot fails with `RTDB_BACKUP_CRON=… is not a usable 5-field cron
  expression`.** The backup cron is checked at startup while
  `RTDB_BACKUP_ENABLED=true`. Fix the expression, or unset it for the default
  daily 03:00 UTC schedule. Before this check a bad expression booted healthy
  and logged `backup cron invalid; sleeping` once a minute with no dump ever
  written.
- **Dashboard shows the old SPA after a frontend change.** The SPA is baked into
  the server image, not a live-mounted volume — a frontend change ships only via
  `BUILDX_BUILDER=par-rt-db-builder docker compose up -d --build` (image rebuild
  + container recreate). A plain `docker compose up -d` without `--build` keeps
  the old image and the old SPA. A hard reload (`Cmd/Ctrl`+`Shift`+`R`) clears a
  stale browser cache, but the image-rebuild step is the real fix.

## Rollback

The pinned-image pipeline changed rollback from a full host rebuild to an
image-tag flip (2026-11-18, hardening card 01a1dad76dd9). Every green build
is pinned in the private GHCR package as `sha-<full-commit>`; `latest` and
`rollback` are moving pointers to the newest and previous green builds. On
the deploy host, `/usr/local/bin/parrtdb-deploy` (tracked source of truth:
`deploy/parrtdb-deploy.sh`) pulls BEFORE stopping anything, so a failed pull
leaves the old container serving.

Fastest path — flip the compose tag on the host (no rebuild, no CI):

```sh
ssh root@<deploy-host> 'cd /docker/par-rt-db && \
  SERVER_IMAGE_TAG=sha-<last-known-good-full-sha> docker compose up -d --no-build server && \
  curl -fsS http://127.0.0.1:8300/healthz'
```

If that sha's image was already pruned locally, pull it from the registry
first (`docker pull ghcr.io/paulrobello/par-rt-db:sha-<sha>`; the package is
private — the host's stored `docker login` covers it). `SERVER_IMAGE_TAG=rollback`
works the same way for "the build before latest". Equivalent CI path: push a
bare 40-hex SHA at the deploy key — `parrtdb-deploy <last-known-good-sha>`
pulls that commit's pinned image and rolls it (same command the CD job runs,
so it is the tested path).

The manual rebuild path is unchanged for when the registry is unavailable:
`git checkout <last-known-good-commit> && make deploy` re-runs the gate,
rsyncs, and rebuilds on the host with the capped `par-rt-db-builder`. Return
the workstation to `main` afterwards so the next deploy doesn't silently
re-ship the old commit.

Verify after either path: `curl -fsS https://rtdb.example.com/healthz -H "Authorization: Bearer $RTDB_ADMIN_KEY" | jq .`
reports the expected `git_commit` (the redeployed sha; the fingerprint is
admin-only — SEC-129), and a spot query against a row
you know was affected by the bad deploy behaves correctly again.

`docker compose down` only stops the stack (the named volume `rtdb-pg` persists
data) — it is not a rollback. To wipe data too: `docker compose down -v`.

### Downgrading across session revocation (b5c27c3)

The session-revocation schema is additive (`session_id`, `revoke_secret_hash`,
`revoked_at` on `rtdb_auth.sessions`), so an OLD binary happily runs against the
upgraded database — but it cannot see `revoked_at`. The pre-revocation resolvers
matched `WHERE token_hash = $1` with no revocation filter, so a REVOKED session
left as a tombstone still authenticates under an old binary, and an old logout
hard-deletes the tombstone (destroying the capability anchor). Rolling back to a
pre-`b5c27c3` commit therefore resurrects revoked sessions until their TTL
expires. The pinned probe is `sessions_test::old_resolver_sql_resolves_revoked_tombstones_downgrade_hazard`.

Before rolling back across `b5c27c3`, purge the tombstones on the live database
(revoked sessions become plain deletions — their capability anchors are moot on
a binary that cannot answer them anyway):

```sql
DELETE FROM rtdb_auth.sessions WHERE revoked_at IS NOT NULL;
```

**This purge is an owner-authorization step, not a routine command**: it deletes
credential rows on the live database. Run it only with the operator's explicit
go-ahead for the specific rollback, during a write-quiet window (no concurrent
tombstone creation), and never as a standing cleanup — a co-op consumer holding
sessions on the instance must be consulted first. The pinned probe covers the
old resolver SQL shape, not a runtime old-binary rollback; mixed-version runtime
verification remains open. (Newer binaries are unaffected either way: every
resolver excludes `revoked_at IS NOT NULL`.)
