#!/usr/bin/env bash
set -euo pipefail

startup_root=$(cd "$(dirname "$0")/.." && pwd)
startup_tmp=$(mktemp -d)
trap 'rm -rf "$startup_tmp"' EXIT

cat > "$startup_tmp/docker" <<'MOCK'
#!/usr/bin/env bash
printf 'docker:%s\n' "$*" >> "$STARTUP_LOG"
MOCK
cat > "$startup_tmp/psql" <<'MOCK'
#!/usr/bin/env bash
printf 'psql:%s\n' "$*" >> "$STARTUP_LOG"
echo 201
MOCK
chmod +x "$startup_tmp/docker" "$startup_tmp/psql"

PATH="$startup_tmp:$PATH" STARTUP_LOG="$startup_tmp/calls" \
  make --no-print-directory -C "$startup_root" COMPOSE_DEV="$startup_tmp/docker" dev-db-up \
  > "$startup_tmp/output" 2>&1
grep -qx 'docker:up -d --wait' "$startup_tmp/calls"
if grep -q '^psql:' "$startup_tmp/calls"; then
  echo "dev-db-startup-check: startup must not inspect or delete shared test data" >&2
  exit 1
fi
echo "dev-db-startup-check: startup preserves existing databases"
