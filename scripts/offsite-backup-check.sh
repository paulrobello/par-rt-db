#!/usr/bin/env bash
# Self-test for deploy/parrtdb-offsite-backup.sh with stubbed docker, ssh and
# rsync: the "remote host" is a local directory.
set -euo pipefail

script="$(cd "$(dirname "$0")/.." && pwd)/deploy/parrtdb-offsite-backup.sh"
if command -v shellcheck >/dev/null; then
  shellcheck "$script" "$0"
else
  echo "offsite-backup-check: shellcheck not installed, lint skipped" >&2
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/local" "$tmp/remote"

cat >"$tmp/bin/docker" <<'S'
#!/usr/bin/env bash
[ ! -e "$T/bad-dump" ] || { echo "pg_restore: error" >&2; exit 1; }
echo "7; 2615 16400 SCHEMA - db_$(cat "$T/schema") rtdb"
S
cat >"$tmp/bin/ssh" <<'S'
#!/usr/bin/env bash
bash -c "${!#}"
S
cat >"$tmp/bin/rsync" <<'S'
#!/usr/bin/env bash
[ ! -e "$T/rsync-fails" ] || exit 12
src="${*: -2:1}"; dest="${*: -1}"; dest="${dest#*:}"
cp -p "$src" "$dest"
[ ! -e "$T/corrupt" ] || echo garbage >>"$dest/$(basename "$src")"
S
chmod +x "$tmp"/bin/*

cat >"$tmp/conf" <<C
DEST_HOST=backup.test
DEST_DIR=$tmp/remote
SSH_KEY=/dev/null
REQUIRED_SCHEMA=db_kanban
BACKUP_DIR=$tmp/local
STATE_FILE=$tmp/state/last
KEEP=3
C

run() { T="$tmp" OFFSITE_CONF="$tmp/conf" PATH="$tmp/bin:$PATH" "$script" "$@" >"$tmp/out" 2>&1; }
fail() { echo "offsite-backup-check: FAIL: $1" >&2; cat "$tmp/out" >&2; exit 1; }
passes() { run "$2" || fail "$1 (expected success)"; }
refuses() {
  if run "$2"; then fail "$1 (expected failure)"; fi
  grep -q "$3" "$tmp/out" || fail "$1 (wrong message)"
}
reset() {
  rm -rf "$tmp/state" "$tmp"/local/* "$tmp"/remote/* "$tmp/bad-dump" "$tmp/rsync-fails" "$tmp/corrupt"
  echo kanban >"$tmp/schema"
  echo new >"$tmp/local/rtdb-20260105T100000Z.dump"
  echo old >"$tmp/local/rtdb-20260104T100000Z.dump"
}
not_recorded() { refuses "$1: check" check "no dump has been shipped"; }
new=rtdb-20260105T100000Z.dump

reset
refuses "check before any ship" check "no dump has been shipped"
for d in 01 02 03; do echo x >"$tmp/remote/rtdb-202601${d}T100000Z.dump"; done
echo keep >"$tmp/remote/notes.txt"
echo part >"$tmp/local/rtdb-20260106T100000Z.dump.partial"
passes "ship" ship
cmp -s "$tmp/local/$new" "$tmp/remote/$new" || fail "newest dump not copied"
[ "$(cd "$tmp/remote" && echo *)" = "notes.txt rtdb-20260102T100000Z.dump rtdb-20260103T100000Z.dump $new" ] \
  || fail "prune kept the wrong files: $(ls "$tmp/remote")"
passes "check after ship" check
passes "second ship of the same dump" ship

touch -t 202601050000 "$tmp/state/last"
refuses "check when the last copy is old" check "too old"

reset; touch -t 202601050000 "$tmp"/local/*.dump
refuses "old newest dump" ship "backup task is not running"; not_recorded "old dump"
reset; rm "$tmp"/local/*.dump
refuses "no dumps" ship "no dumps in"; not_recorded "no dumps"
reset; touch "$tmp/bad-dump"
refuses "unreadable dump" ship "pg_restore cannot read"; not_recorded "unreadable dump"
reset; echo kanban_old >"$tmp/schema"
refuses "missing schema" ship "has no schema db_kanban"; not_recorded "missing schema"
reset; touch "$tmp/rsync-fails"
refuses "failed copy" ship "copy of"; not_recorded "failed copy"
reset; touch "$tmp/corrupt"
for d in 01 02 03; do echo x >"$tmp/remote/rtdb-202601${d}T100000Z.dump"; done
refuses "corrupt copy" ship "checksum mismatch"; not_recorded "corrupt copy"
[ -e "$tmp/remote/rtdb-20260101T100000Z.dump" ] || fail "pruned after a corrupt copy"
sed 's#^DEST_DIR=.*#DEST_DIR="/x; touch pwned"#' "$tmp/conf" >"$tmp/conf2" && mv "$tmp/conf2" "$tmp/conf"
refuses "unsafe DEST_DIR" ship "plain absolute path"

echo "offsite-backup-check: PASS"
