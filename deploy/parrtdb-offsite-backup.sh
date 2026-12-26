#!/usr/bin/env bash
# Ships the newest server-made rtdb dump to a second host and keeps the newest
# few there. Modes:
#   ship   (default) verify, copy, compare checksums, prune, record success
#   check  exit 0 only while the last shipped dump is recent; monitoring runs it
# Tracked source of truth. Install to /usr/local/bin: the deploy checkout is
# reset on every deploy, so a copy that lives only there can vanish.
# Runbook: deploy/README.md, "Offsite copies".
set -euo pipefail

CONF="${OFFSITE_CONF:-/etc/par-rt-db/offsite-backup.conf}"
MAX_AGE_MINUTES=1560
KEEP=7
STATE_FILE=/var/lib/par-rt-db/offsite-backup.last
BACKUP_DIR=/var/lib/docker/volumes/par-rt-db_rtdb-backups/_data
CONTAINER=par-rt-db-server-1
CONTAINER_BACKUP_DIR=/backups
SSH_USER=root

die() {
  echo "$(date -u +%FT%TZ) offsite-backup: FAIL: $*" >&2
  exit 1
}
is_recent() { [ -n "$(find "$1" -mmin "-$MAX_AGE_MINUTES" 2>/dev/null)" ]; }

[ -r "$CONF" ] || die "cannot read config $CONF"
# shellcheck source=/dev/null
. "$CONF"
[[ "$MAX_AGE_MINUTES" =~ ^[1-9][0-9]*$ ]] || die "MAX_AGE_MINUTES must be a positive integer"
[[ "$KEEP" =~ ^[1-9][0-9]*$ ]] || die "KEEP must be a positive integer"

check() {
  [ -f "$STATE_FILE" ] || die "no dump has been shipped yet"
  is_recent "$STATE_FILE" || die "last shipped dump is too old: $(cat "$STATE_FILE")"
  echo "ok: $(cat "$STATE_FILE")"
}

ship() {
  : "${DEST_HOST:?set DEST_HOST in $CONF}" "${DEST_DIR:?set DEST_DIR in $CONF}"
  : "${SSH_KEY:?set SSH_KEY in $CONF}" "${REQUIRED_SCHEMA:?set REQUIRED_SCHEMA in $CONF}"
  # Both values reach a remote shell.
  [[ "$DEST_DIR" =~ ^/[A-Za-z0-9._/-]+$ ]] || die "DEST_DIR must be a plain absolute path"
  [[ "$SSH_KEY" =~ ^/[A-Za-z0-9._/-]+$ ]] || die "SSH_KEY must be a plain absolute path"

  local dumps dump name listing local_sum remote_sum
  shopt -s nullglob
  dumps=("$BACKUP_DIR"/rtdb-[0-9]*T[0-9]*Z.dump)
  [ "${#dumps[@]}" -gt 0 ] || die "no dumps in $BACKUP_DIR"
  dump="${dumps[${#dumps[@]} - 1]}"
  name="$(basename "$dump")"
  [[ "$name" =~ ^rtdb-[0-9]{8}T[0-9]{6}Z\.dump$ ]] || die "unexpected dump name $name"
  is_recent "$dump" || die "newest dump $name is too old; the server's backup task is not running"

  listing="$(docker exec "$CONTAINER" pg_restore --list "$CONTAINER_BACKUP_DIR/$name")" \
    || die "pg_restore cannot read $name"
  grep -q " SCHEMA - $REQUIRED_SCHEMA " <<<"$listing" || die "$name has no schema $REQUIRED_SCHEMA"

  local ssh_opts=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=20
    -o ServerAliveInterval=15 -o ServerAliveCountMax=4)
  # shellcheck disable=SC2029 # client-side expansion is intended
  remote() { ssh "${ssh_opts[@]}" "$SSH_USER@$DEST_HOST" "$1"; }

  rsync -t --chmod=F600 --timeout=300 -e "ssh ${ssh_opts[*]}" \
    "$dump" "$SSH_USER@$DEST_HOST:$DEST_DIR/" || die "copy of $name failed"
  local_sum="$(sha256sum <"$dump")" || die "cannot checksum $name"
  remote_sum="$(remote "sha256sum <'$DEST_DIR/$name'")" || die "cannot checksum the remote $name"
  [ "$local_sum" = "$remote_sum" ] || die "checksum mismatch for $name"

  mkdir -p "$(dirname "$STATE_FILE")"
  echo "$name ${local_sum%% *}" >"$STATE_FILE.tmp"
  # The dump's own time, so a re-shipped old dump never looks recent.
  touch -r "$dump" "$STATE_FILE.tmp"
  mv "$STATE_FILE.tmp" "$STATE_FILE"

  remote "cd '$DEST_DIR' && ls -1 | grep -E '^rtdb-[0-9]{8}T[0-9]{6}Z\\.dump\$' | sort -r | tail -n +$((KEEP + 1)) | while read -r old; do rm -- \"\$old\"; done" \
    || die "$name shipped, but pruning failed"
  echo "$(date -u +%FT%TZ) offsite-backup: shipped $name"
}

case "${1:-ship}" in
  ship) ship ;;
  check) check ;;
  *) echo "usage: $0 [ship|check]" >&2; exit 2 ;;
esac
