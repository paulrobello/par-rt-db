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
# The UTC time now plus a few minutes of clock tolerance. GNU date, then BSD.
future_limit() {
  local at=$(($(date +%s) + 300))
  date -u -d "@$at" +"$1" 2>/dev/null || date -u -r "$at" +"$1"
}
# Named or last written later than the clock allows.
is_future() {
  local name ref newer=1
  name="$(basename "$1")"
  [[ "$name" == rtdb-* && "$name" > "rtdb-$(future_limit %Y%m%dT%H%M%SZ).dump" ]] && return 0
  ref="$(mktemp)" || die "cannot create a temporary file"
  TZ=UTC0 touch -t "$(future_limit %Y%m%d%H%M.%S)" "$ref"
  [ "$1" -nt "$ref" ] && newer=0
  rm -f "$ref"
  return "$newer"
}

[ -r "$CONF" ] || die "cannot read config $CONF"
# shellcheck source=/dev/null
. "$CONF"
[[ "$MAX_AGE_MINUTES" =~ ^[1-9][0-9]*$ ]] || die "MAX_AGE_MINUTES must be a positive integer"
[[ "$KEEP" =~ ^[1-9][0-9]*$ ]] || die "KEEP must be a positive integer"

check() {
  [ -f "$STATE_FILE" ] || die "no dump has been shipped yet"
  ! is_future "$STATE_FILE" || die "last shipped dump's time is in the future: $(cat "$STATE_FILE")"
  is_recent "$STATE_FILE" || die "last shipped dump is too old: $(cat "$STATE_FILE")"
  echo "ok: $(cat "$STATE_FILE")"
}

ship() {
  : "${DEST_HOST:?set DEST_HOST in $CONF}" "${DEST_DIR:?set DEST_DIR in $CONF}"
  : "${SSH_KEY:?set SSH_KEY in $CONF}" "${REQUIRED_SCHEMA:?set REQUIRED_SCHEMA in $CONF}"
  # Both values reach a remote shell.
  [[ "$DEST_DIR" =~ ^/[A-Za-z0-9._/-]+$ ]] || die "DEST_DIR must be a plain absolute path"
  [[ "$SSH_KEY" =~ ^/[A-Za-z0-9._/-]+$ ]] || die "SSH_KEY must be a plain absolute path"

  # One run at a time: they share the state file and the prune list.
  mkdir -p "$(dirname "$STATE_FILE")"
  if command -v flock >/dev/null; then
    exec 9>"$STATE_FILE.lock"
    flock -n 9 || die "another run holds $STATE_FILE.lock"
  else
    echo "offsite-backup: flock not found, running without a lock" >&2
  fi

  local id="${DEPLOYMENT_ID:-}"
  [ -n "$id" ] || id="$(hostname | tr -c 'A-Za-z0-9._\n-' '-')"
  [[ "$id" =~ ^[A-Za-z0-9._-]+$ ]] || die "DEPLOYMENT_ID may hold only letters, digits, dot, underscore and dash"

  local dumps dump="" name i skipped="" listing local_sum remote_sum
  shopt -s nullglob
  dumps=("$BACKUP_DIR"/rtdb-[0-9]*T[0-9]*Z.dump)
  [ "${#dumps[@]}" -gt 0 ] || die "no dumps in $BACKUP_DIR"
  # A dump from the future would sort newest and look recent forever, so it is
  # passed over; the newest real one still ships.
  for ((i = ${#dumps[@]} - 1; i >= 0; i--)); do
    name="$(basename "${dumps[i]}")"
    [[ "$name" =~ ^rtdb-[0-9]{8}T[0-9]{6}Z\.dump$ ]] || die "unexpected dump name $name"
    if is_future "${dumps[i]}"; then
      skipped="$skipped $name"
    else
      dump="${dumps[i]}"
      break
    fi
  done
  [ -n "$dump" ] || die "every dump is future-dated:$skipped; check the clock and remove them"
  is_recent "$dump" || die "newest dump $name is too old; the server's backup task is not running"

  listing="$(docker exec "$CONTAINER" pg_restore --list "$CONTAINER_BACKUP_DIR/$name")" \
    || die "pg_restore cannot read $name"
  grep -q " SCHEMA - $REQUIRED_SCHEMA " <<<"$listing" || die "$name has no schema $REQUIRED_SCHEMA"

  # --list reads only the table of contents; this reads every data block.
  docker exec "$CONTAINER" pg_restore -f /dev/null "$CONTAINER_BACKUP_DIR/$name" \
    || die "pg_restore cannot read all of $name"

  local ssh_opts=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=20
    -o ServerAliveInterval=15 -o ServerAliveCountMax=4)
  # shellcheck disable=SC2029 # client-side expansion is intended
  remote() { ssh "${ssh_opts[@]}" "$SSH_USER@$DEST_HOST" "$1"; }

  # Dump names carry only a time, so two deployments in one directory would
  # overwrite and prune each other's. The first to arrive marks it.
  local marker=.par-rt-db-offsite-owner owner
  owner="$(remote "[ -d '$DEST_DIR' ] || mkdir '$DEST_DIR'
    cd '$DEST_DIR' || exit 1
    if [ ! -s $marker ]; then
      echo '$id' >$marker.\$\$ || exit 1
      ln $marker.\$\$ $marker 2>/dev/null || [ -s $marker ] || mv $marker.\$\$ $marker
      rm -f $marker.\$\$
    fi
    cat $marker")" || die "cannot read or create $DEST_DIR/$marker on $DEST_HOST"
  [ "$owner" = "$id" ] || die "$DEST_DIR belongs to deployment $owner, not $id: give each deployment its own DEST_DIR, or remove $DEST_DIR/$marker there if this one has taken it over"

  rsync -t --chmod=F600 --timeout=300 -e "ssh ${ssh_opts[*]}" \
    "$dump" "$SSH_USER@$DEST_HOST:$DEST_DIR/" || die "copy of $name failed"
  local_sum="$(sha256sum <"$dump")" || die "cannot checksum $name"
  remote_sum="$(remote "sha256sum <'$DEST_DIR/$name'")" || die "cannot checksum the remote $name"
  [ "$local_sum" = "$remote_sum" ] || die "checksum mismatch for $name"

  # No pipefail on the far side, so each step is checked, and every deletion is
  # attempted before a failure is reported.
  remote "cd '$DEST_DIR' || exit 1
    names=\$(ls -1) || exit 1
    status=0
    for old in \$(printf '%s\\n' \"\$names\" | grep -E '^rtdb-[0-9]{8}T[0-9]{6}Z\\.dump\$' | grep -vx '$name' | sort -r | tail -n +$KEEP); do
      rm -- \"\$old\" || status=1
    done
    exit \$status" || die "$name shipped, but pruning failed"

  # Recorded last, so `check` goes red when pruning keeps failing.
  mkdir -p "$(dirname "$STATE_FILE")"
  echo "$name ${local_sum%% *}" >"$STATE_FILE.tmp"
  # The dump's own time, so a re-shipped old dump never looks recent.
  touch -r "$dump" "$STATE_FILE.tmp"
  mv "$STATE_FILE.tmp" "$STATE_FILE"

  echo "$(date -u +%FT%TZ) offsite-backup: shipped $name"
  [ -z "$skipped" ] || die "shipped $name, but skipped future-dated:$skipped; check the clock and remove them"
}

case "${1:-ship}" in
  ship) ship ;;
  check) check ;;
  *) echo "usage: $0 [ship|check]" >&2; exit 2 ;;
esac
