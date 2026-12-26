#!/bin/bash
# Daily MiGeL run, started by cron Mon-Fri 08:00 (crontab -l):
# snapshot of the MiGeL DB -> --migel --linkedin -> refetch of failed details.
# The review of the new matches, the docs and the commit are not part of it.
#
#   scripts/daily_migel.sh            run and publish to LinkedIn
#   scripts/daily_migel.sh --check    only test the prerequisites, change nothing
set -u
export PATH="/usr/local/bin:/usr/bin:/bin"
REPO="$(cd "$(dirname "$0")/.." && pwd)"
APP="$HOME/swissdamed2sqlite"
BIN="$REPO/target/release/swissdamed2sqlite"
DB="$APP/db/swissdamed_migel.db"
DAY="$(date +%Y-%m-%d)"
LOG="$APP/logs/daily_migel_$DAY.log"
SNAP="$APP/snapshots"

cd "$REPO" || exit 1
[ -x "$BIN" ] || { echo "missing binary: $BIN" >&2; exit 1; }
[ -s "$DB" ] || { echo "missing MiGeL DB: $DB" >&2; exit 1; }
mkdir -p "$APP/logs" "$SNAP"

# Never two runs at once: neither a second cron start nor a manual one.
exec 9>"$APP/daily_migel.lock"
flock -n 9 || { echo "another daily run holds the lock" >&2; exit 1; }
if pgrep -f 'release/swissdamed2sqlite --' >/dev/null; then
    echo "swissdamed2sqlite is already running" >&2; exit 1
fi
if [ "${1:-}" = "--check" ]; then echo "ok: $BIN, log $LOG"; exit 0; fi

exec >>"$LOG" 2>&1 </dev/null
# One LinkedIn post per day.
if grep -q '^\[linkedin\] Published:' "$LOG"; then echo "already published today"; exit 0; fi

echo "=== $(date '+%F %T') start"
cp "$DB" "$SNAP/migel_before_$DAY.db" || exit 1
find "$SNAP" -name 'migel_before_*.db' -mtime +14 -delete

for try in 1 2; do
    "$BIN" --migel --linkedin
    rc=$?
    echo "=== $(date '+%F %T') run $try finished, rc=$rc"
    [ $rc -eq 0 ] && break
    # Retry only if nothing went out yet.
    if [ "$try" = 2 ] || grep -q '^\[linkedin\] Published:' "$LOG"; then exit $rc; fi
    sleep 600
done

for heal in 1 2 3; do
    out="$("$BIN" --details-update --reuse-list 2>&1)"; rc=$?
    printf '%s\n' "$out"
    [ $rc -eq 0 ] && ! grep -q 'request error for' <<<"$out" && break
done
echo "=== $(date '+%F %T') done"
