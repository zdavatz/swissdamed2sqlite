#!/bin/bash
# Daily MiGeL run, started by cron Mon-Fri 08:00 (crontab -l):
# snapshot of the MiGeL DB -> --migel --linkedin -> refetch of failed details ->
# unattended review of the new matches by Claude Code (scripts/daily_review.md): rules, tests,
# verification, docs, commit and push. Its report: ~/swissdamed2sqlite/reviews/review_YYYY-MM-DD.md
#
#   scripts/daily_migel.sh            run and publish to LinkedIn
#   scripts/daily_migel.sh --check    only test the prerequisites, change nothing
#   scripts/daily_migel.sh --review   only the review of today's run (after a failed one)
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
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
if [ "${1:-}" = "--check" ]; then
    command -v claude cargo sqlite3 git || exit 1
    echo "ok: $BIN, log $LOG"; exit 0
fi

exec >>"$LOG" 2>&1 </dev/null
review() {
    local rev="$APP/reviews" diff="$APP/reviews/diff_$DAY.txt" report="$APP/reviews/review_$DAY.md"
    local list="$APP/reviews/list.json" after="$APP/reviews/after_run.db" rc
    mkdir -p "$rev"
    echo "=== $(date '+%F %T') review start"
    if [ -s "$report" ]; then echo "already reviewed today: $report"; return 0; fi
    # Never touch work in progress. README.md, png/ and pdf/ are written by the run itself.
    if [ -n "$(git status --porcelain -- src tests scripts CLAUDE.md Cargo.toml Cargo.lock)" ]; then
        echo "review skipped: uncommitted changes in the repo"
        echo "Review vom $DAY übersprungen: uncommittete Änderungen im Repo." >"$report"; return 1
    fi
    cp "$DB" "$after" && cp "$APP/cache/basic_udis.json" "$list" || return 1
    sqlite3 -readonly -cmd "ATTACH '$SNAP/migel_before_$DAY.db' AS o" -cmd "ATTACH '$APP/db/udi_details.db' AS d" \
        "$DB" <scripts/review_diff.sql >"$diff" || { echo "diff failed"; return 1; }
    timeout 3h claude -p "$(cat scripts/daily_review.md)

Today: $DAY
Diff file: $diff
Snapshot before the run: $SNAP/migel_before_$DAY.db
State after the morning run: $after
Current MiGeL DB: $DB
Details DB: $APP/db/udi_details.db
List copy for --file: $list
Run log: $LOG
Report file: $report" \
        --strict-mcp-config --permission-mode acceptEdits --add-dir "$APP" \
        --allowedTools "Bash(cargo build *)" "Bash(cargo test *)" "Bash(sqlite3 *)" "Bash(./target/release/swissdamed2sqlite *)" \
            "Bash(git status *)" "Bash(git diff *)" "Bash(git log *)" "Bash(git add *)" "Bash(git commit *)" "Bash(git push origin main)" \
        --disallowedTools "Bash(*--linkedin*)" "Bash(*--twitter*)" "Bash(*--mailto*)" "Bash(*--gmail*)" "Bash(*--gdrive*)" "Bash(*--deploy*)" \
            "Bash(git push *--force*)" "Bash(git push -f*)" "Bash(crontab *)" "Bash(curl *)" WebFetch WebSearch
    rc=$?
    rm -f "$list"
    [ -s "$report" ] || echo "Review vom $DAY ohne Bericht beendet (rc=$rc), siehe $LOG" >"$report"
    if [ -n "$(git status --porcelain -- src tests scripts CLAUDE.md)" ]; then
        echo "review left uncommitted changes"
        echo "Achtung: Das Review hat uncommittete Änderungen hinterlassen." >>"$report"
    fi
    echo "=== $(date '+%F %T') review finished, rc=$rc, report $report"
    return $rc
}

exec >>"$LOG" 2>&1 </dev/null
if [ "${1:-}" = "--review" ]; then review; exit $?; fi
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
review
echo "=== $(date '+%F %T') done"
