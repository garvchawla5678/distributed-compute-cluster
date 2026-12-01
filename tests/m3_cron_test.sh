#!/bin/bash
# Milestone 3, Section 12 (recurring / cron jobs) end-to-end tests.
# Works on macOS and Linux. Run from the repo root:   bash tests/m3_cron_test.sh
# Takes ~1 minute. Prints PASS/FAIL per check and a summary.

cd "$(dirname "$0")/.." || exit 1
ROOT=$(pwd)
B=$ROOT/build
T=$(mktemp -d /tmp/m3cron.XXXXXX)
P=$(( 20000 + RANDOM % 20000 ))
D=$(( P + 1 ))
PIDS=()
PASS=0; FAIL=0

cleanup() {
    exec 3>&- 4>&- 2>/dev/null
    for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done
    wait 2>/dev/null
}
trap cleanup EXIT

ok()   { echo "  PASS  $1"; PASS=$((PASS+1)); }
bad()  { echo "  FAIL  $1"; FAIL=$((FAIL+1)); }
check(){ if grep -qE -- "$3" "$2"; then ok "$1"; else bad "$1   (expected /$3/ in $(basename "$2"))"; fi; }
check_not(){ if grep -qE -- "$3" "$2"; then bad "$1   (found /$3/ in $(basename "$2"))"; else ok "$1"; fi; }
wait_for(){
    local i=0
    while ! grep -qE -- "$2" "$1" 2>/dev/null; do
        sleep 0.25; i=$((i+1)); [ $i -ge $(( $3 * 4 )) ] && return 1
    done
    return 0
}
count(){ grep -cE -- "$2" "$1" 2>/dev/null | tr -d ' '; }
send(){ echo "$1" >&3; }
send_b(){ echo "$1" >&4; }

echo "== Building =="
make >/dev/null 2>"$T/build.err" || { cat "$T/build.err"; exit 1; }
if grep -qi warning "$T/build.err"; then bad "build has warnings"; cat "$T/build.err"; else ok "build (no warnings)"; fi

cat > "$T/ticker.c" <<'EOF'
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
int main(int c, char **v){ int n = c > 1 ? atoi(v[1]) : 1000;
  for (int i = 0; i < n; i++) { printf("tick %d\n", i); fflush(stdout); usleep(300000); } return 0; }
EOF
cc -O0 "$T/ticker.c" -o "$T/ticker" 2>/dev/null || { echo "cc failed"; exit 1; }
chmod 755 "$T" "$T/ticker"
TK=$T/ticker
R="-cores 1 -ram 100 -time 60"

"$B/scheduler" $P FIFO -discovery-port $D > "$T/sched.log" 2>&1 &
PIDS+=($!)
wait_for "$T/sched.log" "Listening" 5 || { cat "$T/sched.log"; exit 1; }
"$B/worker" 127.0.0.1 $P -cores 4 -ram 2048 -discovery-port $D < /dev/null > "$T/w.log" 2>&1 &
PIDS+=($!)
wait_for "$T/w.log" "Registered" 20 || { cat "$T/w.log"; exit 1; }
mkfifo "$T/a.in" "$T/b.in"
"$B/client" 127.0.0.1 $P -user mdot -discovery-port $D < "$T/a.in" > "$T/a.out" 2>&1 &
PIDS+=($!)
exec 3>"$T/a.in"
"$B/client" 127.0.0.1 $P -user lordz -discovery-port $D < "$T/b.in" > "$T/b.out" 2>&1 &
PIDS+=($!)
exec 4>"$T/b.in"
sleep 8
O=$T/a.out

# Warm-up: run the program once so macOS's first-launch scan doesn't skew timings.
send "submit $TK 1 $R -prio 2"
wait_for $O "Job 1 COMPLETED" 15

# ---------------------------------------------------------------------
echo; echo "== 1. -every registers a template and injects the first copy at once =="
send "submit $TK 1 $R -prio 2 -every 3"
wait_for $O "Template ID assigned: 1" 5
check "ack says recurring (every 3s)"          $O "\[Client\] Recurring job registered \(every 3s\)\."
check "template ids start at 1 (own numbering)" $O "\[Client\] Template ID assigned: 1$"
wait_for $O "Cron 1 injected Job [0-9]+ \(run #1\)" 3
check "first copy injected immediately (run #1)" $O "\[Event\] Cron 1 injected Job [0-9]+ \(run #1\)\."

# ---------------------------------------------------------------------
echo; echo "== 2. One copy every <every> seconds =="
sleep 7.3                                     # runs at ~0, ~3, ~6 s (+ <=1 s tick jitter)
N=$(count $O "Cron 1 injected")
if [ "$N" -eq 3 ]; then ok "exactly 3 runs after ~7.3 s (every 3 s)"; else bad "expected 3 runs after ~7.3 s, got $N"; fi
check "run numbers count up (run #3)"           $O "Cron 1 injected Job [0-9]+ \(run #3\)"
check "copies actually run"                     $O "Job [0-9]+ COMPLETED successfully"
send "crons"; sleep 0.8
check "crons shows id, interval, runs, user, status, command" $O "^1 +3s +[0-9]+ +mdot +ACTIVE +ticker 1$"

# ---------------------------------------------------------------------
echo; echo "== 3. New copy even while the previous one is still running =="
send "submit $TK 25 $R -prio 2 -every 2"        # each copy runs ~7.5 s, new one every 2 s
wait_for $O "Template ID assigned: 2" 5
wait_for $O "Cron 2 injected Job [0-9]+ \(run #2\)" 6
J1=$(grep -oE "Cron 2 injected Job [0-9]+ \(run #1\)" $O | grep -oE "Job [0-9]+" | grep -oE "[0-9]+")
send "status $J1"; sleep 0.8
check "run #2 injected while run #1 still RUNNING" $O "Job $J1 \[RUNNING\]"

# ---------------------------------------------------------------------
echo; echo "== 4. cancel-cron stops future copies only =="
send "cancel-cron 2"
wait_for $O "Cron 2 cancelled" 5
check "cancel-cron confirmed"                   $O "Cron 2 cancelled after [0-9]+ runs?\. Copies already queued or running are left alone\."
N2=$(count $O "Cron 2 injected")
sleep 4.5
N2b=$(count $O "Cron 2 injected")
if [ "$N2" -eq "$N2b" ]; then ok "no new copies after cancel-cron ($N2 total)"; else bad "copies kept coming: $N2 -> $N2b"; fi
send "status $J1"; sleep 0.8
check "copy already running is left alone"     $O "Job $J1 \[(RUNNING|COMPLETED)\]"
check_not "...and was not cancelled"            $O "Job $J1 .*CANCELLED"
send "crons"; sleep 0.8
check "crons shows template 2 CANCELLED"        $O "^2 +2s +[0-9]+ +mdot +CANCELLED +ticker 25$"

# ---------------------------------------------------------------------
echo; echo "== 5. cancel-cron errors =="
send "cancel-cron 2";   sleep 0.6
check "already-cancelled id -> clear error"     $O "Cron template 2 is already cancelled\."
send "cancel-cron 99";  sleep 0.6
check "unknown id -> clear error"               $O "Cron template 99 does not exist\."
send "cancel-cron abc"; sleep 0.4
check "bad id -> usage (client side)"           $O "usage: cancel-cron <template_id>"

# ---------------------------------------------------------------------
echo; echo "== 6. Other flags apply to every copy; flag checks =="
send "submit $TK 1 $R -prio 1 -every 60 -group 7 -preemptible"
wait_for $O "Template ID assigned: 3" 5
wait_for $O "Cron 3 injected Job [0-9]+ \(run #1\)" 4
J3=$(grep -oE "Cron 3 injected Job [0-9]+" $O | head -1 | grep -oE "[0-9]+$")
send "status $J3"; sleep 0.8
check "copy carries -group"                     $O "Group: 7"
check "copy carries -preemptible"               $O "Preemptible: yes"
send "submit $TK 1 $R -prio 2 -every 5 -depends-on 1"; sleep 0.5
check "-every with -depends-on rejected"        $O "submit error: -every can't be combined with -depends-on\."
send "submit $TK 1 $R -prio 2 -every 0"; sleep 0.5
check "-every 0 rejected"                       $O "submit error: -every needs a positive number of seconds\."

# ---------------------------------------------------------------------
echo; echo "== 7. Events go to the owner only; crons lists everyone's =="
check_not "other user gets no cron events"      "$T/b.out" "Cron [0-9]+ injected"
send_b "crons"; sleep 0.8
check "other user can list the templates"       "$T/b.out" "^1 +3s +[0-9]+ +mdot +ACTIVE"
check "scheduler logs each injection"           "$T/sched.log" "Cron 1 injected Job [0-9]+ \(run #1, user mdot\)"

send "cancel-cron 1"; send "cancel-cron 3"; sleep 0.8
send "quit"; send_b "quit"; exec 3>&- 4>&-
echo
echo "=============================="
echo "  $PASS passed, $FAIL failed"
echo "=============================="
if [ $FAIL -ne 0 ]; then
    echo "Logs kept in $T  (sched.log, w.log, a.out, b.out)"
    trap - EXIT; cleanup; exit 1
fi
rm -rf "$T"
exit 0