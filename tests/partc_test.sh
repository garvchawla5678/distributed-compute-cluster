#!/bin/bash
# Part C (Milestone 2) end-to-end tests: cancel (5C), streaming logs (6), draining (9).
# Works on macOS and Linux. Run from the repo root:   bash tests/partc_test.sh
# Takes ~2 minutes. Prints PASS/FAIL per check and a summary at the end.

cd "$(dirname "$0")/.." || exit 1
ROOT=$(pwd)
B=$ROOT/build
T=$(mktemp -d /tmp/partc_test.XXXXXX)
P=$(( 20000 + RANDOM % 20000 ))      # scheduler TCP port
D=$(( P + 1 ))                       # discovery UDP port (unique, so other teams don't answer)
PIDS=()
PASS=0; FAIL=0

cleanup() {
    exec 3>&- 4>&- 5>&- 2>/dev/null
    for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done
    wait 2>/dev/null
}
trap cleanup EXIT

ok()   { echo "  PASS  $1"; PASS=$((PASS+1)); }
bad()  { echo "  FAIL  $1"; FAIL=$((FAIL+1)); }
check(){ # check "<description>" <file> "<grep -E pattern>"
    if grep -qE -- "$3" "$2"; then ok "$1"; else bad "$1   (expected /$3/ in $(basename "$2"))"; fi
}
check_not(){
    if grep -qE -- "$3" "$2"; then bad "$1   (found /$3/ in $(basename "$2"))"; else ok "$1"; fi
}
wait_for(){ # wait_for <file> "<pattern>" <seconds>
    local i=0
    while ! grep -qE -- "$2" "$1" 2>/dev/null; do
        sleep 0.25; i=$((i+1)); [ $i -ge $(( $3 * 4 )) ] && return 1
    done
    return 0
}
start_worker(){ # start_worker <log> <cores> [stdin-file]  -> sets WPID
    local in=${3:-/dev/null}
    "$B/worker" 127.0.0.1 $P -cores "$2" -ram 512 -discovery-port $D < "$in" > "$1" 2>&1 &
    WPID=$!; PIDS+=($WPID)
    wait_for "$1" "Registered" 20 || { echo "worker did not register"; cat "$1"; exit 1; }
}
start_client(){ # start_client <user> <fifo> <out>  -> sets CPID
    "$B/client" 127.0.0.1 $P -user "$1" -discovery-port $D < "$2" > "$3" 2>&1 &
    CPID=$!; PIDS+=($CPID)
}
# job processes run as ./ticker etc. inside /tmp/osn_job_<id>; zombies show as [ticker] <defunct>
leftover_jobs(){ ps -axo pid,stat,command | grep -E "(\./|\[)(ticker|big|segv|sleeper)( |\]|$)" | grep -v grep; }

echo "== Building =="
make >/dev/null 2>"$T/build.err" || { cat "$T/build.err"; exit 1; }
if grep -qi warning "$T/build.err"; then bad "build has warnings"; cat "$T/build.err"; else ok "build (no warnings)"; fi

# ---- tiny test jobs ----
cat > "$T/ticker.c" <<'EOF'
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
int main(int c, char **v){ int n = c > 1 ? atoi(v[1]) : 1000;
  for (int i = 0; i < n; i++) { printf("tick %d\n", i); fflush(stdout); usleep(300000); } return 0; }
EOF
cat > "$T/big.c" <<'EOF'
#include <stdio.h>
int main(void){ for (int i = 0; i < 5000; i++) printf("line %05d xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n", i); return 0; }
EOF
cat > "$T/segv.c" <<'EOF'
int main(void){ volatile int *p = 0; return *p; }
EOF
cat > "$T/sleeper.c" <<'EOF'
#include <unistd.h>
int main(void){ sleep(30); return 0; }
EOF
for f in ticker big segv sleeper; do cc -O0 "$T/$f.c" -o "$T/$f" 2>/dev/null || { echo "cc $f failed"; exit 1; }; done
chmod 755 "$T" "$T"/ticker "$T"/big "$T"/segv "$T"/sleeper

echo "== Starting scheduler on port $P (discovery $D) =="
"$B/scheduler" $P FIFO -discovery-port $D > "$T/sched.log" 2>&1 &
PIDS+=($!)
wait_for "$T/sched.log" "Listening" 5 || { cat "$T/sched.log"; exit 1; }

# =====================================================================
echo; echo "== TEST 1: cancel QUEUED + cancel RUNNING (while followed), resources freed =="
start_worker "$T/w1.log" 1; W1=$WPID
mkfifo "$T/a.in" "$T/b.in"
start_client mdot  "$T/a.in" "$T/a.out"; MDOT=$CPID; exec 3>"$T/a.in"
start_client lordz "$T/b.in" "$T/b.out"; exec 4>"$T/b.in"
sleep 8   # let both clients finish discovery + login

echo "submit $T/ticker -cores 1 -ram 100 -time 60 -prio 2" >&3
wait_for "$T/a.out" "Job 1 RUNNING" 10
echo "submit $T/ticker -cores 1 -ram 100 -time 60 -prio 2" >&3   # no free core -> stays QUEUED
wait_for "$T/a.out" "Job ID assigned: 2" 5
echo "cancel 2" >&3
wait_for "$T/a.out" "Job 2 cancelled" 5
check "queued job cancelled (event)"          "$T/a.out"   "Job 2 QUEUED -> CANCELLED \(requested by mdot\)"
check "scheduler log: removed from queue"     "$T/sched.log" "Job 2 QUEUED -> CANCELLED"

echo "logs 1 -f" >&3
# Wait for output instead of a fixed sleep: macOS security-scans a freshly
# built binary on its FIRST launch, which can delay job 1 by a second or more.
wait_for "$T/a.out" "tick 3" 10
check "logs -f streams live output"           "$T/a.out"   "tick 3"
echo "cancel 1" >&4                              # another user cancels it
wait_for "$T/a.out" "Job 1 finished" 8
sleep 1
check "running job cancel event to owner"     "$T/a.out"   "Job 1 RUNNING -> CANCELLED \(requested by lordz\)"
check "follow footer printed on cancel"       "$T/a.out"   "^-- Job 1 finished --"
check "requester got confirmation"            "$T/b.out"   "Job 1 cancelled"
check "worker SIGKILLed the job"             "$T/w1.log"  "Job 1 killed with SIGKILL \(cancel requested"
check "worker reaped + reported CANCELLED"    "$T/w1.log"  "Job 1 CANCELLED"
check "scheduler freed resources on confirm"  "$T/sched.log" "Job 1 kill confirmed by Worker"
echo "nodes" >&4; sleep 1
check "cores back in free pool (1/1)"         "$T/b.out"   "ALIVE +1/1 "
L=$(leftover_jobs); if [ -z "$L" ]; then ok "no leftover/zombie job processes"; else bad "leftover job processes:"; echo "$L"; fi

echo "cancel 1" >&3;  wait_for "$T/a.out" "already CANCELLED" 5
check "cancel of finished job -> error"       "$T/a.out"   "Job 1 is already CANCELLED"
echo "cancel 999" >&3; wait_for "$T/a.out" "Job 999 not found" 5
check "cancel of unknown job -> error"        "$T/a.out"   "Job 999 not found"
echo "cancel abc" >&3; sleep 0.5
check "cancel with bad id -> usage"           "$T/a.out"   "usage: cancel <job_id>"

# =====================================================================
echo; echo "== TEST 2: logs -f footer on normal finish, Ctrl+C stops following, 64 KB buffer =="
echo "submit $T/ticker 8 -cores 1 -ram 100 -time 60 -prio 2" >&3   # job 3
wait_for "$T/a.out" "Job 3 RUNNING" 10
echo "logs 3 -f" >&3
wait_for "$T/a.out" "Job 3 finished" 10
check "footer on normal completion"           "$T/a.out"   "^-- Job 3 finished --"
check "whole output streamed (tick 7)"        "$T/a.out"   "tick 7"

echo "submit $T/ticker -cores 1 -ram 100 -time 60 -prio 2" >&3     # job 4
wait_for "$T/a.out" "Job 4 RUNNING" 10
echo "logs 4 -f" >&3; sleep 1.5
kill -INT $MDOT                       # Ctrl+C in mdot's client
sleep 1
check "Ctrl+C stops following"                "$T/a.out"   "stopped following logs"
echo "status 4" >&3; sleep 1
check "client still alive after Ctrl+C"       "$T/a.out"   "Job 4 \[RUNNING\]"
echo "cancel 4" >&3; wait_for "$T/a.out" "Job 4 cancelled" 5

echo "submit $T/big -cores 1 -ram 100 -time 60 -prio 2" >&3        # job 5, ~300 KB output
wait_for "$T/a.out" "Job 5 COMPLETED" 15
sleep 0.5
MARK=$(wc -c < "$T/a.out")
echo "logs 5" >&3; sleep 2
tail -c +$((MARK+1)) "$T/a.out" | grep -E "^line [0-9]{5}" > "$T/big.lines"
BYTES=$(wc -c < "$T/big.lines" | tr -d ' ')
LAST=$(tail -1 "$T/big.lines" | cut -c1-10)
if [ "$BYTES" -gt 60000 ] && [ "$BYTES" -le 65536 ]; then ok "plain logs shows last ~64 KB ($BYTES bytes)"; else bad "plain logs size $BYTES bytes (want 60000..65536)"; fi
if [ "$LAST" = "line 04999" ]; then ok "plain logs ends with the job's last line"; else bad "last line was '$LAST'"; fi

echo "logs 999" >&3; sleep 0.5
check "logs of unknown job -> error"          "$T/a.out"   "Job 999 not found"

echo quit >&3; echo quit >&4; exec 3>&- 4>&-
kill $W1 2>/dev/null; sleep 1

# =====================================================================
echo; echo "== TEST 3: drain via 'drain' typed on stdin =="
mkfifo "$T/w2.in"
"$B/worker" 127.0.0.1 $P -cores 1 -ram 512 -discovery-port $D < "$T/w2.in" > "$T/w2.log" 2>&1 &
W2=$!; PIDS+=($W2)
exec 5>"$T/w2.in"
wait_for "$T/w2.log" "Registered" 20 || { cat "$T/w2.log"; exit 1; }
mkfifo "$T/c.in"; start_client legz "$T/c.in" "$T/c.out"; exec 3>"$T/c.in"; sleep 8

echo "submit $T/ticker 12 -cores 1 -ram 100 -time 60 -prio 2" >&3
wait_for "$T/c.out" "RUNNING on Worker" 10
echo "drain" >&5
wait_for "$T/sched.log" "-> DRAINING" 5
check "worker logs drain start"               "$T/w2.log"  "Draining initiated locally"
check "scheduler marks worker DRAINING"       "$T/sched.log" "ALIVE -> DRAINING"
echo "nodes" >&3; sleep 1
check "nodes shows DRAINING"                  "$T/c.out"   "DRAINING"
echo "submit $T/ticker 2 -cores 1 -ram 100 -time 60 -prio 2" >&3   # must NOT go to draining worker
sleep 2
JOBNEW=$(grep -oE "Job ID assigned: [0-9]+" "$T/c.out" | tail -1 | grep -oE "[0-9]+")
echo "status $JOBNEW" >&3; sleep 1
check "new job stays QUEUED (draining worker excluded)" "$T/c.out" "Job $JOBNEW \[QUEUED\]"
wait $W2; RC=$?
check "running job finished during drain"     "$T/c.out"   "COMPLETED successfully"
check "worker: drain complete message"        "$T/w2.log"  "Drain complete \(0 active jobs\)\. Exiting gracefully\."
if [ $RC -eq 0 ]; then ok "worker exit code 0"; else bad "worker exit code $RC"; fi
sleep 0.5
check "scheduler: graceful leave, no rescue"  "$T/sched.log" "drained and disconnected gracefully"
check_not "no job was rescued (no LOST)"      "$T/sched.log" "RUNNING -> LOST"
exec 5>&-

# =====================================================================
echo; echo "== TEST 4: Ctrl+C on the worker = drain, and the running job survives it =="
# Start the worker in its own process group and send SIGINT to the WHOLE group,
# exactly like pressing Ctrl+C in its terminal.
perl -e 'use POSIX qw(setsid); setsid(); exec @ARGV' \
    "$B/worker" 127.0.0.1 $P -cores 1 -ram 512 -discovery-port $D < /dev/null > "$T/w3.log" 2>&1 &
W3=$!; PIDS+=($W3)
wait_for "$T/w3.log" "Registered" 20 || { cat "$T/w3.log"; exit 1; }
# the job queued in TEST 3 runs here now
wait_for "$T/w3.log" "ASSIGNED" 10
echo "submit $T/ticker 15 -cores 1 -ram 100 -time 60 -prio 2" >&3
wait_for "$T/w3.log" "COMPLETED" 10      # first (queued) job done
wait_for "$T/w3.log" "ASSIGNED, forking" 10
sleep 1.5
kill -INT -- -$W3 2>/dev/null || kill -INT $W3
wait_for "$T/w3.log" "Drain complete" 15
check "Ctrl+C started a drain"                "$T/w3.log"  "Draining initiated by Ctrl\+C"
check_not "job was NOT killed by Ctrl+C"      "$T/w3.log"  "FAILED"
N=$(grep -c "COMPLETED. Exited with code 0" "$T/w3.log")
if [ "$N" -ge 2 ]; then ok "running job completed normally after Ctrl+C"; else bad "only $N job(s) completed on worker 3"; fi
sleep 0.5
if kill -0 $W3 2>/dev/null; then bad "worker still running after drain"; else ok "worker exited after drain"; fi
echo quit >&3; exec 3>&-

# =====================================================================
echo; echo "== TEST 5: Milestone 1 crash diagnosis still works =="
start_worker "$T/w4.log" 2; W4=$WPID
mkfifo "$T/d.in"; start_client kg "$T/d.in" "$T/d.out"; exec 3>"$T/d.in"; sleep 8
echo "submit $T/segv -cores 1 -ram 100 -time 5 -prio 1" >&3;   sleep 2
echo "submit $T/sleeper -cores 1 -ram 100 -time 2 -prio 1" >&3; sleep 4
echo "submit nosuchcmd_xyz -cores 1 -ram 100 -time 5 -prio 1" >&3; sleep 2
check "segfault diagnosed"                    "$T/d.out"   "SIGSEGV"
check "wall-clock timeout diagnosed"          "$T/d.out"   "Wall-clock timeout exceeded \(2s limit\)"
check "exit 127 diagnosed"                    "$T/d.out"   "command not found"
echo quit >&3; exec 3>&-
kill $W4 2>/dev/null; sleep 0.5
L=$(leftover_jobs); if [ -z "$L" ]; then ok "no leftover job processes at the end"; else bad "leftover:"; echo "$L"; fi

# =====================================================================
echo
echo "=============================="
echo "  $PASS passed, $FAIL failed"
echo "=============================="
if [ $FAIL -ne 0 ]; then
    echo "Logs kept in $T  (sched.log, w*.log, a.out, b.out, c.out, d.out)"
    trap - EXIT; cleanup; exit 1
fi
rm -rf "$T"
exit 0
