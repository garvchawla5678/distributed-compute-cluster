#!/bin/bash
# Milestone 3, Section 8 (job dependencies and groups) end-to-end tests.
# Works on macOS and Linux. Run from the repo root:   bash tests/m3_deps_test.sh
# Takes ~1 minute. Prints PASS/FAIL per check and a summary.

cd "$(dirname "$0")/.." || exit 1
ROOT=$(pwd)
B=$ROOT/build
T=$(mktemp -d /tmp/m3deps.XXXXXX)
P=$(( 20000 + RANDOM % 20000 ))
D=$(( P + 1 ))
PIDS=()
PASS=0; FAIL=0

cleanup() {
    exec 3>&- 2>/dev/null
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
# line number of the first line matching a pattern (0 if none)
line_of(){ grep -nE -- "$2" "$1" | head -1 | cut -d: -f1; }
in_order(){ # in_order "<desc>" <file> <patternA> <patternB>   (A appears before B)
    local a b; a=$(line_of "$2" "$3"); b=$(line_of "$2" "$4")
    if [ -n "$a" ] && [ -n "$b" ] && [ "$a" -lt "$b" ]; then ok "$1"; else bad "$1   (lines: '$a' vs '$b')"; fi
}
send(){ echo "$1" >&3; }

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
cat > "$T/segv.c" <<'EOF'
int main(void){ volatile int *p = 0; return *p; }
EOF
for f in ticker segv; do cc -O0 "$T/$f.c" -o "$T/$f" 2>/dev/null || { echo "cc $f failed"; exit 1; }; done
chmod 755 "$T" "$T/ticker" "$T/segv"
TK=$T/ticker; SG=$T/segv
R="-cores 1 -ram 100 -time 60 -prio 2"

"$B/scheduler" $P FIFO -discovery-port $D > "$T/sched.log" 2>&1 &
PIDS+=($!)
wait_for "$T/sched.log" "Listening" 5 || { cat "$T/sched.log"; exit 1; }
"$B/worker" 127.0.0.1 $P -cores 2 -ram 1024 -discovery-port $D < /dev/null > "$T/w.log" 2>&1 &
PIDS+=($!)
wait_for "$T/w.log" "Registered" 20 || { cat "$T/w.log"; exit 1; }
mkfifo "$T/c.in"
"$B/client" 127.0.0.1 $P -user mdot -discovery-port $D < "$T/c.in" > "$T/c.out" 2>&1 &
PIDS+=($!)
exec 3>"$T/c.in"
sleep 8
O=$T/c.out

# ---------------------------------------------------------------------
echo; echo "== 1. Simple chain: job 2 waits for job 1 =="
send "submit $TK 6 $R"                      # job 1 (~1.8 s)
wait_for $O "Job ID assigned: 1" 5
send "submit $TK 2 $R -depends-on 1"        # job 2
wait_for $O "Job ID assigned: 2" 5
check "ack says WAITING on Job 1"            $O "\[Client\] Job submitted \(WAITING on Job 1\)\."
send "status 2"; sleep 0.7
check "status shows WAITING"                 $O "Job 2 \[WAITING\]"
check "status lists what it waits on"        $O "Waiting on: Job 1 \((QUEUED|RUNNING)\)"
wait_for $O "Job 2 COMPLETED" 15
in_order "event order: 1 COMPLETED -> 2 WAITING->QUEUED" $O "Job 1 COMPLETED successfully" "Job 2 moved from WAITING to QUEUED \(dependency satisfied\)"
in_order "event order: 2 QUEUED -> 2 RUNNING"            $O "Job 2 moved from WAITING to QUEUED" "Job 2 RUNNING on Worker"
in_order "scheduler: 1 completed before 2 dispatched"     "$T/sched.log" "Job 1 RUNNING -> COMPLETED" "Job 2 WAITING -> QUEUED"

# ---------------------------------------------------------------------
echo; echo "== 2. Several deps + duplicates, already-completed dep =="
send "submit $TK 2 $R -depends-on 1,2,1"     # job 3: all deps already COMPLETED -> QUEUED at once
wait_for $O "Job ID assigned: 3" 5
L=$(grep -B1 "Job ID assigned: 3" $O | head -1)
if echo "$L" | grep -qE "^(client> )?\[Client\] Job submitted\.$"; then ok "deps already COMPLETED -> straight to QUEUED"; else bad "job 3 ack was: $L"; fi
wait_for $O "Job 3 COMPLETED" 10 && ok "job 3 ran" || bad "job 3 never completed"

# ---------------------------------------------------------------------
echo; echo "== 3. Failure cascades down a chain =="
send "submit $TK 5 $R"                       # job 4: holds the chain in WAITING for ~1.5 s
wait_for $O "Job ID assigned: 4" 5
send "submit $SG $R -depends-on 4"           # job 5 will fail (SIGSEGV)
wait_for $O "Job ID assigned: 5" 5
send "submit $TK 2 $R -depends-on 5"         # job 6 waits on 5
wait_for $O "Job ID assigned: 6" 5
send "submit $TK 2 $R -depends-on 6"         # job 7 waits on 6
wait_for $O "Job ID assigned: 7" 5
wait_for $O "Job 7 WAITING -> CANCELLED" 15
check "job 5 failed"                         $O "Job 5 FAILED"
check "job 6 cancelled because job 5 FAILED" $O "Job 6 WAITING -> CANCELLED \(dependency Job 5 FAILED\)"
check "job 7 cancelled because job 6 CANCELLED (cascade)" $O "Job 7 WAITING -> CANCELLED \(dependency Job 6 CANCELLED\)"
in_order "cascade order: 6 before 7"         $O "Job 6 WAITING -> CANCELLED" "Job 7 WAITING -> CANCELLED"
send "status 7"; sleep 0.7
check "status shows the reason"              $O "Reason: dependency Job 6 CANCELLED"
check_not "cancelled jobs never ran"         "$T/w.log" "Job (6|7) ASSIGNED"

# ---------------------------------------------------------------------
echo; echo "== 4. Explicit cancel cascades =="
send "submit $TK 40 $R"                      # job 8 long
wait_for $O "Job ID assigned: 8" 5
send "submit $TK 2 $R -depends-on 8"         # job 9
wait_for $O "Job ID assigned: 9" 5
send "submit $TK 2 $R -depends-on 9"         # job 10
wait_for $O "Job ID assigned: 10" 5
send "cancel 9"                              # cancel the WAITING middle job
wait_for $O "Job 10 WAITING -> CANCELLED" 5
check "cancelling a WAITING job works"       $O "Job 9 WAITING -> CANCELLED \(requested by mdot\)"
check "...and cascades to job 10"            $O "Job 10 WAITING -> CANCELLED \(dependency Job 9 CANCELLED\)"
send "status 8"; sleep 0.7
check "the job it depended on is untouched"  $O "Job 8 \[RUNNING\]"
send "cancel 8"; wait_for $O "Job 8 cancelled" 5

# ---------------------------------------------------------------------
echo; echo "== 5. Groups are resolved at submit time =="
send "submit $TK 5 $R -group 3"              # job 11
wait_for $O "Job ID assigned: 11" 5
send "submit $TK 5 $R -group 3"              # job 12
wait_for $O "Job ID assigned: 12" 5
send "submit $TK 2 $R -depends-on g3"        # job 13 waits on 11,12 only
wait_for $O "Job ID assigned: 13" 5
check "g3 expanded to jobs 11 and 12"        $O "WAITING on Jobs 11, 12\)"
send "submit $TK 80 $R -group 3"             # job 14 joins group 3 LATER (long)
wait_for $O "Job ID assigned: 14" 5
wait_for $O "Job 13 COMPLETED" 25
send "status 14"; sleep 0.7
check "job 13 ran while later group member 14 still unfinished" $O "Job 14 \[(RUNNING|QUEUED)\]"
send "status 11"; sleep 0.7
check "status shows group"                   $O "Group: 3"
send "cancel 14"; wait_for $O "Job 14 cancelled" 5

# ---------------------------------------------------------------------
echo; echo "== 6. Rejections (scheduler side) =="
send "submit $TK 1 $R -depends-on 999"; sleep 0.7
check "unknown job id rejected"              $O "Submit rejected: Job 999 does not exist\."
send "submit $TK 1 $R -depends-on 1,g77"; sleep 0.7
check "unknown group rejected"               $O "Submit rejected: Group 77 does not exist\."
send "submit $TK 1 $R -depends-on 5"; sleep 0.7     # job 5 FAILED already
check "dep already FAILED -> cancelled at submit" $O "CANCELLED immediately \(dependency Job 5 FAILED\)"

# ---------------------------------------------------------------------
echo; echo "== 7. Rejections (client side, nothing sent) =="
send "submit $TK 1 $R -depends-on 1,,2"; sleep 0.4
send "submit $TK 1 $R -depends-on abc";  sleep 0.4
send "submit $TK 1 $R -depends-on 0";    sleep 0.4
send "submit $TK 1 $R -depends-on";      sleep 0.4
N=$(grep -c "submit error: -depends-on needs a list" $O)
if [ "$N" -eq 4 ]; then ok "4 malformed -depends-on lists rejected by client"; else bad "only $N/4 malformed lists rejected"; fi
send "submit $TK 1 $R -group 0"; sleep 0.4
check "-group 0 rejected"                    $O "submit error: -group needs a positive integer"
check_not "no BAD_REQUEST reached the scheduler for those" "$T/sched.log" "rejected: Bad"

# ---------------------------------------------------------------------
echo; echo "== 8. -preemptible is accepted and stored =="
send "submit $TK 1 $R -preemptible"; sleep 0.7
JP=$(grep -oE "Job ID assigned: [0-9]+" $O | tail -1 | grep -oE "[0-9]+")
send "status $JP"; sleep 0.7
check "status shows Preemptible: yes"        $O "Preemptible: yes"

# ---------------------------------------------------------------------
echo; echo "== 9. Old behaviour still intact =="
send "submit $TK 1 $R"; sleep 0.7
check "plain submit still works"             $O "\[Client\] Job submitted\."
L=$(ps -axo pid,stat,command | grep -E "(\./|\[)(ticker|segv)( |\]|$)" | grep -v grep)
sleep 2
L=$(ps -axo pid,stat,command | grep -E "(\./|\[)(ticker|segv)( |\]|$)" | grep -v grep)
if [ -z "$L" ]; then ok "no leftover job processes"; else bad "leftover:"; echo "$L"; fi

send "quit"; exec 3>&-
echo
echo "=============================="
echo "  $PASS passed, $FAIL failed"
echo "=============================="
if [ $FAIL -ne 0 ]; then
    echo "Logs kept in $T  (sched.log, w.log, c.out)"
    trap - EXIT; cleanup; exit 1
fi
rm -rf "$T"
exit 0