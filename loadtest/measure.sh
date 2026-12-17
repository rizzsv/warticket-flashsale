#!/bin/sh
# One measured run (W5-05): fresh stack + seed, k6 war, and while it runs a goroutine dump at the opening burst, a
# 30 s CPU profile plus heap profiles, goroutine samples every 3 s, vmstat and (MEASURE_DASHBOARD=1) the admin stats;
# then verify and the server-side numbers. Everything lands in loadtest/results/<name>.* and results/profiles/.
#
#   sh loadtest/measure.sh <name>
#
# Needs python3. The stack stays up afterwards (make loadtest-down).
set -u
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
NAME=${1:?usage: $0 <name>}
RUN_DIR=${LOADTEST_RUN_DIR:-loadtest/.run}
RES=loadtest/results
T=loadtest/tools
mkdir -p "$RUN_DIR" "$RES/profiles"

if ! make loadtest-seed >"$RUN_DIR/$NAME.seed.log" 2>&1; then
	echo "seed failed:" >&2
	tail -20 "$RUN_DIR/$NAME.seed.log" >&2
	exit 1
fi
tail -2 "$RUN_DIR/$NAME.seed.log"

vmstat 1 >"$RES/$NAME.vmstat.txt" &
VM=$!
make loadtest-run RUN="$NAME" >"$RUN_DIR/$NAME.k6.log" 2>&1 &
K6=$!
# The scenario starts after k6 has initialised every VU; then the 5,000 joins arrive at once.
until grep -q "^running (" "$RUN_DIR/$NAME.k6.log" 2>/dev/null; do sleep 0.5; done
sleep 0.3
curl -fsS -o "$RES/profiles/$NAME-api-goroutine-burst.txt" "http://127.0.0.1:16060/debug/pprof/goroutine?debug=1"
sh loadtest/stack.sh profile "$NAME" 30 >"$RUN_DIR/$NAME.profile.log" 2>&1 &
PROF=$!
python3 $T/goroutines.py "$RES/$NAME.goroutines.jsonl" &
GS=$!
if [ -n "${MEASURE_DASHBOARD:-}" ]; then
	python3 $T/dashboard_watch.py "$RES/$NAME.dashboard.jsonl" 75 >"$RUN_DIR/$NAME.dashboard.log" 2>&1 &
fi
peak=0
while kill -0 $K6 2>/dev/null; do
	r=$(ps -o rss= -C k6 | sort -n | tail -1)
	[ -n "$r" ] && [ "$r" -gt "$peak" ] && peak=$r
	sleep 0.5
done
wait $PROF
kill $GS $VM 2>/dev/null
wait

grep -v "^running\|^war  *\[\|^ *$" "$RUN_DIR/$NAME.k6.log" | tail -9
echo "k6 peak RSS $peak KiB" | tee "$RES/$NAME.k6rss.txt"
make loadtest-verify RUN="$NAME" | tail -2
python3 $T/server_latency.py "$RUN_DIR/api.log" | tee "$RES/$NAME.server.txt"
python3 $T/timeline.py "$RUN_DIR/api.log" 18 >"$RES/$NAME.timeline.txt"
docker exec warticket-loadtest-postgres-1 psql -U warticket -d warticket_loadtest -Atc \
	"SELECT calls, round(mean_exec_time::numeric,3) AS mean_ms, round(total_exec_time::numeric,0) AS total_ms,
	        regexp_replace(left(query,110), '\s+', ' ', 'g')
	 FROM pg_stat_statements WHERE query NOT ILIKE '%pg_stat%' ORDER BY calls DESC LIMIT 15" >"$RES/$NAME.statements.txt"
grep GetEventByID "$RES/$NAME.statements.txt" | cut -d'|' -f1 | sed 's/^/GetEventByID calls: /'
[ -n "${MEASURE_DASHBOARD:-}" ] && cat "$RUN_DIR/$NAME.dashboard.log"
exit 0
