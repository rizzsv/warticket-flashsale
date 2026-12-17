#!/bin/sh
# Load-test stack (W5-04): see loadtest/README.md.
#
#   loadtest/stack.sh up      start a fresh, empty stack: containers (loadtest/docker-compose.yml), migrations,
#                             then the API, worker and payment simulator as local processes
#   loadtest/stack.sh down    stop the processes this script started (by their PID files) and the containers
#   loadtest/stack.sh status  show what is running
#   loadtest/stack.sh k6      make sure the pinned k6 binary is in loadtest/.bin
#   loadtest/stack.sh profile <name> [seconds]
#                             CPU profile of the API and the worker over [seconds] (default 30), then a heap
#                             profile of each, into loadtest/results/profiles/<name>-*.pprof (pprof listens on
#                             loopback only: API 127.0.0.1:16060, worker 127.0.0.1:16061)
#
# Only resources of the "warticket-loadtest" Compose project and processes recorded in $RUN_DIR are touched.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
COMPOSE="docker compose -f loadtest/docker-compose.yml"
BIN=loadtest/.bin
RUN_DIR=${LOADTEST_RUN_DIR:-loadtest/.run}
# k6 v2.4.0, pinned by digest; the binary is copied out of the official image so nothing is installed globally.
K6_IMAGE=grafana/k6@sha256:d41bb79cd8de5a7ad619b53570e3712633e8bff0937010a5c6c57a4747e7a276

load_env() {
	set -a
	. loadtest/loadtest.env
	set +a
}

ensure_k6() {
	if [ -x "$BIN/k6" ] && "$BIN/k6" version 2>/dev/null | grep -q 'k6 v2.4.0'; then
		return
	fi
	mkdir -p "$BIN"
	docker pull -q "$K6_IMAGE" >/dev/null
	cid=$(docker create "$K6_IMAGE")
	docker cp "$cid:/usr/bin/k6" "$BIN/k6" >/dev/null
	docker rm "$cid" >/dev/null
	"$BIN/k6" version
}

stop_processes() {
	for name in api worker paysim; do
		pidfile="$RUN_DIR/$name.pid"
		[ -f "$pidfile" ] || continue
		pid=$(cat "$pidfile")
		if kill -0 "$pid" 2>/dev/null; then
			kill "$pid"
			i=0
			while kill -0 "$pid" 2>/dev/null && [ $i -lt 30 ]; do sleep 1; i=$((i + 1)); done
		fi
		rm -f "$pidfile"
	done
}

wait_http() {
	i=0
	until curl -fs -o /dev/null "$1"; do
		i=$((i + 1))
		if [ $i -gt 60 ]; then
			echo "timed out waiting for $1 (logs in $RUN_DIR)" >&2
			exit 1
		fi
		sleep 1
	done
}

start() {
	name=$1
	shift
	"$@" >"$RUN_DIR/$name.log" 2>&1 &
	echo $! >"$RUN_DIR/$name.pid"
}

case ${1:-} in
up)
	load_env
	stop_processes
	$COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
	$COMPOSE up -d --wait
	$COMPOSE exec -T postgres psql -q -U warticket -d warticket_loadtest -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
	mkdir -p "$BIN" "$RUN_DIR"
	go build -o "$BIN/api" ./cmd/api
	go build -o "$BIN/worker" ./cmd/worker
	go build -o "$BIN/paysim" ./cmd/paysim
	go build -o "$BIN/loadtest" ./cmd/loadtest
	"$BIN/loadtest" migrate
	start paysim "$BIN/paysim"
	start api env PPROF_ADDR=127.0.0.1:16060 "$BIN/api"
	start worker env PPROF_ADDR=127.0.0.1:16061 "$BIN/worker"
	wait_http "http://127.0.0.1:$HTTP_PORT/readyz"
	wait_http "http://127.0.0.1:$PAYSIM_PORT/healthz"
	echo "load-test stack is up: API http://127.0.0.1:$HTTP_PORT, logs in $RUN_DIR"
	;;
down)
	stop_processes
	$COMPOSE down -v --remove-orphans
	;;
status)
	for name in api worker paysim; do
		pidfile="$RUN_DIR/$name.pid"
		if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
			echo "$name running (pid $(cat "$pidfile"))"
		else
			echo "$name not running"
		fi
	done
	$COMPOSE ps
	;;
k6)
	ensure_k6
	;;
profile)
	name=${2:?usage: $0 profile <name> [seconds]}
	secs=${3:-30}
	out=loadtest/results/profiles
	mkdir -p "$out"
	curl -fsS -o "$out/$name-api-cpu.pprof" "http://127.0.0.1:16060/debug/pprof/profile?seconds=$secs" &
	api_cpu=$!
	curl -fsS -o "$out/$name-worker-cpu.pprof" "http://127.0.0.1:16061/debug/pprof/profile?seconds=$secs"
	wait $api_cpu
	curl -fsS -o "$out/$name-api-heap.pprof" "http://127.0.0.1:16060/debug/pprof/heap"
	curl -fsS -o "$out/$name-worker-heap.pprof" "http://127.0.0.1:16061/debug/pprof/heap"
	ls -l "$out/$name"-*
	;;
*)
	echo "usage: $0 up|down|status|k6|profile" >&2
	exit 2
	;;
esac
