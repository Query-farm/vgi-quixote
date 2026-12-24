#!/bin/sh
set -eu
log=$(mktemp)
"$1" --http 0 >"$log" 2>&1 &
pid=$!
cleanup() {
    kill -CONT "$pid" 2>/dev/null || true
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    rm -f "$log"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
n=0
while [ "$n" -lt 100 ]; do
    port=$(sed -n 's/^PORT:\([0-9][0-9]*\)$/\1/p' "$log")
    if [ -n "$port" ]; then
        VGI_TEST_HTTP_PID="$pid" "$2" "http://127.0.0.1:$port"
        exit
    fi
    kill -0 "$pid" 2>/dev/null || break
    n=$((n+1))
    sleep 0.1
done
cat "$log" >&2
exit 1
