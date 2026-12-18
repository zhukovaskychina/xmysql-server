#!/usr/bin/env bash
# Run from a checkout with Go and a Linux filesystem. Set the integration
# test password via XMYSQL_JDBC_PASSWORD. Logs and data stay in a new dir.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
: "${XMYSQL_JDBC_PASSWORD:?Set the local JDBC fixture password}"
port=${LOCKBENCH_PORT:-18467}
[[ "$port" =~ ^[1-9][0-9]{3,4}$ ]] && (( port<=65535 )) || exit 2
mkdir -p tmp
run=$(mktemp -d "$PWD/tmp/lockbench.XXXXXXXX")
echo "Results in $run"
go build -o "$run/client" ./cmd/lockbench
if [[ -n "${LOCKBENCH_SERVER:-}" ]]; then
    cp "$LOCKBENCH_SERVER" "$run/server"
else
    go build -o "$run/server" .
fi
sed -e "s/3309/$port/g" -e 's|server/net/data|data|g' \
    -e 's/^wait_timeout = 7s/wait_timeout = 120s/' -e 's/log_level = info/log_level = warn/' \
    conf/jdbc_local.ini > "$run/test.ini"
args=()
if [[ "${MILLION:-0}" = 1 ]]; then
    args=(-million -million-rows "${MILLION_ROWS:-1000000}" -workloads "${WORKLOADS:-read,mixed,locked,hot}")
    if [[ -n "${DURATION:-}" ]]; then args+=(-duration "$DURATION"); fi
    if [[ "${PREPARED:-0}" = 1 ]]; then args+=(-prepared); fi
    if [[ -n "${MILLION_BASE:-}" ]]; then
        cp -a "$MILLION_BASE" "$run/data"
    else
        XMYSQL_MILLION_FIXTURE="$run/data" go test ./server/innodb/engine -run '^TestBuildMillionFixture$' -v -count=1 -timeout=20m >"$run/fixture.log"
    fi
fi
cd "$run"
mkdir -p data tmp/jdbc_logs
password=$XMYSQL_JDBC_PASSWORD
unset XMYSQL_JDBC_PASSWORD
boot() {
    if [[ -n "${DURATION:-}" ]]; then
        # Avoid tens of GB of per-packet debug output during endurance runs.
        ./server -configPath="$run/test.ini" > >(LC_ALL=C grep -aE --line-buffered 'listen ends=|\[(ERRO|EROR|WARN|FATAL)\]|panic:|fatal error:' >"$1") 2>&1 &
    else
        ./server -configPath="$run/test.ini" >"$1" 2>&1 &
    fi
    pid=$!
    for i in {1..600}; do
        kill -0 "$pid" 2>/dev/null || break
        if grep -q "listen ends=127.0.0.1:$port" "$1"; then return; fi
        sleep 0.2
    done
    echo "Private instance failed to start, see $run/$1" >&2
    return 1
}
stop() {
    if [[ -n "${pid:-}" ]]; then
        kill -TERM "$pid" 2>/dev/null || true
        wait "$pid" || true
        pid=
    fi
}
trap stop EXIT
boot server.log
rc=0
XMYSQL_JDBC_PASSWORD="$password" ./client "${args[@]}" -clients "${CLIENTS:-1,8,16,32}" \
    -rows "${ROWS:-128}" -ops "${OPS:-192}" -port "$port" >results.jsonl 2>client.err || rc=$?
stop
if [[ -s expected.json ]]; then
    boot restart.log
    XMYSQL_JDBC_PASSWORD="$password" ./client "${args[@]}" -port "$port" -verify > restart.out 2>&1 || rc=1
    cat restart.out
fi
tail -3 results.jsonl
tail -4 client.err
exit "$rc"
