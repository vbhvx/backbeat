#!/usr/bin/env bash
# Throwaway local Postgres 16 for development, tests, benchmarks and drills.
#   bash scripts/pg-local.sh start   -> prints the env vars to export (eval "$(bash scripts/pg-local.sh start)")
#   bash scripts/pg-local.sh stop
# Data and socket live in fresh mktemp dirs under /tmp (unix socket paths must stay under ~100 bytes);
# their locations are remembered in .pgdata/where (gitignored). No TCP listener.
set -euo pipefail
cd "$(dirname "$0")/.."
PORT="${PGPORT_LOCAL:-55501}"
BIN="${PG_BIN:-$(dirname "$(command -v pg_ctl || echo /opt/homebrew/bin/pg_ctl)")}"
mkdir -p .pgdata
case "${1:-}" in
  start)
    if [ -f .pgdata/where ]; then read -r DATA SOCK < .pgdata/where; else
      DATA="$(mktemp -d /tmp/bbd.XXXX)/data"; SOCK="$(mktemp -d /tmp/bbs.XXXX)"
      "$BIN/initdb" -D "$DATA" -U postgres -A trust --no-locale -E UTF8 >/dev/null
      echo "$DATA $SOCK" > .pgdata/where
    fi
    OPTS="-p $PORT -k $SOCK -c listen_addresses='' -c max_connections=200"
    "$BIN/pg_ctl" -D "$DATA" -l "$DATA/../server.log" -o "$OPTS" -w start >/dev/null
    for db in backbeat backbeat_test backbeat_bench backbeat_drill; do
      "$BIN/psql" -h "$SOCK" -p "$PORT" -U postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$db'" | grep -q 1 || "$BIN/psql" -h "$SOCK" -p "$PORT" -U postgres -qc "CREATE DATABASE $db"
    done
    for v in DATABASE_URL:backbeat TEST_DATABASE_URL:backbeat_test BENCH_DATABASE_URL:backbeat_bench DRILL_DATABASE_URL:backbeat_drill; do
      echo "export ${v%%:*}='postgres://postgres@/${v##*:}?host=$SOCK&port=$PORT'"
    done
    echo "export DRILL_PGDATA='$DATA'"
    echo "export DRILL_PG_OPTS=\"$OPTS\""
    ;;
  stop)
    read -r DATA SOCK < .pgdata/where
    "$BIN/pg_ctl" -D "$DATA" -m fast stop
    ;;
  *) echo "usage: $0 start|stop"; exit 1 ;;
esac
