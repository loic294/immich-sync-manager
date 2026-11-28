#!/usr/bin/env bash
# Starts (or reuses) a throwaway PostgreSQL server for `cargo test` and prints its URL.
#
#   export ISM_TEST_DATABASE_URL="$(scripts/test-postgres.sh start)"
#   scripts/test-postgres.sh stop
#
# The cluster lives in .data/pg-test, listens on localhost only and runs without fsync: it is
# for tests, never for real data. Every test creates and drops its own database inside it.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
dir="${ISM_TEST_PG_DIR:-$root/.data/pg-test}"
port="${ISM_TEST_PG_PORT:-54329}"

bin() {
  for candidate in "${PG_BIN:-}" /opt/homebrew/opt/postgresql@16/bin /usr/lib/postgresql/*/bin /usr/local/bin; do
    if [ -n "$candidate" ] && [ -x "$candidate/$1" ]; then
      echo "$candidate/$1"
      return
    fi
  done
  command -v "$1"
}

case "${1:-start}" in
  start)
    if [ ! -d "$dir/base" ]; then
      mkdir -p "$dir"
      "$(bin initdb)" -D "$dir" -U ism --auth=trust --no-sync >/dev/null
    fi
    if ! "$(bin pg_isready)" -h 127.0.0.1 -p "$port" >/dev/null 2>&1; then
      "$(bin pg_ctl)" -D "$dir" -l "$dir/server.log" -w \
        -o "-p $port -c unix_socket_directories= -c listen_addresses=127.0.0.1 -c fsync=off -c synchronous_commit=off \
-c full_page_writes=off -c max_connections=600 -c shared_buffers=128MB" start >/dev/null
    fi
    echo "postgres://ism@127.0.0.1:$port/postgres"
    ;;
  stop)
    "$(bin pg_ctl)" -D "$dir" -m fast stop >/dev/null 2>&1 || true
    ;;
  *)
    echo "usage: $0 start|stop" >&2
    exit 2
    ;;
esac
