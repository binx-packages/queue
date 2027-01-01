#!/bin/sh
# Runs the package's tests against a real PostgreSQL in Docker, with
# coverage: ./test.sh [binx test arguments]
#
# PostgreSQL 17 by default; another version with PG_VERSION=15 ./test.sh,
# and every supported version, one after the other, with ./test.sh --all.
# The server listens on 127.0.0.1:25533.
set -eu
cd "$(dirname "$0")"

if [ "${1:-}" = "--all" ]; then
  shift
  for v in 14 15 16 17 18; do
    echo "== PostgreSQL $v"
    PG_VERSION=$v ./test.sh "$@"
  done
  exit 0
fi

version=${PG_VERSION:-17}
name=binx-queue-test
docker rm -fv "$name" >/dev/null 2>&1 || true
docker run -d --name "$name" -p 127.0.0.1:25533:5432 \
  -e POSTGRES_USER=jobs -e POSTGRES_PASSWORD=jobs -e POSTGRES_DB=jobs \
  "postgres:$version-alpine" >/dev/null
trap 'docker rm -fv "$name" >/dev/null 2>&1' EXIT
i=0
until docker exec "$name" pg_isready -q -h 127.0.0.1 -U jobs 2>/dev/null; do
  i=$((i + 1)); [ "$i" -gt 120 ] && { docker logs "$name"; exit 1; }
  sleep 0.5
done
binx test --coverage --min 100 --timeout 60 "$@"
[ "$#" -eq 0 ] || exit 0

# The example compiles with this version of the package.
(cd examples && binx check receipts.bx)
