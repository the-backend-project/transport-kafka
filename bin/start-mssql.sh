#!/bin/sh
# Starts SQL Server for the tests on port 11433, and sets it up with test/mssql/init.sql
set -e
cd "$(dirname "$0")/.."
. test/database.sh

# Support multiple architectures using the digest for the "manifest list".
# > docker buildx imagetools inspect mcr.microsoft.com/azure-sql-edge:1.0.7
image=mcr.microsoft.com/azure-sql-edge:1.0.7@sha256:1dcc88d2d9e555d0addb0636648d0da033206978d7c5c4da044c904a0f06f58b
# The init container reaches the server by its name on a network of their own. Podman has no --link.
network=transport-kafka-test-databases

check_unchanged
replace_existing mssql
pull "$image"
init=$(docker build -q test/mssql)
docker network inspect "$network" > /dev/null 2>&1 || docker network create "$network" > /dev/null

# The password of sa is random, and only used to set up the database. The tests log in as testadmin and testlogin (see
# test/mssql/init.sql), which can't change the server's settings or use its other rights, as sa could. The password
# must have characters of three of the classes uppercase, lowercase, digits and symbols, or the server doesn't start.
# The hex digits alone may all be digits (about once in 3.4 million), so the fixed prefix provides all three.
password="Aa0$(openssl rand -hex 16)"

docker run \
  --rm \
  --detach \
  --name=mssql \
  --network="$network" \
  --publish=11433:1433 \
  --env=ACCEPT_EULA=Y \
  --env=SA_PASSWORD="$password" \
  "$image" > /dev/null

# A server that isn't set up is removed again, as nobody has its password and starting it anew needs the name. Its log
# is shown first, as removing the container removes the log.
trap 'docker logs --tail 50 mssql >&2; docker rm -f mssql > /dev/null 2>&1' EXIT
trap 'exit 130' INT TERM

docker run \
  --pull=never \
  --rm \
  --network="$network" \
  --env=SA_PASSWORD="$password" \
  "$init"

trap - EXIT INT TERM
