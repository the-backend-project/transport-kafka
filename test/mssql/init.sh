#!/usr/bin/env bash

# Runs init.sql until it succeeds, as the server takes a while to start. init.sql can be run again after a run that
# failed half way.
initDatabase() {
  local attempts=0
  until /opt/mssql-tools/bin/sqlcmd -b -S mssql -U sa -P "$SA_PASSWORD" -i /init.sql; do
    local status=$?
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 120 ]; then
      echo "mssql init: server not ready after $attempts attempts" >&2
      exit 1
    fi
    echo "mssql init: server not yet ready (status $status)"
    sleep 1
  done
  echo "mssql database initialized"
  touch /tmp/initialized
}

initDatabase
