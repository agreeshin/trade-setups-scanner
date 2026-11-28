#!/bin/sh
set -eu

# Hex keeps the shared password safe in both SQL literals and DATABASE_URL.
case "${MARKET_DATA_DB_PASSWORD:-}" in
  ''|*[!0-9a-fA-F]*) printf '%s\n' 'MARKET_DATA_DB_PASSWORD must be hex' >&2; exit 1 ;;
esac
if [ "${#MARKET_DATA_DB_PASSWORD}" -lt 32 ]; then
  printf '%s\n' 'MARKET_DATA_DB_PASSWORD must contain at least 32 hex characters' >&2
  exit 1
fi

psql --username "$POSTGRES_USER" --dbname postgres --set ON_ERROR_STOP=1 <<'SQL'
\getenv runtime_password MARKET_DATA_DB_PASSWORD
CREATE ROLE market_runtime LOGIN PASSWORD :'runtime_password'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
CREATE DATABASE market_data OWNER market_runtime;
REVOKE ALL ON DATABASE market_data FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;
\connect market_data
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
