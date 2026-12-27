#!/bin/sh
# Runs only when the Postgres volume is empty (first start).
# One database and one owner per service; no user can connect to another's database.
set -eu

create_db() {
  psql -v ON_ERROR_STOP=1 -v name="$1" -v pass="$2" \
    --username "$POSTGRES_USER" --dbname postgres <<'SQL'
CREATE USER :"name" PASSWORD :'pass';
CREATE DATABASE :"name" OWNER :"name";
REVOKE CONNECT, TEMPORARY ON DATABASE :"name" FROM PUBLIC;
SQL
}

create_db reservation "$RESERVATION_DB_PASSWORD"
create_db orders "$ORDERS_DB_PASSWORD"
create_db payment "$PAYMENT_DB_PASSWORD"
