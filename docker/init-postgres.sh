#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE DATABASE metadata;
    CREATE DATABASE prefect;
    CREATE DATABASE polaris_meta;
EOSQL
