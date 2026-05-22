#!/bin/bash
set -e

# resumedb: pgvector 익스텐션 + 테이블 생성
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE EXTENSION IF NOT EXISTS vector;

    CREATE TABLE IF NOT EXISTS resume_chunks (
        id SERIAL PRIMARY KEY,
        content TEXT NOT NULL,
        embedding vector(1536)
    );
EOSQL

# airflowdb 생성 (없을 때만)
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
    SELECT 'CREATE DATABASE airflowdb'
    WHERE NOT EXISTS (
        SELECT FROM pg_database WHERE datname = 'airflowdb'
    )\gexec
EOSQL
