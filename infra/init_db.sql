CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS error_memory (
    id SERIAL PRIMARY KEY,
    fingerprint VARCHAR(64) UNIQUE NOT NULL,
    error_category VARCHAR(100) NOT NULL,
    sanitized_summary TEXT NOT NULL,
    embedding VECTOR(384) NOT NULL,
    patch_code TEXT NOT NULL,
    pr_url TEXT,
    hit_count INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_error_memory_embedding
    ON error_memory
    USING hnsw (embedding vector_cosine_ops);

CREATE DATABASE iceberg_catalog;
