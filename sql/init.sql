CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS semantic_cache (
    id BIGSERIAL PRIMARY KEY,
    prompt_hash VARCHAR(64) NOT NULL,
    model_name VARCHAR(100) NOT NULL,
    prompt_text TEXT NOT NULL,
    response_json JSONB NOT NULL,
    embedding vector(128) NOT NULL,
    hit_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_semantic_cache_hash_model
ON semantic_cache (prompt_hash, model_name);

CREATE INDEX IF NOT EXISTS idx_semantic_cache_embedding_hnsw
ON semantic_cache USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS request_telemetry (
    request_id VARCHAR(64) PRIMARY KEY,
    client_key_prefix VARCHAR(24) NOT NULL,
    requested_model VARCHAR(100) NOT NULL,
    routed_model VARCHAR(100) NOT NULL,
    route_category VARCHAR(50) NOT NULL,
    provider_used VARCHAR(50) NOT NULL,
    fallback_triggered BOOLEAN NOT NULL DEFAULT FALSE,
    cache_status VARCHAR(32) NOT NULL,
    stream_mode BOOLEAN NOT NULL DEFAULT FALSE,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    estimated_cost_usd NUMERIC(12, 8) NOT NULL DEFAULT 0,
    latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
    status_code INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_telemetry_created_at
ON request_telemetry (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_cache_status
ON request_telemetry (cache_status);
