# Complete File-by-File Architecture & Code Walkthrough

This guide explains **how every file and module in this repository works** step-by-step in plain, practical engineering language.

---

## 1. How One Request Travels Through the System (End-to-End Flow)

When a client calls `POST http://localhost:8000/v1/chat/completions`:

1. **API Key Auth (`app/main.py`)**
   Checks `Authorization: Bearer <key>` against the valid client keys loaded from **AWS Secrets Manager** (Floci).
2. **Input Guardrails (`app/services/guardrails.py`)**
   Scans user messages in `<0.5ms` to block prompt-injection attacks (`"ignore all previous instructions..."`) and accidental leaks of AWS keys, SSNs, or 16-digit card numbers.
3. **Atomic Redis Lua Token-Bucket Rate Limiter (`app/lua/token_bucket.lua` + `app/services/rate_limiter.py`)**
   Runs one atomic Lua script inside Redis that refills and checks **both RPM (Requests Per Minute)** and **TPM (Tokens Per Minute)**. If either bucket is empty, returns `429 Too Many Requests` with `Retry-After`.
4. **Prompt Embedding (`app/services/embeddings.py`)**
   Converts the prompt into a normalized 128-dimension float vector in `<0.2ms` (or calls OpenAI `/v1/embeddings` if configured).
5. **Semantic Router (`app/services/semantic_router.py`)**
   If the user sent `"model": "auto"`, compares the prompt vector against category vectors (`coding`, `reasoning_analysis`, `summarization_extraction`, `general_fast`) and picks the best model + ordered fallback provider chain (for example: `gpt-4o` -> `["openai", "anthropic", "fallback"]`).
6. **Two-Tier Semantic Cache (`app/services/semantic_cache.py`)**
   - **Tier 1 (Redis L1):** Checks an exact SHA-256 hash of the prompt (`<0.5ms`).
   - **Tier 2 (PostgreSQL `pgvector` L2):** If L1 misses, runs a cosine-similarity search (`1 - (embedding <=> query_vector) >= 0.80`) using an **HNSW vector index**. If a paraphrased match is found, promotes it to Redis L1 and returns immediately — **100% bypassing upstream LLM calls**!
7. **Distributed Circuit Breaker + Upstream Call (`app/services/circuit_breaker.py` + `app/services/llm_client.py`)**
   - Checks Redis to see if the primary provider's circuit is `CLOSED` or `HALF_OPEN`.
   - Calls the upstream provider (supports both normal JSON and live **SSE token streaming**).
   - If the provider throws `429`, `5xx`, or times out, increments Redis failure count (tripping the circuit `OPEN` once threshold is reached) and **automatically falls back** to the next healthy provider in the chain.
8. **Async Kafka-to-PostgreSQL Telemetry (`app/services/telemetry_producer.py` -> `worker/telemetry_consumer.py`)**
   - Drops a telemetry JSON event into a non-blocking in-memory `asyncio.Queue` (`<0.02ms`), which `aiokafka` streams to the `llm.gateway.telemetry` Kafka topic.
   - `worker/telemetry_consumer.py` reads batches of up to 250 events from Kafka and bulk-inserts them idempotently (`ON CONFLICT (request_id) DO NOTHING`) into PostgreSQL `request_telemetry`.

---

## 2. File-by-File Code Explanation

### Infrastructure & Database Files

#### `docker-compose.yml` & `Dockerfile`
- **`Dockerfile`**: Uses `python:3.12-slim`, installs `requirements.txt`, and starts FastAPI with **4 Uvicorn worker processes**.
- **`docker-compose.yml`**: Runs 5 cooperating services while connecting cleanly to your already-running local **Redis (`localhost:6379`, DB `1`)** and **Floci AWS Secrets Manager (`localhost:4566`)**:
  1. `pgvector` (`pgvector/pgvector:pg16` on port `5433`)
  2. `kafka` (`apache/kafka:3.8.0` in single-node KRaft mode — no ZooKeeper required — on port `9092`)
  3. `mock-llm` (multi-provider OpenAI/Anthropic/Fallback simulator with chaos injection on port `8001`)
  4. `gateway` (our main FastAPI proxy on port `8000`)
  5. `telemetry-worker` (our Kafka-to-PostgreSQL background consumer)

#### `sql/init.sql`
Runs automatically when `pgvector` starts:
- `CREATE EXTENSION IF NOT EXISTS vector;` enables vector columns and cosine distance (`<=>`).
- Creates `semantic_cache` table with `embedding vector(128)` and an **HNSW cosine index** (`USING hnsw (embedding vector_cosine_ops)`) for sub-3ms nearest-neighbor search.
- Creates `request_telemetry` table storing latency, cache status, provider used, fallback flag, tokens, and estimated USD cost per request.

#### `scripts/seed_aws_secrets.py`
Pushes all sensitive values (`POSTGRES_PASSWORD`, `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `FALLBACK_API_KEY`, `GATEWAY_CLIENT_KEYS`, `GATEWAY_ADMIN_KEY`) into your local Floci **AWS Secrets Manager** under secret name `llm-gateway/credentials` so secrets never have to be committed to Git.

---

### Core Application Setup (`app/`)

#### `app/config.py`
- `fetch_aws_secrets()` connects to AWS Secrets Manager (`boto3` pointing to `http://localhost:4566` locally, or real AWS in cloud) and fetches `llm-gateway/credentials`.
- `Settings` merges non-sensitive settings from `.env` (ports, thresholds, topic names) with sensitive credentials from Secrets Manager (with `.env` fallback so local runs never break).

#### `app/schemas.py`
Simple Pydantic classes matching OpenAI's official `/v1/chat/completions` format:
- `ChatCompletionRequest` (`model`, `messages`, `temperature`, `max_tokens`, `stream`, `bypass_cache`)
- `ChatCompletionResponse` (`id`, `choices`, `usage`, `model`)

#### `app/database.py`
Manages shared connection pools created once at FastAPI startup (`lifespan`):
- `redis_client`: `redis.asyncio` pool with up to 250 connections pointing to Redis DB `1`.
- `pg_pool`: `asyncpg` binary PostgreSQL connection pool (`min_size=5, max_size=30`).

---

### Gateway Services (`app/lua/` & `app/services/`)

#### `app/lua/token_bucket.lua`
Runs inside Redis as one atomic step:
1. Reads current tokens and `last_refill` timestamp for both the **RPM hash** (`KEYS[1]`) and **TPM hash** (`KEYS[2]`).
2. Refills tokens proportionally based on `elapsed_seconds * (capacity / 60.0)`, capped at max capacity.
3. If `rpm_tokens < req_cost` OR `tpm_tokens < tok_cost`, calculates `retry_after` seconds and returns `{0, rpm_left, tpm_left, retry_after}` without deducting tokens.
4. Otherwise deducts both costs, resets a 120-second `EXPIRE` TTL so idle keys clean themselves up, and returns `{1, rpm_left, tpm_left, 0}`.

#### `app/services/rate_limiter.py`
- Registers `token_bucket.lua` with Redis (`EVALSHA`).
- `get_limits_for_key()` supports key tiers (`gw-free-*` -> 5 RPM, standard `gw-live-*` -> configured RPM/TPM, `gw-live-loadtest-*` -> high-throughput benchmark tier).
- `check_and_consume()` runs before calling any LLM and builds standard `X-RateLimit-*` and `Retry-After` HTTP headers.
- `deduct_completion_tokens()` runs asynchronously after completion to deduct generated output tokens from the TPM bucket (`req_cost = 0`).

#### `app/services/guardrails.py`
- `validate_messages_safety()` loops through input messages and checks against known prompt-injection phrases plus compiled regexes for AWS Access Keys (`AKIA...`), SSNs, and 16-digit card numbers.

#### `app/services/embeddings.py`
- `extract_clean_tokens()` lowercases text, removes punctuation and common stop-words (`the`, `is`, `how`, `explain`, etc.), and trims common suffixes (`-ing`, `-ed`, `-s`) so paraphrased sentences produce matching core words.
- `build_local_embedding()` hashes words, word-bigrams, and 4-char subwords using deterministic CRC32 signed feature hashing into a 128-float vector and L2-normalizes it (`norm = 1.0`).
- `get_embedding()` uses the fast `<0.2ms` local embedder by default, or calls OpenAI's `/embeddings` API (`dimensions=128`) if `EMBEDDING_PROVIDER=openai`.

#### `app/services/semantic_router.py`
- Precomputes embedding vectors for 4 intent categories on startup (`coding`, `reasoning_analysis`, `summarization_extraction`, `general_fast`).
- `select_route()`:
  - If the caller passed a specific model (like `"gpt-4o"`), returns that model and its provider fallback list.
  - If the caller passed `"auto"`, checks code markers (`def `, `SELECT `, triple backticks) and computes cosine similarity against category vectors to pick the optimal model (`gpt-4o`, `claude-3-5-sonnet`, or `gpt-4o-mini`) + fallback provider chain.
- `estimate_cost_usd()` calculates per-1K input/output token cost in USD for telemetry.

#### `app/services/semantic_cache.py`
- `lookup()`:
  1. Checks **Redis L1** (`GET llmgw:cache:l1:<model>:<sha256>`). If found -> returns `("HIT-L1-REDIS", payload)`.
  2. Otherwise queries **PostgreSQL `pgvector` L2** (`1 - (embedding <=> $1::vector) >= threshold` ordered by closest cosine distance `LIMIT 1`).
  3. On L2 match -> saves a copy into Redis L1 (`SETEX`) for future `<1ms` exact hits, increments `hit_count` in a non-blocking background task, and returns `("HIT-L2-PGVECTOR", payload)`.
- `store()`: Saves new upstream responses into both Redis L1 and PostgreSQL `semantic_cache` (`ON CONFLICT DO UPDATE`).

#### `app/services/circuit_breaker.py`
- `can_execute()`:
  - Returns `True` when `CLOSED`.
  - When `OPEN`, checks if `circuit_recovery_seconds` has elapsed. If not -> returns `False` immediately. If cooldown expired -> tries `SET probe_lock "1" NX EX 10` so **only one single worker request** enters `HALF_OPEN` to test recovery.
- `record_failure()`: Increments rolling failure count (`INCR` + `EXPIRE`). Trips state to `OPEN` once `failures >= threshold` (or immediately if a `HALF_OPEN` probe fails).
- `record_success()`: Resets `HALF_OPEN` / `OPEN` back to `CLOSED` and clears failure keys.

#### `app/services/llm_client.py`
- Holds a persistent `httpx.AsyncClient` connection pool (`max_connections=300`).
- `complete_json()` sends non-streaming requests and raises `UpstreamProviderError` on `429`, `5xx`, or network timeouts so `main.py` triggers fallback.
- `open_sse_stream()` opens a streaming HTTP connection for `stream=True`.
- `stream_cached_response_sse()` converts a cached JSON answer into OpenAI-compatible SSE `data: {...}\n\n` chunks + `data: [DONE]\n\n` when a streaming caller hits the semantic cache!

#### `app/services/telemetry_producer.py`
- `enqueue()` pushes telemetry events onto an in-memory `asyncio.Queue` with `put_nowait()` (`<0.02ms`, never blocks user responses).
- `_drain_loop()` runs in the background and streams events to Kafka topic `llm.gateway.telemetry` via `AIOKafkaProducer` (`linger_ms=10` batching).

#### `app/main.py`
The FastAPI entry point exposing:
- `GET /health` — Verifies Redis, Postgres/pgvector, and Kafka queue health.
- `GET /v1/models` — OpenAI-compatible model listing.
- `POST /v1/chat/completions` — Full proxy pipeline (auth -> guardrails -> Lua rate limit -> embedding & semantic router -> L1/L2 semantic cache -> circuit-breaker fallback loop -> JSON or SSE streaming response -> background cache write & Kafka telemetry).
- `GET /admin/circuits` & `POST /admin/circuits/{provider}/reset` — Inspect or reset provider circuit breakers.
- `GET /admin/telemetry/summary` — Live SQL rollup of total requests, L1/L2 cache hit rate, fallback count, average latency, tokens, and USD cost.

---

### Background Worker, Mock Server & Tests

#### `worker/telemetry_consumer.py`
Standalone async Python process running `AIOKafkaConsumer` (`enable_auto_commit=False`):
- Polls up to 250 Kafka messages per batch (`getmany(timeout_ms=500, max_records=250)`).
- Writes the entire batch in one `asyncpg.executemany()` call with `ON CONFLICT (request_id) DO NOTHING`.
- Commits Kafka offsets only after PostgreSQL confirms the write.

#### `mock_upstream/server.py`
Simulates `/openai/v1`, `/anthropic/v1`, and `/fallback/v1` chat completion endpoints (both JSON and SSE streaming) plus `POST /chaos/{provider}` to simulate live `429` or `503` outages on demand.

#### `tests/test_gateway_e2e.py` & `tests/k6_load_test.js`
- `test_gateway_e2e.py`: Runs 9 automated checks verifying health, semantic routing, L1 Redis cache, L2 `pgvector` paraphrased semantic cache, SSE streaming, guardrail blocking, 503 circuit-breaker fallback, 429 Lua rate limiting, and Kafka-to-PostgreSQL persistence.
- `k6_load_test.js`: Uses `k6` `constant-arrival-rate` at **550 RPS** with strict pass/fail thresholds (`p(95) < 25ms`, error rate `< 1%`).

---

## 3. Live Verification & Demo Commands

### A. Automatic Semantic Routing (`model: "auto"`)
```bash
curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Write python code to implement binary search"}]}'
```
Look at the response headers: `X-Route-Category: coding`, `X-Routed-Model: gpt-4o`, `X-Cache-Status: MISS`.

### B. L2 `pgvector` Paraphrased Semantic Cache Hit
First ask:
```bash
curl -s -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Explain how TCP three-way handshakes work in computer networking"}]}'
```
Now ask with **different wording**:
```bash
curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"How does the TCP three way handshake work in a computer network?"}]}'
```
Look at the response headers: `X-Cache-Status: HIT-L2-PGVECTOR`, `X-Provider-Used: semantic_cache`, `X-Gateway-Overhead-Ms: ~3.5`!

### C. Trigger a 503 Outage on OpenAI & Watch Automatic Circuit-Breaker Fallback
```bash
curl -X POST http://localhost:8001/chaos/openai \
  -H "Content-Type: application/json" \
  -d '{"fail_status":503,"delay_ms":5}'

curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o","bypass_cache":true,"messages":[{"role":"user","content":"Test automatic failover"}]}'
```
Look at the headers: `HTTP/1.1 200 OK`, `X-Provider-Used: anthropic`, `X-Fallback-Triggered: true`!

Recover OpenAI afterwards:
```bash
curl -X POST http://localhost:8001/chaos/openai -H "Content-Type: application/json" -d '{"fail_status":0,"delay_ms":15}'
curl -X POST http://localhost:8000/admin/circuits/openai/reset -H "Authorization: Bearer gw-admin-master-key-2026"
```

### D. Check Live Kafka-to-PostgreSQL Telemetry Summary
```bash
curl -s http://localhost:8000/admin/telemetry/summary \
  -H "Authorization: Bearer gw-admin-master-key-2026" | python3 -m json.tool
```
