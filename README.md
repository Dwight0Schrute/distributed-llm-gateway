<div align="center">

# ⚡ Distributed LLM Gateway & Semantic Router

**High-Throughput, OpenAI-Compatible Async AI Proxy with Atomic Redis Lua Rate Limiting, Multi-Provider Circuit Breaking, Two-Tier Redis/pgvector Semantic Caching & Async Kafka Telemetry**

<p>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/FastAPI-Async%20SSE-009688?style=for-the-badge&logo=fastapi&logoColor=white" alt="FastAPI" />
  <img src="https://img.shields.io/badge/Redis-Lua%20Token%20Bucket-DC382D?style=for-the-badge&logo=redis&logoColor=white" alt="Redis Lua" />
  <img src="https://img.shields.io/badge/PostgreSQL-pgvector%20HNSW-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL pgvector" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-KRaft%20Pipeline-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" alt="Apache Kafka" />
  <img src="https://img.shields.io/badge/AWS-Secrets%20Manager-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white" alt="AWS Secrets Manager" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker" />
</p>

<p>
  <img src="https://img.shields.io/badge/k6%20Throughput-547%2B%20RPS-7D64FF?style=flat-square&logo=k6&logoColor=white" alt="k6 Throughput" />
  <img src="https://img.shields.io/badge/p95%20Proxy%20Overhead-1.61%20ms-00C853?style=flat-square" alt="p95 Latency" />
  <img src="https://img.shields.io/badge/Error%20Rate-0.00%25-00C853?style=flat-square" alt="Error Rate" />
  <img src="https://img.shields.io/badge/API-OpenAI%20Compatible-412991?style=flat-square&logo=openai&logoColor=white" alt="OpenAI Compatible" />
</p>

[Architecture](#-system-architecture) •
[Core Engineering](#-core-engineering-pillars) •
[k6 Benchmarks](#-verified-k6-load-test-benchmarks) •
[Live API & Failover Demos](#-live-api--failover-demos) •
[Quickstart](#-quickstart) •
[Walkthrough](docs/ARCHITECTURE_WALKTHROUGH.md)

</div>

---

## 🎯 Why This Project Exists

Calling upstream LLM APIs (OpenAI, Anthropic, Bedrock) directly from microservices breaks down at production scale:

| Production Pain Point | How This Gateway Solves It |
| :--- | :--- |
| **Multi-worker rate-limit race conditions** | Single-round-trip **Atomic Redis Lua** dual token-bucket enforcing **RPM & TPM** (`EVALSHA`) |
| **Upstream `429` / `5xx` provider outages** | **Distributed Redis Circuit Breaker** (`CLOSED → OPEN → HALF_OPEN`) with `SET NX` probe lock & automatic multi-provider failover |
| **Repeated LLM spend on paraphrased prompts** | **Two-Tier Semantic Cache**: `O(1)` Redis L1 exact hash + PostgreSQL `pgvector` HNSW cosine search (L2) with automatic L2→L1 promotion |
| **Overpaying flagship models for simple prompts** | **Vector-based Semantic Router** (`model="auto"`) classifying intent across model tiers (`gpt-4o`, `claude-3-5-sonnet`, `gpt-4o-mini`) |
| **Slow DB logging on the hot API path** | Non-blocking `asyncio.Queue` → **Apache Kafka** → batched idempotent PostgreSQL consumer (`ON CONFLICT DO NOTHING`) |
| **Prompt injection & accidental secret leaks** | Sub-millisecond **Input Guardrail Middleware** blocking injection patterns, AWS keys, SSNs, and card numbers before upstream calls |

---

## 🏗 System Architecture

```mermaid
flowchart LR
    Client["Client / OpenAI SDK"] -->|"POST /v1/chat/completions (JSON / SSE)"| GW["FastAPI Proxy (4 Uvicorn Workers)"]
    SM["AWS Secrets Manager (boto3 / Floci)"] -.->|"Boot Secrets & API Keys"| GW

    subgraph Edge["1. Edge Protection (< 1 ms)"]
        GW --> GR["Input Guardrails (Injection / PII)"]
        GR --> RL["Redis Lua Token Bucket (Atomic RPM + TPM)"]
    end

    subgraph Brain["2. Semantic Routing & Two-Tier Cache"]
        RL --> EMB["128-dim L2 Vector Embedder"]
        EMB --> SR["Semantic Router (Intent -> Model Tier)"]
        SR --> L1[("L1: Redis Exact SHA-256 (<0.5ms)")]
        L1 -->|"L1 Miss"| L2[("L2: PostgreSQL pgvector HNSW")]
        L2 -.->|"L2 Hit -> Promote"| L1
    end

    subgraph Upstream["3. Resilient Multi-Provider Failover"]
        L2 -->|"Cache Miss"| CB["Distributed Redis Circuit Breaker"]
        CB -->|"Primary"| P1["OpenAI Provider"]
        CB -->|"Auto Failover (429/5xx)"| P2["Anthropic Provider"]
        CB -->|"Tertiary Fallback"| P3["Local Fallback Provider"]
    end

    subgraph Telemetry["4. Zero-Blocking Async Observability"]
        GW -.->|"put_nowait (<0.02ms)"| Q["asyncio.Queue -> aiokafka"]
        Q --> Kafka[["Apache Kafka (KRaft)"]]
        Kafka --> Worker["Telemetry Consumer Worker"]
        Worker -->|"Idempotent Batch Upsert"| PG[("PostgreSQL request_telemetry")]
    end
```

### Multi-Provider Circuit Breaker State Machine

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN : Failures >= Threshold in 60s Window (429 / 5xx / Timeout)
    OPEN --> HALF_OPEN : Cooldown Expired + Wins Redis SET NX Probe Lock
    OPEN --> OPEN : Concurrent Traffic Routed Directly to Fallback
    HALF_OPEN --> CLOSED : Single Probe Request Returns 200 OK
    HALF_OPEN --> OPEN : Probe Request Fails (Reset Cooldown)
```

---

## ⚙ Core Engineering Pillars

### 1. Atomic Redis Lua Dual Token-Bucket Rate Limiter (`app/lua/token_bucket.lua`)
- Enforces **both RPM (Requests/Min) and TPM (Tokens/Min)** atomically inside a single Redis Lua script registered via `EVALSHA`.
- Eliminates read-modify-write race conditions across multiple Uvicorn workers and horizontal pods.
- Uses **two-phase TPM accounting**: pre-deducts estimated prompt tokens before execution, then asynchronously reconciles actual completion tokens after JSON or SSE stream completion.
- Returns standard `X-RateLimit-Limit-Requests`, `X-RateLimit-Remaining-Requests`, `X-RateLimit-Limit-Tokens`, `X-RateLimit-Remaining-Tokens`, and `Retry-After` headers.

### 2. Two-Tier Semantic Cache (`app/services/semantic_cache.py`)
- **L1 (Redis):** `O(1)` SHA-256 hash lookup over normalized prompt + temperature (`~0.4 ms`).
- **L2 (PostgreSQL `pgvector`):** Cosine similarity search (`1 - (embedding <=> $1::vector) >= threshold`) accelerated by an **HNSW (`vector_cosine_ops`)** index.
- **L2 → L1 Promotion:** Paraphrased hits in `pgvector` are automatically promoted to Redis L1 while incrementing `hit_count` asynchronously off the read path.
- **Streaming Cache Replay:** Even `stream=True` requests that hit semantic cache replay as valid OpenAI `text/event-stream` chunks ending with `data: [DONE]`.

### 3. Distributed Circuit Breaker with Thundering-Herd Protection (`app/services/circuit_breaker.py`)
- Shared Redis state (`llmgw:cb:<provider>:*`) guarantees all gateway workers immediately know when an upstream provider degrades.
- When cooldown expires in `OPEN` state, an atomic `SET probe_lock "1" NX EX 10` lock ensures **only one single request** probes recovery in `HALF_OPEN` while remaining traffic keeps failing over cleanly.

### 4. Non-Blocking Kafka-to-PostgreSQL Telemetry (`worker/telemetry_consumer.py`)
- The proxy hot path enqueues telemetry events to an in-memory `asyncio.Queue` (`<0.02 ms`), drained by an `aiokafka` producer with `linger_ms=10` batching.
- A dedicated consumer worker reads batches of up to 250 records (`getmany`), performs bulk idempotent inserts (`INSERT ... ON CONFLICT (request_id) DO NOTHING`), and commits offsets manually **only after** PostgreSQL confirms persistence.

---

## 📊 Verified `k6` Load Test Benchmarks

Load-tested locally with `grafana/k6` ([tests/k6_load_test.js](tests/k6_load_test.js)) using `constant-arrival-rate` at **550 RPS** against 4 Uvicorn workers + live Redis Lua `EVALSHA` + `pgvector` HNSW + live Apache Kafka telemetry ingestion:

| Metric | Target SLA | Measured Result | Status |
| :--- | :--- | :--- | :---: |
| **Sustained Throughput** | `500+ RPS` | **`547.24 RPS`** (`11,007` requests / `20s`) | ✅ |
| **Median Latency (`p50`)** | — | **`0.80 ms`** (`796.75 µs`) | ✅ |
| **`p90` Latency** | — | **`1.30 ms`** | ✅ |
| **`p95` Proxy Overhead** | `< 25.00 ms` | **`1.61 ms`** | ✅ |
| **HTTP Failure Rate** | `< 1.00%` | **`0.00%`** (`0 / 11,007` failed) | ✅ |
| **Kafka → Postgres Delivery** | `100%` | **`100%`** (`0` dropped events) | ✅ |

<details>
<summary><strong>Click to view raw k6 terminal summary</strong></summary>

```text
  █ THRESHOLDS

    http_req_duration
    ✓ 'p(95)<25' p(95)=1.61ms

    http_req_failed
    ✓ 'rate<0.01' rate=0.00%

  █ TOTAL RESULTS

    HTTP
    http_req_duration..............: avg=952.35µs min=521.62µs med=796.75µs max=28.52ms p(90)=1.3ms p(95)=1.61ms
    http_req_failed................: 0.00%  0 out of 11007
    http_reqs......................: 11007  547.243459/s
```

</details>

---

## 🚀 Quickstart

### 1. Clone & Configure Environment
```bash
git clone https://github.com/Dwight0Schrute/distributed-llm-gateway.git
cd distributed-llm-gateway
cp .env.example .env
```

### 2. Seed Secrets (Optional Local AWS Secrets Manager / Floci) & Launch Stack
```bash
python3 scripts/seed_aws_secrets.py
docker compose --profile standalone up -d --build
```
> *Already running local Redis on port `6379`? Drop `--profile standalone` and run `docker compose up -d --build`.*

### 3. Verify All 9 Capabilities (End-to-End Test Suite)
```bash
python3 tests/test_gateway_e2e.py
```

### 4. Run the 550 RPS `k6` Load Test
```bash
docker run --rm \
  --network distributedllmgatewaysemanticrouter_default \
  -e GATEWAY_URL=http://gateway:8000 \
  -v "$(pwd)/tests:/tests:ro" \
  grafana/k6:latest run /tests/k6_load_test.js
```

### Service Endpoints
| Service | Local URL |
| :--- | :--- |
| **FastAPI Gateway + Swagger UI** | `http://localhost:8000/docs` |
| **Kafka Web UI (Topics & Consumer Lag)** | `http://localhost:8080` |
| **Mock Multi-Provider LLM + Chaos API** | `http://localhost:8001/health` |
| **PostgreSQL + `pgvector`** | `localhost:5433` |

---

## 🧪 Live API & Failover Demos

### Semantic Routing (`model: "auto"`)
```bash
curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "auto",
    "messages": [{"role": "user", "content": "Write python code to implement binary search"}]
  }'
```
> Response Headers: `X-Route-Category: coding` • `X-Routed-Model: gpt-4o` • `X-Cache-Status: MISS`

### OpenAI-Compatible SSE Streaming
```bash
curl -N -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o-mini",
    "stream": true,
    "messages": [{"role": "user", "content": "Explain Redis Lua atomicity"}]
  }'
```

### Simulate a `503` Provider Outage & Watch Automatic Fallback
```bash
# 1. Inject 503 outage on primary OpenAI provider
curl -X POST http://localhost:8001/chaos/openai \
  -H "Content-Type: application/json" \
  -d '{"fail_status": 503, "delay_ms": 5}'

# 2. Gateway automatically fails over to Anthropic & trips OpenAI circuit OPEN
curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer gw-live-vishal-dev-key" \
  -H "Content-Type: application/json" \
  -d '{"model": "gpt-4o", "bypass_cache": true, "messages": [{"role": "user", "content": "Verify failover"}]}'

# 3. Inspect circuit breaker states & live PostgreSQL telemetry rollup
curl -s http://localhost:8000/admin/circuits -H "Authorization: Bearer gw-admin-master-key-2026"
curl -s http://localhost:8000/admin/telemetry/summary -H "Authorization: Bearer gw-admin-master-key-2026"
```

---

## 📂 Repository Structure

```text
distributed-llm-gateway/
├── app/
│   ├── main.py                      # OpenAI-compatible proxy, SSE streaming & admin routes
│   ├── config.py                    # .env + AWS Secrets Manager credential loader
│   ├── database.py                  # Shared redis.asyncio & asyncpg connection pools
│   ├── schemas.py                   # OpenAI ChatCompletion Pydantic contracts
│   ├── lua/
│   │   └── token_bucket.lua         # Atomic Redis Lua script (RPM + TPM buckets)
│   └── services/
│       ├── circuit_breaker.py       # Distributed Redis circuit breaker + SET NX lock
│       ├── embeddings.py            # Fast 128-dim L2-normalized local & OpenAI embedder
│       ├── guardrails.py            # Prompt-injection & PII/credential leak blocker
│       ├── llm_client.py            # Persistent httpx pool (JSON + SSE stream replay)
│       ├── rate_limiter.py          # EVALSHA token-bucket wrapper + tiered limits
│       ├── semantic_cache.py        # Two-tier Redis L1 + PostgreSQL pgvector HNSW L2
│       ├── semantic_router.py       # Cosine-similarity intent classifier & cost model
│       └── telemetry_producer.py    # Non-blocking asyncio.Queue -> aiokafka producer
├── worker/
│   └── telemetry_consumer.py        # Batched idempotent Kafka-to-PostgreSQL consumer
├── mock_upstream/
│   └── server.py                    # Multi-provider simulator with /chaos/{provider} API
├── scripts/
│   └── seed_aws_secrets.py          # Seeds gateway credentials into AWS Secrets Manager
├── sql/
│   └── init.sql                     # pgvector extension, HNSW index & telemetry schema
├── tests/
│   ├── test_gateway_e2e.py          # 9-point end-to-end integration test suite
│   └── k6_load_test.js              # 550 RPS k6 load test (<25ms p95 threshold)
├── docs/
│   └── ARCHITECTURE_WALKTHROUGH.md  # Detailed file-by-file module walkthrough
├── Dockerfile
└── docker-compose.yml
```

---

## 📖 Detailed Documentation

For a deep-dive explanation of every file, database index, and request lifecycle stage, read **[docs/ARCHITECTURE_WALKTHROUGH.md](docs/ARCHITECTURE_WALKTHROUGH.md)**.
