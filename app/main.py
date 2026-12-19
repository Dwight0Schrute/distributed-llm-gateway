import asyncio
import json
import time
import uuid
from contextlib import asynccontextmanager
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse

from app.config import settings
from app.database import db_manager
from app.schemas import ChatCompletionRequest
from app.services.circuit_breaker import circuit_breaker
from app.services.embeddings import get_embedding
from app.services.guardrails import validate_messages_safety
from app.services.llm_client import (
    UpstreamProviderError,
    llm_client,
    stream_cached_response_sse
)
from app.services.rate_limiter import rate_limiter
from app.services.semantic_cache import semantic_cache
from app.services.semantic_router import semantic_router
from app.services.telemetry_producer import telemetry_producer


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db_manager.connect()
    llm_client.start()
    await telemetry_producer.start()
    yield
    await telemetry_producer.stop()
    await llm_client.stop()
    await db_manager.disconnect()


app = FastAPI(
    title="Distributed LLM Gateway & Semantic Router",
    version="1.0.0",
    lifespan=lifespan
)


def extract_bearer_token(authorization: str) -> str:
    if not authorization:
        raise HTTPException(status_code=401, detail="Missing Authorization header")
    parts = authorization.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(status_code=401, detail="Invalid Authorization header format")
    return parts[1].strip()


def verify_client_key(authorization: str) -> str:
    token = extract_bearer_token(authorization)
    if token not in settings.gateway_client_keys:
        raise HTTPException(status_code=401, detail="Invalid gateway API key")
    return token


def verify_admin_key(authorization: str):
    token = extract_bearer_token(authorization)
    if token != settings.gateway_admin_key:
        raise HTTPException(status_code=403, detail="Invalid admin API key")


def emit_telemetry(
    request_id: str,
    client_key: str,
    requested_model: str,
    routed_model: str,
    route_category: str,
    provider_used: str,
    fallback_triggered: bool,
    cache_status: str,
    stream_mode: bool,
    prompt_tokens: int,
    completion_tokens: int,
    status_code: int,
    started_at: float
):
    latency_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
    total_tokens = prompt_tokens + completion_tokens
    cost_usd = 0.0
    if cache_status == "MISS" and status_code == 200:
        cost_usd = semantic_router.estimate_cost_usd(routed_model, prompt_tokens, completion_tokens)

    event = {
        "request_id": request_id,
        "client_key_prefix": client_key[:14],
        "requested_model": requested_model,
        "routed_model": routed_model,
        "route_category": route_category,
        "provider_used": provider_used,
        "fallback_triggered": fallback_triggered,
        "cache_status": cache_status,
        "stream_mode": stream_mode,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": total_tokens,
        "estimated_cost_usd": cost_usd,
        "latency_ms": latency_ms,
        "status_code": status_code
    }
    telemetry_producer.enqueue(event)


@app.get("/health")
async def health_check():
    redis_ok = False
    postgres_ok = False
    try:
        redis_ok = await db_manager.redis_client.ping()
    except Exception:
        redis_ok = False

    try:
        async with db_manager.pg_pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            postgres_ok = val == 1
    except Exception:
        postgres_ok = False

    status = "healthy" if (redis_ok and postgres_ok) else "degraded"
    return {
        "status": status,
        "redis": redis_ok,
        "postgres_pgvector": postgres_ok,
        "kafka_queue_size": telemetry_producer.queue.qsize()
    }


@app.get("/v1/models")
async def list_models(authorization: str = Header(default=None)):
    verify_client_key(authorization)
    models = ["auto", "gpt-4o", "gpt-4o-mini", "claude-3-5-sonnet", "llama-3-8b-fallback"]
    data = []
    created = 1730000000
    for name in models:
        data.append({
            "id": name,
            "object": "model",
            "created": created,
            "owned_by": "llm-gateway"
        })
    return {"object": "list", "data": data}


@app.post("/v1/chat/completions")
async def chat_completions(
    request_body: ChatCompletionRequest,
    authorization: str = Header(default=None)
):
    started_at = time.perf_counter()
    request_id = f"chatcmpl-{uuid.uuid4().hex[:20]}"
    client_key = verify_client_key(authorization)

    if settings.guardrails_enabled:
        is_safe, reason = validate_messages_safety(request_body.messages)
        if not is_safe:
            emit_telemetry(
                request_id=request_id,
                client_key=client_key,
                requested_model=request_body.model,
                routed_model="blocked",
                route_category="guardrail_blocked",
                provider_used="guardrails",
                fallback_triggered=False,
                cache_status="BYPASS",
                stream_mode=request_body.stream,
                prompt_tokens=0,
                completion_tokens=0,
                status_code=400,
                started_at=started_at
            )
            return JSONResponse(
                status_code=400,
                content={"error": {"message": reason, "type": "guardrail_violation"}}
            )

    estimated_prompt_tokens = rate_limiter.estimate_tokens(request_body.messages)
    rl_result = await rate_limiter.check_and_consume(
        db_manager.redis_client,
        client_key,
        estimated_prompt_tokens
    )
    if not rl_result["allowed"]:
        emit_telemetry(
            request_id=request_id,
            client_key=client_key,
            requested_model=request_body.model,
            routed_model="rate_limited",
            route_category="rate_limited",
            provider_used="none",
            fallback_triggered=False,
            cache_status="BYPASS",
            stream_mode=request_body.stream,
            prompt_tokens=0,
            completion_tokens=0,
            status_code=429,
            started_at=started_at
        )
        return JSONResponse(
            status_code=429,
            headers=rl_result["headers"],
            content={
                "error": {
                    "message": "Rate limit exceeded for RPM or TPM token bucket",
                    "type": "rate_limit_error",
                    "retry_after_seconds": rl_result["retry_after"]
                }
            }
        )

    canonical_prompt = semantic_cache.build_prompt_text(request_body.messages)
    prompt_hash = semantic_cache.build_hash(canonical_prompt, request_body.temperature)
    embedding = await get_embedding(canonical_prompt, llm_client.http_client)

    route = semantic_router.select_route(request_body.model, canonical_prompt, embedding)
    routed_model = route["routed_model"]
    route_category = route["category"]
    provider_chain = route["providers"]

    base_headers = dict(rl_result["headers"])
    base_headers["X-Request-ID"] = request_id
    base_headers["X-Routed-Model"] = routed_model
    base_headers["X-Route-Category"] = route_category

    if not request_body.bypass_cache:
        cache_status, cached_payload = await semantic_cache.lookup(
            db_manager.redis_client,
            db_manager.pg_pool,
            routed_model,
            canonical_prompt,
            prompt_hash,
            embedding
        )
        if cached_payload is not None:
            overhead_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
            base_headers["X-Cache-Status"] = cache_status
            base_headers["X-Provider-Used"] = "semantic_cache"
            base_headers["X-Fallback-Triggered"] = "false"
            base_headers["X-Gateway-Overhead-Ms"] = str(overhead_ms)

            usage = cached_payload.get("usage", {})
            emit_telemetry(
                request_id=request_id,
                client_key=client_key,
                requested_model=request_body.model,
                routed_model=routed_model,
                route_category=route_category,
                provider_used="semantic_cache",
                fallback_triggered=False,
                cache_status=cache_status,
                stream_mode=request_body.stream,
                prompt_tokens=int(usage.get("prompt_tokens", estimated_prompt_tokens)),
                completion_tokens=int(usage.get("completion_tokens", 0)),
                status_code=200,
                started_at=started_at
            )

            if request_body.stream:
                return StreamingResponse(
                    stream_cached_response_sse(cached_payload, request_id),
                    media_type="text/event-stream",
                    headers=base_headers
                )

            response_copy = dict(cached_payload)
            response_copy["id"] = request_id
            return JSONResponse(content=response_copy, headers=base_headers)

    fallback_triggered = False
    last_error_detail = "No healthy upstream provider available"

    for index, provider in enumerate(provider_chain):
        if index > 0:
            fallback_triggered = True

        can_run = await circuit_breaker.can_execute(db_manager.redis_client, provider)
        if not can_run:
            fallback_triggered = True
            last_error_detail = f"Circuit breaker OPEN for provider {provider}"
            continue

        if not request_body.stream:
            try:
                upstream_start = time.perf_counter()
                upstream_data = await llm_client.complete_json(
                    provider=provider,
                    model_name=routed_model,
                    messages=request_body.messages,
                    temperature=request_body.temperature,
                    max_tokens=request_body.max_tokens or 256
                )
                upstream_duration = time.perf_counter() - upstream_start
                await circuit_breaker.record_success(db_manager.redis_client, provider)

                total_elapsed = time.perf_counter() - started_at
                overhead_ms = round(max(0.1, (total_elapsed - upstream_duration) * 1000.0), 3)

                upstream_data["id"] = request_id
                upstream_data["model"] = routed_model
                usage = upstream_data.get("usage", {})
                prompt_toks = int(usage.get("prompt_tokens", estimated_prompt_tokens))
                comp_toks = int(usage.get("completion_tokens", 0))

                asyncio.create_task(
                    rate_limiter.deduct_completion_tokens(
                        db_manager.redis_client,
                        client_key,
                        comp_toks
                    )
                )
                if not request_body.bypass_cache:
                    asyncio.create_task(
                        semantic_cache.store(
                            db_manager.redis_client,
                            db_manager.pg_pool,
                            routed_model,
                            canonical_prompt,
                            prompt_hash,
                            embedding,
                            upstream_data
                        )
                    )

                emit_telemetry(
                    request_id=request_id,
                    client_key=client_key,
                    requested_model=request_body.model,
                    routed_model=routed_model,
                    route_category=route_category,
                    provider_used=provider,
                    fallback_triggered=fallback_triggered,
                    cache_status="MISS",
                    stream_mode=False,
                    prompt_tokens=prompt_toks,
                    completion_tokens=comp_toks,
                    status_code=200,
                    started_at=started_at
                )

                base_headers["X-Cache-Status"] = "MISS"
                base_headers["X-Provider-Used"] = provider
                base_headers["X-Fallback-Triggered"] = str(fallback_triggered).lower()
                base_headers["X-Gateway-Overhead-Ms"] = str(overhead_ms)
                return JSONResponse(content=upstream_data, headers=base_headers)

            except UpstreamProviderError as err:
                await circuit_breaker.record_failure(db_manager.redis_client, provider)
                fallback_triggered = True
                last_error_detail = f"{provider} failed ({err.status_code}): {err.detail}"
                continue

        else:
            try:
                upstream_resp = await llm_client.open_sse_stream(
                    provider=provider,
                    model_name=routed_model,
                    messages=request_body.messages,
                    temperature=request_body.temperature,
                    max_tokens=request_body.max_tokens or 256
                )
                await circuit_breaker.record_success(db_manager.redis_client, provider)

                overhead_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
                base_headers["X-Cache-Status"] = "MISS"
                base_headers["X-Provider-Used"] = provider
                base_headers["X-Fallback-Triggered"] = str(fallback_triggered).lower()
                base_headers["X-Gateway-Overhead-Ms"] = str(overhead_ms)

                async def sse_proxy_generator(resp, chosen_provider, did_fallback):
                    collected_pieces = []
                    try:
                        async for raw_line in resp.aiter_lines():
                            if not raw_line:
                                continue
                            if raw_line.startswith("data: "):
                                data_str = raw_line[6:].strip()
                                if data_str != "[DONE]":
                                    try:
                                        parsed = json.loads(data_str)
                                        choices = parsed.get("choices", [])
                                        if choices:
                                            delta_text = choices[0].get("delta", {}).get("content")
                                            if delta_text:
                                                collected_pieces.append(delta_text)
                                    except Exception:
                                        pass
                                yield f"{raw_line}\n\n"
                    finally:
                        await resp.aclose()
                        full_text = "".join(collected_pieces)
                        comp_toks = max(1, len(full_text) // 4)

                        asyncio.create_task(
                            rate_limiter.deduct_completion_tokens(
                                db_manager.redis_client,
                                client_key,
                                comp_toks
                            )
                        )

                        if full_text and not request_body.bypass_cache:
                            synthesized = {
                                "id": request_id,
                                "object": "chat.completion",
                                "created": int(time.time()),
                                "model": routed_model,
                                "choices": [
                                    {
                                        "index": 0,
                                        "message": {"role": "assistant", "content": full_text},
                                        "finish_reason": "stop"
                                    }
                                ],
                                "usage": {
                                    "prompt_tokens": estimated_prompt_tokens,
                                    "completion_tokens": comp_toks,
                                    "total_tokens": estimated_prompt_tokens + comp_toks
                                }
                            }
                            asyncio.create_task(
                                semantic_cache.store(
                                    db_manager.redis_client,
                                    db_manager.pg_pool,
                                    routed_model,
                                    canonical_prompt,
                                    prompt_hash,
                                    embedding,
                                    synthesized
                                )
                            )

                        emit_telemetry(
                            request_id=request_id,
                            client_key=client_key,
                            requested_model=request_body.model,
                            routed_model=routed_model,
                            route_category=route_category,
                            provider_used=chosen_provider,
                            fallback_triggered=did_fallback,
                            cache_status="MISS",
                            stream_mode=True,
                            prompt_tokens=estimated_prompt_tokens,
                            completion_tokens=comp_toks,
                            status_code=200,
                            started_at=started_at
                        )

                return StreamingResponse(
                    sse_proxy_generator(upstream_resp, provider, fallback_triggered),
                    media_type="text/event-stream",
                    headers=base_headers
                )

            except UpstreamProviderError as err:
                await circuit_breaker.record_failure(db_manager.redis_client, provider)
                fallback_triggered = True
                last_error_detail = f"{provider} stream failed ({err.status_code}): {err.detail}"
                continue

    emit_telemetry(
        request_id=request_id,
        client_key=client_key,
        requested_model=request_body.model,
        routed_model=routed_model,
        route_category=route_category,
        provider_used="all_failed",
        fallback_triggered=True,
        cache_status="MISS",
        stream_mode=request_body.stream,
        prompt_tokens=estimated_prompt_tokens,
        completion_tokens=0,
        status_code=502,
        started_at=started_at
    )
    return JSONResponse(
        status_code=502,
        headers=base_headers,
        content={
            "error": {
                "message": "All upstream LLM providers failed or have open circuits",
                "detail": last_error_detail,
                "type": "upstream_unavailable"
            }
        }
    )


@app.get("/admin/circuits")
async def get_circuit_states(authorization: str = Header(default=None)):
    verify_admin_key(authorization)
    providers = ["openai", "anthropic", "fallback"]
    states = await circuit_breaker.get_all_states(db_manager.redis_client, providers)
    return {"providers": states}


@app.post("/admin/circuits/{provider}/reset")
async def reset_circuit_state(provider: str, authorization: str = Header(default=None)):
    verify_admin_key(authorization)
    await circuit_breaker.reset_provider(db_manager.redis_client, provider)
    return {"status": "reset", "provider": provider}


@app.get("/admin/telemetry/summary")
async def get_telemetry_summary(authorization: str = Header(default=None)):
    verify_admin_key(authorization)
    summary_sql = """
        SELECT
            COUNT(*) AS total_requests,
            COUNT(*) FILTER (WHERE cache_status LIKE 'HIT%') AS cache_hits,
            COUNT(*) FILTER (WHERE cache_status = 'HIT-L1-REDIS') AS l1_redis_hits,
            COUNT(*) FILTER (WHERE cache_status = 'HIT-L2-PGVECTOR') AS l2_pgvector_hits,
            COUNT(*) FILTER (WHERE fallback_triggered = TRUE) AS fallback_requests,
            ROUND(AVG(latency_ms)::numeric, 2) AS avg_latency_ms,
            COALESCE(SUM(total_tokens), 0) AS total_tokens_processed,
            COALESCE(ROUND(SUM(estimated_cost_usd)::numeric, 6), 0) AS total_cost_usd
        FROM request_telemetry
    """
    async with db_manager.pg_pool.acquire() as conn:
        row = await conn.fetchrow(summary_sql)
        cache_rows = await conn.fetchval("SELECT COUNT(*) FROM semantic_cache")

    total = int(row["total_requests"] or 0)
    hits = int(row["cache_hits"] or 0)
    hit_ratio = round((hits / total) * 100.0, 2) if total > 0 else 0.0

    return {
        "total_requests_logged": total,
        "total_cache_hits": hits,
        "cache_hit_rate_percent": hit_ratio,
        "l1_redis_hits": int(row["l1_redis_hits"] or 0),
        "l2_pgvector_hits": int(row["l2_pgvector_hits"] or 0),
        "semantic_cache_stored_entries": int(cache_rows or 0),
        "fallback_requests": int(row["fallback_requests"] or 0),
        "avg_latency_ms": float(row["avg_latency_ms"] or 0.0),
        "total_tokens_processed": int(row["total_tokens_processed"] or 0),
        "total_estimated_cost_usd": float(row["total_cost_usd"] or 0.0)
    }
