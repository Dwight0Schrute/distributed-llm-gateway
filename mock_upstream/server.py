import asyncio
import json
import time
import uuid
from fastapi import FastAPI
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

app = FastAPI(title="Mock Multi-Provider Upstream LLM Server")

CHAOS_STATE = {
    "openai": {"fail_status": 0, "delay_ms": 15},
    "anthropic": {"fail_status": 0, "delay_ms": 20},
    "fallback": {"fail_status": 0, "delay_ms": 10}
}


class ChaosConfig(BaseModel):
    fail_status: int = 0
    delay_ms: int = 15


@app.get("/health")
async def health():
    return {"status": "ok", "chaos_state": CHAOS_STATE}


@app.post("/chaos/{provider}")
async def update_chaos(provider: str, config: ChaosConfig):
    if provider not in CHAOS_STATE:
        return JSONResponse(status_code=404, content={"error": "Unknown provider"})
    CHAOS_STATE[provider]["fail_status"] = config.fail_status
    CHAOS_STATE[provider]["delay_ms"] = config.delay_ms
    return {"provider": provider, "config": CHAOS_STATE[provider]}


async def handle_provider_completion(provider: str, payload: dict):
    state = CHAOS_STATE[provider]
    if state["delay_ms"] > 0:
        await asyncio.sleep(state["delay_ms"] / 1000.0)

    if state["fail_status"] >= 400:
        return JSONResponse(
            status_code=state["fail_status"],
            content={
                "error": {
                    "message": f"Simulated {state['fail_status']} failure on {provider}",
                    "provider": provider
                }
            }
        )

    model_name = payload.get("model", "gpt-4o-mini")
    messages = payload.get("messages", [])
    last_prompt = ""
    if messages:
        last_prompt = messages[-1].get("content", "")

    answer = (
        f"[{provider.upper()} | {model_name}] Processed prompt successfully: "
        f"{last_prompt[:140]}"
    )
    prompt_tokens = max(4, sum(len(m.get("content", "")) for m in messages) // 4)
    completion_tokens = max(6, len(answer) // 4)
    completion_id = f"up-{uuid.uuid4().hex[:16]}"
    created_ts = int(time.time())

    if payload.get("stream"):
        async def sse_stream():
            words = answer.split(" ")
            for word in words:
                chunk = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created_ts,
                    "model": model_name,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": word + " "},
                            "finish_reason": None
                        }
                    ]
                }
                yield f"data: {json.dumps(chunk)}\n\n"
                await asyncio.sleep(0.005)

            done_chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created_ts,
                "model": model_name,
                "choices": [
                    {
                        "index": 0,
                        "delta": {},
                        "finish_reason": "stop"
                    }
                ]
            }
            yield f"data: {json.dumps(done_chunk)}\n\n"
            yield "data: [DONE]\n\n"

        return StreamingResponse(sse_stream(), media_type="text/event-stream")

    return {
        "id": completion_id,
        "object": "chat.completion",
        "created": created_ts,
        "model": model_name,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": answer},
                "finish_reason": "stop"
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens
        }
    }


@app.post("/openai/v1/chat/completions")
async def openai_completions(payload: dict):
    return await handle_provider_completion("openai", payload)


@app.post("/anthropic/v1/chat/completions")
async def anthropic_completions(payload: dict):
    return await handle_provider_completion("anthropic", payload)


@app.post("/fallback/v1/chat/completions")
async def fallback_completions(payload: dict):
    return await handle_provider_completion("fallback", payload)
