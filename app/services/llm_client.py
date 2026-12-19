import json
import time
import httpx
from app.config import settings


class UpstreamProviderError(Exception):
    def __init__(self, provider: str, status_code: int, detail: str):
        super().__init__(detail)
        self.provider = provider
        self.status_code = status_code
        self.detail = detail


class UpstreamLLMClient:
    def __init__(self):
        self.http_client = None

    def start(self):
        limits = httpx.Limits(max_connections=300, max_keepalive_connections=150)
        timeout = httpx.Timeout(connect=2.0, read=25.0, write=5.0, pool=3.0)
        self.http_client = httpx.AsyncClient(limits=limits, timeout=timeout)

    async def stop(self):
        if self.http_client is not None:
            await self.http_client.aclose()

    def get_provider_config(self, provider: str) -> tuple:
        if provider == "openai":
            return settings.openai_base_url, settings.openai_api_key
        if provider == "anthropic":
            return settings.anthropic_base_url, settings.anthropic_api_key
        return settings.fallback_base_url, settings.fallback_api_key

    async def complete_json(self, provider: str, model_name: str, messages: list, temperature: float, max_tokens: int) -> dict:
        base_url, api_key = self.get_provider_config(provider)
        url = f"{base_url}/chat/completions"
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json"
        }
        payload = {
            "model": model_name,
            "messages": [{"role": m.role, "content": m.content} for m in messages],
            "temperature": temperature,
            "max_tokens": max_tokens,
            "stream": False
        }

        try:
            response = await self.http_client.post(url, json=payload, headers=headers)
        except httpx.RequestError as exc:
            raise UpstreamProviderError(provider, 503, f"Network error calling {provider}: {exc}")

        if response.status_code == 429 or response.status_code >= 500:
            raise UpstreamProviderError(provider, response.status_code, response.text)

        if response.status_code >= 400:
            raise UpstreamProviderError(provider, response.status_code, response.text)

        return response.json()

    async def open_sse_stream(self, provider: str, model_name: str, messages: list, temperature: float, max_tokens: int):
        base_url, api_key = self.get_provider_config(provider)
        url = f"{base_url}/chat/completions"
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json"
        }
        payload = {
            "model": model_name,
            "messages": [{"role": m.role, "content": m.content} for m in messages],
            "temperature": temperature,
            "max_tokens": max_tokens,
            "stream": True
        }

        req = self.http_client.build_request("POST", url, json=payload, headers=headers)
        try:
            response = await self.http_client.send(req, stream=True)
        except httpx.RequestError as exc:
            raise UpstreamProviderError(provider, 503, f"Stream connection failed for {provider}: {exc}")

        if response.status_code == 429 or response.status_code >= 500:
            body_bytes = await response.aread()
            await response.aclose()
            raise UpstreamProviderError(
                provider,
                response.status_code,
                body_bytes.decode("utf-8", errors="ignore")
            )

        return response


async def stream_cached_response_sse(cached_response: dict, request_id: str):
    content = ""
    choices = cached_response.get("choices", [])
    if choices:
        content = choices[0].get("message", {}).get("content", "")

    model_name = cached_response.get("model", "gpt-4o-mini")
    created_ts = int(time.time())
    words = content.split(" ")

    chunk_size = 4
    for idx in range(0, len(words), chunk_size):
        piece = " ".join(words[idx:idx + chunk_size])
        if idx + chunk_size < len(words):
            piece += " "
        chunk_payload = {
            "id": request_id,
            "object": "chat.completion.chunk",
            "created": created_ts,
            "model": model_name,
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": piece},
                    "finish_reason": None
                }
            ]
        }
        yield f"data: {json.dumps(chunk_payload)}\n\n"

    final_chunk = {
        "id": request_id,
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
    yield f"data: {json.dumps(final_chunk)}\n\n"
    yield "data: [DONE]\n\n"


llm_client = UpstreamLLMClient()
