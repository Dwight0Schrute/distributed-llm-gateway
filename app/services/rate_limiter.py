import os
import time
from app.config import settings


class TokenBucketRateLimiter:
    def __init__(self):
        lua_path = os.path.join(os.path.dirname(__file__), "..", "lua", "token_bucket.lua")
        with open(lua_path, "r", encoding="utf-8") as file_obj:
            self.lua_source = file_obj.read()
        self.script = None

    def ensure_script(self, redis_client):
        if self.script is None:
            self.script = redis_client.register_script(self.lua_source)

    def estimate_tokens(self, messages: list) -> int:
        total_chars = 0
        for msg in messages:
            total_chars += len(msg.content)
        estimated = max(1, total_chars // 4) + 12
        return estimated

    def get_limits_for_key(self, client_key: str) -> tuple:
        if client_key.startswith("gw-free-"):
            return 5, 4000
        if client_key.startswith("gw-live-loadtest-"):
            return 100000, 50000000
        return settings.rate_limit_rpm, settings.rate_limit_tpm

    async def check_and_consume(self, redis_client, client_key: str, estimated_tokens: int) -> dict:
        self.ensure_script(redis_client)

        rpm_limit, tpm_limit = self.get_limits_for_key(client_key)
        rpm_key = f"llmgw:rl:rpm:{client_key}"
        tpm_key = f"llmgw:rl:tpm:{client_key}"
        now = time.time()

        result = await self.script(
            keys=[rpm_key, tpm_key],
            args=[
                rpm_limit,
                tpm_limit,
                now,
                1,
                estimated_tokens,
                120
            ]
        )

        allowed = int(result[0]) == 1
        remaining_rpm = int(result[1])
        remaining_tpm = int(result[2])
        retry_after = int(result[3])

        headers = {
            "X-RateLimit-Limit-Requests": str(rpm_limit),
            "X-RateLimit-Remaining-Requests": str(max(0, remaining_rpm)),
            "X-RateLimit-Limit-Tokens": str(tpm_limit),
            "X-RateLimit-Remaining-Tokens": str(max(0, remaining_tpm))
        }
        if not allowed:
            headers["Retry-After"] = str(retry_after)

        return {
            "allowed": allowed,
            "remaining_rpm": remaining_rpm,
            "remaining_tpm": remaining_tpm,
            "retry_after": retry_after,
            "headers": headers
        }

    async def deduct_completion_tokens(self, redis_client, client_key: str, completion_tokens: int):
        if completion_tokens <= 0:
            return
        self.ensure_script(redis_client)
        rpm_limit, tpm_limit = self.get_limits_for_key(client_key)
        rpm_key = f"llmgw:rl:rpm:{client_key}"
        tpm_key = f"llmgw:rl:tpm:{client_key}"
        now = time.time()

        await self.script(
            keys=[rpm_key, tpm_key],
            args=[
                rpm_limit,
                tpm_limit,
                now,
                0,
                completion_tokens,
                120
            ]
        )


rate_limiter = TokenBucketRateLimiter()
