import time
from app.config import settings


class DistributedCircuitBreaker:
    def _keys(self, provider: str) -> dict:
        base = f"llmgw:cb:{provider}"
        return {
            "state": f"{base}:state",
            "failures": f"{base}:failures",
            "opened_at": f"{base}:opened_at",
            "probe_lock": f"{base}:probe_lock"
        }

    async def can_execute(self, redis_client, provider: str) -> bool:
        keys = self._keys(provider)
        pipe = redis_client.pipeline()
        pipe.get(keys["state"])
        pipe.get(keys["opened_at"])
        state, opened_at_raw = await pipe.execute()

        if state is None or state == "CLOSED":
            return True

        if state == "OPEN":
            opened_at = float(opened_at_raw or 0.0)
            elapsed = time.time() - opened_at
            if elapsed < settings.circuit_recovery_seconds:
                return False

            acquired = await redis_client.set(keys["probe_lock"], "1", nx=True, ex=10)
            if acquired:
                await redis_client.set(keys["state"], "HALF_OPEN")
                return True
            return False

        if state == "HALF_OPEN":
            acquired = await redis_client.set(keys["probe_lock"], "1", nx=True, ex=10)
            if acquired:
                return True
            return False

        return True

    async def record_success(self, redis_client, provider: str):
        keys = self._keys(provider)
        state = await redis_client.get(keys["state"])
        if state in ("OPEN", "HALF_OPEN"):
            pipe = redis_client.pipeline()
            pipe.set(keys["state"], "CLOSED")
            pipe.delete(keys["failures"], keys["opened_at"], keys["probe_lock"])
            await pipe.execute()

    async def record_failure(self, redis_client, provider: str):
        keys = self._keys(provider)
        state = await redis_client.get(keys["state"])

        if state == "HALF_OPEN":
            pipe = redis_client.pipeline()
            pipe.set(keys["state"], "OPEN")
            pipe.set(keys["opened_at"], str(time.time()))
            pipe.delete(keys["probe_lock"])
            await pipe.execute()
            return

        failures = await redis_client.incr(keys["failures"])
        if failures == 1:
            await redis_client.expire(keys["failures"], settings.circuit_window_seconds)

        if failures >= settings.circuit_failure_threshold:
            pipe = redis_client.pipeline()
            pipe.set(keys["state"], "OPEN")
            pipe.set(keys["opened_at"], str(time.time()))
            pipe.delete(keys["probe_lock"])
            await pipe.execute()

    async def get_all_states(self, redis_client, providers: list) -> dict:
        report = {}
        for provider in providers:
            keys = self._keys(provider)
            pipe = redis_client.pipeline()
            pipe.get(keys["state"])
            pipe.get(keys["failures"])
            pipe.get(keys["opened_at"])
            state, failures, opened_at = await pipe.execute()
            report[provider] = {
                "state": state or "CLOSED",
                "recent_failures": int(failures or 0),
                "opened_at": float(opened_at) if opened_at else None
            }
        return report

    async def reset_provider(self, redis_client, provider: str):
        keys = self._keys(provider)
        await redis_client.delete(
            keys["state"],
            keys["failures"],
            keys["opened_at"],
            keys["probe_lock"]
        )


circuit_breaker = DistributedCircuitBreaker()
