import asyncio
import hashlib
import json
from app.config import settings
from app.services.embeddings import format_pgvector


class SemanticCacheService:
    async def _increment_hit_count(self, pg_pool, row_id: int):
        try:
            async with pg_pool.acquire() as conn:
                await conn.execute(
                    "UPDATE semantic_cache SET hit_count = hit_count + 1 WHERE id = $1",
                    row_id
                )
        except Exception:
            pass
    def build_prompt_text(self, messages: list) -> str:
        parts = []
        for msg in messages:
            role = msg.role.strip().lower()
            content = " ".join(msg.content.strip().split())
            parts.append(f"{role}:{content}")
        return "\n".join(parts)

    def build_hash(self, canonical_prompt: str, temperature: float) -> str:
        raw = f"{canonical_prompt}|temp={round(temperature, 2)}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _l1_key(self, model_name: str, prompt_hash: str) -> str:
        return f"llmgw:cache:l1:{model_name}:{prompt_hash}"

    async def lookup(
        self,
        redis_client,
        pg_pool,
        model_name: str,
        canonical_prompt: str,
        prompt_hash: str,
        embedding: list
    ) -> tuple:
        if not settings.semantic_cache_enabled:
            return "MISS", None

        l1_key = self._l1_key(model_name, prompt_hash)
        cached_raw = await redis_client.get(l1_key)
        if cached_raw is not None:
            return "HIT-L1-REDIS", json.loads(cached_raw)

        vector_str = format_pgvector(embedding)
        query = """
            SELECT id, response_json, 1 - (embedding <=> $1::vector) AS similarity
            FROM semantic_cache
            WHERE model_name = $2
              AND 1 - (embedding <=> $1::vector) >= $3
            ORDER BY embedding <=> $1::vector ASC
            LIMIT 1
        """

        async with pg_pool.acquire() as conn:
            row = await conn.fetchrow(
                query,
                vector_str,
                model_name,
                settings.semantic_similarity_threshold
            )
            if row is not None:
                response_data = row["response_json"]
                if isinstance(response_data, str):
                    response_dict = json.loads(response_data)
                else:
                    response_dict = dict(response_data)

                await redis_client.setex(
                    l1_key,
                    settings.cache_ttl_seconds,
                    json.dumps(response_dict)
                )
                asyncio.create_task(self._increment_hit_count(pg_pool, row["id"]))
                return "HIT-L2-PGVECTOR", response_dict

        return "MISS", None

    async def store(
        self,
        redis_client,
        pg_pool,
        model_name: str,
        canonical_prompt: str,
        prompt_hash: str,
        embedding: list,
        response_dict: dict
    ):
        if not settings.semantic_cache_enabled:
            return

        l1_key = self._l1_key(model_name, prompt_hash)
        serialized = json.dumps(response_dict)

        await redis_client.setex(l1_key, settings.cache_ttl_seconds, serialized)

        vector_str = format_pgvector(embedding)
        upsert_sql = """
            INSERT INTO semantic_cache (prompt_hash, model_name, prompt_text, response_json, embedding)
            VALUES ($1, $2, $3, $4::jsonb, $5::vector)
            ON CONFLICT (prompt_hash, model_name)
            DO UPDATE SET response_json = EXCLUDED.response_json,
                          embedding = EXCLUDED.embedding,
                          created_at = NOW()
        """
        async with pg_pool.acquire() as conn:
            await conn.execute(
                upsert_sql,
                prompt_hash,
                model_name,
                canonical_prompt,
                serialized,
                vector_str
            )


semantic_cache = SemanticCacheService()
