import asyncpg
import redis.asyncio as aioredis
from app.config import settings


class DatabaseManager:
    def __init__(self):
        self.redis_client = None
        self.pg_pool = None

    async def connect(self):
        self.redis_client = aioredis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            max_connections=250
        )
        await self.redis_client.ping()

        self.pg_pool = await asyncpg.create_pool(
            host=settings.postgres_host,
            port=settings.postgres_port,
            user=settings.postgres_user,
            password=settings.postgres_password,
            database=settings.postgres_db,
            min_size=5,
            max_size=30
        )

    async def disconnect(self):
        if self.redis_client is not None:
            await self.redis_client.aclose()
        if self.pg_pool is not None:
            await self.pg_pool.close()


db_manager = DatabaseManager()
