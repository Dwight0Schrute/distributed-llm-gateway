import asyncio
import json
import asyncpg
from aiokafka import AIOKafkaConsumer
from app.config import settings

INSERT_TELEMETRY_SQL = """
    INSERT INTO request_telemetry (
        request_id,
        client_key_prefix,
        requested_model,
        routed_model,
        route_category,
        provider_used,
        fallback_triggered,
        cache_status,
        stream_mode,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        estimated_cost_usd,
        latency_ms,
        status_code
    ) VALUES (
        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
    )
    ON CONFLICT (request_id) DO NOTHING
"""


def build_record_tuple(event: dict) -> tuple:
    return (
        event["request_id"],
        event["client_key_prefix"],
        event["requested_model"],
        event["routed_model"],
        event["route_category"],
        event["provider_used"],
        bool(event["fallback_triggered"]),
        event["cache_status"],
        bool(event["stream_mode"]),
        int(event["prompt_tokens"]),
        int(event["completion_tokens"]),
        int(event["total_tokens"]),
        float(event["estimated_cost_usd"]),
        float(event["latency_ms"]),
        int(event["status_code"])
    )


async def run_telemetry_worker():
    pg_pool = await asyncpg.create_pool(
        host=settings.postgres_host,
        port=settings.postgres_port,
        user=settings.postgres_user,
        password=settings.postgres_password,
        database=settings.postgres_db,
        min_size=2,
        max_size=10
    )

    consumer = None
    while consumer is None:
        try:
            candidate = AIOKafkaConsumer(
                settings.kafka_telemetry_topic,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                group_id=settings.kafka_consumer_group,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                max_poll_records=250
            )
            await candidate.start()
            consumer = candidate
        except Exception as exc:
            print(f"Waiting for Kafka broker: {exc}")
            await asyncio.sleep(3)

    print("Kafka telemetry consumer started and connected to PostgreSQL.")

    try:
        while True:
            records_map = await consumer.getmany(timeout_ms=500, max_records=250)
            if not records_map:
                continue

            rows_to_insert = []
            for topic_partition, messages in records_map.items():
                for msg in messages:
                    try:
                        event = json.loads(msg.value.decode("utf-8"))
                        rows_to_insert.append(build_record_tuple(event))
                    except Exception:
                        continue

            if rows_to_insert:
                async with pg_pool.acquire() as conn:
                    await conn.executemany(INSERT_TELEMETRY_SQL, rows_to_insert)

            await consumer.commit()
    finally:
        await consumer.stop()
        await pg_pool.close()


if __name__ == "__main__":
    asyncio.run(run_telemetry_worker())
