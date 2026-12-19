import asyncio
import json
from aiokafka import AIOKafkaProducer
from app.config import settings


class AsyncTelemetryProducer:
    def __init__(self):
        self.queue = asyncio.Queue(maxsize=25000)
        self.producer = None
        self.worker_task = None
        self.running = False

    async def start(self):
        self.running = True
        self.producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            linger_ms=10,
            acks=1
        )
        try:
            await self.producer.start()
        except Exception:
            self.producer = None

        self.worker_task = asyncio.create_task(self._drain_loop())

    async def stop(self):
        self.running = False
        if self.worker_task is not None:
            self.worker_task.cancel()
            try:
                await self.worker_task
            except asyncio.CancelledError:
                pass

        if self.producer is not None:
            await self.producer.stop()

    def enqueue(self, event: dict):
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            pass

    async def _ensure_producer(self):
        if self.producer is not None:
            return True
        candidate = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            linger_ms=10,
            acks=1
        )
        try:
            await candidate.start()
            self.producer = candidate
            return True
        except Exception:
            return False

    async def _drain_loop(self):
        while self.running:
            event = await self.queue.get()
            ready = await self._ensure_producer()
            if ready:
                payload = json.dumps(event).encode("utf-8")
                key_bytes = event.get("client_key_prefix", "default").encode("utf-8")
                try:
                    await self.producer.send(
                        settings.kafka_telemetry_topic,
                        value=payload,
                        key=key_bytes
                    )
                except Exception:
                    pass
            self.queue.task_done()


telemetry_producer = AsyncTelemetryProducer()
