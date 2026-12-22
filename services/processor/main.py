import asyncio
import json
import logging
import os
import socket
import time
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
import redis.asyncio as redis

from detector import RollingWindow, detect

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("processor")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")
TOPIC_PROCESSED = os.getenv("KAFKA_TOPIC_PROCESSED", "sensor.processed")
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP", "processors")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
WINDOW_SIZE = int(os.getenv("WINDOW_SIZE", "60"))
Z_THRESHOLD = float(os.getenv("ANOMALY_Z_THRESHOLD", "3.0"))

INSTANCE_ID = f"{socket.gethostname()}-{os.getpid()}"


class Processor:
    def __init__(self) -> None:
        self.windows: dict[str, RollingWindow] = {}
        self.redis: redis.Redis | None = None
        self.consumer: AIOKafkaConsumer | None = None
        self.producer: AIOKafkaProducer | None = None
        self.processed_total = 0
        self.anomalies_total = 0
        self.errors_total = 0
        self.started_at = time.time()
        self.last_processed_ts: str | None = None

    def window_for(self, sensor_id: str) -> RollingWindow:
        w = self.windows.get(sensor_id)
        if w is None:
            w = RollingWindow(WINDOW_SIZE)
            self.windows[sensor_id] = w
        return w

    async def publish_state(self, event: dict, result: dict, stats: dict | None) -> None:
        assert self.redis is not None
        sensor_id = event["sensor_id"]
        now = datetime.now(timezone.utc).isoformat()
        payload = {
            "sensor_id": sensor_id,
            "type": event.get("type"),
            "value": event.get("value"),
            "unit": event.get("unit"),
            "ts": event.get("ts"),
            "processed_at": now,
            "processor_id": INSTANCE_ID,
            "stats": stats,
            "anomaly": result,
            "injected_anomaly": event.get("injected_anomaly"),
        }
        raw = json.dumps(payload, ensure_ascii=False)

        pipe = self.redis.pipeline()
        pipe.hset("sensors:latest", sensor_id, raw)
        pipe.zadd("sensors:seen", {sensor_id: time.time()})
        pipe.set("metrics:processor:last_ts", now)
        pipe.incr("metrics:processed_total")
        pipe.hincrby("metrics:processed_by_instance", INSTANCE_ID, 1)
        pipe.hincrby("metrics:processed_by_type", str(event.get("type", "unknown")), 1)
        # throughput counter bucket (per-second)
        bucket = str(int(time.time()))
        pipe.incr(f"metrics:throughput:{bucket}")
        pipe.expire(f"metrics:throughput:{bucket}", 120)
        pipe.sadd("processors:instances", INSTANCE_ID)
        pipe.set(f"processors:heartbeat:{INSTANCE_ID}", now, ex=30)

        if result.get("is_anomaly"):
            pipe.incr("metrics:anomalies_total")
            pipe.lpush("anomalies:recent", raw)
            pipe.ltrim("anomalies:recent", 0, 199)
            pipe.publish("anomalies:stream", raw)

        # also publish live updates for UI
        pipe.publish("sensor:updates", raw)
        await pipe.execute()

    async def handle_event(self, event: dict) -> dict:
        sensor_id = event.get("sensor_id")
        sensor_type = str(event.get("type", "unknown"))
        value = float(event.get("value"))
        if not sensor_id:
            raise ValueError("missing sensor_id")

        window = self.window_for(sensor_id)
        result = detect(value, sensor_type, window, Z_THRESHOLD).as_dict()
        # add value after evaluation so it doesn't mask the anomaly
        window.add(value)
        stats = window.stats()
        stats_dict = stats.as_dict() if stats else None

        await self.publish_state(event, result, stats_dict)

        enriched = {
            **event,
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "processor_id": INSTANCE_ID,
            "stats": stats_dict,
            "anomaly": result,
        }
        return enriched

    async def run(self) -> None:
        log.info(
            "processor starting id=%s bootstrap=%s topic=%s group=%s window=%s z=%s",
            INSTANCE_ID,
            BOOTSTRAP,
            TOPIC_RAW,
            GROUP_ID,
            WINDOW_SIZE,
            Z_THRESHOLD,
        )
        # connect redis
        self.redis = redis.from_url(REDIS_URL, decode_responses=True)
        await self._wait_for_redis()

        # connect kafka with retries
        self.consumer = AIOKafkaConsumer(
            TOPIC_RAW,
            bootstrap_servers=BOOTSTRAP,
            group_id=GROUP_ID,
            enable_auto_commit=True,
            auto_offset_reset="latest",
            value_deserializer=lambda v: v,
        )
        self.producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
        await self._wait_for_kafka()

        log.info("processor consuming")
        try:
            async for msg in self.consumer:
                try:
                    event = json.loads(msg.value.decode("utf-8"))
                    enriched = await self.handle_event(event)
                    await self.producer.send_and_wait(
                        TOPIC_PROCESSED,
                        json.dumps(enriched, ensure_ascii=False).encode("utf-8"),
                        key=str(event.get("sensor_id", "")).encode("utf-8"),
                    )
                    self.processed_total += 1
                    if enriched.get("anomaly", {}).get("is_anomaly"):
                        self.anomalies_total += 1
                    self.last_processed_ts = enriched["processed_at"]
                except Exception as e:
                    self.errors_total += 1
                    log.exception("failed to process message: %s", e)
        finally:
            await self.shutdown()

    async def _wait_for_redis(self) -> None:
        assert self.redis is not None
        delay = 1.0
        for attempt in range(60):
            try:
                await self.redis.ping()
                log.info("redis connected")
                return
            except Exception as e:
                log.warning("redis not ready (attempt %s): %s", attempt + 1, e)
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, 10.0)
        raise RuntimeError("Could not connect to Redis")

    async def _wait_for_kafka(self) -> None:
        assert self.consumer is not None
        assert self.producer is not None
        delay = 1.0
        for attempt in range(60):
            try:
                await self.producer.start()
                await self.consumer.start()
                log.info("kafka connected")
                return
            except Exception as e:
                log.warning("kafka not ready (attempt %s): %s", attempt + 1, e)
                try:
                    await self.producer.stop()
                except Exception:
                    pass
                try:
                    await self.consumer.stop()
                except Exception:
                    pass
                # re-create consumer after failed start
                self.consumer = AIOKafkaConsumer(
                    TOPIC_RAW,
                    bootstrap_servers=BOOTSTRAP,
                    group_id=GROUP_ID,
                    enable_auto_commit=True,
                    auto_offset_reset="latest",
                    value_deserializer=lambda v: v,
                )
                self.producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, 10.0)
        raise RuntimeError("Could not connect to Kafka")

    async def shutdown(self) -> None:
        log.info("processor shutting down")
        if self.consumer:
            try:
                await self.consumer.stop()
            except Exception:
                pass
        if self.producer:
            try:
                await self.producer.stop()
            except Exception:
                pass
        if self.redis:
            try:
                await self.redis.srem("processors:instances", INSTANCE_ID)
                await self.redis.delete(f"processors:heartbeat:{INSTANCE_ID}")
            except Exception:
                pass
            try:
                await self.redis.aclose()
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(Processor().run())
