import asyncio
import json
import logging
import math
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("generator")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")


class GeneratorConfig(BaseModel):
    sensors: int = Field(default=int(os.getenv("GENERATOR_SENSORS", "12")), ge=1, le=500)
    interval_ms: int = Field(default=int(os.getenv("GENERATOR_INTERVAL_MS", "500")), ge=10, le=60000)
    anomaly_rate: float = Field(default=float(os.getenv("GENERATOR_ANOMALY_RATE", "0.03")), ge=0.0, le=1.0)
    enabled: bool = True
    # runtime tuning
    noise_scale: float = Field(default=1.0, ge=0.0, le=20.0)
    drift_enabled: bool = False


class ConfigPatch(BaseModel):
    sensors: int | None = Field(default=None, ge=1, le=500)
    interval_ms: int | None = Field(default=None, ge=10, le=60000)
    anomaly_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    enabled: bool | None = None
    noise_scale: float | None = Field(default=None, ge=0.0, le=20.0)
    drift_enabled: bool | None = None


SENSOR_TYPES: list[dict] = [
    {"type": "temperature", "unit": "C", "base": 22.0, "noise": 0.6, "min": -40, "max": 120},
    {"type": "humidity", "unit": "%", "base": 45.0, "noise": 1.5, "min": 0, "max": 100},
    {"type": "pressure", "unit": "hPa", "base": 1013.0, "noise": 1.0, "min": 870, "max": 1085},
    {"type": "vibration", "unit": "mm_s", "base": 2.0, "noise": 0.2, "min": 0, "max": 50},
    {"type": "voltage", "unit": "V", "base": 230.0, "noise": 2.0, "min": 180, "max": 260},
]


class GeneratorState:
    def __init__(self) -> None:
        self.config = GeneratorConfig()
        self.lock = asyncio.Lock()
        self.producer: AIOKafkaProducer | None = None
        self.sent_total = 0
        self.anomalies_injected = 0
        self.started_at = time.time()
        self.last_error: str | None = None
        self._task: asyncio.Task | None = None
        self._drift_phase: dict[str, float] = {}

    def sensor_def(self, sensor_index: int) -> dict:
        spec = SENSOR_TYPES[sensor_index % len(SENSOR_TYPES)]
        return {**spec, "sensor_id": f"{spec['type']}-{sensor_index:03d}"}

    def generate_value(self, sensor_index: int) -> tuple[float, str | None]:
        spec = self.sensor_def(sensor_index)
        sid = spec["sensor_id"]
        base = spec["base"]
        noise = spec["noise"] * self.config.noise_scale

        # gentle periodic signal + noise
        t = time.time()
        periodic = math.sin(t / 20.0 + sensor_index) * noise * 1.5
        value = base + random.gauss(0, noise) + periodic

        # optional slow drift per sensor
        if self.config.drift_enabled:
            phase = self._drift_phase.get(sid, random.uniform(0, math.pi * 2))
            self._drift_phase[sid] = phase
            value += math.sin(t / 120.0 + phase) * noise * 8

        anomaly_kind: str | None = None
        if random.random() < self.config.anomaly_rate:
            kind = random.choice(["spike", "drop", "out_of_range"])
            anomaly_kind = kind
            span = spec["max"] - spec["min"]
            if kind == "spike":
                value = base + span * random.uniform(0.25, 0.6)
            elif kind == "drop":
                value = base - span * random.uniform(0.25, 0.6)
            else:  # out_of_range
                edge = spec["max"] if random.random() < 0.5 else spec["min"]
                delta = span * random.uniform(0.05, 0.25)
                value = edge + delta if edge == spec["max"] else edge - delta
            self.anomalies_injected += 1

        # keep most non-anomaly values in a reasonable band
        if anomaly_kind is None:
            value = max(spec["min"], min(spec["max"], value))

        return round(value, 4), anomaly_kind

    def build_event(self, sensor_index: int) -> dict:
        spec = self.sensor_def(sensor_index)
        value, injected = self.generate_value(sensor_index)
        return {
            "event_id": str(uuid.uuid4()),
            "sensor_id": spec["sensor_id"],
            "type": spec["type"],
            "value": value,
            "unit": spec["unit"],
            "ts": datetime.now(timezone.utc).isoformat(),
            "source": "generator-1",
            "injected_anomaly": injected,
        }


state = GeneratorState()


async def producer_loop() -> None:
    log.info("producer loop starting, bootstrap=%s topic=%s", BOOTSTRAP, TOPIC_RAW)
    while True:
        try:
            if state.producer is None:
                await asyncio.sleep(1)
                continue
            async with state.lock:
                cfg = state.config.model_copy()
            if not cfg.enabled:
                await asyncio.sleep(0.2)
                continue

            batch_start = time.time()
            for i in range(cfg.sensors):
                event = state.build_event(i)
                await state.producer.send_and_wait(TOPIC_RAW, json.dumps(event).encode("utf-8"))
                state.sent_total += 1
            state.last_error = None

            elapsed = time.time() - batch_start
            sleep_s = max(0.0, (cfg.interval_ms / 1000.0) - elapsed)
            await asyncio.sleep(sleep_s)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            state.last_error = str(e)
            log.exception("producer loop error: %s", e)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
    # retry connect to allow kafka to come up
    delay = 1.0
    for attempt in range(60):
        try:
            await producer.start()
            state.producer = producer
            log.info("kafka producer connected")
            break
        except Exception as e:
            log.warning("kafka not ready (attempt %s): %s", attempt + 1, e)
            await asyncio.sleep(delay)
            delay = min(delay * 1.5, 10.0)
    else:
        raise RuntimeError("Could not connect to Kafka")

    state._task = asyncio.create_task(producer_loop())
    try:
        yield
    finally:
        if state._task:
            state._task.cancel()
            try:
                await state._task
            except asyncio.CancelledError:
                pass
        await producer.stop()
        state.producer = None


app = FastAPI(title="Sensor Generator", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok", "producer_connected": state.producer is not None}


@app.get("/config")
async def get_config():
    return state.config


@app.put("/config")
async def put_config(patch: ConfigPatch):
    async with state.lock:
        data = state.config.model_dump()
        for k, v in patch.model_dump(exclude_none=True).items():
            data[k] = v
        state.config = GeneratorConfig(**data)
        return state.config


@app.get("/stats")
async def stats():
    return {
        "sent_total": state.sent_total,
        "anomalies_injected": state.anomalies_injected,
        "uptime_seconds": round(time.time() - state.started_at, 2),
        "last_error": state.last_error,
        "config": state.config.model_dump(),
    }
