import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
import redis.asyncio as redis
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka import AIOKafkaConsumer, TopicPartition
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("webui")

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
GENERATOR_URL = os.getenv("GENERATOR_URL", "http://generator:8000")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP", "processors")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")


class AppState:
    def __init__(self) -> None:
        self.redis: redis.Redis | None = None
        self.http: httpx.AsyncClient | None = None


state = AppState()


async def redis_connect() -> redis.Redis:
    delay = 1.0
    for attempt in range(60):
        try:
            r = redis.from_url(REDIS_URL, decode_responses=True)
            await r.ping()
            log.info("redis connected")
            return r
        except Exception as e:
            log.warning("redis not ready (attempt %s): %s", attempt + 1, e)
            await asyncio.sleep(delay)
            delay = min(delay * 1.5, 10.0)
    raise RuntimeError("Could not connect to Redis")


@asynccontextmanager
async def lifespan(app: FastAPI):
    state.redis = await redis_connect()
    state.http = httpx.AsyncClient(timeout=5.0)
    try:
        yield
    finally:
        if state.http:
            await state.http.aclose()
        if state.redis:
            await state.redis.aclose()


app = FastAPI(title="Stream Processing Monitor", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/", response_class=HTMLResponse)
async def index():
    with open("static/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/health")
async def health():
    ok = False
    if state.redis:
        try:
            await state.redis.ping()
            ok = True
        except Exception:
            ok = False
    return {"status": "ok" if ok else "degraded", "redis": ok}


async def get_lag_info() -> dict:
    """Fetch consumer lag using a short-lived consumer+admin probe."""
    try:
        admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
        await admin.start()
        try:
            offsets = await admin.list_consumer_group_offsets(GROUP_ID)
        finally:
            await admin.close()
        tps = [tp for tp in offsets.keys() if tp.topic == TOPIC_RAW]
        if not tps:
            return {"total_lag": 0, "partitions": [], "error": None, "note": "no committed offsets yet"}
        # fetch end offsets
        consumer = AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=f"{GROUP_ID}-ui-probe-{os.getpid()}")
        await consumer.start()
        try:
            topic_partitions = [TopicPartition(tp.topic, tp.partition) for tp in tps]
            end = await consumer.end_offsets(topic_partitions)
            parts = []
            total = 0
            for tp in topic_partitions:
                committed = offsets.get(tp)
                committed_off = committed.offset if committed and committed.offset >= 0 else 0
                end_off = end.get(tp, 0)
                lag = max(0, end_off - committed_off)
                total += lag
                parts.append({"partition": tp.partition, "committed": committed_off, "end": end_off, "lag": lag})
            return {"total_lag": total, "partitions": parts, "error": None}
        finally:
            await consumer.stop()
    except Exception as e:
        return {"total_lag": None, "partitions": [], "error": str(e)}


@app.get("/api/snapshot")
async def snapshot():
    r = state.redis
    assert r is not None
    # sensors
    latest_raw = await r.hgetall("sensors:latest")
    sensors = []
    for sid, val in latest_raw.items():
        try:
            sensors.append(json.loads(val))
        except Exception:
            pass
    sensors.sort(key=lambda x: x.get("sensor_id", ""))

    # anomalies
    anomalies_raw = await r.lrange("anomalies:recent", 0, 99)
    anomalies = []
    for item in anomalies_raw:
        try:
            anomalies.append(json.loads(item))
        except Exception:
            pass

    # metrics
    processed_total = int(await r.get("metrics:processed_total") or 0)
    anomalies_total = int(await r.get("metrics:anomalies_total") or 0)
    last_ts = await r.get("metrics:processor:last_ts")
    by_type = await r.hgetall("metrics:processed_by_type")
    by_instance = await r.hgetall("metrics:processed_by_instance")

    # throughput over last 30 seconds
    now_bucket = int(time.time())
    buckets = [f"metrics:throughput:{now_bucket - i}" for i in range(30)]
    vals = await r.mget(buckets)
    counts = [int(v) for v in vals if v is not None]
    throughput_30s = sum(counts)
    throughput_per_sec = round(throughput_30s / 30.0, 2)

    # autoscaler state
    autoscaler_raw = await r.get("autoscaler:state")
    autoscaler = json.loads(autoscaler_raw) if autoscaler_raw else None

    # generator stats/config
    generator = None
    try:
        assert state.http is not None
        resp = await state.http.get(f"{GENERATOR_URL}/stats")
        if resp.status_code == 200:
            generator = resp.json()
    except Exception as e:
        generator = {"error": str(e)}

    # lag
    lag = await get_lag_info()

    # processor instances heartbeat freshness
    instances = []
    instance_ids = await r.smembers("processors:instances")
    for iid in sorted(instance_ids):
        hb = await r.get(f"processors:heartbeat:{iid}")
        instances.append({"id": iid, "last_heartbeat": hb, "processed": int(by_instance.get(iid, 0))})

    return {
        "ts": datetime.now(timezone.utc).isoformat(),
        "sensors": sensors,
        "anomalies": anomalies,
        "metrics": {
            "processed_total": processed_total,
            "anomalies_total": anomalies_total,
            "last_processed_ts": last_ts,
            "throughput_per_sec": throughput_per_sec,
            "throughput_30s": throughput_30s,
            "by_type": by_type,
            "by_instance": by_instance,
            "active_processors": len([i for i in instances if i.get("last_heartbeat")]),
        },
        "autoscaler": autoscaler,
        "generator": generator,
        "lag": lag,
        "instances": instances,
    }


@app.get("/api/generator/config")
async def get_generator_config():
    assert state.http is not None
    try:
        resp = await state.http.get(f"{GENERATOR_URL}/config")
        return JSONResponse(status_code=resp.status_code, content=resp.json())
    except Exception as e:
        return JSONResponse(status_code=502, content={"error": str(e)})


@app.put("/api/generator/config")
async def put_generator_config(request: Request):
    assert state.http is not None
    body = await request.json()
    try:
        resp = await state.http.put(f"{GENERATOR_URL}/config", json=body)
        return JSONResponse(status_code=resp.status_code, content=resp.json())
    except Exception as e:
        return JSONResponse(status_code=502, content={"error": str(e)})


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    r = state.redis
    assert r is not None
    pubsub = r.pubsub()
    await pubsub.subscribe("sensor:updates", "anomalies:stream", "autoscaler:updates")
    stop = False

    async def sender():
        try:
            async for message in pubsub.listen():
                if stop:
                    break
                if message is None or message.get("type") != "message":
                    continue
                channel = message.get("channel")
                data = message.get("data")
                try:
                    payload = json.loads(data)
                except Exception:
                    payload = {"raw": data}
                await ws.send_text(json.dumps({"channel": channel, "payload": payload}))
        except Exception:
            pass

    sender_task = asyncio.create_task(sender())
    try:
        # also periodically send snapshot summaries
        while True:
            try:
                # keepalive / allow client messages (ignored)
                try:
                    await asyncio.wait_for(ws.receive_text(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
                # send compact summary
                processed_total = int(await r.get("metrics:processed_total") or 0)
                anomalies_total = int(await r.get("metrics:anomalies_total") or 0)
                autoscaler_raw = await r.get("autoscaler:state")
                autoscaler = json.loads(autoscaler_raw) if autoscaler_raw else None
                now_bucket = int(time.time())
                buckets = [f"metrics:throughput:{now_bucket - i}" for i in range(10)]
                vals = await r.mget(buckets)
                throughput_10s = sum(int(v) for v in vals if v is not None)
                await ws.send_text(json.dumps({
                    "channel": "metrics:summary",
                    "payload": {
                        "ts": datetime.now(timezone.utc).isoformat(),
                        "processed_total": processed_total,
                        "anomalies_total": anomalies_total,
                        "throughput_per_sec": round(throughput_10s / 10.0, 2),
                        "autoscaler": autoscaler,
                    }
                }))
            except WebSocketDisconnect:
                break
    finally:
        stop = True
        sender_task.cancel()
        try:
            await sender_task
        except Exception:
            pass
        try:
            await pubsub.unsubscribe()
            await pubsub.close()
        except Exception:
            pass
