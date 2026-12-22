import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone

import docker
from aiokafka.admin import AIOKafkaAdminClient
import redis.asyncio as redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("autoscaler")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP", "processors")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

MIN_REPLICAS = int(os.getenv("AUTOSCALER_MIN_REPLICAS", "1"))
MAX_REPLICAS = int(os.getenv("AUTOSCALER_MAX_REPLICAS", "5"))
POLL_SECONDS = int(os.getenv("AUTOSCALER_POLL_SECONDS", "10"))
COOLDOWN_SECONDS = int(os.getenv("AUTOSCALER_COOLDOWN_SECONDS", "30"))
SCALE_UP_LAG = int(os.getenv("AUTOSCALER_SCALE_UP_LAG", "200"))
SCALE_DOWN_LAG = int(os.getenv("AUTOSCALER_SCALE_DOWN_LAG", "20"))

COMPOSE_PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "stream_processing")
PROCESSOR_SERVICE = os.getenv("PROCESSOR_SERVICE_NAME", "processor")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class Autoscaler:
    def __init__(self) -> None:
        self.redis: redis.Redis | None = None
        self.admin: AIOKafkaAdminClient | None = None
        self.docker = docker.from_env()
        self.last_scale_at = 0.0
        self.last_action: str = "none"
        self.last_reason: str = "starting"

    async def connect(self) -> None:
        self.redis = redis.from_url(REDIS_URL, decode_responses=True)
        # wait for redis
        delay = 1.0
        for attempt in range(60):
            try:
                await self.redis.ping()
                log.info("redis connected")
                break
            except Exception as e:
                log.warning("redis not ready (attempt %s): %s", attempt + 1, e)
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, 10.0)
        else:
            raise RuntimeError("Could not connect to Redis")

        # wait for kafka admin
        delay = 1.0
        for attempt in range(60):
            try:
                self.admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
                await self.admin.start()
                log.info("kafka admin connected")
                break
            except Exception as e:
                log.warning("kafka not ready (attempt %s): %s", attempt + 1, e)
                try:
                    if self.admin:
                        await self.admin.close()
                except Exception:
                    pass
                self.admin = None
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, 10.0)
        else:
            raise RuntimeError("Could not connect to Kafka")

    def get_processor_containers(self):
        # Match compose-managed containers for the processor service
        labels = [
            f"com.docker.compose.project={COMPOSE_PROJECT}",
            f"com.docker.compose.service={PROCESSOR_SERVICE}",
        ]
        containers = self.docker.containers.list(all=False, filters={"label": labels})
        # fallback: name contains project-processor
        if not containers:
            name_prefix = f"{COMPOSE_PROJECT}-{PROCESSOR_SERVICE}"
            containers = [
                c for c in self.docker.containers.list(all=False)
                if c.name.startswith(name_prefix)
            ]
        return containers

    def current_replicas(self) -> int:
        try:
            return len(self.get_processor_containers())
        except Exception as e:
            log.warning("failed to list processor containers: %s", e)
            return -1

    def scale_to(self, desired: int) -> tuple[bool, str]:
        desired = max(MIN_REPLICAS, min(MAX_REPLICAS, desired))
        containers = self.get_processor_containers()
        current = len(containers)
        if current == desired:
            return False, f"already at {desired}"

        # Sort by name for deterministic behavior
        containers = sorted(containers, key=lambda c: c.name)

        if desired > current:
            # scale up: start stopped containers or clone the first
            if not containers:
                return False, "no processor container found to clone (is the stack running?)"
            template = containers[0]
            image = template.image.id
            # collect settings from template
            env = template.attrs.get("Config", {}).get("Env", [])
            labels = template.attrs.get("Config", {}).get("Labels", {}) or {}
            networks = template.attrs.get("NetworkSettings", {}).get("Networks", {}) or {}
            network_names = list(networks.keys())
            restart_policy = template.attrs.get("HostConfig", {}).get("RestartPolicy", {"Name": "unless-stopped"})

            to_create = desired - current
            created = []
            for i in range(to_create):
                name = f"{COMPOSE_PROJECT}-{PROCESSOR_SERVICE}-autoscale-{int(time.time())}-{i}"
                kwargs = {
                    "image": image,
                    "environment": env,
                    "labels": labels,
                    "name": name,
                    "detach": True,
                    "restart_policy": restart_policy,
                    "network": network_names[0] if network_names else None,
                }
                try:
                    c = self.docker.containers.run(**kwargs)
                    # connect to remaining networks
                    for net_name in network_names[1:]:
                        try:
                            net = self.docker.networks.get(net_name)
                            net.connect(c)
                        except Exception as ne:
                            log.warning("failed to connect %s to network %s: %s", name, net_name, ne)
                    created.append(name)
                    log.info("scaled up: started %s", name)
                except Exception as e:
                    log.exception("failed to start replica: %s", e)
                    return (len(created) > 0), f"created {len(created)}/{to_create}, error: {e}"
            return True, f"scaled up {current} -> {current + len(created)} ({', '.join(created)})"

        # scale down: remove newest autoscale-created containers first, then newest overall
        to_remove = current - desired
        autoscaled = [c for c in containers if "-autoscale-" in c.name]
        non_autoscaled = [c for c in containers if "-autoscale-" not in c.name]
        # prefer removing autoscaled ones, newest first; keep at least one non-autoscaled
        victims = list(reversed(autoscaled)) + list(reversed(non_autoscaled[1:]))
        removed = []
        for c in victims[:to_remove]:
            try:
                c.stop(timeout=10)
                c.remove()
                removed.append(c.name)
                log.info("scaled down: removed %s", c.name)
            except Exception as e:
                log.warning("failed to remove %s: %s", c.name, e)
        if not removed:
            return False, "no removable containers (refusing to remove the last base container)"
        return True, f"scaled down {current} -> {current - len(removed)} (removed {', '.join(removed)})"

    async def get_consumer_lag(self) -> dict:
        """Return total lag and per-partition lag for the consumer group."""
        if self.admin is None:
            return {"total_lag": -1, "partitions": [], "error": "admin not connected"}
        try:
            offsets = await self.admin.list_consumer_group_offsets(GROUP_ID)
            # offsets: dict[TopicPartition, OffsetAndMetadata]
            topic_partitions = [tp for tp in offsets.keys() if tp.topic == TOPIC_RAW]
            if not topic_partitions:
                return {"total_lag": 0, "partitions": [], "error": None, "note": "no committed offsets yet"}

            end_offsets = await self.admin.list_consumer_group_offsets(GROUP_ID)  # not end offsets; need another way
        except Exception as e:
            return {"total_lag": -1, "partitions": [], "error": str(e)}

        # Use a consumer to fetch end offsets reliably
        try:
            from aiokafka import AIOKafkaConsumer, TopicPartition
            consumer = AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=f"{GROUP_ID}-lag-probe-{os.getpid()}")
            await consumer.start()
            try:
                tps = [TopicPartition(tp.topic, tp.partition) for tp in topic_partitions]
                end = await consumer.end_offsets(tps)
                parts = []
                total = 0
                for tp in tps:
                    committed = offsets.get(tp)
                    committed_off = committed.offset if committed and committed.offset >= 0 else 0
                    end_off = end.get(tp, 0)
                    lag = max(0, end_off - committed_off)
                    total += lag
                    parts.append({
                        "partition": tp.partition,
                        "committed": committed_off,
                        "end": end_off,
                        "lag": lag,
                    })
                return {"total_lag": total, "partitions": parts, "error": None}
            finally:
                await consumer.stop()
        except Exception as e:
            log.warning("lag probe failed: %s", e)
            return {"total_lag": -1, "partitions": [], "error": str(e)}

    async def publish_state(self, lag_info: dict, replicas: int, decision: str, reason: str) -> None:
        if self.redis is None:
            return
        state = {
            "ts": now_iso(),
            "replicas": replicas,
            "min_replicas": MIN_REPLICAS,
            "max_replicas": MAX_REPLICAS,
            "total_lag": lag_info.get("total_lag"),
            "partitions": lag_info.get("partitions", []),
            "lag_error": lag_info.get("error"),
            "decision": decision,
            "reason": reason,
            "last_action": self.last_action,
            "last_scale_at": datetime.fromtimestamp(self.last_scale_at, tz=timezone.utc).isoformat() if self.last_scale_at else None,
            "cooldown_seconds": COOLDOWN_SECONDS,
            "scale_up_lag": SCALE_UP_LAG,
            "scale_down_lag": SCALE_DOWN_LAG,
        }
        payload = json.dumps(state, ensure_ascii=False)
        await self.redis.set("autoscaler:state", payload)
        await self.redis.publish("autoscaler:updates", payload)

    async def loop(self) -> None:
        await self.connect()
        log.info(
            "autoscaler running: min=%s max=%s poll=%ss cooldown=%ss up_lag=%s down_lag=%s project=%s service=%s",
            MIN_REPLICAS, MAX_REPLICAS, POLL_SECONDS, COOLDOWN_SECONDS, SCALE_UP_LAG, SCALE_DOWN_LAG, COMPOSE_PROJECT, PROCESSOR_SERVICE,
        )
        while True:
            try:
                lag_info = await self.get_consumer_lag()
                replicas = self.current_replicas()
                total_lag = lag_info.get("total_lag", -1)
                decision = "hold"
                reason = "within thresholds"

                now = time.time()
                cooldown_remaining = max(0, int(COOLDOWN_SECONDS - (now - self.last_scale_at)))

                if replicas < 0:
                    decision = "error"
                    reason = "cannot determine replica count"
                elif total_lag < 0:
                    decision = "hold"
                    reason = f"lag unavailable: {lag_info.get('error')}"
                elif cooldown_remaining > 0 and self.last_scale_at > 0:
                    decision = "cooldown"
                    reason = f"cooldown active ({cooldown_remaining}s remaining)"
                elif total_lag > SCALE_UP_LAG and replicas < MAX_REPLICAS:
                    # scale up proportionally but at least +1
                    desired = min(MAX_REPLICAS, max(replicas + 1, replicas + (total_lag // max(SCALE_UP_LAG, 1))))
                    changed, msg = self.scale_to(desired)
                    decision = "scale_up" if changed else "scale_up_noop"
                    reason = f"lag {total_lag} > {SCALE_UP_LAG}; {msg}"
                    if changed:
                        self.last_scale_at = time.time()
                        self.last_action = f"scale_up to {desired} at {now_iso()}"
                elif total_lag < SCALE_DOWN_LAG and replicas > MIN_REPLICAS:
                    desired = max(MIN_REPLICAS, replicas - 1)
                    changed, msg = self.scale_to(desired)
                    decision = "scale_down" if changed else "scale_down_noop"
                    reason = f"lag {total_lag} < {SCALE_DOWN_LAG}; {msg}"
                    if changed:
                        self.last_scale_at = time.time()
                        self.last_action = f"scale_down to {desired} at {now_iso()}"
                else:
                    reason = f"lag {total_lag} within [{SCALE_DOWN_LAG}, {SCALE_UP_LAG}] or at replica bound ({replicas})"

                self.last_reason = reason
                log.info("autoscaler: replicas=%s lag=%s decision=%s reason=%s", replicas, total_lag, decision, reason)
                await self.publish_state(lag_info, replicas, decision, reason)

            except Exception as e:
                log.exception("autoscaler loop error: %s", e)
                try:
                    await self.publish_state({"total_lag": -1, "partitions": [], "error": str(e)}, -1, "error", str(e))
                except Exception:
                    pass

            await asyncio.sleep(POLL_SECONDS)


if __name__ == "__main__":
    asyncio.run(Autoscaler().loop())
