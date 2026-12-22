# Stream Processing (Kafka + Docker)

Учебный/демо проект потоковой обработки данных: синтетический генератор «датчиков» публикует события в Kafka, обработчики читают поток, считают скользящую статистику и детектируют аномалии, а web-интерфейс показывает состояние системы в реальном времени. Обработчики масштабируются автоматически по нагрузке (consumer lag).

## Что внутри

- **`generator`** (Python/FastAPI) — эмулирует набор датчиков (температура, влажность, давление, вибрация, напряжение). Пишет события в Kafka (`sensor.raw`). Имеет runtime-конфиг через HTTP API (без рестарта).
- **`kafka`** (Apache Kafka, KRaft, без ZooKeeper) — брокер сообщений. Топики создаются init-сервисом.
- **`processor`** (Python) — consumer group `processors`. Для каждого датчика ведёт скользящее окно и считает статистику (`mean/std/min/max/count`), детектирует аномалии (z-score + абсолютные границы), пишет обогащённые события в `sensor.processed` и состояние в Redis. **Масштабируется**.
- **`autoscaler`** (Python) — периодически читает consumer lag группы `processors` и масштабирует сервис `processor` через Docker API (`/var/run/docker.sock`) в пределах `MIN/MAX`.
- **`redis`** — общее состояние для UI (последние значения, метрики, лента аномалий, состояние autoscaler).
- **`webui`** (FastAPI + static JS) — дашборд: метрики, live-таблица датчиков, лента аномалий, состояние autoscaler/реплик, управление генератором.

## Архитектура

```text
sensor-generator  --(sensor.raw)-->  Kafka  --(consumer group)-->  processor x N
      ^                                |                               |
      | runtime config                 |                               +--> Redis (state/metrics/anomalies)
      |                                |                               +--> sensor.processed
      |                                |
   webui (dashboard + control) <-------+--- reads lag/state via Redis/Kafka
      ^
      |
  autoscaler (reads lag, scales processor via Docker API)
```

## Быстрый старт

Требования: Docker + Docker Compose (plugin).

```bash
cp .env.example .env
docker compose up --build
```

После запуска:

- Web UI: http://localhost:8080
- Generator API: http://localhost:8001 (health: `/health`, config: `/config`, stats: `/stats`)
- Kafka (снаружи): `localhost:9094` (внутри compose: `kafka:9092`)

Остановка:

```bash
docker compose down -v
```

## Как посмотреть автомасштабирование

Автомасштабирование основано на **consumer lag** (отставании группы `processors` по топику `sensor.raw`).

1. Откройте UI: http://localhost:8080.
2. Увеличьте нагрузку в блоке **Generator control** (например, `sensors=120`, `interval_ms=100`, `anomaly_rate=0.05`) и нажмите **Apply config**.
3. Наблюдайте рост `Consumer lag` и изменение `Processor replicas` / решения autoscaler'а.
4. Уменьшите нагрузку (например, `sensors=10`, `interval_ms=1000`) — через cooldown число реплик снизится (до `MIN_REPLICAS`).

Параметры (см. `.env`):

- `AUTOSCALER_MIN_REPLICAS` / `AUTOSCALER_MAX_REPLICAS`
- `AUTOSCALER_SCALE_UP_LAG` / `AUTOSCALER_SCALE_DOWN_LAG`
- `AUTOSCALER_POLL_SECONDS` / `AUTOSCALER_COOLDOWN_SECONDS`

Ручная проверка масштабирования:

```bash
docker compose up --scale processor=3 -d
docker compose ps
```

> Примечание: autoscaler управляет контейнерами процессора через Docker API, поэтому в `docker-compose.yml` для него примонтирован `/var/run/docker.sock`. Это сделано специально, т.к. у plain Docker Compose нет встроенного HPA.

## Runtime-настройка генератора

Через UI или напрямую:

```bash
# посмотреть конфиг
curl http://localhost:8001/config

# изменить нагрузку/поведение на лету
curl -X PUT http://localhost:8001/config \
  -H 'Content-Type: application/json' \
  -d '{"sensors": 50, "interval_ms": 200, "anomaly_rate": 0.08, "noise_scale": 1.5, "drift_enabled": true, "enabled": true}'
```

Поля: `sensors`, `interval_ms`, `anomaly_rate` (0..1), `noise_scale`, `drift_enabled`, `enabled`.

## Формат события

`sensor.raw` / `sensor.processed` (обогащённое):

```json
{
  "event_id": "uuid",
  "sensor_id": "temperature-003",
  "type": "temperature",
  "value": 42.7,
  "unit": "C",
  "ts": "2026-12-16T13:24:00.123Z",
  "source": "generator-1",
  "stats": {"count": 60, "mean": 22.1, "std": 0.8, "min": 20.3, "max": 24.0},
  "anomaly": {"is_anomaly": true, "score": 4.2, "kind": "spike", "reason": "z-score 4.20 >= 3.0 ..."}
}
```

## Детекция аномалий

- **Z-score** по скользящему окну на датчик (`WINDOW_SIZE`, `ANOMALY_Z_THRESHOLD`) — ловит резкие `spike`/`drop`.
- **Абсолютные границы** по типу датчика — ловит `out_of_range`.
- Генератор может инжектировать аномалии (`anomaly_rate`) для наглядной демонстрации.

## Структура

```text
services/
  generator/    # producer + runtime config API
  processor/    # consumer group, stats, anomaly detection
  autoscaler/   # lag monitor -> docker scale
  webui/        # dashboard (FastAPI + static)
docker-compose.yml
.env.example
```

## Полезные команды

```bash
docker compose logs -f generator
docker compose logs -f processor
docker compose logs -f autoscaler

# список топиков
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

# посмотреть consumer group / lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group processors
```
