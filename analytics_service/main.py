"""
Analytics-сервис — подписывается на Kafka (orders-events), считает статистику.
- Retry-логика подключения к Kafka (10 попыток по 3 секунды).
- Идемпотентность: обработанные события не обрабатываются повторно.
- Structured logging через obs.py.
"""

import os
import json
import asyncio
from collections import defaultdict
from typing import Dict

from fastapi import FastAPI
import httpx
from aiokafka import AIOKafkaConsumer

from obs import setup_logging, setup_tracing, setup_metrics
from prometheus_client import Counter

# ============================================================
# 1. КОНФИГУРАЦИЯ И OBSERVABILITY
# ============================================================
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "analytics-1")
log = setup_logging(INSTANCE_NAME)
tracer = setup_tracing(INSTANCE_NAME)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders-events")

CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))
SERVICE_PORT = int(os.getenv("PORT", "8000"))

# Бизнес-метрики (видны в Grafana + Prometheus)
analytics_events_total = Counter(
    "analytics_events_total",
    "Total events processed by analytics",
    ["event_type"],
)

# ============================================================
# 2. ХРАНИЛИЩЕ СТАТИСТИКИ (in-memory)
# ============================================================
stats: Dict = {
    "total_orders": 0,
    "paid_orders": 0,
    "cancelled_orders": 0,
    "total_revenue": 0.0,
    "orders": {},  # {order_id: {"status": ..., "total": ...}}
}

# Идемпотентность: at-least-once доставка может дать дубликаты
processed_event_ids: set = set()

consumer_task = None
consumer = None

# ============================================================
# 3. FASTAPI
# ============================================================
app = FastAPI(title="Analytics Service", version="2.0.0")
setup_metrics(app)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "instance": INSTANCE_NAME,
        "kafka": consumer is not None,
        "events_processed": len(processed_event_ids),
    }


@app.get("/analytics/summary")
def get_summary():
    """Агрегированная статистика — endpoint для E2E и Grafana."""
    avg_order = (
        stats["total_revenue"] / stats["paid_orders"]
        if stats["paid_orders"] > 0
        else 0.0
    )
    return {
        "total_orders": stats["total_orders"],
        "paid_orders": stats["paid_orders"],
        "cancelled_orders": stats["cancelled_orders"],
        "total_revenue": round(stats["total_revenue"], 2),
        "avg_order_amount": round(avg_order, 2),
    }

# ============================================================
# 4. ОБРАБОТКА ОДНОГО СОБЫТИЯ
# ============================================================
def process_event(event: dict):
    """
    Обновляет статистику на основе одного события из Kafka.
    Типы событий: OrderCreated, OrderPaid, OrderCancelled.
    """
    event_id = event.get("event_id")
    event_type = event.get("event_type")
    payload = event.get("payload", {}) or {}
    order_id = event.get("order_id")

    if event_id is None or event_type is None or order_id is None:
        log.error(f"Malformed event: {event}")
        return

    # --- Идемпотентность ---
    if event_id in processed_event_ids:
        log.info(f"Idempotency: event {event_id} already processed, skip")
        return
    processed_event_ids.add(event_id)

    analytics_events_total.labels(event_type=event_type).inc()

    if event_type == "OrderCreated":
        stats["total_orders"] += 1
        stats["orders"][order_id] = {
            "status": "CREATED",
            "total": payload.get("total", 0.0),
        }
        log.info(f"OrderCreated: order={order_id}, total={payload.get('total')}")

    elif event_type == "OrderPaid":
        # ВАЖНО: Order-сервис оставляет тип события "OrderPaid",
        # но статус заказа в API меняется на "CONFIRMED"
        stats["paid_orders"] += 1
        if order_id in stats["orders"]:
            order_total = stats["orders"][order_id]["total"]
            stats["total_revenue"] += order_total
            stats["orders"][order_id]["status"] = "PAID"
        log.info(f"OrderPaid: order={order_id}, revenue={stats['total_revenue']}")

    elif event_type == "OrderCancelled":
        stats["cancelled_orders"] += 1
        if order_id in stats["orders"]:
            stats["orders"][order_id]["status"] = "CANCELLED"
        log.info(f"OrderCancelled: order={order_id}")

    else:
        log.warning(f"Unknown event type: {event_type}")

# ============================================================
# 5. ФОНОВАЯ ЗАДАЧА: ЧТЕНИЕ ИЗ KAFKA С RETRY
# ============================================================
async def consume_kafka():
    """
    Читает события из Kafka с retry-логикой.
    Если Kafka недоступен при старте — пытается подключиться до 10 раз.
    """
    global consumer

    # --- Retry подключения (до 10 попыток) ---
    for attempt in range(1, 11):
        try:
            consumer = AIOKafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="analytics-group",
                auto_offset_reset="earliest",   # читать с начала, если нет смещения
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            await consumer.start()
            log.info(f"Kafka: Consumer started for topic {KAFKA_TOPIC}")
            break
        except Exception as e:
            log.error(f"Kafka connection failed (attempt {attempt}/10): {e}")
            if attempt == 10:
                log.error("Kafka: Giving up after 10 attempts")
                return
            await asyncio.sleep(3)

    # --- Основной цикл чтения ---
    try:
        async for msg in consumer:
            try:
                process_event(msg.value)
            except Exception as e:
                log.error(f"Error processing event: {e}, raw={msg.value!r}")
    except asyncio.CancelledError:
        log.info("Kafka consumer task cancelled")
    finally:
        if consumer:
            await consumer.stop()
            log.info("Kafka: Consumer stopped")

# ============================================================
# 6. CONSUL РЕГИСТРАЦИЯ
# ============================================================
def register_in_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    registration = {
        "ID": service_id,
        "Name": "analytics",
        "Address": INSTANCE_NAME,
        "Port": SERVICE_PORT,
        "Check": {
            "HTTP": f"http://{INSTANCE_NAME}:{SERVICE_PORT}/health",
            "Interval": "10s",
            "Timeout": "3s",
        },
    }
    try:
        response = httpx.put(
            f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/agent/service/register",
            json=registration,
            timeout=5.0,
        )
        log.info(f"Consul: Registered {service_id} ({response.status_code})")
    except Exception as e:
        log.error(f"Consul registration failed: {e}")


def deregister_from_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    try:
        httpx.put(
            f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/agent/service/deregister/{service_id}",
            timeout=5.0,
        )
        log.info(f"Consul: Deregistered {service_id}")
    except Exception as e:
        log.error(f"Consul deregistration failed: {e}")

# ============================================================
# 7. STARTUP / SHUTDOWN
# ============================================================
@app.on_event("startup")
async def on_startup():
    global consumer_task
    register_in_consul()
    consumer_task = asyncio.create_task(consume_kafka())


@app.on_event("shutdown")
async def on_shutdown():
    global consumer_task
    deregister_from_consul()
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
    log.info("Analytics service stopped")

# ============================================================
# 8. ЗАПУСК
# ============================================================
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)