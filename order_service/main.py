"""
Order-сервис с CQRS и Event Sourcing + Saga (асинхронная оплата).
- Write Side: команды генерируют события → Event Store → Kafka + RabbitMQ.
- Read Side: read-модель обновляется из событий → GET /orders/{id}.
- Saga: Order → (order_created) → Payment → (payment_completed) → Order CONFIRMED.
"""

import os
import json
import uuid
import asyncio
import itertools
from typing import Optional, List
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel
import httpx
import aio_pika
from aiokafka import AIOKafkaProducer

# Observability
from obs import setup_logging, setup_tracing, setup_metrics
from opentelemetry.propagate import inject, extract
from prometheus_client import Counter

# ============================================================
# 1. КОНФИГУРАЦИЯ И OBSERVABILITY
# ============================================================

INSTANCE_NAME = os.getenv("INSTANCE_NAME", "order-1")
log = setup_logging(INSTANCE_NAME)
tracer = setup_tracing(INSTANCE_NAME)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders-events")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")

CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))
SERVICE_PORT = int(os.getenv("PORT", "8000"))

# Бизнес-метрика (созданные / подтверждённые / отменённые / отказ оплаты)
orders_created_total = Counter('orders_created_total', 'Total orders by status', ['status'])

# ============================================================
# 2. EVENT STORE, READ MODEL, ИДЕМПОТЕНТНОСТЬ
# ============================================================
events_db: dict = {}
order_id_counter = itertools.count(1)
read_model_db: dict = {}

# Идемпотентность потребителя: RabbitMQ даёт at-least-once, дубликаты возможны
processed_transactions: set = set()
# Идемпотентность HTTP: повторный POST с тем же Idempotency-Key не создаёт новый заказ
idempotency_store: dict = {}

# ============================================================
# 3. ПРОДЮСЕРЫ / СОЕДИНЕНИЯ
# ============================================================
kafka_producer: Optional[AIOKafkaProducer] = None
rabbitmq_connection = None
rabbitmq_channel = None

# ============================================================
# 4. МОДЕЛИ (Pydantic)
# ============================================================
class OrderItem(BaseModel):
    product_id: int
    quantity: int
    price: float

class OrderCreate(BaseModel):
    user_id: str
    items: List[OrderItem]

# ============================================================
# 5. REHYDRATION И ПРОЕКЦИЯ
# ============================================================
def rehydrate(order_id: int) -> Optional[dict]:
    """Восстановление состояния заказа из потока событий (Event Sourcing)."""
    events = events_db.get(order_id, [])
    if not events:
        return None
    state = {"id": order_id, "user_id": None, "items": [], "total": 0.0,
             "status": None, "created_at": None, "updated_at": None}
    for event in events:
        et, payload = event["event_type"], event["payload"]
        if et == "OrderCreated":
            state["user_id"] = payload["user_id"]
            state["items"] = payload["items"]
            state["total"] = payload["total"]
            state["status"] = "CREATED"
            state["created_at"] = event["timestamp"]
        elif et == "OrderPaid":
            state["status"] = "CONFIRMED"
            state["updated_at"] = event["timestamp"]
        elif et == "OrderPaymentFailed":
            state["status"] = "PAYMENT_FAILED"
            state["updated_at"] = event["timestamp"]
        elif et == "OrderCancelled":
            state["status"] = "CANCELLED"
            state["updated_at"] = event["timestamp"]
    return state


def update_read_model(event: dict):
    """Проекция события в read-модель (CQRS Read Side)."""
    order_id = event["order_id"]
    et = event["event_type"]
    payload = event["payload"]

    if et == "OrderCreated":
        read_model_db[order_id] = {
            "id": order_id, "user_id": payload["user_id"], "items": payload["items"],
            "total": payload["total"], "status": "CREATED",
            "created_at": event["timestamp"], "updated_at": event["timestamp"],
        }
    elif order_id in read_model_db:
        if et == "OrderPaid":
            read_model_db[order_id]["status"] = "CONFIRMED"
            read_model_db[order_id]["transaction_id"] = payload.get("transaction_id")
        elif et == "OrderPaymentFailed":
            read_model_db[order_id]["status"] = "PAYMENT_FAILED"
            read_model_db[order_id]["failure_reason"] = payload.get("reason")
        elif et == "OrderCancelled":
            read_model_db[order_id]["status"] = "CANCELLED"
        read_model_db[order_id]["updated_at"] = event["timestamp"]

    log.info(f"Read model updated: order {order_id}, "
             f"status={read_model_db.get(order_id, {}).get('status')}")

# ============================================================
# 6. СОХРАНЕНИЕ СОБЫТИЯ (Write Side)
# ============================================================
async def append_event(order_id: int, event_type: str, payload: dict):
    version = len(events_db.get(order_id, [])) + 1
    event = {
        "event_id": str(uuid.uuid4()), "order_id": order_id, "event_type": event_type,
        "payload": payload, "timestamp": datetime.now(timezone.utc).isoformat(),
        "version": version,
    }
    events_db.setdefault(order_id, []).append(event)
    log.info(f"Event Store: Saved {event_type} for order {order_id}, version={version}")

    # Публикация в Kafka для Analytics (CQRS-проекция другого сервиса)
    if kafka_producer:
        try:
            await kafka_producer.send_and_wait(
                KAFKA_TOPIC, value=json.dumps(event).encode("utf-8"))
            log.info(f"Kafka: Published {event_type} for order {order_id}")
        except Exception as e:
            log.error(f"Kafka publish failed: {e}")

    update_read_model(event)
    return event

# ============================================================
# 7. FASTAPI И ENDPOINTS
# ============================================================
app = FastAPI(title="Order Service (CQRS+ES+Saga)", version="3.0.0")
setup_metrics(app)


@app.get("/health")
def health():
    """Health check для Consul и docker healthcheck."""
    return {
        "status": "ok",
        "instance": INSTANCE_NAME,
        "kafka": kafka_producer is not None,
        "rabbitmq": rabbitmq_channel is not None,
    }


@app.get("/debug/error")
def debug_error():
    log.error("manual error triggered via /debug/error")
    raise RuntimeError("simulated failure for observability demo")


@app.post("/orders", status_code=201)
async def create_order(
    req: OrderCreate,
    x_user_role: str = Header(None),
    idempotency_key: str = Header(None),
):
    """Создание заказа. Поддерживает Idempotency-Key для безопасных повторов."""
    with tracer.start_as_current_span("create_order") as span:
        span.set_attribute("user_id", req.user_id)

        if not x_user_role:
            raise HTTPException(status_code=401, detail="Unauthorized")
        if not req.items:
            raise HTTPException(status_code=400, detail="Order must have at least one item")

        # --- Идемпотентность HTTP-запроса ---
        if idempotency_key and idempotency_key in idempotency_store:
            existing_id = idempotency_store[idempotency_key]
            span.set_attribute("idempotent_replay", True)
            log.info(f"Idempotency: replay key={idempotency_key} → order {existing_id}")
            return {"order_id": existing_id, "message": "Order already created (idempotent replay)"}

        order_id = next(order_id_counter)
        total = sum(item.price * item.quantity for item in req.items)
        span.set_attribute("order_id", order_id)
        span.set_attribute("total", total)

        payload = {"user_id": req.user_id,
                   "items": [item.model_dump() for item in req.items],
                   "total": total}
        await append_event(order_id, "OrderCreated", payload)

        if idempotency_key:
            idempotency_store[idempotency_key] = order_id

        # --- Saga step 1: команда в Payment с trace context ---
        if rabbitmq_channel:
            headers = {}
            inject(headers)  # W3C traceparent → заголовки AMQP-сообщения
            message = aio_pika.Message(
                body=json.dumps({"orderId": order_id, "totalAmount": total}).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers=headers,
            )
            await rabbitmq_channel.default_exchange.publish(
                message, routing_key="order_created")
            log.info(f"RabbitMQ: Published order_created for order {order_id} with trace context")
        else:
            log.error("RabbitMQ channel not ready: order_created NOT published")

        orders_created_total.labels(status="created").inc()
        return {"order_id": order_id, "message": "Order created"}


@app.post("/orders/{order_id}/pay")
async def pay_order(order_id: int):
    """Ручная оплата (резервный путь). Основной путь — асинхронно через Payment."""
    with tracer.start_as_current_span("pay_order_manual") as span:
        span.set_attribute("order_id", order_id)
        state = rehydrate(order_id)
        if state is None:
            raise HTTPException(status_code=404, detail="Order not found")
        if state["status"] != "CREATED":
            raise HTTPException(status_code=400,
                                detail=f"Cannot pay order in status '{state['status']}'")

        await append_event(order_id, "OrderPaid", {"paid_total": state["total"]})
        orders_created_total.labels(status="confirmed").inc()
        return {"order_id": order_id, "message": "Order paid", "status": "CONFIRMED"}


@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: int):
    with tracer.start_as_current_span("cancel_order") as span:
        span.set_attribute("order_id", order_id)
        state = rehydrate(order_id)
        if state is None:
            raise HTTPException(status_code=404, detail="Order not found")
        if state["status"] == "CANCELLED":
            raise HTTPException(status_code=400, detail="Order already cancelled")

        await append_event(order_id, "OrderCancelled", {"reason": "user_cancelled"})
        orders_created_total.labels(status="cancelled").inc()
        return {"order_id": order_id, "message": "Order cancelled"}


@app.get("/orders/{order_id}")
def get_order(order_id: int):
    order = read_model_db.get(order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found in read model")
    return order


@app.get("/orders")
def list_orders():
    return {"count": len(read_model_db), "orders": list(read_model_db.values())}


@app.get("/orders/{order_id}/events")
def get_order_events(order_id: int):
    return {"order_id": order_id,
            "count": len(events_db.get(order_id, [])),
            "events": events_db.get(order_id, [])}

# ============================================================
# 8. SAGA: ПОТРЕБИТЕЛИ РЕЗУЛЬТАТОВ ОПЛАТЫ
# ============================================================
async def handle_payment_completed(message: aio_pika.IncomingMessage):
    """Saga step 2: Payment подтвердил оплату → заказ CONFIRMED."""
    async with message.process():
        ctx = extract(message.headers or {})   # продолжаем тот же трейс
        with tracer.start_as_current_span("confirm_order", context=ctx) as span:
            event = json.loads(message.body.decode())
            order_id = event.get("orderId")
            tx_id = event.get("transactionId")
            span.set_attribute("order_id", order_id)
            span.set_attribute("transaction_id", str(tx_id))

            # --- Идемпотентность: защита от повторной доставки ---
            if tx_id and tx_id in processed_transactions:
                log.info(f"Idempotency: duplicate payment_completed tx={tx_id} ignored")
                return

            state = rehydrate(order_id)
            if state is None:
                log.error(f"Payment completed for unknown order {order_id}")
                return
            if state["status"] == "CONFIRMED":
                log.info(f"Idempotency: order {order_id} already CONFIRMED, skipped")
                if tx_id:
                    processed_transactions.add(tx_id)
                return

            await append_event(order_id, "OrderPaid", {
                "paid_total": event.get("amount", state["total"]),
                "transaction_id": tx_id,
            })
            if tx_id:
                processed_transactions.add(tx_id)
            orders_created_total.labels(status="confirmed").inc()
            log.info(f"Saga: order {order_id} CONFIRMED, tx={tx_id}")


async def handle_payment_failed(message: aio_pika.IncomingMessage):
    """Saga compensation: оплата отклонена → PAYMENT_FAILED."""
    async with message.process():
        ctx = extract(message.headers or {})
        with tracer.start_as_current_span("payment_failed_handler", context=ctx) as span:
            event = json.loads(message.body.decode())
            order_id = event.get("orderId")
            reason = event.get("reason", "unknown")
            span.set_attribute("order_id", order_id)
            span.set_attribute("failure_reason", reason)

            state = rehydrate(order_id)
            if state is None or state["status"] != "CREATED":
                log.info(f"Payment failed event ignored for order {order_id}")
                return

            await append_event(order_id, "OrderPaymentFailed", {"reason": reason})
            orders_created_total.labels(status="payment_failed").inc()
            log.info(f"Saga: order {order_id} PAYMENT_FAILED, reason={reason}")


async def start_consumers():
    """Подписка на результаты оплаты через собственную очередь (pub/sub)."""
    if rabbitmq_channel is None:
        log.error("RabbitMQ channel not ready: consumers NOT started")
        return

    exchange = await rabbitmq_channel.declare_exchange(
        "payment_events", aio_pika.ExchangeType.TOPIC, durable=True
    )

    q_paid = await rabbitmq_channel.declare_queue("order.payment.completed", durable=True)
    await q_paid.bind(exchange, routing_key="payment.completed")
    await q_paid.consume(handle_payment_completed)

    q_failed = await rabbitmq_channel.declare_queue("order.payment.failed", durable=True)
    await q_failed.bind(exchange, routing_key="payment.failed")
    await q_failed.consume(handle_payment_failed)

    log.info("RabbitMQ: Consumers started (order.payment.completed, order.payment.failed)")

# ============================================================
# 9. CONSUL И ПОДКЛЮЧЕНИЯ С RETRY
# ============================================================
def register_in_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    registration = {
        "ID": service_id, "Name": "order", "Address": INSTANCE_NAME, "Port": SERVICE_PORT,
        "Check": {"HTTP": f"http://{INSTANCE_NAME}:{SERVICE_PORT}/health",
                  "Interval": "10s", "Timeout": "3s"},
    }
    try:
        httpx.put(f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/agent/service/register",
                  json=registration, timeout=5.0)
        log.info(f"Consul: Registered {service_id}")
    except Exception as e:
        log.error(f"Consul registration failed: {e}")


def deregister_from_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    try:
        httpx.put(f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/agent/service/deregister/{service_id}",
                  timeout=5.0)
        log.info(f"Consul: Deregistered {service_id}")
    except Exception as e:
        log.error(f"Consul deregistration failed: {e}")


async def connect_kafka():
    global kafka_producer
    for attempt in range(1, 11):
        try:
            kafka_producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
            await kafka_producer.start()
            log.info(f"Kafka: Producer connected to {KAFKA_BOOTSTRAP}")
            return
        except Exception as e:
            log.error(f"Kafka connection failed (attempt {attempt}/10): {e}")
            await asyncio.sleep(3)


async def connect_rabbitmq():
    global rabbitmq_connection, rabbitmq_channel
    for attempt in range(1, 11):
        try:
            rabbitmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbitmq_channel = await rabbitmq_connection.channel()
            await rabbitmq_channel.set_qos(prefetch_count=100)  # важно под нагрузкой
            for q in ("order_created", "payment_completed", "payment_failed"):
                await rabbitmq_channel.declare_queue(q, durable=True)
            log.info("RabbitMQ: Connected and queues declared")
            return
        except Exception as e:
            log.error(f"RabbitMQ connection failed (attempt {attempt}/10): {e}")
            await asyncio.sleep(3)


@app.on_event("startup")
async def on_startup():
    register_in_consul()
    await connect_kafka()
    await connect_rabbitmq()
    await start_consumers()


@app.on_event("shutdown")
async def on_shutdown():
    deregister_from_consul()
    if kafka_producer:
        await kafka_producer.stop()
    if rabbitmq_connection:
        await rabbitmq_connection.close()

# ============================================================
# 10. ЗАПУСК
# ============================================================
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)