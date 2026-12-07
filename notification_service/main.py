"""
Notification-сервис — отправка уведомлений клиенту.
Pub/Sub: собственная очередь на exchange "payment_events" (не конкурирует с Order).
Трассировка: extract из AMQP-заголовков →.span присоединяется к общему трейсу.
"""

import os
import json
import asyncio
from collections import deque
from datetime import datetime, timezone

import httpx
import aio_pika
from fastapi import FastAPI, HTTPException

from obs import setup_logging, setup_tracing, setup_metrics
from opentelemetry.propagate import extract
from opentelemetry import trace as otel_trace
from prometheus_client import Counter

# ============================================================
# 1. КОНФИГУРАЦИЯ И OBSERVABILITY
# ============================================================
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "notification-1")
log = setup_logging(INSTANCE_NAME)
tracer = setup_tracing(INSTANCE_NAME)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))
SERVICE_PORT = int(os.getenv("PORT", "8000"))

# Бизнес-метрика для дашборда под нагрузкой
notifications_sent_total = Counter(
    'notifications_sent_total', 'Total notifications sent', ['type'])

rabbitmq_connection = None
rabbitmq_channel = None

# ============================================================
# 2. ХРАНИЛИЩЕ УВЕДОМЛЕНИЙ (для проверки в E2E)
# ============================================================
# maxlen — защита от роста памяти под нагрузкой 100 VU
notifications_log = deque(maxlen=1000)
# Идемпотентность: RabbitMQ даёт at-least-once, дубликаты возможны
processed_keys: set = set()


def current_trace_id() -> str:
    """trace_id активного спана — для связки уведомления с трейсом Jaeger."""
    ctx = otel_trace.get_current_span().get_span_context()
    return format(ctx.trace_id, "032x") if ctx.trace_id else None


def store_notification(order_id, ntype: str, message: str, extra: dict = None):
    record = {
        "order_id": order_id,
        "type": ntype,
        "message": message,
        "sent_at": datetime.now(timezone.utc).isoformat(),
        "trace_id": current_trace_id(),
        "instance": INSTANCE_NAME,
    }
    if extra:
        record.update(extra)
    notifications_log.append(record)
    notifications_sent_total.labels(type=ntype).inc()
    log.info(f"NOTIFICATION [{ntype}] order={order_id}: {message}")
    return record

# ============================================================
# 3. FASTAPI
# ============================================================
app = FastAPI(title="Notification Service", version="2.0.0")
setup_metrics(app)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "instance": INSTANCE_NAME,
        "rabbitmq": rabbitmq_channel is not None,
        "notifications_sent": len(notifications_log),
    }


@app.get("/notifications")
def list_notifications(limit: int = 20):
    """Последние уведомления — для демонстрации и E2E-проверки."""
    items = list(notifications_log)[-limit:]
    return {"count": len(notifications_log), "notifications": items}


@app.get("/notifications/{order_id}")
def get_notifications(order_id: int):
    """Уведомления по конкретному заказу — шаг E2E 'уведомление получено'."""
    items = [n for n in notifications_log if n["order_id"] == order_id]
    if not items:
        raise HTTPException(status_code=404,
                            detail=f"No notifications for order {order_id}")
    return {"order_id": order_id, "count": len(items), "notifications": items}

# ============================================================
# 4. RABBITMQ — подключение с retry
# ============================================================
async def connect_rabbitmq():
    global rabbitmq_connection, rabbitmq_channel
    for attempt in range(1, 11):
        try:
            rabbitmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbitmq_channel = await rabbitmq_connection.channel()
            await rabbitmq_channel.set_qos(prefetch_count=100)
            log.info("RabbitMQ: Connected")
            return
        except Exception as e:
            log.error(f"RabbitMQ connection failed (attempt {attempt}/10): {e}")
            await asyncio.sleep(3)

# ============================================================
# 5. ОБРАБОТЧИКИ СОБЫТИЙ
# ============================================================
async def handle_payment_completed(message: aio_pika.IncomingMessage):
    """PaymentCompleted → уведомление об успешной оплате."""
    async with message.process():
        ctx = extract(message.headers or {})   # продолжаем трейс Order → Payment
        with tracer.start_as_current_span("send_payment_notification", context=ctx) as span:
            event = json.loads(message.body.decode())
            order_id = event.get("orderId")
            transaction_id = event.get("transactionId")
            amount = event.get("amount")

            span.set_attribute("order_id", order_id)
            span.set_attribute("notification_type", "payment_completed")

            # --- Идемпотентность: не отправляем дважды ---
            dedup_key = f"completed:{transaction_id or order_id}"
            if dedup_key in processed_keys:
                log.info(f"Idempotency: duplicate notification {dedup_key} ignored")
                return
            processed_keys.add(dedup_key)

            store_notification(
                order_id, "payment_completed",
                f"Заказ {order_id} успешно оплачен на сумму {amount} руб.",
                {"transaction_id": transaction_id, "amount": amount},
            )


async def handle_payment_failed(message: aio_pika.IncomingMessage):
    """PaymentFailed → уведомление об отказе оплаты."""
    async with message.process():
        ctx = extract(message.headers or {})
        with tracer.start_as_current_span("send_failure_notification", context=ctx) as span:
            event = json.loads(message.body.decode())
            order_id = event.get("orderId")
            reason = event.get("reason", "unknown")

            span.set_attribute("order_id", order_id)
            span.set_attribute("notification_type", "payment_failed")

            dedup_key = f"failed:{order_id}:{reason}"
            if dedup_key in processed_keys:
                log.info(f"Idempotency: duplicate notification {dedup_key} ignored")
                return
            processed_keys.add(dedup_key)

            store_notification(
                order_id, "payment_failed",
                f"Оплата заказа {order_id} отклонена: {reason}",
                {"reason": reason},
            )


async def handle_order_cancelled(message: aio_pika.IncomingMessage):
    """OrderCancelled → уведомление об отмене заказа."""
    async with message.process():
        ctx = extract(message.headers or {})
        with tracer.start_as_current_span("send_cancel_notification", context=ctx) as span:
            event = json.loads(message.body.decode())
            order_id = event.get("orderId")
            reason = event.get("reason", "unknown")
            span.set_attribute("order_id", order_id)

            dedup_key = f"cancelled:{order_id}"
            if dedup_key in processed_keys:
                return
            processed_keys.add(dedup_key)

            store_notification(
                order_id, "order_cancelled",
                f"Заказ {order_id} отменён. Причина: {reason}",
                {"reason": reason},
            )

# ============================================================
# 6. ПОДПИСКИ: СОБСТВЕННЫЕ ОЧЕРЕДИ НА TOPIC EXCHANGE
# ============================================================
async def start_consumers():
    """
    КРИТИЧНО: своя очередь на exchange, а не общая work queue.
    Иначе Order и Notification делят сообщения (competing consumers).
    """
    if rabbitmq_channel is None:
        log.error("RabbitMQ channel not ready: consumers NOT started")
        return

    exchange = await rabbitmq_channel.declare_exchange(
        "payment_events", aio_pika.ExchangeType.TOPIC, durable=True)

    q_completed = await rabbitmq_channel.declare_queue(
        "notification.payment.completed", durable=True)
    await q_completed.bind(exchange, routing_key="payment.completed")
    await q_completed.consume(handle_payment_completed)

    q_failed = await rabbitmq_channel.declare_queue(
        "notification.payment.failed", durable=True)
    await q_failed.bind(exchange, routing_key="payment.failed")
    await q_failed.consume(handle_payment_failed)

    # Legacy-очередь отмены (прямая публикация, если появится)
    q_cancelled = await rabbitmq_channel.declare_queue("order_cancelled", durable=True)
    await q_cancelled.consume(handle_order_cancelled)

    log.info("RabbitMQ: Consumers started "
             "(notification.payment.completed, notification.payment.failed, order_cancelled)")

# ============================================================
# 7. CONSUL
# ============================================================
def register_in_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    registration = {
        "ID": service_id, "Name": "notification",
        "Address": INSTANCE_NAME, "Port": SERVICE_PORT,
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

# ============================================================
# 8. ЗАПУСК
# ============================================================
@app.on_event("startup")
async def on_startup():
    register_in_consul()
    await connect_rabbitmq()
    await start_consumers()


@app.on_event("shutdown")
async def on_shutdown():
    deregister_from_consul()
    if rabbitmq_connection:
        await rabbitmq_connection.close()
    log.info("Notification service stopped")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)