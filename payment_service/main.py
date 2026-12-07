"""
Payment-сервис — имитация платёжной системы.
Saga: слушает order_created → публикует payment_completed / payment_failed.
Трассировка: extract из AMQP-заголовков, inject при публикации обратно.
"""

import os
import json
import random
import asyncio
import uuid
from datetime import datetime, timezone
from typing import Optional

import httpx
import aio_pika
from fastapi import FastAPI
import grpc
from concurrent import futures
import payment_pb2
import payment_pb2_grpc

from obs import setup_logging, setup_tracing, setup_metrics
from opentelemetry.propagate import inject, extract

# ============================================================
# 1. КОНФИГУРАЦИЯ
# ============================================================
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "payment-1")
log = setup_logging(INSTANCE_NAME)
tracer = setup_tracing(INSTANCE_NAME)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")

# Вероятность успеха: 1.0 для E2E/нагрузки, 0.7 для демонстрации отказов
SUCCESS_RATE = float(os.getenv("SUCCESS_RATE", "0.7"))
FORCE_FAIL = os.getenv("FORCE_FAIL", "false").lower() == "true"
# Имитация задержки обработки платежа (сек)
PROCESSING_DELAY = float(os.getenv("PAYMENT_DELAY_SEC", "1.0"))

CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))
SERVICE_PORT = int(os.getenv("PORT", "8000"))

rabbitmq_connection = None
rabbitmq_channel = None

# ============================================================
# 2. gRPC SERVER (синхронный контракт из ЛР по gRPC)
# ============================================================
class PaymentServicer(payment_pb2_grpc.PaymentServiceServicer):
    def CheckPaymentStatus(self, request, context):
        log.info(f"gRPC CheckPaymentStatus: order={request.order_id}, amount={request.amount}")
        if request.simulate_failure:
            log.error(f"gRPC: simulating failure for order {request.order_id}")
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details("Payment service unavailable (simulated)")
            return payment_pb2.PaymentResponse()

        transaction_id = str(uuid.uuid4())
        log.info(f"gRPC SUCCESS: order={request.order_id}, tx={transaction_id}")
        return payment_pb2.PaymentResponse(
            transaction_id=transaction_id,
            status="SUCCESS",
            message="Payment processed successfully",
        )


def serve_grpc():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentServicer(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    log.info("gRPC server started on port 50051")
    return server

# ============================================================
# 3. FASTAPI
# ============================================================
app = FastAPI(title="Payment Service", version="2.0.0")
setup_metrics(app)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "instance": INSTANCE_NAME,
        "rabbitmq": rabbitmq_channel is not None,
    }

# ============================================================
# 4. RABBITMQ
# ============================================================
async def connect_rabbitmq():
    global rabbitmq_connection, rabbitmq_channel
    for attempt in range(1, 11):
        try:
            rabbitmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbitmq_channel = await rabbitmq_connection.channel()
            await rabbitmq_channel.set_qos(prefetch_count=100)
            for q in ("order_created", "payment_completed", "payment_failed"):
                await rabbitmq_channel.declare_queue(q, durable=True)
            log.info("RabbitMQ: Connected and queues declared")
            return
        except Exception as e:
            log.error(f"RabbitMQ connection failed (attempt {attempt}/10): {e}")
            await asyncio.sleep(3)


async def publish_event(queue_name: str, event: dict):
    """Публикация в topic exchange: каждый сервис-подписчик получит свою копию."""
    if rabbitmq_channel is None:
        log.error(f"Channel not ready, cannot publish to {queue_name}")
        return

    exchange = await rabbitmq_channel.declare_exchange(
        "payment_events", aio_pika.ExchangeType.TOPIC, durable=True
    )

    headers = {}
    inject(headers)   # W3C traceparent → трейс продолжается в подписчиках

    routing_key = "payment.completed" if queue_name == "payment_completed" else "payment.failed"

    message = aio_pika.Message(
        body=json.dumps(event).encode(),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        headers=headers,
    )
    await exchange.publish(message, routing_key=routing_key)
    log.info(f"RabbitMQ: Published {routing_key} for order {event.get('orderId')} with trace context")

# ============================================================
# 5. SAGA: ОБРАБОТКА OrderCreated
# ============================================================
async def handle_order_created(message: aio_pika.IncomingMessage):
    async with message.process():
        ctx = extract(message.headers or {})   # ← продолжаем трейс Order
        with tracer.start_as_current_span("process_payment", context=ctx) as span:
            event = json.loads(message.body.decode())
            order_id = event.get("orderId")
            total_amount = event.get("totalAmount", 0)

            span.set_attribute("order_id", order_id)
            span.set_attribute("amount", total_amount)
            log.info(f"Received OrderCreated for order {order_id}, amount={total_amount}")

            await asyncio.sleep(PROCESSING_DELAY)   # имитация обработки

            if FORCE_FAIL or total_amount < 0:
                success, reason = False, "Payment declined (forced failure)"
            else:
                success = random.random() < SUCCESS_RATE
                reason = None if success else "Insufficient funds"

            span.set_attribute("payment_success", success)

            if success:
                transaction_id = str(uuid.uuid4())
                span.set_attribute("transaction_id", transaction_id)
                log.info(f"Payment SUCCESS for order {order_id}, tx={transaction_id}")
                await publish_event("payment_completed", {
                    "orderId": order_id,
                    "transactionId": transaction_id,
                    "amount": total_amount,
                    "processedAt": datetime.now(timezone.utc).isoformat(),
                })
            else:
                span.set_attribute("failure_reason", reason)
                log.error(f"Payment FAILED for order {order_id}, reason={reason}")
                await publish_event("payment_failed", {
                    "orderId": order_id,
                    "reason": reason,
                    "amount": total_amount,
                })


async def start_consumers():
    if rabbitmq_channel is None:
        log.error("RabbitMQ channel not ready: consumers NOT started")
        return
    queue_created = await rabbitmq_channel.declare_queue("order_created", durable=True)
    await queue_created.consume(handle_order_created)
    log.info("RabbitMQ: Consumers started (order_created)")

# ============================================================
# 6. CONSUL
# ============================================================
def register_in_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    registration = {
        "ID": service_id, "Name": "payment", "Address": INSTANCE_NAME, "Port": SERVICE_PORT,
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
# 7. ЗАПУСК
# ============================================================
grpc_server = None


@app.on_event("startup")
async def on_startup():
    global grpc_server
    register_in_consul()
    await connect_rabbitmq()
    await start_consumers()
    grpc_server = serve_grpc()


@app.on_event("shutdown")
async def on_shutdown():
    deregister_from_consul()
    if rabbitmq_connection:
        await rabbitmq_connection.close()
    if grpc_server:
        grpc_server.stop(0)
    log.info("Payment service stopped")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)