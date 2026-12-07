"""
E2E-тест ЛР9: полный бизнес-процесс marketplace.
Регистрация -> Логин -> Каталог -> Заказ -> асинхронная оплата (Saga)
-> статус CONFIRMED -> аналитика обновлена.
Запуск: python e2e_test.py   (exit code 0 = PASS, 1 = FAIL)
"""

import sys
import time

import requests

GATEWAY = "http://localhost:8080"
TIMEOUT = 15     # максимум ожидания асинхронных шагов, сек
POLL = 1.5       # интервал опроса, сек

FAILURES = []


def check(name, ok, details=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {details}" if details else ""))
    if not ok:
        FAILURES.append(name)
    return ok


def wait_for(fn, predicate, desc):
    """Опрос fn(), пока predicate не станет истинным или не истечёт TIMEOUT."""
    deadline = time.time() + TIMEOUT
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if predicate(last):
                return last
        except Exception:
            pass
        time.sleep(POLL)
    print(f"  [FAIL] Не дождался: {desc} (последнее значение: {last})")
    FAILURES.append(desc)
    return None


def finish():
    print("\n" + "=" * 64)
    if FAILURES:
        print(f"E2E TEST: FAIL ({len(FAILURES)}): {', '.join(FAILURES)}")
        sys.exit(1)
    print("E2E TEST: PASS — все 7 шагов бизнес-процесса выполнены")
    sys.exit(0)


def main():
    print("=" * 64)
    print("E2E TEST: Marketplace — полный бизнес-процесс")
    print("=" * 64)

    username = f"e2e_user_{int(time.time())}"   # уникальный -> тест перезапускаем
    password = "testpass123"

    # 1. Регистрация
    print(f"\n[1/7] Регистрация пользователя {username}...")
    r = requests.post(f"{GATEWAY}/auth/register", timeout=10,
                      json={"username": username, "password": password, "role": "customer"})
    check("регистрация", r.status_code in (200, 201), f"HTTP {r.status_code}")
    if r.status_code not in (200, 201):
        finish()

    # 2. Логин
    print("\n[2/7] Логин и получение JWT...")
    r = requests.post(f"{GATEWAY}/auth/login", timeout=10,
                      json={"username": username, "password": password})
    check("логин", r.status_code == 200, f"HTTP {r.status_code}")
    if r.status_code != 200:
        finish()
    auth = {"Authorization": f"Bearer {r.json()['access_token']}"}

    # 3. Каталог
    print("\n[3/7] Просмотр товаров (GET /catalog/products)...")
    r = requests.get(f"{GATEWAY}/catalog/products", headers=auth, timeout=10)
    check("каталог", r.status_code == 200, f"HTTP {r.status_code}")
    product_id, price = 1, 100.0
    if r.status_code == 200:
        data = r.json()
        products = data.get("products") if isinstance(data, dict) else data
        if isinstance(products, list) and products:
            product_id = products[0].get("id", products[0].get("product_id", 1))
            price = float(products[0].get("price", 100.0))
        print(f"  Выбран товар: id={product_id}, price={price}")

    # Снимок аналитики ДО заказа
    paid_before = requests.get(f"{GATEWAY}/analytics/summary", timeout=10).json().get("paid_orders", 0)

    # 4. Создание заказа
    print("\n[4/7] Создание заказа (POST /order/orders)...")
    r = requests.post(f"{GATEWAY}/order/orders", headers=auth, timeout=10,
                      json={"user_id": username,
                            "items": [{"product_id": product_id, "quantity": 2, "price": price}]})
    check("заказ создан", r.status_code == 201, f"HTTP {r.status_code}: {r.text[:120]}")
    if r.status_code != 201:
        finish()
    order_id = r.json()["order_id"]
    print(f"  Order ID: {order_id}")

    # 5. Ожидание события PaymentCompleted через брокер
    print("\n[5/7] Ожидание события PaymentCompleted (order -> RabbitMQ -> payment -> order)...")
    t0 = time.time()
    order = wait_for(
        lambda: requests.get(f"{GATEWAY}/order/orders/{order_id}", headers=auth, timeout=10).json(),
        lambda o: o.get("status") == "CONFIRMED",
        "статус заказа CONFIRMED",
    )
    if order:
        print(f"  Событие оплаты получено за {time.time() - t0:.1f} с")

    # 6. Проверка статуса
    print("\n[6/7] Проверка статуса заказа...")
    if order:
        check("статус CONFIRMED", True, f"transaction_id={order.get('transaction_id')}")
    else:
        check("статус CONFIRMED", False)

    # 7. Аналитика
    print("\n[7/7] Ожидание обновления аналитики (Kafka -> analytics)...")
    summary = wait_for(
        lambda: requests.get(f"{GATEWAY}/analytics/summary", timeout=10).json(),
        lambda s: s.get("paid_orders", 0) > paid_before,
        "рост paid_orders в аналитике",
    )
    if summary:
        check("аналитика обновлена", True,
              f"paid_orders: {paid_before} -> {summary.get('paid_orders')}, "
              f"revenue={summary.get('total_revenue')}")

    finish()


if __name__ == "__main__":
    main()