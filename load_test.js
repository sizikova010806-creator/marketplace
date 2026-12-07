import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

// Кастомные метрики
const loginDuration = new Trend('login_duration');
const orderDuration = new Trend('order_duration');
const catalogDuration = new Trend('catalog_duration');
const errorRate = new Rate('errors');

// Конфигурация нагрузки
export const options = {
  stages: [
    { duration: '30s', target: 10 },   // Разогрев: 0 → 10 VU
    { duration: '1m', target: 50 },    // Пик: 10 → 50 VU
    { duration: '30s', target: 100 },  // Максимум: 50 → 100 VU
    { duration: '30s', target: 0 },    // Остывание: 100 → 0 VU
  ],
  thresholds: {
    http_req_duration: ['p(95)<2000'],  // p95 < 2 сек
    errors: ['rate<0.1'],               // Ошибки < 10%
  },
};

// Получаем токен (регистрация + логин)
export function setup() {
  const username = `loadtest_${Date.now()}`;
  const password = 'testpass123';

  // 1. Регистрация
  const regRes = http.post('http://localhost:8080/auth/register', 
    JSON.stringify({
      username: username,
      password: password,
      role: 'customer'
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  check(regRes, {
    'setup: registration success': (r) => r.status === 201 || r.status === 409, // 409 = уже существует
  });

  // 2. Логин
  const loginRes = http.post('http://localhost:8080/auth/login',
    JSON.stringify({
      username: username,
      password: password
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  check(loginRes, {
    'setup: login success': (r) => r.status === 200,
  });

  const token = loginRes.json('access_token');
  return { token, username };
}

// Основной сценарий (выполняется каждым VU)
export default function (data) {
  const token = data.token;
  const username = data.username;
  const headers = {
    'Authorization': `Bearer ${token}`,
    'Content-Type': 'application/json',
  };

  // 1. Просмотр каталога
  const catalogRes = http.get('http://localhost:8080/catalog/products', { headers });
  catalogDuration.add(catalogRes.timings.duration);
  check(catalogRes, {
    'catalog: status 200': (r) => r.status === 200,
  });
  if (catalogRes.status !== 200) {
    errorRate.add(1);
  } else {
    errorRate.add(0);
  }

  sleep(0.5);

  // 2. Создание заказа
  const orderPayload = JSON.stringify({
    user_id: username,  // ← используем реальный username
    items: [{ product_id: 1, quantity: 1, price: 100.0 }],
  });

  const orderRes = http.post('http://localhost:8080/order/orders', orderPayload, { headers });
  orderDuration.add(orderRes.timings.duration);
  check(orderRes, {
    'order: status 201': (r) => r.status === 201,
  });
  if (orderRes.status !== 201) {
    errorRate.add(1);
  } else {
    errorRate.add(0);
  }

  sleep(1);
}