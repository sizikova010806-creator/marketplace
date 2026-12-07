"""
Auth-сервис — регистрация, вход, выдача JWT.
In-memory хранилище пользователей.
"""

import os
import time
import httpx
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional

import jwt
from fastapi import FastAPI, HTTPException, Depends, status, Request, Response
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.openapi.docs import get_swagger_ui_html
from passlib.context import CryptContext
from pydantic import BaseModel

# Observability импорты (ВСЕ сразу, чтобы избежать NameError)
from obs import setup_logging, setup_tracing, setup_metrics

# ============================================================
# 1. КОНФИГУРАЦИЯ И OBSERVABILITY
# ============================================================

SECRET_KEY = os.getenv("JWT_SECRET", "super-secret-key-change-me")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60

INSTANCE_NAME = os.getenv("INSTANCE_NAME", "auth-1")

log = setup_logging(INSTANCE_NAME)
tracer = setup_tracing(INSTANCE_NAME)

# ============================================================
# 2. IN-MEMORY ХРАНИЛИЩЕ
# ============================================================
# users = { "username": {"username": "...", "password_hash": "...", "role": "..."} }
users_db: dict = {}

# ============================================================
# 3. УТИЛИТЫ
# ============================================================

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
security = HTTPBearer()

def hash_password(password: str) -> str:
    return pwd_context.hash(password)

def verify_password(plain: str, hashed: str) -> bool:
    return pwd_context.verify(plain, hashed)

def create_access_token(username: str, role: str) -> str:
    """Создаёт JWT-токен с обязательными claims: sub, role, exp."""
    payload = {
        "sub": username,
        "role": role,
        "iat": datetime.now(timezone.utc),
        "exp": datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES),
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

def decode_token(token: str) -> dict:
    """Проверяет и декодирует JWT."""
    try:
        return jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token")

# ============================================================
# 4. МОДЕЛИ ЗАПРОСОВ
# ============================================================
class RegisterRequest(BaseModel):
    username: str
    password: str
    role: str = "user"

class LoginRequest(BaseModel):
    username: str
    password: str

# ============================================================
# 5. ПРИЛОЖЕНИЕ FASTAPI
# ============================================================

app = FastAPI(
    title="Auth Service",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    openapi_url="/openapi.json",
    root_path="/auth",
)

# Инициализация метрик (добавляет middleware и endpoint /metrics)
setup_metrics(app)

@app.get("/docs", include_in_schema=False)
async def custom_swagger_ui_html():
    return get_swagger_ui_html(
        openapi_url="/auth/openapi.json",
        title="Auth Service — Swagger UI",
    )

@app.get("/health")
def health():
    return {"status": "ok", "instance": INSTANCE_NAME}

@app.post("/register", status_code=201)
def register(req: RegisterRequest):
    """Регистрация нового пользователя с ролью."""
    if req.username in users_db:
        raise HTTPException(status_code=400, detail="User already exists")
    if len(req.password) < 4:
        raise HTTPException(status_code=400, detail="Password too short")

    users_db[req.username] = {
        "username": req.username,
        "password_hash": hash_password(req.password),
        "role": req.role,
    }
    return {"message": "User registered", "username": req.username, "role": req.role}

@app.post("/login")
def login(req: LoginRequest):
    """Вход — возвращает JWT-токен."""
    user = users_db.get(req.username)
    if not user or not verify_password(req.password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="Invalid credentials")

    token = create_access_token(req.username, user["role"])
    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in": ACCESS_TOKEN_EXPIRE_MINUTES * 60,
    }

# ============================================================
# ЭНДПОИНТ ДЛЯ API GATEWAY (Nginx)
# ============================================================
@app.get("/verify")
def verify_token(request: Request, response: Response):
    """
    Эндпоинт для Gateway. Nginx передает сюда токен.
    Возвращает заголовки X-User-Id и X-User-Role.
    """
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization header")
    
    token = auth_header.split(" ")[1]
    payload = decode_token(token)
    
    response.headers["X-User-Id"] = str(payload.get("sub"))
    response.headers["X-User-Role"] = str(payload.get("role"))
    
    return {"status": "ok"}

# ============================================================
# 6. РЕГИСТРАЦИЯ В CONSUL
# ============================================================

CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))
SERVICE_PORT = int(os.getenv("PORT", "8000"))

def register_in_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    registration = {
        "ID": service_id,
        "Name": "auth",
        "Address": INSTANCE_NAME,
        "Port": SERVICE_PORT,
        "Check": {
            "HTTP": f"http://{INSTANCE_NAME}:{SERVICE_PORT}/health",
            "Interval": "10s",
            "Timeout": "3s",
        },
    }
    url = f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/agent/service/register"
    try:
        response = httpx.put(url, json=registration, timeout=5.0)
        log.info(f"Consul: Registered {service_id}: {response.status_code}")
    except Exception as e:
        log.error(f"Consul: Registration failed: {e}")

def deregister_from_consul():
    service_id = f"{INSTANCE_NAME}-{SERVICE_PORT}"
    url = f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/agent/service/deregister/{service_id}"
    try:
        httpx.put(url, timeout=5.0)
        log.info(f"Consul: Deregistered {service_id}")
    except Exception as e:
        log.error(f"Consul: Deregistration failed: {e}")

@app.on_event("startup")
def on_startup():
    register_in_consul()

@app.on_event("shutdown")
def on_shutdown():
    deregister_from_consul()

# ============================================================
# 7. ЗАПУСК
# ============================================================
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=SERVICE_PORT)