import json
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

REDIS_URL = "redis://redis:6379"
CACHE_TTL = 30
RATE_LIMIT_MAX = 10
RATE_LIMIT_TTL = 60
QUEUE_NAME = "orders:queue"

PRODUCTS_DB = {
    "1": {"id": "1", "name": "Teclado Mecânico", "price": 299.90, "stock": 42},
    "2": {"id": "2", "name": "Monitor Ultrawide", "price": 1899.00, "stock": 7},
    "3": {"id": "3", "name": "Mouse Gamer", "price": 189.50, "stock": 120},
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = await aioredis.from_url(
        REDIS_URL, encoding="utf-8", decode_responses=True
    )
    yield
    await app.state.redis.aclose()


app = FastAPI(title="redis-demo", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-Cache", "X-RateLimit-Remaining", "X-RateLimit-Reset"],
)


def get_redis(request: Request) -> aioredis.Redis:
    return request.app.state.redis


def client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For")
    return forwarded.split(",")[0].strip() if forwarded else request.client.host


@app.get("/products/{product_id}")
async def get_product(product_id: str, request: Request, response: Response):
    r = get_redis(request)
    key = f"cache:product:{product_id}"

    cached = await r.get(key)
    if cached:
        response.headers["X-Cache"] = "HIT"
        response.headers["X-Cache-TTL-Remaining"] = str(await r.ttl(key))
        return {"source": "cache", "data": json.loads(cached)}

    time.sleep(0.25)  # simula latência do banco
    product = PRODUCTS_DB.get(product_id)
    if not product:
        raise HTTPException(status_code=404, detail="Produto não encontrado")

    await r.setex(key, CACHE_TTL, json.dumps(product))
    response.headers["X-Cache"] = "MISS"
    response.headers["X-Cache-TTL-Remaining"] = str(CACHE_TTL)
    return {"source": "database", "data": product}


@app.delete("/products/{product_id}/cache")
async def invalidate_cache(product_id: str, request: Request):
    r = get_redis(request)
    deleted = await r.delete(f"cache:product:{product_id}")
    return {"invalidated": bool(deleted), "product_id": product_id}


class OrderRequest(BaseModel):
    customer: str
    items: list[dict]


@app.post("/orders", status_code=202)
async def create_order(order: OrderRequest, request: Request):
    r = get_redis(request)
    order_id = str(uuid.uuid4())

    payload = json.dumps({
        "order_id": order_id,
        "customer": order.customer,
        "items": order.items,
        "status": "queued",
        "created_at": datetime.utcnow().isoformat(),
    })

    queue_len = await r.lpush(QUEUE_NAME, payload)
    return {"order_id": order_id, "queue_length": queue_len}


@app.get("/orders/queue/status")
async def queue_status(request: Request):
    r = get_redis(request)
    return {"queue": QUEUE_NAME, "pending": await r.llen(QUEUE_NAME)}


@app.get("/data")
async def protected_data(request: Request, response: Response):
    r = get_redis(request)
    key = f"ratelimit:{client_ip(request)}"

    count = await r.incr(key)
    if count == 1:
        await r.expire(key, RATE_LIMIT_TTL)

    ttl = await r.ttl(key)
    remaining = max(0, RATE_LIMIT_MAX - count)

    response.headers["X-RateLimit-Limit"] = str(RATE_LIMIT_MAX)
    response.headers["X-RateLimit-Remaining"] = str(remaining)
    response.headers["X-RateLimit-Reset"] = str(ttl)

    if count > RATE_LIMIT_MAX:
        raise HTTPException(
            status_code=429,
            detail={"error": "Too Many Requests", "retry_after": ttl},
        )

    return {"request_number": count, "remaining": remaining, "resets_in": f"{ttl}s"}


@app.get("/data/stats")
async def rate_limit_stats(request: Request):
    r = get_redis(request)
    keys = await r.keys("ratelimit:*")
    stats = {}
    for k in keys:
        ip = k.replace("ratelimit:", "")
        count = int(await r.get(k) or 0)
        stats[ip] = {
            "requests": count,
            "remaining": max(0, RATE_LIMIT_MAX - count),
            "resets_in": f"{await r.ttl(k)}s",
        }
    return {"active_ips": len(stats), "stats": stats}


@app.get("/health")
async def health(request: Request):
    r = get_redis(request)
    try:
        await r.ping()
        return {"status": "ok"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))
