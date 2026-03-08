import os
import logging
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
import asyncpg
import uvicorn
import pika
from prometheus_client import make_asgi_app

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

pool = None

def publish_task(task_type: str, payload: dict):
    creds = pika.PlainCredentials(
        os.environ.get("RABBITMQ_USER", "guest"),
        os.environ.get("RABBITMQ_PASSWORD", "guest")
    )
    params = pika.ConnectionParameters(
        host=os.environ.get("RABBITMQ_HOST", "localhost"),
        port=int(os.environ.get("RABBITMQ_PORT", "5672")),
        credentials=creds
    )
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.queue_declare(queue=os.environ.get("QUEUE_NAME", "tasks"), durable=True)
    ch.basic_publish(
        exchange="",
        routing_key=os.environ.get("QUEUE_NAME", "tasks"),
        body=json.dumps({"type": task_type, "payload": payload}),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    conn.close()

async def get_pool():
    global pool
    if pool is None:
        pool = await asyncpg.create_pool(
            host=os.environ.get("POSTGRES_HOST", "localhost"),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            user=os.environ.get("POSTGRES_USER", "app"),
            password=os.environ.get("POSTGRES_PASSWORD", "app"),
            database=os.environ.get("POSTGRES_DB", "appdb"),
            min_size=1,
            max_size=10
        )
    return pool

@asynccontextmanager
async def lifespan(app: FastAPI):
    await get_pool()
    yield
    if pool:
        await pool.close()

app = FastAPI(title="Products API", lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/products")
async def get_products():
    p = await get_pool()
    try:
        rows = await p.fetch("SELECT id, name, price, created_at FROM products ORDER BY id")
        return [dict(r) for r in rows]
    except Exception as e:
        logger.exception(str(e))
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/products/{product_id}")
async def get_product(product_id: int):
    p = await get_pool()
    row = await p.fetchrow("SELECT id, name, price, created_at FROM products WHERE id = $1", product_id)
    if not row:
        raise HTTPException(status_code=404, detail="Product not found")
    return dict(row)

@app.post("/products")
async def create_product(name: str, price: float):
    p = await get_pool()
    row = await p.fetchrow(
        "INSERT INTO products (name, price) VALUES ($1, $2) RETURNING id, name, price, created_at",
        name, price
    )
    return dict(row)

@app.post("/tasks")
async def enqueue_task(task_type: str, background_tasks: BackgroundTasks):
    payload = {"source": "api"}
    background_tasks.add_task(publish_task, task_type, payload)
    return {"status": "queued", "type": task_type}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
