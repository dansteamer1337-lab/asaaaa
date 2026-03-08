import os
import json
import logging
import time
import asyncpg
import pika

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

RABBIT_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
RABBIT_PORT = int(os.environ.get("RABBITMQ_PORT", "5672"))
RABBIT_USER = os.environ.get("RABBITMQ_USER", "guest")
RABBIT_PASSWORD = os.environ.get("RABBITMQ_PASSWORD", "guest")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "tasks")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.environ.get("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.environ.get("POSTGRES_USER", "app")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "app")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "appdb")

def get_db():
    return asyncpg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        database=POSTGRES_DB
    )

def process_task(body):
    try:
        data = json.loads(body)
        task_type = data.get("type")
        payload = data.get("payload", {})
        if task_type == "process_order":
            logger.info("Processing order: %s", payload.get("order_id"))
            time.sleep(0.5)
            return True
        if task_type == "sync_stats":
            logger.info("Syncing stats: %s", payload)
            time.sleep(0.2)
            return True
        logger.warning("Unknown task type: %s", task_type)
        return False
    except Exception as e:
        logger.exception("Task failed: %s", e)
        return False

def callback(ch, method, properties, body):
    try:
        if process_task(body):
            ch.basic_ack(delivery_tag=method.delivery_tag)
        else:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    except Exception as e:
        logger.exception(str(e))
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

def main():
    while True:
        try:
            credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASSWORD)
            params = pika.ConnectionParameters(
                host=RABBIT_HOST,
                port=RABBIT_PORT,
                credentials=credentials,
                heartbeat=600,
                blocked_connection_timeout=300
            )
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.queue_declare(queue=QUEUE_NAME, durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=callback)
            logger.info("Worker started, waiting for messages")
            ch.start_consuming()
        except Exception as e:
            logger.exception("Connection error: %s", e)
            time.sleep(5)

if __name__ == "__main__":
    main()
