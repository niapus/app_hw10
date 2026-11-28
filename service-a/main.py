import json
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Dict, Optional

import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"

# Хранилище состояний в памяти: {job_id: {...}}
jobs_store: Dict[str, Dict[str, Any]] = {}
store_lock = threading.Lock()


class JobRequest(BaseModel):
    payload: str


def get_connection() -> pika.BlockingConnection:
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=60)
    return pika.BlockingConnection(params)


def consume_results():
    """Фоновый поток: слушает очередь results и обновляет статус задач в памяти."""
    while True:
        try:
            connection = get_connection()
            channel = connection.channel()
            channel.queue_declare(queue=TASKS_QUEUE, durable=True)
            channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
            channel.basic_qos(prefetch_count=1)

            def on_result(ch, method, properties, body):
                data = json.loads(body.decode("utf-8"))
                job_id = data.get("id")
                with store_lock:
                    if job_id in jobs_store:
                        jobs_store[job_id]["status"] = "DONE"
                        jobs_store[job_id]["result"] = data.get("result")
                        jobs_store[job_id]["completedAt"] = data.get("completedAt")
                ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=RESULTS_QUEUE, on_message_callback=on_result)
            channel.start_consuming()
        except Exception as e:
            print(f"[Service A] Ошибка подключения к RabbitMQ ({e}), реконнект через 3с...")
            time.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    thread = threading.Thread(target=consume_results, daemon=True)
    thread.start()
    yield


app = FastAPI(title="Service A - Job Producer", lifespan=lifespan)


@app.post("/jobs", status_code=202)
def create_job(req: JobRequest):
    job_id = str(uuid.uuid4())
    message = {"id": job_id, "payload": req.payload}

    with store_lock:
        jobs_store[job_id] = {
            "id": job_id,
            "payload": req.payload,
            "status": "ACCEPTED",
            "result": None,
            "completedAt": None,
        }

    connection = get_connection()
    channel = connection.channel()
    channel.queue_declare(queue=TASKS_QUEUE, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=TASKS_QUEUE,
        body=json.dumps(message),
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=job_id,
        ),
    )
    connection.close()

    return {"id": job_id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    with store_lock:
        job = jobs_store.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job
