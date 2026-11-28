import json
import os
import time
from datetime import datetime, timezone
from typing import Dict

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"

# Кэш идемпотентности в памяти воркера: {job_id: event_dict}
processed_jobs: Dict[str, dict] = {}


def process_task(payload: str) -> str:
    """Имитация тяжёлой обработки (например, генерация отчёта или рендеринг)."""
    time.sleep(2.5)
    return f"PROCESSED: {payload.upper()} (len={len(payload)})"


def main():
    while True:
        try:
            params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=60)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()

            channel.queue_declare(queue=TASKS_QUEUE, durable=True)
            channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                data = json.loads(body.decode("utf-8"))
                job_id = data["id"]
                payload = data["payload"]

                print(f"[Service B] Получена задача {job_id}: '{payload}'", flush=True)

                # Проверка идемпотентности (защита от дублей)
                if job_id in processed_jobs:
                    print(f"[Service B] Дубль задачи {job_id}! Повторно публикуем готовый результат.", flush=True)
                    event = processed_jobs[job_id]
                else:
                    result_text = process_task(payload)
                    event = {
                        "id": job_id,
                        "result": result_text,
                        "completedAt": datetime.now(timezone.utc).isoformat(),
                    }
                    processed_jobs[job_id] = event

                # Публикуем факт завершения в очередь results
                ch.basic_publish(
                    exchange="",
                    routing_key=RESULTS_QUEUE,
                    body=json.dumps(event),
                    properties=pika.BasicProperties(
                        delivery_mode=pika.DeliveryMode.Persistent,
                        message_id=job_id,
                    ),
                )

                print(f"[Service B] Задача {job_id} выполнена и отправлена в '{RESULTS_QUEUE}'", flush=True)

                # Подтверждаем обработку только ПОСЛЕ публикации результата
                ch.basic_ack(delivery_tag=method.delivery_tag)

            print("[Service B] Ожидание задач в очереди 'tasks'...", flush=True)
            channel.basic_consume(queue=TASKS_QUEUE, on_message_callback=callback)
            channel.start_consuming()
        except Exception as e:
            print(f"[Service B] Потеряно соединение ({e}), реконнект через 3с...", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    main()
