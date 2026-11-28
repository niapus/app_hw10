Запуск



```bash

docker compose up --build

```


Проверка (curl)



1. Отправка задачи (мгновенный `202`):

```bash

curl -i -X POST http://localhost:8000/jobs \\

&#x20; -H "Content-Type: application/json" \\

&#x20; -d '{"payload": "hello rabbitmq"}'

```

Ожидаемый ответ:

```http

HTTP/1.1 202 Accepted

{"id":"<JOB_ID>","status":"ACCEPTED"}

```



2. Проверка через ~3 секунды:

```bash

curl -s http://localhost:8000/jobs/<JOB\_ID>

```

Ожидаемый ответ:

```json

{

&#x20; "id": "<JOB_ID>",

&#x20; "payload": "hello rabbitmq",

&#x20; "status": "DONE",

&#x20; "result": "PROCESSED: HELLO RABBITMQ (len=14)",

&#x20; "completedAt": "2026-11-21T17:15:04.123456+00:00"

}

```

Очереди в RabbitMQ UI


1. Откройте http://localhost:15672 (логин/пароль: `guest` / `guest`).

2. Перейдите во вкладку Queues and Streams:

&#x20;  - `tasks` — очередь входящих задач (Service A → Service B).

&#x20;  - `results` — очередь событий `JobCompleted` (Service B → Service A).


Ответы на вопросы



Почему POST отвечает 202?  

Код `202` означает, что запрос принят в работу, но результат ещё не готов. Это освобождает клиента от ожидания долгой операции и исключает HTTP-таймауты.


Что будет, если Service-B упадёт в середине обработки?

При падении контейнера не подтверждённое сообщение автоматически вернётся в очередь и будет обработано заново после рестарта.


Как обработчик защищён от дублей?

Service B хранит ID выполненных задач в памяти и пропускает повторный запуск логики при дубле.
