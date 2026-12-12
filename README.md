# API модерации объявлений

## Запуск

Проверено на Python 3.13. Выполни команды из корня репозитория.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-migrations.txt
docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Запусти каждый процесс в отдельном терминале с активированной `.venv`.

| Процесс | Команда |
| --- | --- |
| API | `fastapi dev` |
| Outbox relay | `python -m jobs.outbox_relay` |
| Воркер модерации | `python -m jobs.moderation_worker` |

В `requirements-migrations.txt` уже перечислены зависимости `yandex-pgmigrate`.
Флаг `--no-deps` позволяет использовать `psycopg2-binary` без сборки `psycopg2`.
По умолчанию приложение подключается к базе `hw` на `localhost:5435`.
Для другого подключения укажи `DATABASE_URL` и обнови `conn` в `db/migrations.yml`.

Адрес брокера по умолчанию — `localhost:9092`. Его можно изменить через
`KAFKA_BOOTSTRAP_SERVERS`. Redpanda Console доступна на `http://localhost:8080`.

OpenAPI доступна по адресу `http://127.0.0.1:8000/docs`. `GET /` возвращает
`{"message": "Hello World"}`.

## POST /predict

Все семь полей JSON обязательны. API проверяет типы без преобразования значений,
отклоняет неизвестные поля и принимает только неотрицательное количество изображений.

```bash
curl http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":42,"name":"Велосипед","description":"В хорошем состоянии","category":3,"images_qty":0}'
```

Ответ на этот запрос — `true`.

| Код | Тело ответа |
| --- | --- |
| 200 | Булево значение. `true` означает нарушение и возвращается для неподтверждённого продавца при нуле изображений. Для подтверждённого продавца или объявления с изображениями возвращается `false`. |
| 400 | Объект с массивом `detail`. У каждой ошибки есть путь к полю (`loc`), сообщение (`msg`) и тип (`type`). |
| 500 | `{"detail":"Не удалось проверить объявление"}`. Подробности исключения записываются в журнал сервиса. |

HTTP-обработчик принимает запрос и вызывает сервис. Сервис применяет правило модерации,
а репозиторий хранит порог для неподтверждённых продавцов в коде.

## POST /simple_predict

Передай положительный целочисленный `item_id` как query-параметр. Обработчик
читает статус продавца и количество изображений одним запросом к `items` и `users`,
затем применяет то же правило модерации, что и `/predict`.

Для проверки на пустой базе после миграции добавь продавца и его объявление.

```bash
docker compose exec -T postgres psql -U postgres -d hw <<'SQL'
INSERT INTO users (id, first_name, last_name, is_verified, violations_qty)
VALUES (1, 'Иван', 'Иванов', false, 0);
INSERT INTO items (id, seller_id, name, description, category, images_qty)
VALUES (42, 1, 'Велосипед', 'В хорошем состоянии', 3, 0);
SQL
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=42'
```

Ответ будет `true`. Если нарушений нет, ручка возвращает `false`.
При некорректном или пропущенном `item_id` код ответа — `400`,
при отсутствии объявления — `404`, при ошибке сервиса — `500`.

## Асинхронная модерация

```bash
curl -X POST http://127.0.0.1:8000/async_predict \
  -H 'Content-Type: application/json' -d '{"item_id":42}'
# HTTP 202: {"task_id":1,"status":"pending"}

curl http://127.0.0.1:8000/moderation_result/1
# {"task_id":1,"status":"completed","is_violation":true,"error_message":null}
```

В запросе результата подставь полученный `task_id`. Пока воркер не закончит работу,
статус будет `pending`. При ошибке статус станет `failed`, а причина появится
в `error_message`. Для неизвестного объявления или задачи API вернёт `404`,
для некорректного идентификатора — `400`.

API сохраняет задачу и событие одной транзакцией PostgreSQL. Relay отправляет событие
с ключом `item_id`. Если процесс завершится между публикацией и коммитом, relay
может повторить отправку. Воркер пропускает повторы по `event_id` и коммитит offset
после сохранения результата или отправки в DLQ и записи статуса `failed`.
Запись в DLQ тоже может повториться при сбое между подтверждением Kafka и коммитом БД.

## Аудит и мониторинг

Успешные решения `/predict` и `/simple_predict` дописываются в
`logs/predictions.jsonl` через `BackgroundTasks`. Если процесс остановится сразу
после ответа, аудит-запись может потеряться. Задачи модерации сохраняются в
PostgreSQL до ответа, чтобы пережить перезапуск API и недоступность Kafka.

Монитор запускается командой `python -m jobs.moderation_monitor`. Для запуска
раз в пять минут добавь строку из `jobs/crontab.example` через `crontab -e`, заменив
путь на абсолютный путь к репозиторию. Метрики и ошибки подключения дописываются в
`logs/moderation_monitor.log`. Возраст самой старой задачи или записи равен
`null`, если очередь пуста. Флаг `alert` включается, когда самой старой ожидающей
задаче больше 600 секунд.

## Тесты

Для интеграционных тестов нужен запущенный PostgreSQL с применённой миграцией.
Фикстуры создают свои записи и удаляют их после тестов. Producer и consumer в
тестах замоканы, поэтому для них достаточно запустить `docker compose up -d --wait postgres`.

```bash
python -m pip install -r requirements-dev.txt
python -m pytest tests
```
