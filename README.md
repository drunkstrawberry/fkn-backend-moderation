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

API и воркер используют один Redis. Адрес по умолчанию — `redis://localhost:6379/0`,
переопределить его можно через `REDIS_URL`.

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

Модель ждёт от 100 мс до 6 с перед каждой оценкой. `/predict` проверяет данные
из тела запроса заново, так как у одного `item_id` могут быть разные входные данные.

## POST /simple_predict

Передай положительный целочисленный `item_id` как query-параметр. Репозиторий ищет
ответ в Redis. При промахе он читает статус продавца и количество изображений из
`items` и `users`, вызывает модель и сохраняет ответ на 5 минут.

Для проверки на пустой базе после миграции добавь продавца и его объявление.

```bash
docker compose exec -T postgres psql -U postgres -d hw <<'SQL'
INSERT INTO users (id, first_name, last_name, is_verified, violations_qty)
VALUES (1, 'Иван', 'Иванов', false, 0);
INSERT INTO items (id, seller_id, name, description, category, images_qty)
VALUES (42, 1, 'Велосипед', 'В хорошем состоянии', 3, 0);
SQL
for i in 1 2; do
  curl -s -w '\n%{time_total} с\n' -X POST 'http://127.0.0.1:8000/simple_predict?item_id=42'
done
```

Оба запроса вернут `true`. Второй получит ответ без обращения к PostgreSQL и модели.
Если нарушений нет, ручка возвращает `false`. Такой ответ тоже кэшируется.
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

При запросе `/moderation_result/{task_id}` репозиторий сначала проверяет Redis.
Если ключа нет, он читает результат из PostgreSQL и кэширует его на 5 минут для
`completed` и `failed` или на 5 секунд для `pending`. При смене статуса воркер
сразу удаляет старый ключ. При ошибке чтения Redis сервис обращается к PostgreSQL.

## POST /close

```bash
curl -i -X POST 'http://127.0.0.1:8000/close?item_id=42'
```

Метод ставит `items.is_closed = true`, удаляет все задачи объявления из
`moderation_results` и очищает кэш по объявлению и его задачам. Успех и повторное
закрытие возвращают `204`, неверный идентификатор — `400`, неизвестное объявление — `404`.
Если Redis недоступен при удалении, транзакция откатывается и API возвращает `503`.

После закрытия `/simple_predict`, `/async_predict` и запросы старых результатов
возвращают `404`. Воркер пропускает оставшиеся в очереди события этого объявления.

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

Запускай из корня репозитория в активированной `.venv`. Для юнит-тестов Docker не нужен.

```bash
python -m pip install -r requirements-dev.txt
pytest -m "not integration"
```

Интеграционные тесты используют PostgreSQL и Redis. Используй отдельную тестовую базу
без чужих событий в outbox и останови relay и воркер на время проверки.
Клиенты Kafka в этих тестах заменены моками.

```bash
python -m pip install --no-deps -r requirements-migrations.txt
docker compose up -d --wait postgres redis
pgmigrate -d db -t latest migrate
pytest -m integration
```

Команда `pytest` запускает обе группы тестов сервиса из `tests/`.
