# API модерации объявлений

## Запуск

Проверено на Python 3.13. Выполни команды из корня репозитория.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-migrations.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
fastapi dev
```

В `requirements-migrations.txt` уже перечислены зависимости `yandex-pgmigrate`.
Флаг `--no-deps` позволяет использовать `psycopg2-binary` без сборки `psycopg2`.
По умолчанию приложение подключается к базе `hw` на `localhost:5435`.
Для другого подключения укажи `DATABASE_URL` и обнови `conn` в `db/migrations.yml`.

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

## Тесты

Для интеграционных тестов нужен запущенный PostgreSQL с применённой миграцией.
Фикстуры создают свои записи и удаляют их после тестов.

```bash
python -m pip install -r requirements-dev.txt
python -m pytest tests
```
