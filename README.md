# Курсотека

Курсова робота з дисципліни «Бази даних та інформаційні системи», варіант 24 «Онлайн-курси та викладачі».
Розподілена система збору, збереження та пошуку курсів, яка працює, коли вимкнено будь-яку з її баз.

## Запуск

Потрібен лише Docker Desktop (пам'яті для Docker: від 5 ГБ, місця на диску: від 15 ГБ).

```
docker compose up -d --build
```

Відкрийте http://localhost:8000, сторінка «Система», і пересуньте повзунок «Запис курсів».
Перший запуск завантажує образи баз, це кілька гігабайтів.

Якщо пам'яті мало, створіть файл `.env` з рядком `MONGO_CACHE_GB=0.25`.
Якщо порт 8000 зайнятий, додайте туди ж `PORT=8080`.

## Команди

| Що зробити | Команда |
|---|---|
| Запустити всі тести | `docker compose run --rm tests` |
| Вимкнути вузол 2 / повернути | `docker compose stop mongo2` / `docker compose start mongo2` |
| Вимкнути пошук, граф, кеш, чергу | `docker compose stop opensearch` (`graph`, `cache`, `queue`) |
| Кількість документів на вузлах | `docker compose run --rm tools status` |
| Журнал на диску: вимкнути / повернути | `docker compose run --rm tools journal off` / `on` |
| Видалити курси 2015 року / усі | `docker compose run --rm tools purge --year 2015` / `--all` |
| Звірити копії шардів | `docker compose run --rm tools repair` |
| Подивитися журнал воркера | `docker compose logs -f writer` |
| Консоль MongoDB | `docker compose exec mongo1 mongosh kursoteka` |
| Зупинити, дані лишаються | `docker compose down` |
| Зупинити й видалити дані | `docker compose down -v` |

Перед видаленням даних поставте повзунок запису на нуль: бази очищуються по черзі, а не одночасно.

## Будова

```
app/domain         модель курсу, кільце хешування, нормалізація тексту
app/application    команди (запис) і запити (читання), порти
app/adapters       MongoDB, OpenSearch, FalkorDB, Redis, файл на диску
app/resilience.py  запобіжник, повторні спроби, backpressure
app/api.py         процес backend: пошук, картки, статистика, інтерфейс
app/ingest_api.py  процес ingest: приймання курсів
app/writer.py      процес writer: черги -> бази
app/loadgen.py     процес loadgen: генератор, фонові читання і зміни
app/static         веб-інтерфейс
tests, bench       тести та вимірювання
```

## Вимірювання

`bench/load.py`, `bench/failures.py`, `bench/soak.py` запускаються з комп'ютера (потрібен Python 3.10+),
`docker compose run --rm bench bench.components` і `bench.shards` — у контейнері.
