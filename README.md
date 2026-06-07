# OpenFoodFacts Clustering — ЛР6: источник данных на PySpark (Cassandra)

Модель кластеризации продуктов OpenFoodFacts (k-means на PySpark) с источником
данных **Apache Cassandra** (вариант 8). На каждом запуске модель читает входные
данные из Cassandra и сразу по завершении пишет туда результаты.

Схема: **модель → источник данных (Cassandra)**.

## Что нового по сравнению с ЛР5
- источник переехал с CSV в Cassandra;
- модель читает `openfoodfacts.products` и пишет `openfoodfacts.product_clusters`
  через `spark-cassandra-connector` (запечён в образ);
- протокол взаимодействия и единый формат данных вынесены в `src/data/protocol.py`
  (см. `PROTOCOL.md`).

## Структура
```
src/
  data/protocol.py      # контракт модель<->источник (единый формат)
  data/cassandra_io.py  # реализация протокола для Cassandra
  data/loader.py        # чтение CSV (для первичной загрузки источника)
  features/preprocess.py# очистка + сборка признаков (id проносится сквозь)
  clustering/kmeans.py  # k-means
  spark/session.py      # конфигурация Spark + адрес Cassandra
main.py                 # модель: читает источник -> кластеризует -> пишет результат
scripts/
  download_data.py      # скачать выгрузку OpenFoodFacts
  seed_cassandra.py     # загрузить выборку CSV в Cassandra (разовый шаг)
db/init.cql             # keyspace + таблицы
docker-compose.yml      # cassandra -> init -> seed -> model
```

## Запуск (Docker)
```
python scripts/download_data.py        # OFF_MAX_ROWS=300000 для быстрого прогона
docker compose up --build
```
Порядок сервисов: `cassandra` (ждём healthy) → `cassandra-init` (создаёт схему) →
`seed` (грузит выборку в `products`) → `spark-job` (модель: читает, кластеризует,
пишет `product_clusters`).

Проверить результат:
```
docker exec -it off-cassandra cqlsh -e "SELECT code, cluster, run_ts FROM openfoodfacts.product_clusters LIMIT 10;"
```

## Тесты
```
pytest -q
```
Тесты не требуют запущенной Cassandra: обращение к источнику замокано, проверяется
корректность протокола, проброс `code` и сам конвейер кластеризации.

## Конфигурация
`config.ini`: параметры Spark, адрес Cassandra (`[cassandra] host/port`), доля
выборки и параметры k-means. Имена таблиц/колонок и список признаков — в
`src/data/protocol.py`.
