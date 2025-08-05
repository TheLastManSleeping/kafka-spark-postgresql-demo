

# Real-Time ETL Pipeline: Kafka ➔ Spark Streaming ➔ PostgreSQL

Этот проект представляет собой полноценный `docker-compose` стенд для демонстрации ETL-процесса (Extract, Transform, Load) с использованием Apache Kafka, Apache Spark Streaming и PostgreSQL.

## Архитектура и поток данных

Система реализует классический ETL-конвейер в потоковом режиме.

`[Event Emitter]` ➔ `[Kafka Topics]` ➔ `[Spark Streaming]` ➔ `[PostgreSQL]`

1.  **Event Emitter**: Генерирует "сырые" события в три разных топика Kafka (`user_clicks`, `page_views`, `orders`).
2.  **Apache Spark**: Запускает **одно** Streaming-задание на PySpark, которое:
      * Подписывается на все три топика.
      * Читает и парсит JSON-сообщения.
      * Трансформирует данные (например, преобразует типы).
      * Записывает каждый микро-батч в соответствующую таблицу в PostgreSQL.
3.  **PostgreSQL**: Реляционная база данных, которая служит конечным хранилищем для обработанных событий.

-----

## Ключевые особенности

  * **Потоковый ETL на PySpark**: Демонстрация обработки и загрузки данных в реальном времени с помощью Spark Structured Streaming.
  * **Полная автоматизация**: Все сервисы, включая запуск Spark-задания, стартуют одной командой `docker compose up`.
  * **Гибкая конфигурация**: Ключевые параметры (скорость генерации, интервал обработки в Spark) вынесены в `docker-compose.yml`.

-----



## Структура проекта

```
.
├── docker-compose.yml      # Главный файл, описывающий все сервисы
├── kafka-entrypoint.sh     # Скрипт для авто-генерации CLUSTER_ID для Kafka           
│
├── postgres_init/
│   └── init.sql          # SQL-схема для создания таблиц в PostgreSQL
│
├── spark_app/
│   └── app.py            # PySpark-скрипт с логикой ETL
│
└── emitter/
    ├── Dockerfile
    ├── emitter.py
    └── requirements.txt
```

-----

## Как запустить

1.  Склонируйте репозиторий:
    ```bash
    git clone https://github.com/TheLastManSleeping/kafka-spark-postgresql-demo.git
    ```
2.  Запустите все сервисы:
    
    ```bash
    docker compose up -d --build
    ```


-----

## Проверка работоспособности

1.  **Статус контейнеров**: Убедитесь, что все сервисы запущены.

    ```bash
    docker compose ps
    ```

2.  **Spark Web UI**: Откройте **[http://localhost:8080](https://www.google.com/search?q=http://localhost:8080)**. Вы должны увидеть работающее приложение `KafkaToPostgres` и активного Worker'а.

3.  **Данные в PostgreSQL**: Подключитесь к базе данных и проверьте, что данные поступают.

    ```bash
    docker compose exec postgres psql -U user -d events_db
    ```

    Внутри клиента `psql` выполните запрос (сделайте это несколько раз, чтобы увидеть рост):

    ```sql
    SELECT count(*) FROM orders;
    ```

-----


## Остановка проекта

  * **Обычная остановка**:
    ```bash
    docker compose down
    ```
  * **Полная очистка** (удаляет контейнеры, тома с данными и сети):
    ```bash
    docker compose down -v
    ```