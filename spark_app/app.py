# spark_app/app.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import os # Импортируем os

# --- Конфигурация  ---
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPICS = "user_clicks,page_views,orders"
POSTGRES_URL = "jdbc:postgresql://postgres:5432/events_db"
POSTGRES_PROPERTIES = {
    "user": "user",
    "password": "password",
    "driver": "org.postgresql.Driver"
}
# Читаем интервал триггера из переменной окружения, по умолчанию 5 секунд
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "5 seconds")
print(f"Интервал обработки (триггер): {TRIGGER_INTERVAL}")

# --- Схема  ---
schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("url", StringType(), True),
    StructField("element_id", StringType(), True),
    StructField("duration_seconds", IntegerType(), True),
    StructField("order_id", StringType(), True),
    StructField("amount", DoubleType(), True)
])

# --- Инициализация Spark  ---
spark = SparkSession \
    .builder \
    .appName("KafkaToPostgres") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("Spark Session created")

# --- Чтение из Kafka  ---
kafka_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPICS) \
    .load()

# --- Трансформация данных  ---
parsed_stream = kafka_stream \
    .select(col("topic").cast(StringType()), from_json(col("value").cast(StringType()), schema).alias("data")) \
    .select("topic", "data.*")

print("Stream schema:")
parsed_stream.printSchema()

# --- Функция для записи  ---
def write_batch_to_postgres(df, epoch_id):
    print(f"Processing batch {epoch_id}...")
    df.persist()
    try:
        clicks_df = df.filter(col("topic") == "user_clicks") \
            .withColumn("timestamp", col("timestamp").cast("timestamp")) \
            .select(col("timestamp").alias("event_timestamp"), "user_id", "ip_address", "url", "element_id")
        if not clicks_df.isEmpty():
            clicks_df.write.jdbc(url=POSTGRES_URL, table="clicks", mode="append", properties=POSTGRES_PROPERTIES)
            print(f"Wrote {clicks_df.count()} records to 'clicks' table.")

        views_df = df.filter(col("topic") == "page_views") \
            .withColumn("timestamp", col("timestamp").cast("timestamp")) \
            .select(col("timestamp").alias("event_timestamp"), "user_id", "ip_address", "url", "duration_seconds")
        if not views_df.isEmpty():
            views_df.write.jdbc(url=POSTGRES_URL, table="views", mode="append", properties=POSTGRES_PROPERTIES)
            print(f"Wrote {views_df.count()} records to 'views' table.")
            
        orders_df = df.filter(col("topic") == "orders") \
            .withColumn("timestamp", col("timestamp").cast("timestamp")) \
            .select(col("timestamp").alias("event_timestamp"), "order_id", "user_id", "ip_address", "amount")
        if not orders_df.isEmpty():
            orders_df.write.jdbc(url=POSTGRES_URL, table="orders", mode="append", properties=POSTGRES_PROPERTIES)
            print(f"Wrote {orders_df.count()} records to 'orders' table.")
    
    except Exception as e:
        print(f"An error occurred during writing batch {epoch_id}: {e}")
    finally:
        df.unpersist()

# --- Запуск потоковой записи ---
query = parsed_stream \
    .writeStream \
    .foreachBatch(write_batch_to_postgres) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()

print("Streaming query started. Waiting for termination...")
query.awaitTermination()