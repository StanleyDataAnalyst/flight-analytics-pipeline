import os
import sys

# ===== НАСТРОЙКА ОКРУЖЕНИЯ =====
# Для совместимости с protobuf
os.environ['PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION'] = 'python'

# Пути для чекпоинтов и Delta (если будете использовать Delta)
# Мы используем консольный вывод, но папки создадим для порядка.
BASE_PATH = "/app/streamlit_project"          # внутри контейнера
CHECKPOINT_PATH = os.path.join(BASE_PATH, "checkpoints", "flights")
DELTA_PATH = os.path.join(BASE_PATH, "delta", "silver", "flights")

os.makedirs(CHECKPOINT_PATH, exist_ok=True)
os.makedirs(DELTA_PATH, exist_ok=True)

print(f"✅ Папки созданы:")
print(f"   Checkpoints: {CHECKPOINT_PATH}")
print(f"   Delta:       {DELTA_PATH}")

# ===== ИМПОРТЫ =====
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

# ===== СОЗДАНИЕ SPARK SESSION =====
spark = SparkSession.builder \
    .appName("FlightStreamProcessor") \
    .master("local[*]") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print(f"✅ SparkSession создана, версия: {spark.version}")

# ===== СХЕМА ДАННЫХ =====
flight_schema = StructType([
    StructField("flight_id", StringType()),
    StructField("airline", StringType()),
    StructField("origin", StringType()),
    StructField("destination", StringType()),
    StructField("scheduled_departure", LongType()),
    StructField("actual_departure", LongType()),
    StructField("status", StringType()),
    StructField("delay_minutes", IntegerType()),
    StructField("gate", StringType())
])
print("✅ Схема определена")

# ===== ЧТЕНИЕ ИЗ KAFKA =====
# Адрес Kafka внутри контейнера = kafka:9092
KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "flights"

print(f"⏳ Подключаемся к Kafka ({KAFKA_BOOTSTRAP}, топик {KAFKA_TOPIC})...")

flight_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load() \
    .select(from_json(col("value").cast("string"), flight_schema).alias("data")) \
    .select("data.*")

print("✅ Подключение к Kafka настроено")

# ===== ОЧИСТКА ДАННЫХ =====
cleaned_stream_df = flight_stream_df \
    .filter(col("flight_id").isNotNull()) \
    .filter(col("airline").isNotNull()) \
    .withColumn("processed_timestamp", current_timestamp())

print("✅ Данные очищены")

# ===== ЗАПИСЬ В КОНСОЛЬ (для теста) =====
# Если хотите записывать в Delta, замените формат на "delta" и укажите путь.
query = cleaned_stream_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start("/app/streamlit_project/delta/silver/flights")
print("✅ СТРИМИНГ ЗАПУЩЕН! Ожидание данных из Kafka...")
print("⏳ Нажмите Ctrl+C для остановки")

# ===== ОЖИДАНИЕ ЗАВЕРШЕНИЯ =====
query.awaitTermination()