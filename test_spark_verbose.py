import os
os.environ['HADOOP_HOME'] = r"C:\hadoop"
os.environ['JAVA_HOME'] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot"
os.environ['SPARK_LOCAL_DIRS'] = r"C:\tmp\spark"
os.environ['PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION'] = 'python'

print("1. Импортируем PySpark...")
from pyspark.sql import SparkSession

print("2. Создаём SparkSession...")
spark = SparkSession.builder \
    .appName("Test") \
    .config("spark.local.dir", "C:/tmp/spark") \
    .master("local[*]") \
    .getOrCreate()

# Устанавливаем уровень логирования на ERROR (чтобы не было лишнего шума)
spark.sparkContext.setLogLevel("ERROR")

print("3. Версия Spark:", spark.version)

print("4. Создаём DataFrame...")
data = [("Flight1", "AA"), ("Flight2", "BA")]
df = spark.createDataFrame(data, ["flight", "airline"])

print("5. Показываем DataFrame:")
df.show(truncate=False)   # <--- добавлено truncate=False

print("6. Сохраняем в CSV...")
df.write.mode("overwrite").csv("test_output")

print("✅ Тест успешно завершён!")
spark.stop()