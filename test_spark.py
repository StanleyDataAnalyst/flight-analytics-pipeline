import os
os.environ['HADOOP_HOME'] = r"C:\hadoop"
os.environ['JAVA_HOME'] = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.31.11-hotspot"

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Test") \
    .master("local[*]") \
    .getOrCreate()

print("Spark version:", spark.version)

# Создаём небольшой DataFrame и показываем
data = [("Flight1", "AA"), ("Flight2", "BA")]
df = spark.createDataFrame(data, ["flight", "airline"])
df.show()

# Пишем в локальный CSV (без Delta)
df.write.mode("overwrite").csv("test_output")

print("Тест успешно завершён!")
spark.stop()