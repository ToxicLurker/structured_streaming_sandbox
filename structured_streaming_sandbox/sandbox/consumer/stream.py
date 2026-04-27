import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, current_timestamp, window

INPUT_DIR = "/app/data/input"
CHECKPOINT_DIR = "/tmp/checkpoints/spark_streaming"

spark = (SparkSession.builder
    .appName("StructuredStreamingConsumer")
    .config('spark.ui.showConsoleProgress', 'false') # hide pyspark stage bar
    .getOrCreate()
    )

# Явная схема обязательна для streaming источников
schema = "timestamp STRING, user_id STRING, event STRING, value INT"

df = spark.readStream \
    .format("json") \
    .schema(schema) \
    .option("maxFilesPerTrigger", 1) \
    .option("pathGlobFilter", "*.json") \
    .load(INPUT_DIR)

# df = spark.read.format("json").load(INPUT_DIR)

# print(df.show())


# Простая агрегация: количество событий по пользователям
result = df.groupBy("user_id") \
    .agg(count("*").alias("event_count"))

query = result.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", CHECKPOINT_DIR) \
    .trigger(processingTime="3 seconds") \
    .start()

print("[Consumer] 🚀 Запущен Structured Streaming. Нажмите Ctrl+C для остановки.")
try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    print("[Consumer] 🛑 Остановлен.")
