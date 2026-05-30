import os

# import findspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, current_timestamp, window

os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.1.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 pyspark-shell'

# os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.1.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 pyspark-shell'

INPUT_DIR = "/app/data/input"
CHECKPOINT_DIR = "/tmp/checkpoints/spark_streaming"


print('fgh')

spark = (SparkSession.builder
    .appName("StructuredStreamingConsumer")
    .config('spark.ui.showConsoleProgress', 'false') # hide pyspark stage bar
    .config('packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1') 
    .getOrCreate()
    )
# --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1
# Явная схема обязательна для streaming источников
schema = "timestamp STRING, user_id STRING, event STRING, value INT"

# df = spark.readStream \
#     .format("json") \
#     .schema(schema) \
#     .option("maxFilesPerTrigger", 1) \
#     .option("pathGlobFilter", "*.json") \
#     .load(INPUT_DIR)

print('qwe')
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS")) \
    .option("subscribe", os.getenv("KAFKA_TOPIC", "user_events")) \
    .option("startingOffsets", """{"user_events":{"0":0}}""") \
    .load()
print('asd')

# .option("startingOffsets", "earliest") \
# {"topicA":{"0":23,"1":-1},"topicB":{"0":-2}}

# df = spark.read.format("json").load(INPUT_DIR)

# print(df.show())

# df1 = df.select("value")

# Простая агрегация: количество событий по пользователям
# result = df1.groupBy("user_id") \
#     .agg(count("*").alias("event_count"))

# result = df.count()

print('zxc')

df.printSchema() # Выводим схему DataFrame на экран
# Выбираем ключ и значение из DataFrame и конвертируем их в строки.
query = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
    .writeStream \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="1 second") \
    .start()

print('rty')

print("[Consumer] 🚀 Запущен Structured Streaming. Нажмите Ctrl+C для остановки.")
query.awaitTermination()

# try:
#     query.awaitTermination()
# except KeyboardInterrupt:
#     query.stop()
#     print("[Consumer] 🛑 Остановлен.")
