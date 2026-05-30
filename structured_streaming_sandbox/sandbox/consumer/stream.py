import os

# import findspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, current_timestamp, window, get_json_object, to_timestamp, expr
from pyspark.sql.types import StringType, TimestampType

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

df1 = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS")) \
    .option("subscribe", os.getenv("USER_NAME_TOPIC", "user_names")) \
    .option("startingOffsets", "latest") \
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

# result = df.select(get_json_object(col("value").cast(StringType()), '$.user_id').alias("user_id")).groupBy("user_id") \
#     .agg(count("*").alias("event_count"))

d = [{'user_id': 'user_1', 'name': 'a'}, {'user_id': 'user_2', 'name': 'b'}]
df2 = spark.createDataFrame(d)
print(df2.show())

result = df.select(get_json_object(col("value").cast(StringType()), '$.user_id').alias("user_id1"),
                   get_json_object(col("value").cast(StringType()), '$.timestamp').alias("timestamp"))\
                   .withColumn("event_timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))\
            .withWatermark("event_timestamp", "1 minutes")


names = df1.select(get_json_object(col("value").cast(StringType()), '$.user_id').alias("user_id2"), 
                  get_json_object(col("value").cast(StringType()), '$.name').alias("name"),
                  get_json_object(col("value").cast(StringType()), '$.timestamp').alias("timestamp"))\
                   .withColumn("name_event_timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))\
            .withWatermark("name_event_timestamp", "1 minutes")

final = result.join(names, on=expr("""
        user_id1 = user_id2 AND
        name_event_timestamp >= event_timestamp AND
        name_event_timestamp <= event_timestamp + interval 1 minute
    """), how='inner')



# агрегация по временному окну
result = df.select(get_json_object(col("value").cast(StringType()), '$.user_id').alias("user_id1"),
                   get_json_object(col("value").cast(StringType()), '$.timestamp').alias("timestamp"))\
                   .withColumn("event_timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))\
            .withWatermark("event_timestamp", "1 minutes")


names = df1.select(get_json_object(col("value").cast(StringType()), '$.user_id').alias("user_id2"), 
                  get_json_object(col("value").cast(StringType()), '$.name').alias("name"),
                  get_json_object(col("value").cast(StringType()), '$.timestamp').alias("timestamp"))\
                   .withColumn("name_event_timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))\
            .withWatermark("name_event_timestamp", "1 minutes")

final = result.join(names, on=expr("""
        user_id1 = user_id2 AND
        name_event_timestamp >= event_timestamp AND
        name_event_timestamp <= event_timestamp + interval 1 minute
    """), how='inner')


query = final.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="3 seconds") \
    .start()



print('rty')

print("[Consumer] 🚀 Запущен Structured Streaming. Нажмите Ctrl+C для остановки.")
query.awaitTermination()

# try:
#     query.awaitTermination()
# except KeyboardInterrupt:
#     query.stop()
#     print("[Consumer] 🛑 Остановлен.")
