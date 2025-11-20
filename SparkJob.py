import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
from pyspark.sql.functions import col, from_json, to_timestamp, window, count, when, to_json, struct,max
import datetime
from config import *
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import TimestampType

# Define schema
schema = StructType([
    StructField("user_id", StringType()),
    StructField("page_id", StringType()),
    StructField("ad_id", StringType()),
    StructField("ad_type", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time_ns", LongType()),
    StructField("window_id", IntegerType()),
    StructField("ip_address", StringType()),
    StructField("campaign_id", IntegerType()),
    StructField("produce_time", LongType())
])



# ad_to_campaign_mapping = create_ad_campaign_mappings()

session = SparkSession.builder \
        .appName("CTR") \
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()
session.sparkContext.setLogLevel("WARN")


class WatermarkKafkaListener(StreamingQueryListener):
    def onQueryStarted(self,event):
        pass

    def onQueryTerminated(self,event):
        pass

    def onQueryProgress(self, event):
        wm = event.progress.eventTime.get("watermark")

        if wm:
            row = {
                "batch_id": event.progress.batchId,
                "processing_time": datetime.datetime.now().isoformat(),
                "watermark": wm,
                "input_rows": event.progress.numInputRows
            }
            print(f"[WM-KAFKA] batch={row['batch_id']} watermark={wm} processing_time={row['processing_time']} input_rows={row['input_rows']}")
            print(f"[SINK] {event.progress.sink}")

session.streams.addListener(WatermarkKafkaListener())
session.conf.set("spark.sql.shuffle.partitions","2")
session.conf.set("spark.default.parallelism","2")
# ad_to_campaign_df = session.createDataFrame(list(ad_to_campaign_mapping.items()), ["ad_id", "campaign_id"])

# Read Kafka stream
df = (
    session.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", EVENTS_TOPIC)
    .option("kafka.group.id","spark_consumer")
    .option("startingOffsets", "latest")
    .option("kafka.session.timeout.ms","500000")
    .load()
)



df = (
    session.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", EVENTS_TOPIC)
    .option("kafka.group.id","spark_consumer")
    .option("startingOffsets", "latest")
    .option("kafka.session.timeout.ms","500000")
    .option("fetch.min.bytes","1048576")
    .load()
)

df_parsed = df.select(
    col("timestamp").cast("long").alias("proc_time"), 
    
    # Process the message value as before
    from_json(col("value").cast("string"), schema).alias("data")
).select(
    "proc_time",
    "data.*"     
)
df_parsed = df_parsed.withColumn("event_time", to_timestamp(col("event_time_ns") / 1000000000)).withWatermark("event_time", "3 seconds")

events = df_parsed
agg = (
    events.groupBy(window(col("event_time"), "10 seconds"), col("campaign_id"))
    .agg(
        count(when(col("event_type") == "view", True)).alias("views"),
        count(when(col("event_type") == "click", True)).alias("clicks"),
        max(col("produce_time")).alias("max_produce_time")
    )
    .withColumn("ctr",col("clicks") / (col("views")+1))
)

output = agg.select(
    col("window.start").cast("string").alias("key"),
    to_json(struct(
        col("window.start").alias("window_start"),
        col("campaign_id"),
        col("ctr")
    )).alias("value")
)

query = (
    output.writeStream
    .format("kafka")
    .option("topic",RESULT_TOPIC)
    .option("kafka.bootstrap.servers",BOOTSTRAP_SERVERS)
    .option("checkpointLocation","spark_checkpoints")
    .outputMode("append")
    .start()
)

query.awaitTermination()
