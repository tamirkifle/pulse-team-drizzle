"""Spark slice: per-device per-minute aggregation for the historical question (PRC-08),
event time, 10 s lateness bound. Same logic as flink/job.sql.template.

Usage: spark-submit job.py <in_topic> <out_topic> [max_offsets_per_trigger]
"""
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (avg, col, count, date_format, expr, from_json, max as max_, min as min_,
                                   struct, sum as sum_, to_json, when, window)

in_topic, out_topic = sys.argv[1], sys.argv[2]
spark = (SparkSession.builder.appName(f"pulse-1m-{in_topic}")
         .master("local[2]")                               # 2 cores, same as Flink parallelism 2
         .config("spark.sql.shuffle.partitions", "2")      # default 200 would add large per-batch overhead
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

events = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", in_topic)
          .option("startingOffsets", "earliest")
          .options(**({"maxOffsetsPerTrigger": sys.argv[3]} if len(sys.argv) > 3 else {}))
          .load()
          .select(from_json(col("value").cast("string"),
                            "device_id STRING, seq LONG, heart_rate_bpm DOUBLE, steps_cumulative LONG, ts_ms LONG"
                            ).alias("e"),
                  col("timestamp").alias("kts"))             # when the event reached Kafka
          .select("e.*", "kts")
          .withColumn("et", (col("ts_ms") / 1000).cast("timestamp")))

agg = (events.withWatermark("et", "10 seconds")
       .groupBy(col("device_id"), window(col("et"), "1 minute"))
       .agg(count("*").alias("received"),
            sum_(when(col("kts") > col("et") + expr("INTERVAL 2 SECONDS"), 1).otherwise(0)).alias("late"),
            (max_("seq") - min_("seq") + 1 - count("*")).alias("missing"),
            avg("heart_rate_bpm").alias("avg_hr"),
            min_("heart_rate_bpm").alias("min_hr"),
            max_("heart_rate_bpm").alias("max_hr"),
            (max_("steps_cumulative") - min_("steps_cumulative")).alias("steps")))

out = agg.select(to_json(struct(
    col("device_id"),
    date_format(col("window.end"), "yyyy-MM-dd HH:mm:ss.SSS").alias("window_end"),
    "received", "late", "missing", "avg_hr", "min_hr", "max_hr", "steps")).alias("value"))

(out.writeStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("topic", out_topic)
    .option("checkpointLocation", f"/tmp/ckpt-{in_topic}")
    .outputMode("append")
    .trigger(processingTime="1 second")
    .start()
    .awaitTermination())
