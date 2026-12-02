package com.smartcart.analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object TrendingProductsJob {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("SmartCart-Trending")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // Schema matching the JSON emitted by smartcart-common
    val eventSchema = new StructType()
      .add("userId",    StringType)
      .add("itemId",    StringType)
      .add("price",     DecimalType(10, 2))
      .add("timestamp", LongType)
      .add("eventType", StringType)

    val rawStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "cart-events")
      .option("startingOffsets", "latest")
      .load()

    val events = rawStream
      .select(from_json(col("value").cast("string"), eventSchema).as("data"))
      .select("data.*")
      .withColumn("eventTime", to_timestamp(col("timestamp") / 1000))

    // ── Metric 1: Trending products (5-min sliding window, 1-min slide) ──
    val trending = events
      .filter(col("eventType") === "ItemAdded")
      .groupBy(
        window(col("eventTime"), "5 minutes", "1 minute"),
        col("itemId")
      )
      .agg(count("*").as("addCount"))
      .select(
        col("window.start").as("windowStart"),
        col("window.end").as("windowEnd"),
        col("itemId"),
        col("addCount")
      )

    val trendingQuery = trending.writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "./checkpoints/trending")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    // ── Metric 2: Real-time revenue ────────────────────────
    val revenue = events
      .filter(col("eventType") === "PurchaseCompleted")
      .groupBy(window(col("eventTime"), "1 minute"))
      .agg(sum("price").as("revenue"))
      .select(
        col("window.start").as("windowStart"),
        col("window.end").as("windowEnd"),
        col("revenue")
      )

    val revenueQuery = revenue.writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "./checkpoints/revenue")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    println("=" * 60)
    println("📊 SmartCart analytics started.")
    println("   Listening on Kafka topic: cart-events")
    println("   Metrics: trending products + real-time revenue")
    println("=" * 60)

    spark.streams.awaitAnyTermination()
  }
}