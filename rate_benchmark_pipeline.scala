// EscalAlert - Integrated rate benchmark pipeline.
// Loading this file defines the pipeline without starting it.

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.{Trigger, StreamingQuery}

object RatePipeline {

  val mongoUri = "mongodb://127.0.0.1:27018"
  val mongoDb = "escalalert"

  val testStart = "2026-11-15 00:00:00"
  val testEnd = "2026-11-16 00:00:00"
  val baselineStart = "2026-10-16 00:00:00"
  val baselineEnd = "2026-11-15 00:00:00"

  val minEvents = 10
  val minBaselineWindows = 100
  val zThreshold = 2.0
  val hllRsd = 0.05

  val eventSchema = new StructType()
    .add("event_id", LongType)
    .add("event_date", StringType)
    .add("actor1", StringType)
    .add("actor2", StringType)
    .add("event_code", StringType)
    .add("quad_class", IntegerType)
    .add("goldstein", DoubleType)
    .add("avg_tone", DoubleType)
    .add("location", StringType)
    .add("region", StringType)
    .add("normalized_region", StringType)
    .add("latitude", DoubleType)
    .add("longitude", DoubleType)
    .add("date_added", StringType)
    .add("source_url", StringType)
    .add("source_domain", StringType)

  def prepareBaseline(df: DataFrame): DataFrame = {
    df.filter(
      col("baseline_start") === lit(baselineStart).cast("timestamp") &&
      col("baseline_end") === lit(baselineEnd).cast("timestamp") &&
      col("min_events") === minEvents &&
      col("min_baseline_windows") === minBaselineWindows
    ).select(
      "normalized_region",
      "sample_windows",
      "mean_conflict_share",
      "std_conflict_share",
      "baseline_valid",
      "baseline_start",
      "baseline_end"
    )
  }

  def parseEvents(df: DataFrame): DataFrame = {
    df.select(
      from_json(col("value").cast("string"), eventSchema).as("event")
    ).select("event.*")
      .withColumn("date_added", to_timestamp(col("date_added")))
      .withColumn("is_conflict", col("quad_class").isin(3, 4))
      .filter(
        col("normalized_region").isNotNull &&
        col("date_added").isNotNull
      )
  }

  def aggregateWindows(df: DataFrame): DataFrame = {
    df.groupBy(
      window(col("date_added"), "1 hour", "15 minutes"),
      col("normalized_region")
    ).agg(
      count("*").as("total_events"),
      sum(when(col("is_conflict"), 1L).otherwise(0L)).as("conflict_events"),
      avg("avg_tone").as("mean_tone"),
      avg("goldstein").as("avg_goldstein"),
      approx_count_distinct(col("source_domain"), hllRsd).as("approx_domains")
    ).withColumn("window_start", col("window.start"))
      .withColumn("window_end", col("window.end"))
      .drop("window")
      .withColumn(
        "conflict_share",
        col("conflict_events") * 100.0 / col("total_events")
      ).withColumn(
        "_id",
        concat_ws(
          "_",
          col("normalized_region"),
          date_format(col("window_start"), "yyyyMMddHHmmss"),
          date_format(col("window_end"), "yyyyMMddHHmmss")
        )
      )
  }

  def scoreWindows(df: DataFrame, baseline: DataFrame): DataFrame = {
    df.filter(
      col("window_start") >= lit(testStart).cast("timestamp") &&
      col("window_end") <= lit(testEnd).cast("timestamp")
    ).join(broadcast(baseline), Seq("normalized_region"), "left")
      .withColumn(
        "evaluation_status",
        when(col("total_events") < minEvents, "INSUFFICIENT_EVENTS")
          .when(col("baseline_valid").isNull, "NO_BASELINE")
          .when(col("baseline_valid") === false, "INVALID_BASELINE")
          .otherwise("ELIGIBLE")
      ).withColumn(
        "current_conflict_share",
        col("conflict_events") * 100.0 / col("total_events")
      ).withColumn(
        "z_score",
        when(
          col("evaluation_status") === "ELIGIBLE",
          (col("current_conflict_share") -
            col("mean_conflict_share")) / col("std_conflict_share")
        )
      ).withColumn(
        "is_alert",
        coalesce(col("z_score") >= zThreshold, lit(false))
      ).withColumn("z_threshold", lit(zThreshold))
      .withColumn("min_events", lit(minEvents))
      .withColumn("min_baseline_windows", lit(minBaselineWindows))
  }

  def start(
    spark: SparkSession,
    speed: Int,
    baseline: DataFrame
  ): StreamingQuery = {

    require(Set(500, 1000, 2000).contains(speed))

    val topic = s"gdelt-rate-$speed-v1"
    val collection = s"rate_scored_${speed}_v1"
    val checkpoint = s"checkpoints/rate_${speed}_v1"

    require(
      !java.nio.file.Files.exists(
        java.nio.file.Paths.get(checkpoint)
      ),
      "Benchmark checkpoint already exists"
    )

    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:9092")
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", 4000)
      .option("failOnDataLoss", "true")
      .load()

    val events = parseEvents(kafka)
      .withWatermark("date_added", "30 minutes")

    val windows = aggregateWindows(events)

    windows.writeStream
      .queryName(s"rate_$speed")
      .outputMode("update")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch((batch: DataFrame, batchId: Long) => {

        batch.persist()

        try {
          if (batch.count() > 0) {
            scoreWindows(batch, baseline)
              .write
              .format("mongodb")
              .mode("append")
              .option("connection.uri", mongoUri)
              .option("database", mongoDb)
              .option("collection", collection)
              .option("operationType", "replace")
              .option("idFieldList", "_id")
              .option("upsertDocument", "true")
              .save()
          }
        } finally {
          batch.unpersist()
        }

        ()
      }).start()
  }
}
