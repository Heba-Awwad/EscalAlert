// EscalAlert: finite Kafka replay -> raw MongoDB documents and scored windows.
// First :load rate_benchmark_pipeline.scala, then :load this file.
// Loading defines functions only. Run from the project root in spark-shell.
// Use a new checkpoint, output directory and empty target database for each test.

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.sql.Timestamp

object FinalPipeline {
  val kafkaServer = "127.0.0.1:9092"
  val mongoUri = RatePipeline.mongoUri

  def readMongo(spark: SparkSession, database: String, collection: String): DataFrame = {
    spark.read.format("mongodb")
      .option("connection.uri", mongoUri)
      .option("database", database).option("collection", collection).load()
  }

  private def upsert(df: DataFrame, database: String, collection: String): Unit = {
    df.write.format("mongodb").mode("append")
      .option("connection.uri", mongoUri)
      .option("database", database).option("collection", collection)
      .option("operationType", "replace").option("idFieldList", "_id")
      .option("upsertDocument", "true").save()
  }

  // Retain all raw events, including records without usable geography.
  def writeRawEvents(
    spark: SparkSession, topic: String, database: String, expectedRows: Long = 61540L
  ): Unit = {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val batch = spark.read.format("kafka")
      .option("kafka.bootstrap.servers", kafkaServer)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("endingOffsets", "latest")
      .option("failOnDataLoss", "true").load()
    val raw = batch.select(
      from_json(col("value").cast("string"), RatePipeline.eventSchema).as("event")
    ).select("event.*")
      .withColumn("_id", col("event_id").cast("string"))
      .withColumn("event_date", to_date(col("event_date")))
      .withColumn("date_added", to_timestamp(col("date_added")))
      .withColumn("is_conflict", col("quad_class").isin(3, 4))
      .withColumn("has_valid_geo", col("normalized_region").isNotNull)
      .persist()
    try {
      val rows = raw.count()
      val ids = raw.select("_id").distinct().count()
      val nullIds = raw.filter(col("_id").isNull).count()
      val nullTimes = raw.filter(col("date_added").isNull).count()
      require(rows == expectedRows && ids == expectedRows && nullIds == 0 && nullTimes == 0,
        s"Unexpected replay: rows=$rows, distinct IDs=$ids, null IDs=$nullIds, null timestamps=$nullTimes")
      upsert(raw, database, "raw_events")
      val stored = readMongo(spark, database, "raw_events").count()
      require(stored == expectedRows, s"Unexpected raw collection size: $stored")
      println(s"Raw events stored: $stored")
    } finally raw.unpersist()
  }

  // AvailableNow assumes the entire replay is already in Kafka. For an
  // interactive replay, choose availableNow=false before starting the producer.
  def start(
    spark: SparkSession, topic: String, baseline: DataFrame,
    database: String, checkpoint: String, availableNow: Boolean = true
  ): StreamingQuery = {
    require(!Files.exists(Paths.get(checkpoint)), s"Checkpoint already exists: $checkpoint")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val kafka = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", kafkaServer)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", 4000)
      .option("failOnDataLoss", "true").load()
    val events = RatePipeline.parseEvents(kafka).withWatermark("date_added", "30 minutes")
    val windows = RatePipeline.aggregateWindows(events)
    val trigger = if (availableNow) Trigger.AvailableNow() else Trigger.ProcessingTime("5 seconds")
    windows.writeStream
      .queryName("escalalert_final_" + java.util.UUID.randomUUID().toString.take(8))
      .outputMode("update")
      .option("checkpointLocation", checkpoint)
      .trigger(trigger)
      .foreachBatch((batch: DataFrame, batchId: Long) => {
        batch.persist()
        try {
          if (batch.count() > 0)
            upsert(RatePipeline.scoreWindows(batch, baseline), database, "live_scored_windows")
        } finally batch.unpersist()
        ()
      }).start()
  }

  def saveProgress(
    spark: SparkSession, query: StreamingQuery, outputRoot: String,
    database: String, expectedRows: Long = 61540L, triggerMode: String = "AvailableNow"
  ): Unit = {
    import spark.implicits._
    // Fail rather than silently export incomplete or overwritten results.
    val progress = query.recentProgress.filter(_.stateOperators.nonEmpty).sortBy(_.batchId)
    require(progress.nonEmpty && query.exception.isEmpty && !query.isActive,
      "Stop or finish the successful query before exporting progress")
    val input = progress.map(_.numInputRows).sum
    require(input == expectedRows, s"Progress contains $input input rows; expected $expectedRows")
    val watermark = Option(progress.last.eventTime.get("watermark"))
      .getOrElse(throw new IllegalStateException("Final watermark not reported"))
    val finalWatermark = Timestamp.from(Instant.parse(watermark))
    def output(name: String) = s"$outputRoot/$name"
    val names = Seq("live_streaming_performance", "live_streaming_performance_summary",
      "live_streaming_progress_json", "live_window_finality", "live_run_metadata")
    require(names.forall(n => !Files.exists(Paths.get(output(n)))),
      "One or more progress output paths already exist")
    val metrics = progress.map(p => (
      p.batchId, p.numInputRows,
      Option(p.durationMs.get("triggerExecution")).map(_.longValue()).getOrElse(p.batchDuration),
      p.inputRowsPerSecond, p.processedRowsPerSecond,
      p.stateOperators.map(_.numRowsTotal).sum,
      p.stateOperators.map(_.memoryUsedBytes).sum,
      p.stateOperators.map(_.numRowsDroppedByWatermark).sum
    )).toSeq.toDF("batch_id", "input_rows", "duration_ms", "input_rows_per_second",
      "processed_rows_per_second", "state_rows", "state_memory_bytes", "watermark_drops")
    metrics.coalesce(1).write.mode("errorifexists").option("header", "true")
      .csv(output("live_streaming_performance"))
    val summary = metrics.agg(
      count("*").as("total_batches"),
      sum(when(col("input_rows") > 0, 1).otherwise(0)).as("nonempty_batches"),
      sum("input_rows").as("total_input_rows"),
      sum("duration_ms").as("total_duration_ms"),
      avg(when(col("input_rows") > 0, col("duration_ms"))).as("avg_nonempty_duration_ms"),
      max("duration_ms").as("max_duration_ms"),
      max("state_rows").as("peak_state_rows"),
      max("state_memory_bytes").as("peak_state_memory_bytes"),
      sum("watermark_drops").as("total_watermark_drops")
    ).withColumn("throughput_events_per_second", col("total_input_rows") * 1000.0 / col("total_duration_ms"))
    summary.show(false)
    summary.coalesce(1).write.mode("errorifexists").option("header", "true")
      .csv(output("live_streaming_performance_summary"))
    progress.map(_.json).toSeq.toDS().coalesce(1).write.mode("errorifexists")
      .text(output("live_streaming_progress_json"))
    Seq((watermark, "UTC", triggerMode, "update"))
      .toDF("final_watermark", "timezone", "trigger_mode", "output_mode")
      .coalesce(1).write.mode("errorifexists").option("header", "true").csv(output("live_run_metadata"))
    val scored = readMongo(spark, database, "live_scored_windows")
    val finality = scored.withColumn("window_status",
      when(col("window_end") <= lit(finalWatermark), "FINALIZED").otherwise("PROVISIONAL"))
      .groupBy("window_status", "is_alert").count()
    finality.show(false)
    finality.coalesce(1).write.mode("errorifexists").option("header", "true")
      .csv(output("live_window_finality"))
    println(s"Final watermark: $watermark")
  }

  // End-to-end bounded replay, using the selected historical baseline in MongoDB.
  // The target database must be a new/empty database for an independent test.
  def runAvailableNow(
    spark: SparkSession, topic: String, database: String,
    checkpoint: String, outputRoot: String, expectedRows: Long = 61540L
  ): Unit = {
    require(!Files.exists(Paths.get(checkpoint)), s"Checkpoint already exists: $checkpoint")
    require(!Files.exists(Paths.get(outputRoot)), s"Output already exists: $outputRoot")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val baseline = RatePipeline.prepareBaseline(readMongo(spark, database, "baselines")).persist()
    try {
      val baselineCount = baseline.count()
      val distinctRegions = baseline.select("normalized_region").distinct().count()
      require(baselineCount == 227 && distinctRegions == baselineCount,
        s"Unexpected baseline count or duplicate regions: $baselineCount/$distinctRegions")
      writeRawEvents(spark, topic, database, expectedRows)
      val q = start(spark, topic, baseline, database, checkpoint)
      q.awaitTermination()
      saveProgress(spark, q, outputRoot, database, expectedRows)
      val scored = readMongo(spark, database, "live_scored_windows")
      println("Scored windows: " + scored.count())
      println("Alert windows: " + scored.filter(col("is_alert") === true).count())
    } finally baseline.unpersist()
  }

  // Validate independent replay against the original live-scored collection.
  // Counts, IDs, eligibility and alert decisions are exact; floating fields
  // use tolerance because the historical baseline was independently rebuilt.
  def validate(
    spark: SparkSession, database: String, referenceDatabase: String = "escalalert",
    tolerance: Double = 1e-8
  ): Unit = {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val actual = readMongo(spark, database, "live_scored_windows").cache()
    val ref = readMongo(spark, referenceDatabase, "live_scored_windows").cache()
    try {
      val discrete = Seq("_id", "normalized_region", "window_start", "window_end",
        "total_events", "conflict_events", "approx_domains", "sample_windows",
        "baseline_valid", "baseline_start", "baseline_end", "evaluation_status",
        "is_alert", "z_threshold", "min_events", "min_baseline_windows")
      val numeric = Seq("mean_conflict_share", "std_conflict_share", "current_conflict_share",
        "z_score", "mean_tone", "avg_goldstein", "conflict_share")
      val actualCount = actual.count()
      val expectedCount = ref.count()
      val duplicates = actualCount - actual.select("_id").distinct().count()
      val alerts = actual.filter(col("is_alert") === true).count()
      val refAlerts = ref.filter(col("is_alert") === true).count()
      val a = actual.select(discrete.map(col): _*)
      val r = ref.select(discrete.map(col): _*)
      val extra = a.exceptAll(r).count()
      val missing = r.exceptAll(a).count()
      val joined = actual.as("a").join(ref.as("r"), Seq("_id"), "inner")
      val mismatch = numeric.map { name =>
        val x = col(s"a.$name")
        val y = col(s"r.$name")
        (x.isNull =!= y.isNull) ||
          (x.isNotNull && y.isNotNull && abs(x - y) > tolerance)
      }.reduce(_ || _)
      val numericDifferences = joined.filter(mismatch).count()
      println(s"Scored windows: actual=$actualCount, reference=$expectedCount")
      println(s"Alert windows: actual=$alerts, reference=$refAlerts")
      println(s"Extra/changed=$extra, missing/changed=$missing, duplicate IDs=$duplicates")
      println(s"Numeric mismatch rows (tolerance $tolerance): $numericDifferences")
      require(actualCount == 8305 && expectedCount == 8305 && alerts == 194 && refAlerts == 194 &&
        extra == 0 && missing == 0 && duplicates == 0 && numericDifferences == 0,
        "Final replay differs from reference")
      println("Final pipeline reproduction validation: PASSED")
    } finally {
      actual.unpersist()
      ref.unpersist()
    }
  }
}
