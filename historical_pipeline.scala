// EscalAlert: reproduce historical events, complete windows and baselines.
// Run spark-shell from the project root and :load this file.
// Loading defines functions only; it does not perform writes.
// Cleaning and aggregations recovered from the original successful experiment.

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import java.nio.file.{Files, Paths}

object HistoricalPipeline {
  val baselineStart = "2026-10-16 00:00:00"
  val baselineEnd = "2026-11-15 00:00:00"
  val minEvents = 10
  val minBaselineWindows = 100
  val hllRsd = 0.05

  def readHistoricalEvents(spark: SparkSession, rawPath: String): DataFrame = {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val raw = spark.read
      .option("header", "false")
      .option("sep", "\t")
      .option("inferSchema", "false")
      .option("recursiveFileLookup", "true")
      .option("pathGlobFilter", "*.CSV")
      .csv(rawPath)
    require(raw.columns.length == 61, "Expected 61 GDELT event export columns")
    println("Raw source files: " + raw.inputFiles.length)
    val events = raw.select(
      col("_c0").as("event_id"), col("_c1").as("event_date"),
      col("_c26").as("event_code"), col("_c29").as("quad_class"),
      col("_c30").as("goldstein"), col("_c34").as("avg_tone"),
      col("_c52").as("location"), col("_c53").as("region"),
      col("_c56").as("latitude"), col("_c57").as("longitude"),
      col("_c59").as("date_added"), col("_c60").as("source_url")
    )

    // Original narrow sample-specific correction; keep the source region.
    // Apply before numeric casting to preserve the original string comparison.
    val normalized = events.withColumn(
      "normalized_region",
      when(
        col("region") === "IS" &&
        lower(col("location")).rlike("^gaza( city)?,") &&
        col("latitude") === "31.4167" &&
        col("longitude") === "34.3333",
        "GZ"
      ).otherwise(col("region"))
    )
    val typed = normalized
      .withColumn("event_id", expr("try_cast(event_id as bigint)"))
      .withColumn("event_date", to_date(col("event_date"), "yyyyMMdd"))
      .withColumn("quad_class", expr("try_cast(quad_class as int)"))
      .withColumn("goldstein", expr("try_cast(goldstein as double)"))
      .withColumn("avg_tone", expr("try_cast(avg_tone as double)"))
      .withColumn("latitude", expr("try_cast(latitude as double)"))
      .withColumn("longitude", expr("try_cast(longitude as double)"))
      .withColumn("date_added", to_timestamp(col("date_added"), "yyyyMMddHHmmss"))
    typed.withColumn(
      "source_domain",
      regexp_replace(
        lower(regexp_extract(trim(col("source_url")), "(?i)^https?://([^/:?#]+)", 1)),
        "^www\\.", ""
      )
    ).withColumn("is_conflict", col("quad_class").isin(3, 4))
      .withColumn("has_valid_geo", col("normalized_region").isNotNull)
  }

  def completeWindows(events: DataFrame): DataFrame = {
    events.filter(
      col("event_id").isNotNull &&
      col("normalized_region").isNotNull &&
      col("date_added").isNotNull &&
      col("quad_class").isin(1, 2, 3, 4)
    ).groupBy(
      window(col("date_added"), "1 hour", "15 minutes"),
      col("normalized_region")
    ).agg(
      count("*").as("total_events"),
      sum(when(col("quad_class").isin(3, 4), 1).otherwise(0)).as("conflict_events"),
      avg("goldstein").as("avg_goldstein"),
      avg("avg_tone").as("mean_tone"),
      approx_count_distinct("source_domain", hllRsd).as("approx_domains")
    ).withColumn(
      "conflict_share",
      col("conflict_events") * 100.0 / col("total_events")
    ).select(
      col("window.start").as("window_start"),
      col("window.end").as("window_end"),
      col("normalized_region"), col("total_events"), col("conflict_events"),
      col("conflict_share"), col("avg_goldstein"), col("mean_tone"), col("approx_domains")
    ).filter(
      col("window_start") >= lit(baselineStart).cast("timestamp") &&
      col("window_end") <= lit(baselineEnd).cast("timestamp")
    )
  }

  def buildBaselines(windows: DataFrame): DataFrame = {
    windows.filter(col("total_events") >= minEvents)
      .groupBy("normalized_region")
      .agg(
        count("*").as("sample_windows"),
        avg("conflict_share").as("mean_conflict_share"),
        stddev_samp("conflict_share").as("std_conflict_share"),
        avg("avg_goldstein").as("mean_goldstein"),
        avg("mean_tone").as("mean_tone"),
        avg("total_events").as("mean_events"),
        avg("approx_domains").as("mean_approx_domains")
      ).withColumn("baseline_start", lit(baselineStart).cast("timestamp"))
      .withColumn("baseline_end", lit(baselineEnd).cast("timestamp"))
      .withColumn("min_events", lit(minEvents))
      .withColumn("min_baseline_windows", lit(minBaselineWindows))
      .withColumn(
        "baseline_valid",
        col("sample_windows") >= minBaselineWindows &&
        col("std_conflict_share").isNotNull &&
        col("std_conflict_share") > 0
      )
  }

  def withBaselineIds(baselines: DataFrame): DataFrame = {
    baselines.withColumn(
      "_id",
      concat_ws(
        "_", col("normalized_region"),
        date_format(col("baseline_start"), "yyyyMMdd"),
        date_format(col("baseline_end"), "yyyyMMdd"),
        col("min_events").cast("string"), col("min_baseline_windows").cast("string")
      )
    )
  }

  // Use a new output root. No original outputs are overwritten.
  def build(
    spark: SparkSession,
    rawPath: String = "data/historical",
    outputRoot: String = "data/reproduction/historical_v1"
  ): Unit = {
    require(!Files.exists(Paths.get(outputRoot)), s"Output already exists: $outputRoot")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val eventPath = s"$outputRoot/historical_events"
    val windowPath = s"$outputRoot/historical_windows"
    val baselinePath = s"$outputRoot/historical_baselines"

    println("Step 1/3: read and normalize historical exports")
    readHistoricalEvents(spark, rawPath)
      .repartition(12).write.mode("errorifexists").parquet(eventPath)
    println("Step 2/3: aggregate complete historical windows")
    val events = spark.read.parquet(eventPath)
    completeWindows(events).write.mode("errorifexists").parquet(windowPath)
    println("Step 3/3: calculate regional baselines")
    val windows = spark.read.parquet(windowPath)
    buildBaselines(windows).write.mode("errorifexists").parquet(baselinePath)

    val baselines = spark.read.parquet(baselinePath)
    baselines.coalesce(1).write.mode("errorifexists")
      .option("header", "true").csv(s"$outputRoot/baselines_csv")
    println(s"All outputs written under $outputRoot")
    println("Historical events: " + events.count())
    println("Complete windows: " + windows.count())
    println("Baselines: " + baselines.count())
    baselines.groupBy("baseline_valid").count().show(false)
  }

  def eventProfile(events: DataFrame): DataFrame = {
    events.agg(
      count("*").as("total_events"),
      countDistinct("event_id").as("unique_ids"),
      countDistinct(when(col("source_domain") =!= "", col("source_domain"))).as("unique_domains"),
      sum(when(col("is_conflict"), 1L).otherwise(0L)).as("conflict_events"),
      sum(when(col("has_valid_geo"), 1L).otherwise(0L)).as("valid_geo"),
      min("date_added").as("first_timestamp"),
      max("date_added").as("last_timestamp")
    )
  }

  // Compare discrete fields exactly and floating-point fields with tolerance.
  // Raw historical events are compared via their aggregate profiles.
  private def compare(
    label: String, actual: DataFrame, ref: DataFrame, keys: Seq[String],
    exactFields: Seq[String], numericFields: Seq[String], tolerance: Double
  ): Boolean = {
    val exact = (keys ++ exactFields).distinct
    val left = actual.select(exact.map(col): _*)
    val right = ref.select(exact.map(col): _*)
    val extraOrChanged = left.exceptAll(right).count()
    val missingOrChanged = right.exceptAll(left).count()
    val duplicateActual = actual.groupBy(keys.map(col): _*).count()
      .filter(col("count") > 1).count()
    val duplicateRef = ref.groupBy(keys.map(col): _*).count()
      .filter(col("count") > 1).count()
    val joined = actual.as("a").join(ref.as("r"), keys, "inner")
    val numericMismatch = numericFields.map { field =>
      val a = col(s"a.$field")
      val r = col(s"r.$field")
      (a.isNull =!= r.isNull) ||
        (a.isNotNull && r.isNotNull && abs(a - r) > tolerance)
    }.reduce(_ || _)
    val numericMismatchRows = joined.filter(numericMismatch).count()
    println(s"$label: extra/changed=$extraOrChanged, missing/changed=$missingOrChanged, " +
      s"numeric differences > $tolerance=$numericMismatchRows, " +
      s"duplicate actual=$duplicateActual, duplicate reference=$duplicateRef")
    extraOrChanged == 0 && missingOrChanged == 0 &&
      numericMismatchRows == 0 && duplicateActual == 0 && duplicateRef == 0
  }

  def validate(
    spark: SparkSession,
    outputRoot: String = "data/reproduction/historical_v1",
    referenceRoot: String = "data/processed",
    tolerance: Double = 1e-8
  ): Unit = {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    require(tolerance >= 0.0, "Tolerance cannot be negative")
    val actualEvents = spark.read.parquet(s"$outputRoot/historical_events")
    val referenceEvents = spark.read.parquet(s"$referenceRoot/historical_events")
    val actualProfile = eventProfile(actualEvents).collect().toSeq
    val referenceProfile = eventProfile(referenceEvents).collect().toSeq
    println("Rebuilt event profile: " + actualProfile.mkString)
    println("Original event profile: " + referenceProfile.mkString)
    val eventsMatch = actualProfile == referenceProfile
    println(s"Historical event profiles equal: $eventsMatch")

    val windowsMatch = compare(
      "Historical windows",
      spark.read.parquet(s"$outputRoot/historical_windows"),
      spark.read.parquet(s"$referenceRoot/historical_windows"),
      Seq("normalized_region", "window_start", "window_end"),
      Seq("total_events", "conflict_events", "approx_domains"),
      Seq("conflict_share", "avg_goldstein", "mean_tone"),
      tolerance
    )
    val baselinesMatch = compare(
      "Historical baselines",
      spark.read.parquet(s"$outputRoot/historical_baselines"),
      spark.read.parquet(s"$referenceRoot/historical_baselines"),
      Seq("normalized_region", "baseline_start", "baseline_end", "min_events", "min_baseline_windows"),
      Seq("sample_windows", "baseline_valid"),
      Seq("mean_conflict_share", "std_conflict_share", "mean_goldstein",
        "mean_tone", "mean_events", "mean_approx_domains"),
      tolerance
    )
    require(eventsMatch && windowsMatch && baselinesMatch,
      "Reproduction differs from the saved reference; investigate before publishing.")
    println("Historical reproduction validation: PASSED")
  }

  // Optional on a fresh installation. On an existing database, use a new
  // collection first. The MongoDB Spark connector must be installed.
  def writeBaselines(
    spark: SparkSession, baselinePath: String, database: String, collection: String,
    mongoUri: String = "mongodb://127.0.0.1:27018"
  ): Unit = {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    withBaselineIds(spark.read.parquet(baselinePath))
      .write.format("mongodb").mode("append")
      .option("connection.uri", mongoUri)
      .option("database", database)
      .option("collection", collection)
      .option("operationType", "replace")
      .option("idFieldList", "_id")
      .option("upsertDocument", "true").save()
  }
}
