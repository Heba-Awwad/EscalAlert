// EscalAlert: reproduce the dedicated HLL++ accuracy/memory experiments.
// :load historical_pipeline.scala BEFORE :load evaluation/hll_benchmarks.scala.
// Start a fresh Spark shell with local[4], 3g, 12 shuffle partitions and the
// Kafka connector for runMemory; no MongoDB writes are performed.
// Loading the file does not execute experiments. Choose fresh output roots.

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryProgress, Trigger}
import org.apache.spark.sql.types._
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import java.nio.file.{Files, Paths}

object HllBenchmarks {
  val methods = Seq("Exact", "HLL 5%")
  val levels = Seq(10, 100, 1000, 5000, 8425)

  private def configure(spark: SparkSession): Unit = {
    require(spark.streams.active.isEmpty, "Run each benchmark without concurrent streaming queries")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "12")
    require(spark.conf.get("spark.sql.streaming.numRecentProgressUpdates").toInt >= 17,
      "Keep at least 17 recent progress updates (100 recommended)")
    require(spark.conf.get("spark.sql.streaming.stateStore.providerClass") ==
      "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
      "Use the original HDFS-backed State Store provider")
  }

  private def fresh(path: String): Unit =
    require(!Files.exists(Paths.get(path)), s"Output already exists: $path")

  private def save(df: DataFrame, path: String): Unit =
    df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(path)

  private def checkpoint(prefix: String): String =
    s"checkpoints/$prefix" + "_" + UUID.randomUUID().toString

  private val memorySchema = new StructType()
    .add("normalized_region", StringType)
    .add("date_added", StringType)
    .add("source_domain", StringType)

  private def kafkaWindows(spark: SparkSession, topic: String, method: String): DataFrame = {
    val events = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:9092")
      .option("subscribe", topic).option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", 4000).option("failOnDataLoss", "true").load()
      .select(from_json(col("value").cast("string"), memorySchema).as("event"))
      .select("event.*").withColumn("date_added", to_timestamp(col("date_added")))
      .filter(col("normalized_region").isNotNull && col("date_added").isNotNull)
      .withWatermark("date_added", "30 minutes")
    val group = events.groupBy(window(col("date_added"), "1 hour", "15 minutes"), col("normalized_region"))
    if (method == "Exact") group.agg(size(collect_set("source_domain")).cast("long").as("distinct_domains"))
    else group.agg(approx_count_distinct(col("source_domain"), 0.05).as("distinct_domains"))
  }

  private def runMemoryTrial(df: DataFrame, label: String): (Array[StreamingQueryProgress], Long, String) = {
    val cp = checkpoint("memory_reproduction_" + label)
    val started = System.nanoTime()
    val q = df.writeStream.queryName("memory_reproduction_" + label)
      .outputMode("update").option("checkpointLocation", cp).trigger(Trigger.AvailableNow())
      .foreachBatch((batch: DataFrame, id: Long) => { batch.collect(); () }).start()
    q.awaitTermination()
    require(q.exception.isEmpty, "Memory trial failed")
    val wall = (System.nanoTime() - started) / 1000000L
    (q.recentProgress.filter(_.stateOperators.nonEmpty).sortBy(_.batchId), wall, cp)
  }

  private def memoryMetrics(spark: SparkSession, progress: Array[StreamingQueryProgress]): DataFrame = {
    import spark.implicits._
    progress.map(p => (
      p.batchId, p.numInputRows,
      Option(p.durationMs.get("triggerExecution")).map(_.longValue()).getOrElse(p.batchDuration),
      p.stateOperators.map(_.numRowsTotal).sum,
      p.stateOperators.map(_.memoryUsedBytes).sum,
      p.stateOperators.map(_.numRowsDroppedByWatermark).sum
    )).toSeq.toDF("batch_id", "input_rows", "duration_ms", "state_rows", "state_memory_bytes", "watermark_drops")
  }

  private def summarizeMemory(df: DataFrame, method: String, wallMs: Long): DataFrame =
    df.agg(
      count(lit(1)).as("total_batches"),
      count(when(col("input_rows") > 0, 1)).as("nonempty_batches"),
      sum("input_rows").as("total_input_rows"),
      sum("duration_ms").as("trigger_execution_ms"),
      round(avg("state_memory_bytes"), 2).as("avg_state_memory_bytes"),
      max("state_memory_bytes").as("peak_state_memory_bytes"),
      round(max("state_memory_bytes") / 1048576.0, 4).as("peak_state_memory_mib"),
      max("state_rows").as("peak_state_rows"),
      sum("watermark_drops").as("watermark_drops")
    ).withColumn("method", lit(method)).withColumn("wall_clock_ms", lit(wallMs))
      .withColumn("throughput_events_per_second", round(col("total_input_rows") * 1000.0 / col("wall_clock_ms"), 4))

  def runMemory(spark: SparkSession, topic: String = "gdelt-memory-benchmark",
    out: String = "results/reproduction/hll_memory_v1"): Unit = {
    import spark.implicits._
    configure(spark)
    fresh(out)
    val (ep, ew, ecp) = runMemoryTrial(kafkaWindows(spark, topic, "Exact"), "exact")
    val (hp, hw, hcp) = runMemoryTrial(kafkaWindows(spark, topic, "HLL 5%"), "hll")
    val e = memoryMetrics(spark, ep)
    val h = memoryMetrics(spark, hp)
    val fields = Seq("batch_id", "input_rows", "state_rows", "watermark_drops")
    val es = e.select(fields.map(col): _*)
    val hs = h.select(fields.map(col): _*)
    def ranges(p: Array[StreamingQueryProgress]) =
      p.map(x => (x.batchId, x.sources.map(s => (s.startOffset, s.endOffset)).toList)).toList
    val equalRanges = ranges(ep) == ranges(hp)
    val eMinusH = es.exceptAll(hs).count()
    val hMinusE = hs.exceptAll(es).count()
    require(ep.map(_.numInputRows).sum == 61540L && hp.map(_.numInputRows).sum == 61540L &&
      equalRanges && eMinusH == 0 && hMinusE == 0, "Incomparable replay inputs or state rows")
    save(e, s"$out/memory_benchmark_exact")
    save(h, s"$out/memory_benchmark_hll")
    ep.map(_.json).toSeq.toDS().coalesce(1).write.mode("errorifexists").text(s"$out/exact_progress_json")
    hp.map(_.json).toSeq.toDS().coalesce(1).write.mode("errorifexists").text(s"$out/hll_progress_json")
    save(Seq(("Exact", ew, ecp), ("HLL 5%", hw, hcp)).toDF("method", "wall_clock_ms", "checkpoint"),
      s"$out/metadata")
    save(Seq((61540L, 61540L, equalRanges, eMinusH, hMinusE, true, true))
      .toDF("exact_input", "hll_input", "offset_ranges_equal", "exact_minus_hll",
        "hll_minus_exact", "exact_success", "hll_success"), s"$out/memory_benchmark_validation")
    val comparison = summarizeMemory(e, "Exact", ew).unionByName(summarizeMemory(h, "HLL 5%", hw))
    comparison.show(false)
    save(comparison, s"$out/memory_benchmark_comparison")
  }

  private val scalabilitySchema = new StructType()
    .add("group_id", IntegerType).add("source_domain", StringType)

  private def runScalabilityTrial(spark: SparkSession, input: String, n: Int, method: String, rep: Int) = {
    val grouped = spark.readStream.schema(scalabilitySchema).parquet(input).groupBy("group_id")
    val df = if (method == "Exact")
      grouped.agg(size(collect_set("source_domain")).cast("long").as("distinct_domains"))
    else grouped.agg(approx_count_distinct(col("source_domain"), 0.05).as("distinct_domains"))
    val cp = checkpoint("scalability_reproduction")
    val output = new AtomicReference[Array[Row]](Array.empty[Row])
    val started = System.nanoTime()
    val q = df.writeStream.outputMode("update").option("checkpointLocation", cp)
      .trigger(Trigger.AvailableNow()).foreachBatch((batch: DataFrame, id: Long) => {
        val rows = batch.collect()
        if (rows.nonEmpty) output.set(rows)
        ()
      }).start()
    q.awaitTermination()
    val wall = (System.nanoTime() - started) / 1000000L
    val p = q.recentProgress.filter(_.stateOperators.nonEmpty)
    val rows = output.get().sortBy(_.getInt(0))
    require(q.exception.isEmpty && p.map(_.numInputRows).sum == 40000L &&
      rows.map(_.getInt(0)).toSeq == Seq(0, 1, 2, 3) && p.count(_.numInputRows > 0) == 1,
      "Unexpected controlled input or output groups")
    val estimates = rows.map(_.getLong(1))
    require(method != "Exact" || estimates.forall(_ == n.toLong), "Wrong exact cardinality")
    val errors = estimates.map(x => 100.0 * math.abs(x - n.toLong) / n)
    (n, method, rep, p.map(_.numInputRows).sum, p.map(_.stateOperators.map(_.numRowsTotal).sum).max,
      p.map(_.stateOperators.map(_.memoryUsedBytes).sum).max, wall,
      errors.sum / errors.length, errors.max, estimates.mkString(","), cp)
  }

  def runScalability(spark: SparkSession,
    historicalPath: String = "data/processed/historical_events",
    inputRoot: String = "data/experiments/hll_cardinality_reproduction_v1",
    out: String = "results/reproduction/hll_scalability_v1"): Unit = {
    import spark.implicits._
    configure(spark)
    fresh(inputRoot)
    fresh(out)
    val domains = spark.read.parquet(historicalPath).select("source_domain")
      .filter(col("source_domain").isNotNull).distinct()
      .orderBy(sha2(col("source_domain"), 256), col("source_domain")).as[String].collect()
    require(domains.length == 8425, "Expected the original 8,425-domain historical universe")
    val lookup = domains.toSeq.zipWithIndex.toDF("source_domain", "domain_idx")
    levels.foreach { n =>
      spark.range(40000L).select(
        floor(col("id") / lit(10000L)).cast("int").as("group_id"),
        pmod(pmod(col("id"), lit(10000L)), lit(n)).cast("int").as("domain_idx")
      ).join(broadcast(lookup), Seq("domain_idx"), "inner").select("group_id", "source_domain")
        .coalesce(1).write.mode("errorifexists").parquet(s"$inputRoot/n_$n")
    }
    val inputValidation = levels.map { n =>
      val d = spark.read.parquet(s"$inputRoot/n_$n")
      val g = d.groupBy("group_id").agg(count(lit(1)).as("records"), countDistinct("source_domain").as("domains"))
      (n, d.count(), g.count(), g.filter(col("records") =!= 10000L || col("domains") =!= n).count())
    }.toDF("target_cardinality", "total_records", "groups", "invalid_groups")
    inputValidation.show(false)
    require(inputValidation.filter(col("total_records") =!= 40000L || col("groups") =!= 4L ||
      col("invalid_groups") =!= 0L).count() == 0L, "Controlled input validation failed")
    save(inputValidation, s"$out/hll_scalability_input_validation")
    val fields = Seq("target_cardinality", "method", "repetition", "input_rows", "peak_state_rows",
      "peak_state_memory_bytes", "wall_clock_ms", "mean_error_pct", "max_error_pct",
      "estimated_counts", "checkpoint")
    val pilot = methods.map(m => runScalabilityTrial(spark, s"$inputRoot/n_1000", 1000, m, 0))
      .toDF(fields: _*)
    save(pilot, s"$out/hll_scalability_pilot")

    // Alternate method order across levels/repetitions; exact historical trial
    // ordering was not recovered. The saved original measurements are retained.
    val trials = (1 to 3).flatMap { rep =>
      levels.zipWithIndex.flatMap { case (n, i) =>
        val order = if ((rep + i) % 2 == 0) methods else methods.reverse
        order.map { m =>
          println(s"Controlled experiment: cardinality=$n, method=$m, repetition=$rep")
          runScalabilityTrial(spark, s"$inputRoot/n_$n", n, m, rep)
        }
      }
    }.toDF(fields: _*)
    require(trials.count() == 30, "Expected 30 measured trials, excluding pilot")
    save(trials, s"$out/hll_scalability_all_trials")
    val summary = trials.groupBy("target_cardinality", "method").agg(
      count(lit(1)).as("trials"),
      round(avg("peak_state_memory_bytes"), 2).as("avg_peak_memory_bytes"),
      min("peak_state_memory_bytes").as("min_peak_memory_bytes"),
      max("peak_state_memory_bytes").as("max_peak_memory_bytes"),
      round(avg("wall_clock_ms"), 2).as("avg_wall_ms"),
      min("wall_clock_ms").as("min_wall_ms"), max("wall_clock_ms").as("max_wall_ms"),
      round(avg("mean_error_pct"), 4).as("mean_error_pct"),
      round(max("max_error_pct"), 4).as("max_error_pct"))
    save(summary, s"$out/hll_scalability_summary")
    val ex = summary.filter(col("method") === "Exact").select(col("target_cardinality"),
      col("avg_peak_memory_bytes").as("exact_memory_bytes"), col("avg_wall_ms").as("exact_time_ms"))
    val hl = summary.filter(col("method") === "HLL 5%").select(col("target_cardinality"),
      col("avg_peak_memory_bytes").as("hll_memory_bytes"), col("avg_wall_ms").as("hll_time_ms"),
      col("mean_error_pct"), col("max_error_pct"))
    val comparison = ex.join(hl, Seq("target_cardinality"), "inner")
      .withColumn("memory_reduction_pct", round((lit(1.0) - col("hll_memory_bytes") / col("exact_memory_bytes")) * 100.0, 4))
      .withColumn("memory_ratio", round(col("exact_memory_bytes") / col("hll_memory_bytes"), 4))
    comparison.orderBy("target_cardinality").show(false)
    save(comparison.orderBy("target_cardinality"), s"$out/hll_scalability_comparison")
  }

  // Reconstructed regional batch benchmark; compare with archived measurements.
  // Explicitly use the test day directory, NOT the 30-day historical archive.
  def runRegional(spark: SparkSession, rawPath: String = "data/raw/20261115",
    out: String = "results/reproduction/hll_regional_v1"): Unit = {
    import spark.implicits._
    fresh(out)
    require(spark.streams.active.isEmpty)
    val source = HistoricalPipeline.readHistoricalEvents(spark, rawPath)
    val base = source.select("normalized_region", "source_domain")
      .filter(col("normalized_region").isNotNull && col("source_domain") =!= "").cache()
    try {
      base.count()
      val stats = base.groupBy("normalized_region").agg(
        countDistinct("source_domain").as("exact"),
        approx_count_distinct("source_domain", 0.10).as("hll_10"),
        approx_count_distinct("source_domain", 0.05).as("hll_5"),
        approx_count_distinct("source_domain", 0.02).as("hll_2")
      ).withColumn("error_10", round(abs(col("hll_10") - col("exact")) / col("exact") * 100, 2))
        .withColumn("error_5", round(abs(col("hll_5") - col("exact")) / col("exact") * 100, 2))
        .withColumn("error_2", round(abs(col("hll_2") - col("exact")) / col("exact") * 100, 2))
      save(stats, s"$out/hll_accuracy")
      val accuracy = Seq(10, 5, 2).map { rsd =>
        val error = col("error_" + rsd)
        stats.agg(count("*").as("Regions"),
          round(avg(error), 4).as("Mean_Error_Pct"),
          max(error).as("Max_Error_Pct"),
          sum(when(col("hll_" + rsd) === col("exact"), 1L).otherwise(0L)).as("Exact_Matches"))
          .withColumn("Method", lit("HLL " + rsd + "%"))
          .withColumn("Exact_Match_Pct", round(col("Exact_Matches") * 100.0 / col("Regions"), 4))
          .select("Method", "Regions", "Mean_Error_Pct", "Max_Error_Pct", "Exact_Matches", "Exact_Match_Pct")
      }.reduce((a, b) => a.unionByName(b))
      save(accuracy, s"$out/hll_accuracy_summary")
      val queries = Seq(
        "Exact" -> base.groupBy("normalized_region").agg(countDistinct("source_domain").as("domains")),
        "HLL 10%" -> base.groupBy("normalized_region").agg(approx_count_distinct("source_domain", 0.10).as("domains")),
        "HLL 5%" -> base.groupBy("normalized_region").agg(approx_count_distinct("source_domain", 0.05).as("domains")),
        "HLL 2%" -> base.groupBy("normalized_region").agg(approx_count_distinct("source_domain", 0.02).as("domains"))
      )
      queries.foreach { case (_, df) => df.collect() }
      val random = new scala.util.Random(489124L)
      val times = (1 to 5).flatMap { rep =>
        random.shuffle(queries).map { case (method, df) =>
          val started = System.nanoTime()
          df.collect()
          (method, rep, (System.nanoTime() - started) / 1e6)
        }
      }.toDF("method", "run", "time_ms")
      save(times, s"$out/hll_runtime")
      save(times.groupBy("method").agg(round(avg("time_ms"), 2).as("avg_ms"),
        round(min("time_ms"), 2).as("min_ms"), round(max("time_ms"), 2).as("max_ms")), s"$out/hll_runtime_summary")
    } finally base.unpersist()
  }

  // Untrimmed reference windows (including windows crossing day boundaries).
  def runWindowAccuracy(spark: SparkSession, rawPath: String = "data/raw/20261115",
    out: String = "results/reproduction/hll_window_v1"): Unit = {
    fresh(out)
    val events = HistoricalPipeline.readHistoricalEvents(spark, rawPath)
      .filter(col("event_id").isNotNull && col("normalized_region").isNotNull &&
        col("date_added").isNotNull && col("quad_class").isin(1, 2, 3, 4))
      .withColumn("source_domain", when(length(col("source_domain")) > 0, col("source_domain")))
    val windows = events.groupBy(window(col("date_added"), "1 hour", "15 minutes"), col("normalized_region"))
      .agg(countDistinct("source_domain").as("exact_domains"),
        approx_count_distinct("source_domain", 0.05).as("approx_domains"))
      .select(col("window.start").as("window_start"), col("window.end").as("window_end"),
        col("normalized_region"), col("exact_domains"), col("approx_domains"))
      .withColumn("error_pct", when(col("exact_domains") > 0,
        abs(col("approx_domains") - col("exact_domains")) * 100.0 / col("exact_domains"))).cache()
    try {
      require(windows.count() == 8661L, "Unexpected number of reference windows")
      val summary = windows.agg(count("*").as("Total_Windows"),
        count("error_pct").as("Relative_Error_Windows"),
        sum(when(col("exact_domains") === 0L, 1L).otherwise(0L)).as("Zero_Domain_Windows"),
        round(avg("error_pct"), 4).as("Mean_Error_Pct"), round(max("error_pct"), 4).as("Max_Error_Pct"),
        sum(when(col("exact_domains") === col("approx_domains"), 1L).otherwise(0L)).as("Exact_Matches"))
        .withColumn("Method", lit("HLL 5%"))
        .withColumn("Exact_Match_Pct", round(col("Exact_Matches") * 100.0 / col("Total_Windows"), 4))
        .select("Method", "Total_Windows", "Relative_Error_Windows", "Zero_Domain_Windows",
          "Mean_Error_Pct", "Max_Error_Pct", "Exact_Matches", "Exact_Match_Pct")
      summary.show(false)
      save(summary, s"$out/hll_window_accuracy_summary")
      save(windows.agg(count("*").as("total_windows"), min("exact_domains").as("min_domains"),
        round(avg("exact_domains"), 4).as("mean_domains"),
        expr("percentile_approx(exact_domains,0.5,10000)").as("p50_domains"),
        expr("percentile_approx(exact_domains,0.95,10000)").as("p95_domains"),
        expr("percentile_approx(exact_domains,0.99,10000)").as("p99_domains"),
        max("exact_domains").as("max_domains")), s"$out/window_domain_cardinality_summary")
      save(windows.filter(col("error_pct") === 50.0), s"$out/hll_max_error_windows")
    } finally windows.unpersist()
  }
}

