import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

import java.nio.file.{Files, Paths, StandardOpenOption, StandardCopyOption, AtomicMoveNotSupportedException}
import java.nio.channels.FileChannel
import scala.util.control.NonFatal
import java.nio.charset.StandardCharsets

object RepeatableDemo {

  val mongoUri = "mongodb://127.0.0.1:27018"
  val database = "escalalert"
  val control = Paths.get("results/demo_control_repeatable")
  val currentFile = control.resolve("current_run.txt")
  val heartbeatFile = control.resolve("worker.json")
  val stopFile = control.resolve("stop.request")

  def validRun(id: String): Boolean = id.matches("r[0-9a-f]{16}")
  def runDir(id: String) = Paths.get(s"results/demo_ingestion_20261217_$id")
  def collectionFor(id: String): String = s"demo_raw_events_20261217_$id"

  val schema = new StructType()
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


  def processBatch(batch: DataFrame, batchId: Long, runId: String): Unit = {
    val collection = collectionFor(runId)
    val progressFile = runDir(runId).resolve("spark_progress.jsonl")

    val cached = batch.persist()

    try {

      val n = cached.count()

      if (n > 0) {

        require(
          cached.filter(
            col("event_id").isNull ||
            col("date_added").isNull ||
            col("event_date").isNull
          ).count() == 0,
          "Invalid event in demo batch"
        )

        val documents = cached
          .withColumn("batch_id", lit(batchId))
          .withColumn("ingested_at", current_timestamp())

        documents.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", database)
          .option("collection", collection)
          .option("operationType", "replace")
          .option("idFieldList", "_id")
          .option("upsertDocument", "true")
          .save()

        val timestamp = java.time.Instant.now().toString

        val progress =
          s"""{"batch_id":$batchId,"input_rows":$n,"completed_rows":$n,"timestamp":"$timestamp"}""" + "\n"

        Files.write(
          progressFile,
          progress.getBytes(StandardCharsets.UTF_8),
          StandardOpenOption.CREATE,
          StandardOpenOption.APPEND
        )

        println(s"Batch $batchId: $n records written successfully")

      }

    } finally {
      cached.unpersist()
    }
  }


  def start(spark: SparkSession, runId: String): StreamingQuery = {
    require(validRun(runId), "Invalid demo run")
    require(Files.isRegularFile(runDir(runId).resolve("prepared")), "Run is not prepared")
    val topic = s"gdelt-demo-20261217-$runId"
    val checkpoint = s"checkpoints/demo_ingestion_20261217_$runId"
    val progressDir = runDir(runId)

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    Files.createDirectories(progressDir)

    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:9092")
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "100")
      .option("failOnDataLoss", "true")
      .load()

    val events = kafka.select(
      col("key").cast("string").as("kafka_key"),
      col("value").cast("string").as("raw_json"),
      col("topic").as("kafka_topic"),
      col("partition").as("kafka_partition"),
      col("offset").as("kafka_offset"),
      col("timestamp").as("kafka_timestamp")
    )
      .withColumn(
        "event",
        from_json(col("raw_json"), schema)
      )
      .select(
        "event.*",
        "kafka_key",
        "raw_json",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp"
      )
      .withColumn(
        "event_date",
        to_date(col("event_date"))
      )
      .withColumn(
        "date_added",
        to_timestamp(col("date_added"))
      )
      .withColumn(
        "is_conflict",
        col("quad_class").isin(3, 4)
      )
      .withColumn(
        "has_valid_geo",
        col("normalized_region").isNotNull
      )
      .withColumn(
        "_id",
        concat_ws(
          ":",
          col("kafka_topic"),
          col("kafka_partition"),
          col("kafka_offset")
        )
      )

    events.writeStream
      .queryName(s"demo_ingestion_20261217_$runId")
      .outputMode("append")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch(
        (batch: DataFrame, id: Long) =>
          processBatch(batch, id, runId)
      )
      .start()
  }

  private def quoted(s: String): String = {
    val escaped = s.flatMap {
      case '"'  => "\\\""
      case '\\' => "\\\\"
      case '\n' => "\\n"
      case '\r' => "\\r"
      case '\t' => "\\t"
      case c if c < ' ' => f"\\u${c.toInt}%04x"
      case c => c.toString
    }
    "\"" + escaped + "\""
  }

  private def heartbeat(id: String, state: String, detail: String): Unit = {
    val value = s"""{"run_id":${quoted(id)},"state":${quoted(state)},"message":${quoted(detail)},"updated_ms":${System.currentTimeMillis()}}"""
    val tmp = control.resolve("worker.tmp")
    Files.write(tmp, value.getBytes(StandardCharsets.UTF_8),
      StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)
    try {
      Files.move(tmp, heartbeatFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    } catch {
      case _: AtomicMoveNotSupportedException =>
        Files.move(tmp, heartbeatFile, StandardCopyOption.REPLACE_EXISTING)
    }
  }

  def serve(spark: SparkSession): Unit = {
    Files.createDirectories(control)
    val channel = FileChannel.open(control.resolve("worker.lock"),
      StandardOpenOption.CREATE, StandardOpenOption.WRITE)
    val lock = try channel.tryLock() catch {
      case NonFatal(e) => channel.close(); throw e
    }
    if (lock == null) {
      channel.close()
      throw new IllegalStateException("Another repeatable demo worker is already running")
    }
    var active: Option[StreamingQuery] = None
    var selected = ""
    var state = "idle"
    var detail = "Waiting for New Demo"
    def report(): Unit = {
      try heartbeat(selected, state, detail)
      catch {
        case NonFatal(e) => println("Demo heartbeat: " + e.getMessage)
      }
    }
    try {
      println("Repeatable demo worker started. Use New Demo in the dashboard.")
      while (!Files.exists(stopFile)) {
        val requested =
          if (Files.isRegularFile(currentFile))
            try new String(Files.readAllBytes(currentFile), StandardCharsets.UTF_8).trim
            catch { case NonFatal(_) => selected }
          else ""

        if (requested != selected) {
          state = "switching"
          detail = "Stopping previous demo and preparing the new query"
          report()
          // If stopping fails, do not start any second query.
          active.foreach(q => if (q.isActive) q.stop())
          active = None
          selected = requested
          if (selected.isEmpty) {
            state = "idle"
            detail = "Waiting for New Demo"
          } else {
            try {
              require(validRun(selected), "Invalid demo run request")
              state = "starting"
              detail = "Starting Spark streaming"
              report()
              active = Some(start(spark, selected))
              state = "ready"
              detail = "Spark query is active"
            } catch {
              case NonFatal(e) =>
                state = "failed"
                detail = Option(e.getMessage).getOrElse(e.toString)
            }
          }
        }
        active.foreach { q =>
          if (!q.isActive) {
            state = "failed"
            detail = q.exception.map(_.getMessage).getOrElse("Spark query stopped")
          }
        }
        report()
        Thread.sleep(1000)
      }
    } finally {
      try {
        active.foreach(q => if (q.isActive) q.stop())
        state = "stopped"
        detail = "Worker stopped"
        report()
      } finally {
        try Files.deleteIfExists(stopFile)
        finally {
          try lock.release()
          finally channel.close()
        }
      }
    }
    println("Repeatable demo worker stopped.")
  }
}
