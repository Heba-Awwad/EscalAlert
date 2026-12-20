import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

import java.nio.file.{Files, Paths, StandardOpenOption}
import java.nio.charset.StandardCharsets

object DemoIngestion {

  val topic = "gdelt-demo-20261217-v1"

  val mongoUri = "mongodb://127.0.0.1:27018"
  val database = "escalalert"
  val collection = "demo_raw_events_20261217_v1"

  val checkpoint =
    "checkpoints/demo_ingestion_20261217_v1"

  val progressDir =
    Paths.get("results/demo_ingestion_20261217_v1")

  val progressFile =
    progressDir.resolve("spark_progress.jsonl")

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


  def processBatch(batch: DataFrame, batchId: Long): Unit = {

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


  def start(spark: SparkSession): StreamingQuery = {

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
      .queryName("demo_ingestion_20261217_v1")
      .outputMode("append")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch(
        (batch: DataFrame, id: Long) =>
          processBatch(batch, id)
      )
      .start()
  }
}