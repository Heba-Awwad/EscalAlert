// EscalAlert: run in spark-shell with Kafka and MongoDB connectors.
// Load with :load mongodb_streaming.scala from the project directory.
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "12")

val projectRoot = java.nio.file.Paths.get("").toAbsolutePath.normalize()
val mongoCheckpoint = projectRoot.resolve("checkpoints/mongodb_stream_v1").toUri.toString
val mongoUri = "mongodb://127.0.0.1:27018"
val eventSchema = new StructType().add("event_id", LongType).add("event_date", StringType).add("actor1", StringType).add("actor2", StringType).add("event_code", StringType).add("quad_class", IntegerType).add("goldstein", DoubleType).add("avg_tone", DoubleType).add("location", StringType).add("region", StringType).add("normalized_region", StringType).add("latitude", DoubleType).add("longitude", DoubleType).add("date_added", TimestampType).add("source_url", StringType).add("source_domain", StringType)
val mongoStream = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "127.0.0.1:9092").option("subscribe", "gdelt-events").option("startingOffsets", "earliest").load()
val mongoParsed = mongoStream.select(from_json(col("value").cast("string"), eventSchema).as("event")).select("event.*")
val mongoValid = mongoParsed.filter(col("event_id").isNotNull && col("normalized_region").isNotNull && col("date_added").isNotNull && col("quad_class").isin(1, 2, 3, 4))
val mongoStats = mongoValid.withWatermark("date_added", "30 minutes").groupBy(window(col("date_added"), "1 hour", "15 minutes"), col("normalized_region")).agg(count("*").as("total_events"), sum(when(col("quad_class").isin(3, 4), 1).otherwise(0)).as("conflict_events"), round(avg("goldstein"), 2).as("avg_goldstein"), round(avg("avg_tone"), 2).as("mean_tone"), approx_count_distinct("source_domain", 0.05).as("approx_domains")).withColumn("conflict_share", round(col("conflict_events") * 100.0 / col("total_events"), 2))
val mongoOutput = mongoStats.select(col("window.start").as("window_start"), col("window.end").as("window_end"), col("normalized_region"), col("total_events"), col("conflict_events"), col("avg_goldstein"), col("mean_tone"), col("approx_domains"), col("conflict_share")).withColumn("_id", concat_ws("_", col("normalized_region"), date_format(col("window_start"), "yyyyMMddHHmmss"), date_format(col("window_end"), "yyyyMMddHHmmss")))
// Loading this file starts an AvailableNow run. Existing checkpoint resumes offsets.
// Do not delete the checkpoint or resend existing events. Create the unique index first.
val mongoQuery = mongoOutput.writeStream.outputMode("update").option("checkpointLocation", mongoCheckpoint).trigger(Trigger.AvailableNow()).foreachBatch((df: org.apache.spark.sql.DataFrame, batchId: Long) => { df.write.format("mongodb").mode("append").option("connection.uri", mongoUri).option("database", "escalalert").option("collection", "region_windows").option("operationtype", "replace").option("idfieldlist", "_id").option("upsertdocument", "true").save(); () }).start()
mongoQuery.awaitTermination()
println(s"Input records in retained progress: ${mongoQuery.recentProgress.map(_.numInputRows).sum}")
println(s"Rows dropped by watermark: ${mongoQuery.recentProgress.flatMap(_.stateOperators).map(_.numRowsDroppedByWatermark).sum}")
val mongoFinal = spark.read.format("mongodb").option("connection.uri", mongoUri).option("database", "escalalert").option("collection", "region_windows").load()
mongoFinal.agg(count("*").as("total_documents"), countDistinct("_id").as("unique_ids"), sum("total_events").as("total_window_events"), countDistinct("normalized_region").as("total_regions")).show(false)
