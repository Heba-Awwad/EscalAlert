// EscalAlert: initial streaming experiment (console sink).
// Start Spark with:
// spark-shell --master "local[*]" --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0
// Then use :load streaming_analysis.scala
// Stop an existing query before loading this script.
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "12")

val kafkaDF = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "127.0.0.1:9092").option("subscribe", "gdelt-events").option("startingOffsets", "earliest").load()

val eventSchema = new StructType().add("event_id", LongType).add("event_date", StringType).add("actor1", StringType).add("actor2", StringType).add("event_code", StringType).add("quad_class", IntegerType).add("goldstein", DoubleType).add("avg_tone", DoubleType).add("location", StringType).add("region", StringType).add("normalized_region", StringType).add("latitude", DoubleType).add("longitude", DoubleType).add("date_added", TimestampType).add("source_url", StringType).add("source_domain", StringType)

val parsedDF = kafkaDF.select(col("key").cast("string").as("kafka_key"), from_json(col("value").cast("string"), eventSchema).as("event"), col("partition"), col("offset")).select("event.*", "kafka_key", "partition", "offset")

val validDF = parsedDF.filter(col("event_id").isNotNull && col("normalized_region").isNotNull && col("date_added").isNotNull && col("quad_class").isin(1, 2, 3, 4))

val windowStats = validDF.withWatermark("date_added", "30 minutes").groupBy(window(col("date_added"), "1 hour", "15 minutes"), col("normalized_region")).agg(count("*").as("total_events"), sum(when(col("quad_class").isin(3, 4), 1).otherwise(0)).as("conflict_events"), round(avg("goldstein"), 2).as("avg_goldstein"), round(avg("avg_tone"), 2).as("mean_tone"), approx_count_distinct("source_domain", 0.05).as("approx_domains")).withColumn("conflict_share", round(col("conflict_events") / col("total_events") * 100, 2))

// Reuse the original checkpoint to resume, not to replay processed offsets.
val query = windowStats.filter(col("normalized_region").isin("GZ", "WE", "IS")).writeStream.format("console").outputMode("update").option("truncate", "false").option("numRows", 30).option("checkpointLocation", "file:///C:/Users/DELL/Desktop/EscalAlert/checkpoints/window_test_v1").trigger(Trigger.ProcessingTime("5 seconds")).start()

println("Streaming query active: " + query.isActive)
// Inspect with query.status, query.lastProgress, query.recentProgress.
// Stop gracefully with query.stop(). Do not resend the original dataset.
// Console output is not a durable result store. MongoDB integration is separate.
