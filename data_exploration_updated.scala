// EscalAlert - GDELT data exploration, 2026-11-15
import org.apache.spark.sql.functions._

// 1. Read raw files (run spark-shell from the project directory)
val rawDF = spark.read.option("header", "false").option("sep", "\t").option("inferSchema", "false").option("pathGlobFilter", "*.CSV").csv("file:///C:/Users/DELL/Desktop/EscalAlert/data/raw/20261115")
println(s"Records: ${rawDF.count()}, Columns: ${rawDF.columns.length}, Files: ${rawDF.inputFiles.length}, Partitions: ${rawDF.rdd.getNumPartitions}")

// 2. Select relevant fields
val eventsDF = rawDF.select(col("_c0").as("event_id"), col("_c1").as("event_date"), col("_c6").as("actor1"), col("_c16").as("actor2"), col("_c26").as("event_code"), col("_c29").as("quad_class"), col("_c30").as("goldstein"), col("_c34").as("avg_tone"), col("_c52").as("location"), col("_c53").as("region"), col("_c56").as("latitude"), col("_c57").as("longitude"), col("_c59").as("date_added"), col("_c60").as("source_url"))
eventsDF.printSchema()
eventsDF.select("event_id", "event_date", "quad_class", "goldstein", "region", "date_added").show(5, false)

// 3. Data quality and distribution
eventsDF.groupBy("quad_class").count().orderBy("quad_class").show()
eventsDF.agg(count("*").as("total_events"), countDistinct("event_id").as("unique_events"), countDistinct("source_url").as("unique_urls")).show(false)
eventsDF.select(eventsDF.columns.map(c => count(when(col(c).isNull || trim(col(c)) === "", 1)).as(c)).toIndexedSeq: _*).show(false)
eventsDF.groupBy("region").count().orderBy(desc("count")).show(20, false)
eventsDF.filter(col("region").isin("GZ", "WE", "IS")).groupBy("region").count().show(false)
eventsDF.filter(lower(col("location")).rlike("gaza|palestin|west bank|jerusalem")).groupBy("region", "location").count().orderBy(desc("count")).show(50, false)

// 4. Geographic checks
eventsDF.filter(col("region") === "IS" && lower(col("location")).rlike("^gaza")).groupBy("location", "latitude", "longitude").count().orderBy(desc("count")).show(30, false)
eventsDF.filter(col("region") === "GZ").groupBy("location", "latitude", "longitude").count().orderBy(desc("count")).show(30, false)
eventsDF.filter(lower(col("location")).rlike("^jerusalem")).groupBy("region", "location", "latitude", "longitude").count().orderBy(desc("count")).show(30, false)

// 5. Conflict share before normalization
val regionStats = eventsDF.filter(col("region").isNotNull && trim(col("region")) =!= "").groupBy("region").agg(count("*").as("total_events"), sum(when(col("quad_class").isin("3", "4"), 1).otherwise(0)).as("conflict_events")).withColumn("conflict_share", round(col("conflict_events") / col("total_events") * 100, 2))
regionStats.filter(col("region").isin("GZ", "WE", "IS")).show(false)
regionStats.orderBy(desc("total_events")).show(20, false)

// 6. Experimental normalization rule specific to the observed sample.
// Retain the original region. This rule is not a general geocoding solution.
val normalizedDF = eventsDF.withColumn("normalized_region", when(col("region") === "IS" && lower(col("location")).rlike("^gaza( city)?,") && col("latitude") === "31.4167" && col("longitude") === "34.3333", "GZ").otherwise(col("region")))
normalizedDF.filter(col("region") =!= col("normalized_region")).groupBy("region", "normalized_region").count().show(false)
normalizedDF.filter(col("normalized_region").isin("GZ", "WE", "IS")).groupBy("normalized_region").count().show(false)
val normalizedStats = normalizedDF.filter(col("normalized_region").isNotNull && trim(col("normalized_region")) =!= "").groupBy("normalized_region").agg(count("*").as("total_events"), sum(when(col("quad_class").isin("3", "4"), 1).otherwise(0)).as("conflict_events")).withColumn("conflict_share", round(col("conflict_events") / col("total_events") * 100, 2))
normalizedStats.filter(col("normalized_region").isin("GZ", "WE", "IS")).show(false)

// Checkpoint: 61540 records, 11201 distinct URLs, 933 reassigned records.
// Next session: type conversion, domain extraction, HyperLogLog++ evaluation.

// 7. Data type conversion
spark.conf.set("spark.sql.session.timeZone", "UTC")
val typedDF = normalizedDF.withColumn("event_id", expr("try_cast(event_id as bigint)")).withColumn("event_date", to_date(col("event_date"), "yyyyMMdd")).withColumn("date_added", to_timestamp(col("date_added"), "yyyyMMddHHmmss")).withColumn("quad_class", expr("try_cast(quad_class as int)")).withColumn("goldstein", expr("try_cast(goldstein as double)")).withColumn("avg_tone", expr("try_cast(avg_tone as double)")).withColumn("latitude", expr("try_cast(latitude as double)")).withColumn("longitude", expr("try_cast(longitude as double)"))
typedDF.printSchema()
typedDF.select("event_id", "event_date", "date_added", "quad_class", "goldstein").show(5, false)
typedDF.select(typedDF.columns.map(c => count(when(col(c).isNull, 1)).as(c)).toIndexedSeq: _*).show(false)

// 8. Domain extraction (normalized host, not necessarily an independent outlet)
val enrichedDF = typedDF.withColumn("source_domain", regexp_replace(lower(regexp_extract(trim(col("source_url")), "(?i)^https?://([^/:?#]+)", 1)), "^www\\.", ""))
enrichedDF.agg(count("*").as("total_events"), countDistinct("source_url").as("unique_urls"), countDistinct(when(col("source_domain") =!= "", col("source_domain"))).as("unique_domains"), count(when(col("source_domain") === "" || col("source_domain").isNull, 1)).as("missing_domains")).show(false)
enrichedDF.filter(col("source_domain") =!= "").groupBy("source_domain").count().orderBy(desc("count")).show(15, false)
val domainStats = enrichedDF.filter(col("normalized_region").isNotNull && col("source_domain") =!= "").groupBy("normalized_region").agg(count("*").as("total_events"), countDistinct("source_url").as("unique_urls"), countDistinct("source_domain").as("unique_domains"))
domainStats.filter(col("normalized_region").isin("GZ", "WE", "IS")).show(false)

// 9. HyperLogLog++ accuracy evaluation
enrichedDF.agg(countDistinct("source_domain").as("exact"), approx_count_distinct("source_domain", 0.10).as("hll_10"), approx_count_distinct("source_domain", 0.05).as("hll_5"), approx_count_distinct("source_domain", 0.02).as("hll_2")).show(false)
val hllStats = enrichedDF.filter(col("normalized_region").isNotNull && col("source_domain") =!= "").groupBy("normalized_region").agg(countDistinct("source_domain").as("exact"), approx_count_distinct("source_domain", 0.10).as("hll_10"), approx_count_distinct("source_domain", 0.05).as("hll_5"), approx_count_distinct("source_domain", 0.02).as("hll_2"))
val hllErrors = hllStats.withColumn("error_10", round(abs(col("hll_10") - col("exact")) / col("exact") * 100, 2)).withColumn("error_5", round(abs(col("hll_5") - col("exact")) / col("exact") * 100, 2)).withColumn("error_2", round(abs(col("hll_2") - col("exact")) / col("exact") * 100, 2))
hllErrors.filter(col("normalized_region").isin("GZ", "WE", "IS")).show(false)
hllErrors.orderBy(desc("exact")).show(20, false)
hllErrors.agg(count("*").as("regions"), round(avg("error_10"), 2).as("mean_10"), round(avg("error_5"), 2).as("mean_5"), round(avg("error_2"), 2).as("mean_2")).show(false)
hllErrors.agg(max("error_10").as("max_10"), max("error_5").as("max_5"), max("error_2").as("max_2")).show(false)
hllErrors.filter(col("exact") >= 100).agg(count("*").as("regions"), round(avg("error_10"), 2).as("mean_10"), round(avg("error_5"), 2).as("mean_5"), round(avg("error_2"), 2).as("mean_2")).show(false)

// 10. Benchmark definitions. No automatic rerun or overwrite of saved results.
import spark.implicits._
val benchmarkDF = enrichedDF.select("normalized_region", "source_domain").filter(col("normalized_region").isNotNull && col("source_domain") =!= "").cache()
benchmarkDF.count()
val exactQuery = benchmarkDF.groupBy("normalized_region").agg(countDistinct("source_domain").as("domains"))
val hll10Query = benchmarkDF.groupBy("normalized_region").agg(approx_count_distinct("source_domain", 0.10).as("domains"))
val hll5Query = benchmarkDF.groupBy("normalized_region").agg(approx_count_distinct("source_domain", 0.05).as("domains"))
val hll2Query = benchmarkDF.groupBy("normalized_region").agg(approx_count_distinct("source_domain", 0.02).as("domains"))
def measureTime(df: org.apache.spark.sql.DataFrame): Double = { val start = System.nanoTime(); df.collect(); (System.nanoTime() - start) / 1e6 }
val queries = Seq("Exact" -> exactQuery, "HLL 10%" -> hll10Query, "HLL 5%" -> hll5Query, "HLL 2%" -> hll2Query)
// To repeat the original preliminary benchmark (optional):
// queries.foreach { case (_, q) => q.collect() }
// val timings = (1 to 5).flatMap(i => scala.util.Random.shuffle(queries).map { case (name, q) => (name, i, measureTime(q)) }).toDF("method", "run", "time_ms")
// timings.orderBy("method", "run").show(20, false)
// timings.groupBy("method").agg(round(avg("time_ms"), 2).as("avg_ms"), round(min("time_ms"), 2).as("min_ms"), round(max("time_ms"), 2).as("max_ms")).orderBy("avg_ms").show(false)
// Original December 5 measurements must be saved separately before exiting Spark.
// Next: Kafka setup, replay producer, Structured Streaming.
