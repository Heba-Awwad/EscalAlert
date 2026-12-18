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
