// EscalAlert: run in spark-shell with MongoDB Spark Connector 11.2.0.
// Run from the EscalAlert project directory using :load spark_sql_analytics.scala
import org.apache.spark.sql.functions._
spark.conf.set("spark.sql.session.timeZone", "UTC")
val analyticsRoot = java.nio.file.Paths.get("").toAbsolutePath.resolve("results")
val analyticsRaw = spark.read.format("mongodb").option("connection.uri", "mongodb://127.0.0.1:27018").option("database", "escalalert").option("collection", "raw_events").load()
val analyticsWindows = spark.read.format("mongodb").option("connection.uri", "mongodb://127.0.0.1:27018").option("database", "escalalert").option("collection", "region_windows").load()
analyticsRaw.createOrReplaceTempView("raw_events")
analyticsWindows.createOrReplaceTempView("region_windows")
val sqlRegionalRanking = spark.sql("SELECT normalized_region, COUNT(*) AS total_events, SUM(CASE WHEN is_conflict THEN 1 ELSE 0 END) AS conflict_events, ROUND(AVG(CASE WHEN is_conflict THEN 1.0 ELSE 0.0 END)*100,2) AS conflict_share, ROUND(AVG(goldstein),2) AS avg_goldstein, ROUND(AVG(avg_tone),2) AS mean_tone FROM raw_events WHERE has_valid_geo = true GROUP BY normalized_region HAVING COUNT(*) >= 100 ORDER BY conflict_share DESC")
val sqlRegionalComparison = spark.sql("SELECT normalized_region, COUNT(*) AS total_events, SUM(CASE WHEN is_conflict THEN 1 ELSE 0 END) AS conflict_events, ROUND(AVG(CASE WHEN is_conflict THEN 1.0 ELSE 0.0 END)*100,2) AS conflict_share, ROUND(AVG(goldstein),2) AS avg_goldstein, ROUND(AVG(avg_tone),2) AS mean_tone, COUNT(DISTINCT source_domain) AS exact_domains, APPROX_COUNT_DISTINCT(source_domain,0.05) AS approx_domains FROM raw_events WHERE normalized_region IN ('GZ','WE','IS') GROUP BY normalized_region ORDER BY normalized_region")
val sqlHourlyTrend = spark.sql("SELECT DATE_TRUNC('HOUR',date_added) AS event_hour, normalized_region, COUNT(*) AS total_events, SUM(CASE WHEN is_conflict THEN 1 ELSE 0 END) AS conflict_events, ROUND(AVG(CASE WHEN is_conflict THEN 1.0 ELSE 0.0 END)*100,2) AS conflict_share FROM raw_events WHERE normalized_region IN ('GZ','WE','IS') GROUP BY DATE_TRUNC('HOUR',date_added), normalized_region ORDER BY event_hour, normalized_region")
val sqlGlobalConflict = spark.sql("SELECT is_conflict, COUNT(*) AS total_events, ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS percentage FROM raw_events GROUP BY is_conflict")
val analyticsOutputs = Seq("sql_regional_ranking" -> sqlRegionalRanking, "sql_regional_comparison" -> sqlRegionalComparison, "sql_hourly_trend" -> sqlHourlyTrend, "sql_global_conflict" -> sqlGlobalConflict)
analyticsOutputs.foreach { case (name, df) => df.coalesce(1).write.mode("overwrite").option("header", "true").csv(analyticsRoot.resolve(name).toUri.toString) }
