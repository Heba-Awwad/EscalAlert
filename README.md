# EscalAlert

**A streaming big-data decision-support prototype for monitoring unusual regional conflict-related media activity.**

EscalAlert combines historical GDELT event records with an accelerated replay of a separate day of events. Apache Kafka transports the event stream; Apache Spark Structured Streaming builds sliding-window aggregates and compares conflict shares against historical regional baselines; MongoDB stores results; Streamlit provides an interactive monitoring dashboard.

This is an academic prototype for Big Data Analytics (489124), not an operational forecasting or early-warning service. An alert means an unusual proportion of conflict-coded media events relative to a regional baseline. It does not establish that an actual escalation has occurred or will occur.

## Architecture

~~~mermaid
flowchart LR
    A[GDELT historical files] --> B[Spark historical processing]
    B --> C[(MongoDB baselines)]
    D[GDELT test-day files] --> E[Python replay producer]
    E --> F[Kafka - KRaft]
    F --> G[Spark Structured Streaming]
    F --> R[Raw event storage]
    C --> G
    G --> H[(MongoDB scored windows)]
    R --> I[Streamlit dashboard]
    H --> I
    G --> J[Evaluation metrics]
    J --> K[Python evaluation plots]
~~~

Kafka uses a single broker/controller in KRaft mode (no ZooKeeper), six partitions, and region-based message keys. Spark uses micro-batch processing, checkpointing and a bounded event-time watermark. MongoDB receives document replacements/upserts using deterministic identifiers. This is a single-machine experimental deployment, not a fault-tolerant multi-node cluster.

## Data and analytical method

- Source: [GDELT 2.0 event exports](https://data.gdeltproject.org/gdeltv2/).
- Historical files: 16 October–14 November 2026 inclusive (UTC), 2,880 expected 15-minute files.
- Evaluation/replay day: 15 November 2026 (UTC), 96 files.
- The historical archive contains 3,074,934 events and the test day contains 61,540 producer records. Of the latter, 59,858 have the required usable region/time information for analysis.
- Event time comes from GDELT's addition timestamp (DATEADDED), not the event's reported date. Region codes are normalized consistently between historical data and the producer. A narrow sample-specific correction maps the source code IS to GZ when the Gaza location text and original coordinate strings satisfy the implemented rule; the original region is retained.
- Domains are extracted from the source URL, lowercased and stripped of an initial "www.".
- Conflict-coded events are QuadClass 3 or 4. Conflict share is their count divided by total events, expressed as a percentage.
- Windows are one hour wide with a 15-minute slide and a 30-minute streaming watermark. Complete historical windows within the historical interval form the baseline. Only complete test-day windows are scored; edge windows in the untrimmed aggregation are retained for separate validation.
- The regional baseline uses windows with at least 10 events; at least 100 historical eligible windows and a positive sample standard deviation are required.
- For each eligible current window, z-score = (current conflict share - regional historical mean) / regional historical sample standard deviation. The default alert threshold is z >= 2.0.
- Spark's approximate distinct-count aggregation (HyperLogLog++, HLL++) estimates source-domain diversity with relative standard deviation (RSD) set to 0.05. Exact counts are used as evaluation references. RSD is a precision parameter, not a guarantee that every observed relative error is below 5%. Domain counts do not measure independent confirmation, truth or credibility.
- Update-mode window results may be revised until the watermark passes the window end. The final replay watermark was 15 November 2026 23:15 UTC. The dashboard distinguishes finalized from provisional windows.

The raw datasets, processed Parquet files, local virtual environments, checkpoints, database files and full raw logs are deliberately excluded from Git. The downloaders, implementation, curated experimental CSVs and figure-generation script are included. Consult GDELT for its data-use terms and citation information.

## Repository guide

| Path | Purpose |
|---|---|
| docker-compose.yml | Single-node Kafka KRaft and MongoDB configuration |
| download_gdelt.py / download_historical.py | Download the replay and preceding historical datasets |
| replay_producer.py | Accelerated, chronological test-day replay into gdelt-events |
| memory_benchmark_producer.py | Replay into the isolated memory-benchmark topic |
| rate_benchmark_producer.py | Replay into isolated rate-benchmark topics |
| historical_pipeline.scala | Rebuild historical events, windows and baselines; compare against original outputs |
| rate_benchmark_pipeline.scala | Shared parsing, window aggregation, scoring and rate-benchmark query |
| final_pipeline.scala | End-to-end bounded replay, MongoDB storage, progress export and validation |
| evaluation/hll_benchmarks.scala | Reconstructed standalone HLL++ benchmark runners |
| dashboard/app_v5.py | Final Streamlit dashboard: analysis and repeatable ingestion demo |
| dashboard/app.py / app_v2.py / app_v3.py / app_v4.py | Earlier dashboard prototypes retained for development history |
| paper/ | Final paper, LaTeX source, references and figures |
| evaluation/results/ | Curated original measurements and separately labelled reproduction checks |
| evaluation/plot_results.py | Regenerate the six evaluation figures from CSV files |
| evaluation/figures/ | PNG and PDF plots and derived_metrics.csv |
| requirements-ingestion.txt | Python dependencies for download and replay |
| dashboard/requirements.txt / evaluation/requirements.txt | Separate dashboard and plotting dependencies |

The other root-level Scala and Python files are earlier exploratory implementations. Use the named reproducible pipeline files for the setup below.

## Quick reproduction: figures only

No Kafka, MongoDB, GDELT download or Spark installation is required to reproduce the archived evaluation charts.

From the project root in PowerShell, using Python 3.12:

~~~powershell
python -m venv .venv-evaluation
.\.venv-evaluation\Scripts\python.exe -m pip install -r .\evaluation\requirements.txt
.\.venv-evaluation\Scripts\python.exe .\evaluation\plot_results.py
~~~

This reads the committed CSVs and writes six PNGs, six PDFs and derived_metrics.csv into evaluation/figures. It does not rerun Spark or change the measured input CSVs.

## Full system reproduction (Windows / PowerShell)

The following is a **fresh-install walkthrough**. Run from the project root. Do not replay into an already populated topic or reuse a previous experiment's checkpoint/output directory. Do not delete an existing database or volume to follow these instructions. For independent reruns, use a separate topic, database where applicable, checkpoint and output path.

### 1. Environment

Recorded evaluation system:

| Component | Version / setting |
|---|---|
| OS | Windows 11 Education, 64-bit |
| CPU / RAM | Intel Core i5-1235U, 10 cores / 12 logical processors, 15.69 GiB RAM |
| Java | Temurin OpenJDK 21.0.12.1 |
| Python | 3.12.7 |
| Spark / Scala | Spark 4.2.0 / Scala 2.13.18 |
| Kafka broker | Apache Kafka 4.1.1 (KRaft) |
| MongoDB | 8.0 series |
| Spark Kafka connector | spark-sql-kafka-0-10_2.13:4.2.0 |
| MongoDB Spark connector | mongo-spark-connector_2.13:11.2.0 |
| Docker / Compose | 29.10.1 / 5.8.1 |
| Spark execution | local[4], driver memory 3g |
| Shuffle partitions | 96 for integrated pipeline; 12 for isolated HLL state-memory tests |

The Kafka Python client version (3.0.13) and the Kafka Java client version resolved by the Spark connector (3.9.2) are not the Kafka broker version.

Install Git, Python 3.12, JDK 21, Apache Spark 4.2.0 and Docker with Compose. Configure JAVA_HOME, SPARK_HOME and PATH for your local installation. A functional Windows Spark/Hadoop setup is required; validate it with the commands below before starting. The first Spark connector launch may download Maven dependencies. Enough free disk space is required for datasets, Parquet output, checkpoints and Docker volumes; the original project alone occupied about 1.5 GiB before the virtual environments and Docker storage.

Clone this repository using its GitHub clone URL, open the resulting directory and run:

~~~powershell
git --version
java -version
python --version
spark-shell --version
docker --version
docker compose version

python -m venv .venv-ingestion
.\.venv-ingestion\Scripts\python.exe -m pip install -r .\requirements-ingestion.txt

python -m venv .venv-dashboard
.\.venv-dashboard\Scripts\python.exe -m pip install -r .\dashboard\requirements.txt
~~~

Explicit interpreter paths avoid activating the wrong environment. Existing installations can reuse their compatible environments.

### 2. Download the datasets

Internet access to GDELT is required. The two date ranges are fixed for comparability with the published experiments.

~~~powershell
.\.venv-ingestion\Scripts\python.exe .\download_gdelt.py
.\.venv-ingestion\Scripts\python.exe .\download_historical.py --start 20261016 --end 20261114 --workers 4 --retries 3

(Get-ChildItem .\data\raw\20261115 -Filter "*.CSV" -File).Count
(Get-ChildItem .\data\historical -Filter "*.CSV" -File -Recurse).Count
~~~

Expect 96 and 2,880 respectively. Check the downloader summaries for failed files before continuing. Downloading the historical dataset may take substantial time. Existing files are skipped by the downloaders; do not substitute another day without updating the fixed experiment configuration and treating the results as a new dataset.

### 3. Start the services

~~~powershell
docker compose up -d
docker compose ps
docker exec escalalert-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic gdelt-events --partitions 6 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1
docker exec escalalert-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gdelt-events
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.getCollectionNames()"
~~~

On a fresh installation the six offsets must all be zero and the database must contain no collections. Wait for the services to become ready if needed. The explicitly created topic uses unlimited retention for reproducibility of this finite dataset. The original live topic used Kafka's default seven-day retention and its data later expired.

### 4. Publish the finite replay dataset

~~~powershell
.\.venv-ingestion\Scripts\python.exe .\replay_producer.py
.\.venv-ingestion\Scripts\python.exe .\replay_producer.py --send --speed 1000
docker exec escalalert-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gdelt-events
~~~

The first command is a dry run. Use --send once on a fresh empty topic only. Expect 61,540 confirmed messages and end offsets 10024, 8742, 18764, 7183, 5370 and 11457 for partitions 0–5. The speed argument is a time-compression factor, not a target number of events per second.

### 5. Rebuild the historical baselines

Open a Spark shell from the project root with both connectors:

~~~powershell
spark-shell --master "local[4]" --driver-memory 3g --conf spark.sql.shuffle.partitions=96 --conf spark.sql.files.maxPartitionBytes=33554432 --conf spark.sql.adaptive.enabled=true --conf spark.sql.streaming.numRecentProgressUpdates=1000 --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,org.mongodb.spark:mongo-spark-connector_2.13:11.2.0"
~~~

At the Scala prompt, not the PowerShell prompt:

~~~scala
:load historical_pipeline.scala
HistoricalPipeline.build(spark,"data/historical","data/reproduction/historical_v1")
HistoricalPipeline.writeBaselines(spark,"data/reproduction/historical_v1/historical_baselines","escalalert","baselines")
~~~

Expected historical outputs: 3,074,934 events; 323,190 complete windows; 227 baselines (155 valid and 72 invalid). The build refuses to overwrite an existing output directory.

If the original historical Parquet outputs are also present locally, HistoricalPipeline.validate(spark) compares the reproduced event profile, window and baseline results against them. It is not required on a clean clone: the original large files are not distributed.

### 6. Run the complete Kafka → Spark → MongoDB pipeline

In the same Scala shell:

~~~scala
:load rate_benchmark_pipeline.scala
:load final_pipeline.scala
FinalPipeline.runAvailableNow(spark,"gdelt-events","escalalert","checkpoints/final_fresh_v1","results/reproduction/final_fresh_v1")
spark.streams.active.length
~~~

This bounded replay assumes the producer has finished publishing. It stores the full raw replay via the Kafka batch reader, then processes the same input through Structured Streaming with AvailableNow, approximately 4,000 Kafka offsets per micro-batch, update mode, and MongoDB upserts. It exports state/performance progress and finality. Expect zero active queries when finished.

An independent historical rebuild and integrated replay were tested against the original outputs using the isolated database escalalert_reproduction. FinalPipeline.validate(spark,"escalalert_reproduction") is intended for an installation that also retains the original escalalert reference database. It is not a clean-clone validation command.

Exit the shell safely with :quit. In PowerShell check:

~~~powershell
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.raw_events.countDocuments({})"
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.baselines.countDocuments({})"
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.live_scored_windows.countDocuments({})"
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.live_scored_windows.countDocuments({is_alert:true})"
~~~

Expected results: 61,540; 227; 8,305; 194. Of the scored windows, 8,050 are finalized (192 alert) and 255 provisional (2 alert). Alert windows can overlap and must not be counted as unique real-world incidents.

### 7. Launch the dashboard

Create the read indexes used by the current dashboard:

~~~powershell
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.live_scored_windows.createIndex({normalized_region:1,window_start:1},{name:'live_region_time'})"
docker exec escalalert-mongodb mongosh escalalert --quiet --eval "db.live_scored_windows.createIndex({is_alert:1,z_score:-1},{name:'live_alert_zscore'})"
~~~

The dashboard uses the local escalalert database and expects streaming progress files under results/. On a clean install, copy the newly generated Spark output directories to the dashboard's expected locations (do not overwrite if they already exist):

~~~powershell
Get-ChildItem .\results\reproduction\final_fresh_v1 -Directory | ForEach-Object {
    $dest = Join-Path ".\results" $_.Name
    if (-not (Test-Path $dest)) {
        Copy-Item $_.FullName $dest -Recurse
    }
}
.\.venv-dashboard\Scripts\python.exe -m streamlit run .\dashboard\app_v5.py --server.port 8502
~~~

Open http://localhost:8502. Use the region/time controls, alert table, regional trends, source diversity, map and streaming diagnostics. The interactive threshold analysis is local to the dashboard; it does not rewrite historical baselines or stored alerts.

The optional original validation/rate-comparison panels depend on additional experimental output directories. The archived reference CSVs are available in evaluation/results even on a clean install; these are not new measurements from the current dashboard session.

### 8. Safe shutdown

Stop Streamlit with Ctrl+C in its terminal. Stop any active Spark queries using their StreamingQuery.stop() methods and exit spark-shell with :quit. Then:

~~~powershell
docker compose stop
~~~

This preserves the named Docker volumes. Do not use docker compose down -v as routine shutdown; it removes volumes.

## Evaluation and reproducibility

### Archived results

| Measurement | Original result |
|---|---:|
| Valid regional input events | 59,858 / 61,540 |
| Untrimmed batch/stream windows | 8,661 / 8,661 |
| Batch/stream metric comparisons | 51,966; 0 mismatches |
| Complete scored windows / alert windows | 8,305 / 194 |
| HLL 5% window-level mean absolute relative error | 0.3554% |
| HLL 5% window estimates equal to exact count | 95.4393% |
| Exact vs HLL peak state-store memory, real replay | 659,920 vs 1,072,304 bytes |
| Controlled 8,425-domain/group peak state memory | 897,392 vs 5,616 bytes |
| Controlled memory reduction at highest cardinality | 99.3742% |
| MongoDB documents examined, indexed vs unindexed query | 98 vs 8,661 |

The real replay has mostly small domain sets (median two, maximum 130), so HLL state took 62.49% more peak state-store memory than collecting exact sets. In the controlled experiment, as cardinality increased, exact-set state grew while HLL state remained constant at the measured 5,616 bytes. At 8,425 distinct domains per group the HLL mean error was 3.4896%. The synthetic inputs used real historical domain names, four groups of 10,000 records each, five cardinality levels and three measured repetitions per method/level, excluding pilots. Groups share the same selected domain set; they are not independent samples.

HLL regional batch accuracy was measured for RSD 10%, 5% and 2%, and five timed batch runs were archived for each method. In this workload the exact batch aggregation was faster. HLL is not universally faster or more memory efficient. Spark's reported state-store memory is not whole-process RAM.

Rate benchmarks replayed identical input into separate Kafka topics:

| Replay factor | Actual producer events/s | End-to-end events/s | Drain after producer (s) |
|---:|---:|---:|---:|
| 500 | 359.26 | 181.74 | 167.31 |
| 1,000 | 717.93 | 186.16 | 244.85 |
| 2,000 | 1,431.16 | 150.33 | 366.38 |

All three runs produced 8,305 scored windows and 194 alert windows, with no watermark drops or differences on the seven checked fields. These are individual local runs, not statistically established saturation limits or individual-event latencies. The index measurement likewise demonstrates reduced documents examined, not a general latency guarantee.

### Re-execute HLL experiments (optional; time-consuming)

Use a separate fresh Spark shell with the Kafka package, 12 shuffle partitions and at least 100 recent progress entries. Keep the default HDFS-backed state store. These reconstructed runners were assembled from the original experimental Spark-shell commands; archived CSVs are the original measured results. A new execution may have different timings, and the reconstructed trial ordering and warm-up differ from the original interactive history.

To reproduce the real-replay memory benchmark, first create an empty isolated topic and run the producer once:

~~~powershell
docker exec escalalert-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic gdelt-memory-benchmark --partitions 6 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1
docker exec escalalert-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gdelt-memory-benchmark
.\.venv-ingestion\Scripts\python.exe .\memory_benchmark_producer.py --send --speed 1000

spark-shell --master "local[4]" --driver-memory 3g --conf spark.sql.shuffle.partitions=12 --conf spark.sql.streaming.numRecentProgressUpdates=100 --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"
~~~

At the Scala prompt, use the rebuilt historical event path from Step 5:

~~~scala
:load historical_pipeline.scala
:load evaluation/hll_benchmarks.scala
HllBenchmarks.runMemory(spark)
HllBenchmarks.runScalability(spark,"data/reproduction/historical_v1/historical_events")
HllBenchmarks.runRegional(spark)
HllBenchmarks.runWindowAccuracy(spark)
~~~

Execute only the experiments needed. Each uses a new output root and the streaming trials use independent checkpoints. Memory replay verifies the identical offset ranges, input counts and state-row/watermark statistics. Controlled input checks validate exactly four groups and intended cardinalities. Reconstructed regional and untrimmed-window accuracy results should be compared with the archived CSVs; they are not a replacement for the archived original results.

### Re-execute rate benchmarks (optional)

Use the integrated Spark shell settings from Step 5. Load the tested rate_benchmark_pipeline.scala. Read the 227 baselines from MongoDB and prepare them:

~~~scala
:load rate_benchmark_pipeline.scala
val baselines = spark.read.format("mongodb").option("connection.uri","mongodb://127.0.0.1:27018").option("database","escalalert").option("collection","baselines").load()
val rateBaseline = RatePipeline.prepareBaseline(baselines).cache()
rateBaseline.count()
~~~

Example for replay factor 500. Before starting, verify that checkpoints/rate_500_v1 is absent and that the rate_scored_500_v1 collection does not exist. Create a fresh topic in a separate PowerShell terminal:

~~~powershell
docker exec escalalert-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic gdelt-rate-500-v1 --partitions 6 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=-1
docker exec escalalert-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gdelt-rate-500-v1
~~~

Start the streaming query in Scala before the producer:

~~~scala
val q500 = RatePipeline.start(spark,500,rateBaseline)
q500.status
~~~

Once waiting for input, in PowerShell:

~~~powershell
.\.venv-ingestion\Scripts\python.exe -u .\rate_benchmark_producer.py --topic gdelt-rate-500-v1 --speed 500 --send | Tee-Object -FilePath .\results\rate_producer_500_new.txt
~~~

When producer publication is complete, inspect the streaming progress until total nonempty input is 61,540. Match the last nonempty end offsets against Kafka's end offsets. Then obtain timing/state metrics from Spark and stop the query:

~~~scala
val p500 = q500.recentProgress.filter(_.numInputRows > 0).sortBy(_.batchId)
p500.map(_.numInputRows).sum
p500.last.sources.foreach(s => println(s.endOffset))
q500.exception
~~~

Only when the input count and offsets agree and the query is healthy:

~~~scala
q500.stop()
import spark.implicits._
val metrics500 = p500.map(p => (p.batchId,p.timestamp,p.numInputRows,p.batchDuration,p.inputRowsPerSecond,p.processedRowsPerSecond,p.stateOperators.map(_.numRowsTotal).sum,p.stateOperators.map(_.memoryUsedBytes).sum,p.stateOperators.map(_.numRowsDroppedByWatermark).sum)).toSeq.toDF("batch_id","started_utc","input_rows","duration_ms","input_rows_per_second","processed_rows_per_second","state_rows","state_memory_bytes","watermark_drops")
metrics500.coalesce(1).write.mode("errorifexists").option("header","true").csv("results/reproduction/rate_500_new")
val end500 = java.time.Instant.parse(p500.last.timestamp).plusMillis(p500.last.batchDuration)
println("Last input batch completion UTC: " + end500)
~~~

Repeat with 1000 and 2000 using their corresponding fresh gdelt-rate-1000-v1 and gdelt-rate-2000-v1 topics, checkpoints, collections, variable names and output paths. Do not run concurrently. RatePipeline.start binds each factor to its experiment-specific topic and Mongo collection; a fresh setup is required. Compare scored results with the bounded replay reference in live_scored_windows. Validate unique IDs and the fields _id, total_events, conflict_events, approx_domains, evaluation_status, z_score and is_alert in both directions.

Actual producer rate is confirmed messages divided by producer elapsed seconds. End-to-end duration is last nonempty batch completion UTC minus the producer's start UTC; end-to-end throughput is confirmed messages divided by that duration. Drain duration is last nonempty batch completion minus producer finish UTC. Sum nonempty batch durations separately. Use new filenames for measurements and preserve the original evaluation CSVs.

## Limitations

- GDELT captures news coverage, which is affected by geographic, linguistic, media-source and reporting biases; event counts are not ground truth.
- A regional z-score is an interpretable statistical indicator, not a calibrated probability of conflict or a causal model. Small samples, overlapping windows, sparse regional baselines and unusual media attention can affect the results.
- The finite historical period and single replay day do not establish general predictive validity.
- Event-time finality depends on watermark progress. The last windows remain provisional without later data.
- Experiments were conducted on one laptop, with single Kafka and MongoDB instances; timings vary by load, I/O, JVM warm-up and configuration.
- The independent historical and final-pipeline validations passed on the development machine. The clean-clone walkthrough and consolidated HLL benchmark file have not yet been executed end-to-end as a single fresh installation. The saved evaluation CSVs retain the actual original experiment results.

## Academic attribution

Data: The GDELT Project. Technologies: Apache Kafka, Apache Spark, MongoDB, Streamlit and Matplotlib. AI assistance supported code drafting, debugging, documentation and interpretation of results; experimental execution, checks and review were performed by the project author. The [final paper (PDF)](paper/EscalAlert.pdf) and its [LaTeX source](paper/main.tex) are available in the paper directory.

## Repeatable Data Ingestion Demo

The interactive dashboard (`dashboard/app_v5.py`) provides a repeatable
demonstration of the actual GDELT ingestion pipeline.

### Data flow

GDELT CSV → Python Producer → Kafka → Spark Structured Streaming → MongoDB

The demonstration replays a historical GDELT 2.0 export containing
810 records from December 17, 2026, at 12:00 UTC.

- Target replay rate: 10 events per second.
- Kafka partitions: 6.
- Spark processing trigger: 5 seconds.
- Dashboard monitoring refresh: 2 seconds.
- Separate Kafka topic, MongoDB collection, checkpoint and logs per run.

### Prepare the demonstration dataset

```powershell
$demoDir = "data/demo/20261217"
New-Item -ItemType Directory -Path $demoDir -Force

$url = "https://data.gdeltproject.org/gdeltv2/20261217120000.export.CSV.zip"
$zip = Join-Path $demoDir "20261217120000.export.CSV.zip"

Invoke-WebRequest -Uri $url -OutFile $zip
Expand-Archive -LiteralPath $zip -DestinationPath $demoDir
```

### Start the streaming worker

Run the following command from the project root after starting Kafka
and MongoDB and preparing the main project data:

```powershell
spark-shell --master "local[4]" --driver-memory 3g --conf spark.sql.shuffle.partitions=12 --conf spark.sql.adaptive.enabled=false --conf spark.sql.streaming.numRecentProgressUpdates=1000 --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,org.mongodb.spark:mongo-spark-connector_2.13:11.2.0"
```

Inside Spark Shell:

```scala
:load demo_ingestion_repeatable.scala
RepeatableDemo.serve(spark)
```

Keep this session running.

### Start the dashboard

In a separate PowerShell terminal:

```powershell
.\.venv-dashboard\Scripts\python.exe -m streamlit run .\dashboard\app_v5.py --server.address 127.0.0.1 --server.port 8502
```

Open http://localhost:8502 and select the live ingestion demo tab.

1. Click New Demo.
2. Wait for Spark to become ready.
3. Click Start Replay.
4. Monitor Kafka, Spark and MongoDB counters.
5. Wait until all counters reach 810.
6. Create another demo or inspect a previous run.

### Validation results

Four independent replay runs completed successfully.

| Metric | Result |
|---|---:|
| Records per run | 810 |
| Successfully stored per run | 810 |
| Unique event IDs per run | 810 |
| Successful runs | 4/4 |
| Total stored across runs | 3240 |
| Duplicate event IDs within each run | 0 |

The same source records are replayed in each run.
The original MongoDB collection counts remained unchanged.

Validation files:

- [Repeatable demo validation](evaluation/results/repeatable_demo_validation.csv)
- [Original data validation](evaluation/results/demo_original_data_validation.csv)

### Stop the streaming worker

After completing the demonstration, run the following from another
PowerShell terminal:

```powershell
New-Item -ItemType File -Path .\results\demo_control_repeatable\stop.request -Force
```

When the worker stops, exit Spark Shell using `:quit`.

### Scope

This demonstration is a historical data replay, not a continuously
updated live news feed. The demo tab controls ingestion into isolated
collections. The original analytical dashboard and alert evaluation
remain separate. New demo runs do not calculate new escalation alerts.

