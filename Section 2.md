## SECTION 2 — DATA INGESTION AND LOADING (New Format May 2026)

**7 Subsections:**

- **2A**: Ingestion patterns (batch, streaming, incremental) + sources
- **2B**: COPY INTO command
- **2C**: Auto Loader (schema enforcement, schema evolution, batch modes)
- **2D**: Lakeflow Connect (standard + managed connectors)
- **2E**: JDBC/ODBC/REST clients
- **2F**: Prioritize between ingestion methods
- **2G**: Semi-structured & unstructured data ingestion

---

## SUBSECTION 2A — Ingestion Patterns Overview

---

### 2A.1 — Batch vs Streaming vs Incremental

> **Match each ingestion pattern to its definition:**

|Pattern|Definition|Example|
|---|---|---|
|**Batch**|Process all data at once, on a schedule|Nightly ETL loads full day's CSV files|
|**Streaming**|Process data continuously as it arrives (real-time)|Kafka events → Delta table in seconds|
|**Incremental**|Process only NEW/CHANGED data since last run|Auto Loader tracks processed files, only reads new ones|

> **Exam question:** **A pipeline loads files from cloud storage. It runs daily and only processes files that arrived since the last run. Which pattern is this?**
> 
> - A. Batch processing
> - B. Stream processing
> - C. Incremental loading
> - D. Full refresh

**Answer: C**

Explanation: "Only processes files since last run" = **incremental**. It's scheduled (like batch) but intelligent enough to skip already-processed files.

---

### 2A.2 — Ingestion sources classification

> **Classify each source by ingestion method:**

|Source|Recommended Method|
|---|---|
|Files in S3/ADLS/GCS (CSV, JSON, Parquet)|Auto Loader or COPY INTO|
|Salesforce, HubSpot, Workday (SaaS apps)|**Lakeflow Connect** (managed connectors)|
|PostgreSQL, MySQL, SQL Server (databases)|**Lakeflow Connect** (standard connectors) or JDBC|
|Kafka, Event Hub (event streams)|Structured Streaming (Kafka connector)|
|Local files uploaded to Volume|`read_files()` or COPY INTO|
|REST API endpoints|Custom notebook code (requests library) + Lakeflow Jobs|

---

### 2A.3 — Local file upload to UC Volume

> **A data engineer has a 50MB CSV file on their laptop. They need to make it available as a Delta table governed by Unity Catalog.**
> 
> **Which sequence of steps is correct?**
> 
> - A. Upload file to Unity Catalog Volume → `COPY INTO` or `read_files()` → Delta table
> - B. Upload file directly to Delta table via UI drag-and-drop
> - C. Email file to Databricks support for ingestion
> - D. Upload file to DBFS root → create external table pointing to it

**Answer: A**

Explanation:

```text
Step 1: Upload to UC Volume
  UI: Catalog Explorer → Volume → Upload files
  Or: PUT file via Databricks CLI / REST API
  Path: /Volumes/catalog/schema/volume_name/file.csv

Step 2: Read into Delta table
  SQL: CREATE TABLE silver.data AS SELECT * FROM read_files('/Volumes/catalog/schema/vol/file.csv', format => 'csv', header => 'true')
  Or: COPY INTO bronze.data FROM '/Volumes/...' FILEFORMAT = CSV
```

---

## SUBSECTION 2B — COPY INTO Command

---

### 2B.1 — COPY INTO syntax and purpose

> **A data engineer needs to load JSON files from ADLS into a Delta table. New files arrive hourly. The command should be safe to re-run without creating duplicates.**
> 
> **Which command is correct?**
> 
> - A.
> 
> ```sql
> COPY INTO bronze.events
> FROM 'abfss://container@account.dfs.core.windows.net/events/'
> FILEFORMAT = JSON
> FORMAT_OPTIONS ('multiLine' = 'true')
> COPY_OPTIONS ('mergeSchema' = 'true')
> ```
> 
> - B.
> 
> ```sql
> INSERT INTO bronze.events
> SELECT * FROM json.`abfss://container@account.dfs.core.windows.net/events/`
> ```
> 
> - C.
> 
> ```sql
> LOAD DATA INPATH 'abfss://...' INTO TABLE bronze.events
> ```
> 
> - D.
> 
> ```sql
> CREATE TABLE bronze.events AS
> SELECT * FROM json.`abfss://...`
> ```

**Answer: A**

Explanation:

- COPY INTO = **idempotent** (safe to re-run, tracks loaded files)
- B = INSERT INTO → duplicates on re-run (no file tracking)
- C = Hive syntax, not valid in Databricks
- D = full overwrite every time (not incremental)

---

### 2B.2 — COPY INTO: Idempotency mechanism

> **`COPY INTO bronze.events FROM '/data/events' FILEFORMAT = JSON` is run 3 times:**
> 
> - Run 1: 100 files exist → loads 100 files ✓
> - Run 2: Same 100 files, no new files → loads 0 files (skips already-loaded)
> - Run 3: 20 new files arrived → loads only 20 new files
> 
> **How does COPY INTO track which files were already loaded?**
> 
> - A. It stores file metadata in a hidden `_copy_into_log` table
> - B. It records loaded file paths in the Delta table's transaction log
> - C. It renames processed files by adding a `.done` suffix
> - D. It deletes processed files after loading

**Answer: B**

Explanation: COPY INTO stores file tracking information in the target **Delta table's transaction log**. No separate metadata table needed. Files are never modified or deleted.

---

### 2B.3 — COPY INTO: FORMAT_OPTIONS for problematic files

> **CSV files use `|` as delimiter, have no header row, and use `"NA"` for null values.**
> 
> **Which COPY INTO command handles this correctly?**
> 
> - A.
> 
> ```sql
> COPY INTO bronze.data
> FROM '/Volumes/landing/pipe_files/'
> FILEFORMAT = CSV
> FORMAT_OPTIONS (
>   'delimiter' = '|',
>   'header' = 'false',
>   'nullValue' = 'NA'
> )
> ```
> 
> - B.
> 
> ```sql
> COPY INTO bronze.data
> FROM '/Volumes/landing/pipe_files/'
> FILEFORMAT = CSV
> FORMAT_OPTIONS ('sep' = '|', 'inferSchema' = 'true')
> ```
> 
> - C.
> 
> ```sql
> COPY INTO bronze.data
> FROM '/Volumes/landing/pipe_files/'
> FILEFORMAT = PIPE_DELIMITED
> ```
> 
> - D.
> 
> ```sql
> COPY INTO bronze.data
> FROM '/Volumes/landing/pipe_files/*.csv'
> FILEFORMAT = CSV
> ```

**Answer: A**

Explanation: FORMAT_OPTIONS allows specifying: `delimiter`, `header`, `nullValue`, `dateFormat`, `multiLine`, etc. Exactly like the scenario in notebook 05 (tab delimiter).

---

### 2B.4 — COPY INTO: COPY_OPTIONS

> **Which COPY_OPTIONS are available?**

|Option|Purpose|
|---|---|
|`'mergeSchema' = 'true'`|Allow new columns from source files to be added to target schema|
|`'force' = 'true'`|Re-load ALL files even if already loaded (bypass idempotency)|

> **Trap question:** **Engineer runs `COPY INTO` with `force = true` twice. What happens?**
> 
> - A. Error — cannot force-load already loaded files
> - B. All files loaded twice → duplicates in table
> - C. Second run still skips files (force only works once)
> - D. Table is overwritten with fresh data

**Answer: B**

`force = true` = bypass tracking → reload everything → **creates duplicates**. Use only for debugging/recovery.

---

### 2B.5 — COPY INTO: Table must exist first

> **What happens if you run COPY INTO on a table that doesn't exist?**
> 
> - A. COPY INTO auto-creates the table with inferred schema
> - B. Error: table must be created before COPY INTO can load data
> - C. COPY INTO creates an external table at the source location
> - D. A temporary table is created automatically

**Answer: B**

Explanation: COPY INTO requires the **target table to already exist**. Unlike CTAS or Auto Loader (which can infer schema), you must:

```sql
-- Step 1: Create empty table with schema
CREATE TABLE IF NOT EXISTS bronze.events (
  event_id STRING, event_type STRING, event_time TIMESTAMP, payload STRING
);

-- Step 2: Load data
COPY INTO bronze.events FROM '/data/events' FILEFORMAT = JSON;
```

---

## SUBSECTION 2C — Auto Loader

---

### 2C.1 — Auto Loader syntax (core)

> **Which syntax correctly uses Auto Loader to ingest CSV files with schema inference?**
> 
> - A.
> 
> ```python
> df = (spark.readStream
>     .format("cloudFiles")
>     .option("cloudFiles.format", "csv")
>     .option("cloudFiles.schemaLocation", "/checkpoints/schema")
>     .option("header", "true")
>     .load("/Volumes/catalog/schema/vol/data/"))
> ```
> 
> - B.
> 
> ```python
> df = (spark.readStream
>     .format("csv")
>     .option("cloudFiles.format", "csv")
>     .load("/Volumes/..."))
> ```
> 
> - C.
> 
> ```python
> df = (spark.read
>     .format("cloudFiles")
>     .option("cloudFiles.format", "csv")
>     .load("/Volumes/..."))
> ```
> 
> - D.
> 
> ```python
> df = (spark.readStream
>     .format("autoLoader")
>     .option("format", "csv")
>     .load("/Volumes/..."))
> ```

**Answer: A**

Rules:

- `.format("cloudFiles")` — ALWAYS (not `csv`, not `autoLoader`)
- `.option("cloudFiles.format", "actual_format")` — specify file type
- `.option("cloudFiles.schemaLocation", "...")` — REQUIRED for schema inference
- `spark.readStream` — not `spark.read` (Auto Loader = streaming)
- `.load(path)` — source directory

---

### 2C.2 — Schema Enforcement vs Schema Evolution

> **Auto Loader ingests JSON files. Currently schema has 5 columns. New file arrives with 7 columns (2 new).**
> 
> **Compare behaviors with different configurations:**

|Configuration|Behavior|
|---|---|
|No schema specified + `cloudFiles.inferColumnTypes = true`|Auto infers schema, stores in schemaLocation|
|Explicit schema provided (no evolution)|New columns **silently dropped** OR rescued|
|`cloudFiles.schemaEvolutionMode = "addNewColumns"`|Stream **stops**, updates schema, **restarts** with new columns|
|`cloudFiles.schemaEvolutionMode = "rescue"`|New columns go to `_rescued_data` JSON column|
|`cloudFiles.schemaEvolutionMode = "failOnNewColumns"`|Stream **fails** with error|
|`cloudFiles.schemaEvolutionMode = "none"`|New columns ignored silently|

> **Exam question:** **A pipeline must NEVER fail due to schema changes, but new columns should be captured for later analysis. Which mode?**
> 
> - A. `addNewColumns`
> - B. `rescue`
> - C. `failOnNewColumns`
> - D. `none`

**Answer: B**

`rescue` = never fails + captures new columns in `_rescued_data` for later inspection.

---

### 2C.3 — Schema enforcement with explicit schema

> **Data engineer provides explicit schema to Auto Loader:**
> 
> ```python
> from pyspark.sql.types import StructType, StructField, StringType, IntegerType
> 
> schema = StructType([
>     StructField("id", StringType()),
>     StructField("name", StringType()),
>     StructField("age", IntegerType())
> ])
> 
> df = (spark.readStream.format("cloudFiles")
>     .option("cloudFiles.format", "json")
>     .schema(schema)  # explicit schema provided
>     .option("rescuedDataColumn", "_rescued_data")
>     .load("/Volumes/..."))
> ```
> 
> **A file arrives with: `{"id": "1", "name": "John", "age": "thirty", "email": "j@test.com"}`**
> 
> **What happens?**
> 
> - A. Error — "age" cannot be cast to INT
> - B. Row loaded: id="1", name="John", age=null, _rescued_data=`{"age":"thirty","email":"j@test.com"}`
> - C. Row completely dropped
> - D. Row loaded: id="1", name="John", age=null, email ignored

**Answer: B**

Explanation:

- `age = "thirty"` → cannot cast to INT → goes to `_rescued_data`
- `email` → not in schema → also goes to `_rescued_data`
- `rescuedDataColumn` captures ALL data that doesn't fit schema (wrong type OR extra columns)
- Without `rescuedDataColumn`: age=null, email dropped silently

---

### 2C.4 — Directory Listing vs File Notification mode

> **Auto Loader has two file discovery modes. Compare them:**

||Directory Listing|File Notification|
|---|---|---|
|How it finds new files|**Lists entire directory** each trigger|**Receives events** when new files arrive|
|Setup complexity|Zero setup (default)|Requires cloud config (SQS/EventGrid/PubSub)|
|Latency|Higher (must scan entire dir)|Lower (instant notification)|
|Performance at scale (millions of files)|**Slow** (listing is expensive)|**Fast** (only new files notified)|
|Cost|List API calls can be expensive at scale|Event infrastructure cost (usually low)|
|Best for|Small-medium directories (<100K files)|Large directories, low-latency requirements|

> **Exam question:** **Auto Loader pipeline scans a directory with 50 million files. Each trigger takes 20 minutes just to list files. Which change improves latency?**
> 
> - A. Increase cluster size
> - B. Switch to file notification mode
> - C. Reduce trigger interval
> - D. Use `cloudFiles.useIncrementalListing = true`

**Answer: B**

- File notification = push-based, no listing needed
- A is false — bigger cluster doesn't speed up LIST API
- C is false — faster trigger doesn't help if listing itself takes 20min
- D is false — incremental listing is deprecated

---

### 2C.5 — Auto Loader: trigger modes for batch

> **Data engineer wants Auto Loader to process ALL existing files once (backfill), then stop.**
> 
> **Which trigger should be used?**
> 
> - A. `trigger(once=True)` — process everything in ONE micro-batch
> - B. `trigger(availableNow=True)` — process everything in MULTIPLE micro-batches, then stop
> - C. `trigger(processingTime="10 seconds")` — continuous processing
> - D. No trigger specified — runs forever

**Answer: B**

Explanation:

|Trigger|Behavior|Use Case|
|---|---|---|
|`availableNow=True`|Multiple batches, auto-stops|**Backfill** (efficient, handles large volumes)|
|`once=True` (deprecated)|Single batch, auto-stops|Legacy backfill (less efficient)|
|`processingTime="30s"`|Continuous, micro-batch every 30s|Real-time streaming|
|No trigger|Default continuous|Always-on streaming|

`availableNow=True` > `once=True` because it splits work into optimal batch sizes (avoids OOM on huge backfills).

---

### 2C.6 — Auto Loader: rescuedDataColumn

> **What types of data end up in `_rescued_data`? (Choose three.)**
> 
> - A. Columns not in the specified/inferred schema
> - B. Values that cannot be cast to the expected type
> - C. Rows that pass all schema validation
> - D. JSON parsing errors (malformed JSON)
> - E. Columns that match the schema correctly

**Answer: A, B, D**

Explanation: `_rescued_data` captures:

1. Extra columns not in schema
2. Type mismatches (string where INT expected)
3. Malformed records (corrupt JSON/CSV)

It does NOT capture: valid data that matches schema (C, E are normal rows).

---

### 2C.7 — Auto Loader: pathGlobFilter

> **Directory contains: `orders_2024.csv`, `orders_2024.json`, `customers_2024.csv`, `metadata.txt`.**
> 
> **Auto Loader should ONLY ingest CSV files starting with "orders".**
> 
> ```python
> df = (spark.readStream.format("cloudFiles")
>     .option("cloudFiles.format", "csv")
>     .option("pathGlobFilter", "orders_*.csv")
>     .option("header", "true")
>     .load("/Volumes/landing/mixed_files/"))
> ```
> 
> **Which files are ingested?**
> 
> - A. All 4 files
> - B. `orders_2024.csv` and `orders_2024.json`
> - C. `orders_2024.csv` only
> - D. `orders_2024.csv` and `customers_2024.csv`

**Answer: C**

`pathGlobFilter = "orders_*.csv"` → only files matching pattern. Combines prefix filter + extension filter.

---

### 2C.8 — Auto Loader: cloudFiles.schemaHints

> **Auto Loader infers `amount` as STRING but engineer knows it should be DOUBLE. Without changing source files, how to override?**
> 
> - A. `option("cloudFiles.schemaHints", "amount DOUBLE")`
> - B. `option("schema", "amount DOUBLE")`
> - C. Add a `.withColumn("amount", col("amount").cast("double"))` after load
> - D. Both A and C work, but A is preferred

**Answer: D**

Explanation:

- `schemaHints` = override specific column types during inference (clean, at-source)
- `withColumn + cast` = transform after load (works but adds processing step)
- A preferred because: applied during read → cleaner pipeline, rescue kicks in if cast fails

```python
df = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaHints", "amount DOUBLE, quantity INT, order_date DATE")
    .option("cloudFiles.schemaLocation", "/checkpoints/schema")
    .load("/Volumes/..."))
```

---

## SUBSECTION 2D — Lakeflow Connect

---

### 2D.1 — What is Lakeflow Connect?

> **A data engineer needs to continuously replicate data from Salesforce CRM into Unity Catalog Delta tables. Which approach does Databricks recommend?**
> 
> - A. Write custom Python script using Salesforce REST API in a notebook
> - B. Use Lakeflow Connect managed connector for Salesforce
> - C. Export CSV from Salesforce manually and upload to Volume
> - D. Use Auto Loader to read from Salesforce

**Answer: B**

Explanation: Lakeflow Connect = **managed ingestion service** for SaaS/database sources:

- No code needed — UI-based configuration
- Automatic schema detection
- Incremental replication (CDC)
- Fully governed by Unity Catalog
- Handles retries, monitoring, scaling automatically

---

### 2D.2 — Standard vs Managed Connectors

> **Differentiate between Lakeflow Connect connector types:**

||Standard Connectors|Managed Connectors|
|---|---|---|
|Sources|Databases (PostgreSQL, MySQL, SQL Server, Oracle)|SaaS apps (Salesforce, Workday, HubSpot, SAP, ServiceNow)|
|Mechanism|JDBC-based extraction|Native API integration|
|Setup|Connection + table selection|Connection + object selection|
|CDC support|Yes (log-based or query-based)|Yes (API-based change tracking)|
|Managed by|Databricks (orchestration)|Databricks (full lifecycle)|
|Schema evolution|Supported|Supported|

> **Exam question:** **Which is a valid source for Lakeflow Connect MANAGED connectors?**
> 
> - A. PostgreSQL database
> - B. Files on S3
> - C. Salesforce CRM
> - D. Apache Kafka

**Answer: C**

- PostgreSQL = standard connector (JDBC-based)
- S3 files = Auto Loader / COPY INTO
- Kafka = Structured Streaming connector
- Salesforce = **managed connector**

---

### 2D.3 — Lakeflow Connect configuration

> **A data engineer configures Lakeflow Connect to ingest from PostgreSQL:**
> 
> **Which components must be configured? (Choose three.)**
> 
> - A. Connection (host, port, credentials)
> - B. Source tables to replicate
> - C. Destination catalog/schema in Unity Catalog
> - D. Custom Spark code for transformation
> - E. Kafka topic for change events
> - F. Ingestion schedule/mode (snapshot or incremental)

**Answer: A, B, C (also F)**

Explanation: Lakeflow Connect setup:

1. **Connection** — credentials to source system
2. **Source selection** — which tables/objects to replicate
3. **Destination** — UC catalog.schema where Delta tables are created
4. **Mode** — full snapshot vs incremental (CDC)

- D is false — no custom code needed (managed service)
- E is false — Kafka not involved in database connectors

---

### 2D.4 — Lakeflow Connect: Ingestion modes

> **What ingestion modes does Lakeflow Connect support?**

|Mode|Behavior|Use Case|
|---|---|---|
|**Snapshot**|Full table copy each run|Small tables, no CDC available|
|**Incremental (CDC)**|Only changes since last sync|Large tables, real-time sync|
|**Append-only**|Only new rows (no updates/deletes tracked)|Log/event tables|

> **Exam question:** **Source PostgreSQL table has 500M rows. Only ~1000 rows change per hour. Which Lakeflow Connect mode is most efficient?**
> 
> - A. Snapshot (full copy every hour)
> - B. Incremental with CDC
> - C. Append-only
> - D. Manual export

**Answer: B**

Incremental CDC = only transfer 1000 changed rows instead of 500M. Massive savings in time, compute, and network.

---

### 2D.5 — Lakeflow Connect: Gateway vs Direct

> **How does Lakeflow Connect access on-premises databases behind a firewall?**
> 
> - A. Requires VPN tunnel configured by cloud admin
> - B. Uses a Lakeflow Connect Gateway deployed in customer's network
> - C. Cannot access on-premises sources — cloud-only
> - D. Opens firewall ports directly to Databricks control plane

**Answer: B**

Explanation: Lakeflow Connect Gateway = lightweight agent deployed inside customer's network:

- Gateway connects outbound to Databricks (no inbound firewall rules needed)
- Reads from on-prem databases
- Sends data securely to Databricks
- Alternative: Private Link / VPN for cloud-to-cloud connectivity

---

## SUBSECTION 2E — JDBC/ODBC/REST Clients

---

### 2E.1 — JDBC ingestion in notebook

> **Data engineer needs to read from external MySQL database in a notebook:**
> 
> ```python
> jdbc_url = "jdbc:mysql://db.company.com:3306/production"
> connection_properties = {
>     "user": dbutils.secrets.get("scope", "mysql_user"),
>     "password": dbutils.secrets.get("scope", "mysql_password"),
>     "driver": "com.mysql.cj.jdbc.Driver"
> }
> 
> df = (spark.read
>     .jdbc(jdbc_url, "customers", properties=connection_properties))
> 
> df.write.format("delta").saveAsTable("bronze.external_customers")
> ```
> 
> **Which statement is TRUE?**
> 
> - A. This creates a live connection — queries always hit MySQL in real-time
> - B. This reads data from MySQL ONCE and saves a COPY as a Delta table
> - C. This creates an external table pointing to MySQL
> - D. JDBC can only read, never write

**Answer: B**

Explanation:

- `spark.read.jdbc()` + `.write.saveAsTable()` = **one-time copy** (ETL pattern)
- Data is now in Delta table — no longer connected to MySQL
- For continuous sync: use Lakeflow Connect instead
- JDBC CAN write back: `df.write.jdbc(url, table, properties=props)` but rarely recommended

---

### 2E.2 — JDBC: Partitioned reads for performance

> **MySQL table has 100M rows. Single JDBC read takes 2 hours (single thread). How to parallelize?**
> 
> ```python
> df = (spark.read.jdbc(
>     url=jdbc_url,
>     table="orders",
>     column="order_id",        # partition column (numeric)
>     lowerBound=1,
>     upperBound=100000000,
>     numPartitions=10,         # 10 parallel connections
>     properties=connection_properties
> ))
> ```
> 
> **What does `numPartitions=10` do?**
> 
> - A. Creates 10 Delta table partitions
> - B. Opens 10 parallel JDBC connections, each reading 1/10 of the data range
> - C. Retries the read up to 10 times on failure
> - D. Limits output to 10 rows per partition

**Answer: B**

Explanation: Spark splits range `[1, 100M]` into 10 equal ranges → 10 concurrent queries to MySQL → 10x faster read. Each partition reads: WHERE order_id BETWEEN X AND Y.

---

### 2E.3 — REST API ingestion pattern

> **Data engineer needs to ingest data from a REST API (e.g., weather data) daily. No Lakeflow Connect connector exists for this API.**
> 
> **Which approach is correct?**
> 
> - A.
> 
> ```python
> import requests
> import json
> 
> response = requests.get(
>     "https://api.weather.com/v1/forecast",
>     headers={"Authorization": f"Bearer {dbutils.secrets.get('scope', 'api_key')}"}
> )
> data = response.json()
> 
> df = spark.createDataFrame(data["forecasts"])
> df.write.format("delta").mode("append").saveAsTable("bronze.weather_forecasts")
> ```
> 
> - B. Use Auto Loader to read from the REST API endpoint
> - C. Use COPY INTO with the REST API URL
> - D. Use Lakeflow Connect with REST connector

**Answer: A**

Explanation:

- REST APIs → custom notebook code (requests library)
- Auto Loader = files only (not HTTP endpoints)
- COPY INTO = files only
- Lakeflow Connect = only for supported SaaS/database connectors
- Schedule this notebook with **Lakeflow Jobs** for daily execution

---

### 2E.4 — When JDBC vs Lakeflow Connect

> **Both JDBC notebooks and Lakeflow Connect can read from PostgreSQL. When to choose each?**

|Criteria|JDBC Notebook|Lakeflow Connect|
|---|---|---|
|One-time migration|✓ (simple, quick)|Overkill|
|Ongoing incremental sync|Complex (must code CDC)|✓ (built-in CDC)|
|Custom transformations during ingestion|✓ (full Spark power)|Limited|
|Monitoring & alerting|Must build custom|✓ (built-in)|
|Schema evolution handling|Must code manually|✓ (automatic)|
|No-code setup|✗|✓|

---

## SUBSECTION 2F — Prioritizing Ingestion Methods

---

### 2F.1 — Decision matrix (CRITICAL for exam)

> **Which ingestion method for each scenario?**

|Scenario|Best Method|Why|
|---|---|---|
|Files landing in S3 continuously, need incremental processing|**Auto Loader**|File tracking, schema evolution, streaming|
|One-time load of 1000 historical Parquet files|**COPY INTO**|Idempotent batch, simple, one-off|
|Continuous replication from Salesforce with CDC|**Lakeflow Connect (managed)**|No code, managed CDC, SaaS-native|
|Daily extract from Oracle database|**Lakeflow Connect (standard)**|Managed orchestration, CDC support|
|Custom REST API not supported by any connector|**Notebook + JDBC/REST**|Only option for unsupported sources|
|Partner provides data via shared Delta table|**Delta Sharing**|Zero-copy, governed|
|Kafka event stream → real-time table|**Structured Streaming** (Kafka connector)|Native streaming, low latency|

---

### 2F.2 — Auto Loader vs COPY INTO decision

> **This is a VERY COMMON QUESTION ON THE EXAM:**

|Criteria|Auto Loader|COPY INTO|
|---|---|---|
|Processing model|**Streaming** (incremental by design)|**Batch** (runs when triggered)|
|File volume scalability|Billions of files (file notification)|Thousands of files (re-lists each run)|
|Schema inference|✓ (automatic)|✗ (table must pre-exist with schema)|
|Schema evolution|✓ (addNewColumns, rescue)|Limited (`mergeSchema` option)|
|Checkpoint|External location required|Stored in Delta transaction log|
|Exactly-once|✓|✓|
|Best for|**Production pipelines**, high-volume, streaming|**Ad-hoc loads**, small-medium, simple|
|Setup complexity|More code (streaming write needed)|Simple SQL command|

> **Exam question:** **10,000 new JSON files land in cloud storage every hour. Pipeline needs automatic schema evolution and exactly-once guarantees. Which method?**
> 
> - A. COPY INTO
> - B. Auto Loader
> - C. `SELECT * FROM json.path`
> - D. `read_files()`

**Answer: B**

"High volume" + "automatic schema evolution" + "exactly-once" = Auto Loader.

---

### 2F.3 — Lakeflow Connect vs JDBC notebook

> **Team needs to replicate 50 tables from SQL Server to Databricks with ongoing sync.**
> 
> - A. Write 50 JDBC notebooks, one per table, schedule with Lakeflow Jobs
> - B. Configure Lakeflow Connect with SQL Server standard connector, select 50 tables
> - C. Use COPY INTO for each table with a CRON schedule
> - D. Use Auto Loader to read SQL Server directly

**Answer: B**

Explanation:

- 50 tables + ongoing sync = **management nightmare** with individual notebooks
- Lakeflow Connect: single configuration, handles all 50 tables, built-in monitoring
- A = works but massive maintenance burden
- C = COPY INTO reads files, not databases
- D = Auto Loader reads files, not databases

---

### 2F.4 — Ingestion method based on data volume and frequency

> **Match the combination to the recommended method:**

|Data Volume|Frequency|Source Type|Recommended|
|---|---|---|---|
|Small (MBs)|One-time|Files|COPY INTO or read_files()|
|Small (MBs)|Daily|Database|Lakeflow Connect or JDBC|
|Large (TBs)|Continuous|Files (cloud storage)|Auto Loader|
|Large (TBs)|Continuous|Database (CDC)|Lakeflow Connect|
|Any|Real-time|Event stream (Kafka)|Structured Streaming|
|Any|Any|Unsupported SaaS API|Custom notebook + Lakeflow Jobs|

---

## SUBSECTION 2G — Semi-structured & Unstructured Data

---

### 2G.1 — JSON nested data ingestion

> **Source JSON files have nested structure:**
> 
> ```json
> {"user": {"id": 1, "profile": {"name": "John", "tags": ["admin", "dev"]}}}
> ```
> 
> **Which approach correctly ingests into a flat Delta table?**
> 
> - A.
> 
> ```python
> df = (spark.readStream.format("cloudFiles")
>     .option("cloudFiles.format", "json")
>     .option("cloudFiles.schemaLocation", "/checkpoints/schema")
>     .load("/Volumes/..."))
> 
> flat_df = df.select(
>     col("user.id").alias("user_id"),
>     col("user.profile.name").alias("user_name"),
>     explode(col("user.profile.tags")).alias("tag")
> )
> ```
> 
> - B. `SELECT * FROM json.'/path'` — automatically flattens all nesting
> - C. JSON nesting is not supported — must pre-flatten before loading
> - D. Use `COPY INTO` which automatically flattens JSON

**Answer: A**

Explanation:

- Auto Loader reads nested JSON → stores as nested StructType in DataFrame
- Flattening requires explicit selection: `col("parent.child")` + `explode()` for arrays
- No auto-flattening anywhere — you must code the transformation
- This is a common Bronze → Silver transformation

---

### 2G.2 — Semi-structured: variant type

> **Databricks supports a VARIANT column type for semi-structured data. What is its advantage?**
> 
> - A. Stores JSON as a string column with no type information
> - B. Stores semi-structured data in an optimized binary format that allows direct querying without parsing
> - C. Converts all JSON to fixed relational schema automatically
> - D. Only works with Parquet files, not Delta

**Answer: B**

Explanation:

```sql
-- Create table with VARIANT column
CREATE TABLE bronze.events (
  event_id STRING,
  payload VARIANT  -- stores any JSON structure efficiently
);

-- Query nested fields directly (no parsing overhead)
SELECT
  event_id,
  payload:user:name::STRING as user_name,
  payload:user:age::INT as user_age
FROM bronze.events;
```

VARIANT = optimized binary format, schema-on-read, no need to pre-define nested schema.

---

### 2G.3 — Unstructured data: binary files

> **Data engineer needs to ingest PDF documents and images into Databricks for AI/ML processing.**
> 
> **Which approach is correct?**
> 
> - A.
> 
> ```python
> df = (spark.readStream.format("cloudFiles")
>     .option("cloudFiles.format", "binaryFile")
>     .load("/Volumes/catalog/schema/vol/documents/"))
> 
> # Result schema: path STRING, modificationTime TIMESTAMP, length LONG, content BINARY
> ```
> 
> - B. Delta tables cannot store binary data
> - C. Use COPY INTO with FILEFORMAT = BINARY
> - D. Unstructured data must be stored outside Databricks

**Answer: A**

Explanation:

- `binaryFile` format = reads files as raw bytes
- Schema: `path` (file location), `content` (binary data), `length`, `modificationTime`
- Use for: PDFs, images, audio files → then process with ML/AI functions
- Can combine with `pathGlobFilter` to filter: `"*.pdf"`, `"*.png"`

---

### 2G.4 — Multi-line JSON

> **JSON files contain one JSON object spanning MULTIPLE lines:**
> 
> ```json
> {
>   "order_id": "O001",
>   "items": [
>     {"product": "Laptop"},
>     {"product": "Mouse"}
>   ]
> }
> ```
> 
> **Default JSON reader fails. What option fixes this?**
> 
> - A. `option("multiLine", "true")`
> - B. `option("wholeFile", "true")`
> - C. `option("jsonPerLine", "false")`
> - D. Multi-line JSON is not supported

**Answer: A**

Explanation:

- Default: Spark expects **one JSON object per line** (JSON Lines format)
- Multi-line JSON (pretty-printed) → must set `multiLine = true`
- Applies to: Auto Loader, COPY INTO, `read_files()`, `spark.read.json()`
- Performance note: `multiLine = true` is **slower** (can't parallelize within file)

---

### 2G.5 — Handling corrupt/malformed records

> **CSV files occasionally have corrupt rows (wrong number of columns, encoding issues). Engineer wants to:**
> 
> 1. Ingest all valid rows normally
> 2. Capture corrupt rows for investigation
> 3. Never fail the pipeline
> 
> **Which configuration achieves all three goals?**
> 
> ```python
> df = (spark.readStream.format("cloudFiles")
>     .option("cloudFiles.format", "csv")
>     .option("header", "true")
>     .option("mode", "PERMISSIVE")           # Goal 3: never fail
>     .option("rescuedDataColumn", "_rescued") # Goal 2: capture corrupt
>     .option("columnNameOfCorruptRecord", "_corrupt_record") # Alt capture
>     .option("cloudFiles.schemaLocation", "/checkpoints/schema")
>     .load("/Volumes/..."))
> ```

|Mode|Behavior|
|---|---|
|`PERMISSIVE` (default)|Keep all rows; put unparseable data in corrupt column|
|`DROPMALFORMED`|Silently drop corrupt rows|
|`FAILFAST`|Fail immediately on first corrupt row|

Best practice combo: `PERMISSIVE` + `rescuedDataColumn` = never lose data, never fail.

---

## GOTCHAS — Section 2

---

**Gotcha #1: COPY INTO requires pre-existing table**

- Auto Loader can infer schema and create table. COPY INTO CANNOT.
- Must `CREATE TABLE` first → then `COPY INTO`.

**Gotcha #2: Auto Loader format = "cloudFiles" ALWAYS**

- NOT `format("csv")`, NOT `format("autoLoader")`, NOT `format("auto_loader")`
- File type goes in: `.option("cloudFiles.format", "csv")`

**Gotcha #3: schemaLocation is REQUIRED for schema inference**

- Without it + without explicit schema → Error
- `cloudFiles.schemaLocation` stores the inferred schema so it persists across restarts

**Gotcha #4: Auto Loader ≠ JDBC/databases**

- Auto Loader reads FILES (S3, ADLS, GCS, Volumes)
- CANNOT read from databases, APIs, Kafka, or any non-file source

**Gotcha #5: COPY INTO with `force=true` creates duplicates**

- Normal COPY INTO = idempotent (safe to retry)
- `force=true` = bypasses tracking → re-loads everything → DUPLICATES

**Gotcha #6: `multiLine` performance penalty**

- `multiLine=true` forces single-threaded reads within each file
- For large multi-line JSON → split into JSON Lines format if possible

**Gotcha #7: Lakeflow Connect ≠ Auto Loader**

- Lakeflow Connect = databases + SaaS apps
- Auto Loader = files on cloud storage
- Questions often give a scenario and ask which tool to use → read SOURCE TYPE carefully

**Gotcha #8: `pathGlobFilter` vs file format filtering**

- `cloudFiles.format = "csv"` does NOT filter non-CSV files in directory
- Must explicitly use `pathGlobFilter = "*.csv"` to exclude other file types

**Gotcha #9: `trigger(availableNow=True)` vs `trigger(once=True)`**

- `once=True` = deprecated, processes ALL in 1 batch (OOM risk on large data)
- `availableNow=True` = preferred, splits into multiple optimal batches

**Gotcha #10: Schema evolution STOPS the stream temporarily**

- `addNewColumns` mode: stream halts → updates schema → auto-restarts
- In production: this brief pause is expected behavior, not a failure

---

## CHEATSHEET — Section 2

| INGESTION METHOD SELECTION |
|---| 
| Source = Files on cloud storage |
| → High volume / streaming    → AUTO LOADER |
| → One-off / small batch      → COPY INTO |
| → Ad-hoc exploration         → read_files() / SELECT FROM |
| Source = Database (PostgreSQL, MySQL, Oracle, SQL Server) |
| → Ongoing sync / CDC         → LAKEFLOW CONNECT (standard) |
| → One-time extract           → JDBC notebook |
| Source = SaaS (Salesforce, Workday, SAP, HubSpot) |
| → Any scenario               → LAKEFLOW CONNECT (managed) |
| Source = Event stream (Kafka, Event Hub) |
| → Real-time                  → Structured Streaming |
| Source = Custom REST API (no connector exists) |
| → Any scenario               → Notebook code + Lakeflow Jobs |

| AUTO LOADER SYNTAX |
|---| 
| spark.readStream |
| .format("cloudFiles")                    ← ALWAYS |
| .option("cloudFiles.format", "csv/json/parquet") |
| .option("cloudFiles.schemaLocation", "/path")  ← REQUIRED |
| .option("header", "true")                ← CSV-specific |
| .option("pathGlobFilter", "*.csv")       ← file filter |
| .option("rescuedDataColumn", "_rescued") ← capture bad data |
| .option("cloudFiles.inferColumnTypes", "true") |
| .option("cloudFiles.schemaEvolutionMode", "addNewColumns") |
| .load("/Volumes/catalog/schema/volume/path/") |

| COPY INTO SYNTAX |
|---| 
| COPY INTO <target_table>            ← must already exist! |
| FROM '<source_path>' |
| FILEFORMAT = CSV | JSON | PARQUET | AVRO | ORC | TEXT |
| FORMAT_OPTIONS ('delimiter'='|', 'header'='true', |
| 'multiLine'='true', 'nullValue'='NA') |
| COPY_OPTIONS ('mergeSchema'='true', 'force'='false') |
| Key: Idempotent by default (re-run = 0 new rows) |
| Key: force=true → DUPLICATES (bypass tracking) |

| LAKEFLOW CONNECT |
|---| 
| Standard connectors: PostgreSQL, MySQL, SQL Server, Oracle |
| Managed connectors:  Salesforce, Workday, SAP, HubSpot, etc. |
| Modes: Snapshot (full copy) | Incremental (CDC) | Append-only |
| On-prem access: via Lakeflow Connect Gateway |
| Output: Unity Catalog Delta tables (fully governed) |
| Key advantage: No code, managed CDC, auto schema evolution |

| SCHEMA HANDLING |
|---| 
| Schema Enforcement = reject writes that don't match schema |
| Schema Evolution modes (Auto Loader): |
| addNewColumns  → stop, update schema, restart(new cols added) |
| rescue         → new/bad data → _rescued_data column |
| failOnNewColumns → pipeline fails |
| none           → ignore silently |
| rescuedDataColumn captures: |
| ✓ Extra columns not in schema |
| ✓ Type mismatches (can't cast) |
| ✓ Malformed records |
| ✗ Valid data (goes to normal columns) |

| TRIGGER MODES |
|---| 
| availableNow=True   → all data, multi-batch, STOP (preferred) |
| once=True           → all data, single batch, STOP (deprecated) |
| processingTime="Xs" → continuous, micro-batch every X seconds |
| (no trigger)        → continuous, default interval |

| FILE FORMAT OPTIONS |
|---| 
| CSV:  delimiter, header, nullValue, escape, quote, encoding |
| JSON: multiLine, dateFormat, timestampFormat |
| ALL:  mode (PERMISSIVE/DROPMALFORMED/FAILFAST) |
| rescuedDataColumn, pathGlobFilter |
| Binary: cloudFiles.format = "binaryFile" (PDFs, images) |


---

**Mnemonics Section 2:**

- **Auto Loader = CFS** — CloudFiles Format, SchemaLocation (3 required things)
- **COPY INTO = PIE** — Pre-existing table, Idempotent, Exact file formats needed
- **Lakeflow Connect = SMG** — Standard (databases), Managed (SaaS), Gateway (on-prem)
- **Schema evolution = ARFN** — AddNewColumns, Rescue, FailOnNewColumns, None
- **Trigger preference = AN > O** — AvailableNow > Once (deprecated)
- **File source decision: HIGH volume → Auto Loader, LOW volume → COPY INTO**
- **DB source decision: ONGOING → Lakeflow Connect, ONE-TIME → JDBC**