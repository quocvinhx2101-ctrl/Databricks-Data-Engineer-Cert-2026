---

# 📝 MOCK EXAM 1 — Databricks DE Associate (May 2026 Format)


---

## Question 1

A data engineer needs to ingest data from Salesforce CRM into Unity Catalog Delta tables with automatic schema evolution and CDC. Which approach is recommended?

A. Write a custom Python notebook using the Salesforce REST API  
B. Use Auto Loader with `cloudFiles.format = "salesforce"`  
C. Use Lakeflow Connect managed connector for Salesforce  
D. Use COPY INTO with Salesforce JDBC driver

<details><summary>Answer</summary>

**C**

- A is incorrect — it works but you have to manually code CDC, schema evolution, and monitoring. Not scalable.
- B is incorrect — Auto Loader only reads FILES on cloud storage. It doesn't connect to SaaS apps.
- **C is correct** — Lakeflow Connect managed connector = native Salesforce API integration, auto CDC, auto schema evolution, no code.
- D is incorrect — COPY INTO reads files, does not connect to databases/SaaS. And Salesforce does not have a standard JDBC driver. </details>

---

## Question 2

A Spark job fails with `java.lang.OutOfMemoryError: Java heap space` on the **driver** node. The failing line is `pdf = large_df.toPandas()`. What is the best fix?

A. Increase `spark.executor.memory`  
B. Increase `spark.sql.shuffle.partitions`  
C. Filter or aggregate the DataFrame before calling `.toPandas()`  
D. Add more worker nodes to the cluster

<details><summary>Answer</summary>

**C**

- A is incorrect — executor memory is unrelated. `.toPandas()` pulls data to the DRIVER, not the executor.
- B is incorrect — `shuffle.partitions` affects distributed processing, it does not help with driver OOM.
- **C is correct** — reduce data size before pulling it to the driver. Example: `df.limit(10000).toPandas()` or aggregate first.
- D is incorrect — adding workers does not increase driver memory. The driver is a single node. </details>

---

## Question 3

In Databricks Repos, which operation CANNOT be performed directly within the Databricks workspace UI?

A. Creating a new branch  
B. Committing changes with a message  
C. Pushing commits to the remote repository  
D. Merging a feature branch into main

<details><summary>Answer</summary>

**D**

- A is incorrect — you can create a branch in the Databricks Repos UI.
- B is incorrect — commits (with messages) are fully supported.
- C is incorrect — push to remote is supported via the Git dialog.
- **D is correct** — Merging branches (especially when there are conflicts) MUST be done in an external Git tool (GitHub, GitLab, Azure DevOps). </details>

---

## Question 4

A data engineer observes that a daily ETL job's duration has been increasing linearly over the past month, from 15 minutes to 45 minutes. The code has not changed. What is the most likely cause?

A. Cluster startup time is increasing  
B. Growing data volume without optimization strategy  
C. Network latency between regions  
D. A library version conflict was introduced

<details><summary>Answer</summary>

**B**

- A is incorrect — cluster startup adds a constant overhead, it does not increase linearly.
- **B is correct** — Linear growth in duration = data growing every day, meaning the pipeline scans more data. Fix: Liquid Clustering, Predictive Optimization, or partition filters.
- C is incorrect — network latency is typically random, not steadily increasing.
- D is incorrect — a library conflict would cause an error or a sudden jump, not a gradual increase. </details>

---

## Question 5

Which syntax correctly uses Auto Loader to ingest JSON files with schema inference?

A. `spark.readStream.format("json").option("cloudFiles.schemaLocation", "/schema").load("/data/")`  
B. `spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").option("cloudFiles.schemaLocation", "/schema").load("/data/")`  
C. `spark.read.format("cloudFiles").option("cloudFiles.format", "json").load("/data/")`  
D. `spark.readStream.format("autoLoader").option("format", "json").load("/data/")`

<details><summary>Answer</summary>

**B**

- A is incorrect — the format must be `"cloudFiles"` (not `"json"`). JSON is only used for the `cloudFiles.format` option.
- **B is correct** — 3 required elements: `format("cloudFiles")` + `cloudFiles.format` option + `cloudFiles.schemaLocation`.
- C is incorrect — `spark.read` (batch) instead of `spark.readStream` (streaming). Auto Loader = streaming.
- D is incorrect — the format `"autoLoader"` does not exist. Must use `"cloudFiles"`. </details>

---

## Question 6

A job is configured with a **table update trigger** on `silver.orders`. Which operation will NOT cause the trigger to fire?

A. `INSERT INTO silver.orders VALUES (...)`  
B. `MERGE INTO silver.orders USING ...`  
C. `OPTIMIZE silver.orders`  
D. `DESCRIBE HISTORY silver.orders`

<details><summary>Answer</summary>

**D**

- A is incorrect — INSERT creates a new version → trigger fires.
- B is incorrect — MERGE creates a new version → trigger fires.
- C is incorrect — OPTIMIZE creates a new version (compacts files) → trigger fires (⚠️ this might be unwanted!).
- **D is correct** — DESCRIBE HISTORY only READS metadata, it does not create a new version → trigger DOES NOT fire. </details>

---

## Question 7

What is the PRIMARY difference between `REVOKE` and `DENY` in Unity Catalog?

A. REVOKE removes access; DENY is the same as REVOKE  
B. REVOKE removes a specific grant; DENY actively blocks access and overrides all grants  
C. DENY only works on tables; REVOKE works on all objects  
D. REVOKE is permanent; DENY is temporary

<details><summary>Answer</summary>

**B**

- A is incorrect — DENY ≠ REVOKE. DENY is much stronger.
- **B is correct** — REVOKE only removes a specific grant (user can still access via a group). DENY actively blocks and overrides ALL grants (including inherited ones).
- C is incorrect — both are used for all object types.
- D is incorrect — both are permanent until explicitly removed. </details>

---

## Question 8

In PySpark, what is the result of `df1.union(df2)` when both DataFrames have duplicate rows?

A. Duplicates are automatically removed (like SQL UNION)  
B. All rows from both DataFrames are kept including duplicates (like SQL UNION ALL)  
C. An error is thrown if duplicates exist  
D. Only duplicates from df2 are removed

<details><summary>Answer</summary>

**B**

- A is incorrect — PySpark `.union()` = SQL `UNION ALL`, it DOES NOT deduplicate!
- **B is correct** — `.union()` keeps all rows (duplicates included). If you want deduplication: `.union(df2).distinct()`.
- C is incorrect — no error is thrown, it simply appends.
- D is incorrect — there is no logic to only remove duplicates from one side. </details>

---

## Question 9

A data engineer applies a column mask function on the `salary` column. When a non-privileged user queries `SELECT salary FROM employees`, what happens?

A. Query returns an access denied error  
B. Query returns masked/modified values (user sees transformed data, not error)  
C. Query returns NULL for all salary values  
D. Query succeeds only if the user has MODIFY privilege

<details><summary>Answer</summary>

**B**

- A is incorrect — column masking is **transparent**. The user DOES NOT get an error, they get a modified value.
- **B is correct** — the user sees a masked value (e.g., `***` or `0.00`) depending on the mask function logic. They do not know it's being masked.
- C is incorrect — it only returns NULL if the mask function explicitly returns NULL. This is not the default behavior.
- D is incorrect — MODIFY is a write privilege, unrelated to read access/masking. </details>

---

## Question 10

A `COPY INTO` command is executed with `COPY_OPTIONS ('force' = 'true')`. It is then run again on the same data. What happens?

A. Second run loads 0 rows (idempotent behavior preserved)  
B. Second run loads all files again, creating duplicate rows  
C. Second run fails with an error  
D. Second run overwrites the first load

<details><summary>Answer</summary>

**B**

- A is incorrect — `force=true` BYPASSES file tracking, so idempotency is lost.
- **B is correct** — `force=true` = reload all files regardless of tracking → DUPLICATES.
- C is incorrect — no error is thrown, it just loads again.
- D is incorrect — COPY INTO appends (does not overwrite). Data from both runs will exist. </details>

---

## Question 11

Which Lakeflow Jobs feature allows a job to execute the same notebook for each item in a list, running iterations in parallel?

A. Retry policy with `max_retries`  
B. Condition task (If/Else)  
C. For Each task  
D. Shared job cluster

<details><summary>Answer</summary>

**C**

- A is incorrect — retry = re-runs failed tasks, it is not a loop.
- B is incorrect — condition task = branching (true/false), it is not a loop.
- **C is correct** — For Each task iterates through a list, running the same task for each element, parallel by default.
- D is incorrect — shared cluster = reusing compute, it is not a control flow feature. </details>

---

## Question 12

What is the purpose of `cloudFiles.schemaLocation` in Auto Loader?

A. Specifies where to write output data  
B. Stores the inferred schema so it persists across stream restarts  
C. Defines the file format of source data  
D. Sets the checkpoint location for exactly-once processing

<details><summary>Answer</summary>

**B**

- A is incorrect — output location is defined by `.writeStream`... `saveAsTable()`.
- **B is correct** — schemaLocation stores the inferred schema. When the stream restarts, it reads the schema from here instead of inferring it again (prevents schema conflicts).
- C is incorrect — file format uses the `cloudFiles.format` option.
- D is incorrect — checkpoint location is used in `.writeStream.option("checkpointLocation", ...)`. </details>

---

## Question 13

A table was created with `CREATE TABLE t (...) CLUSTER BY (region, order_date)`. What does this enable?

A. Hive-style partitioning creating one directory per unique value  
B. Liquid Clustering that co-locates similar values for efficient data skipping  
C. A composite primary key constraint on those columns  
D. Automatic Z-ORDER on every write

<details><summary>Answer</summary>

**B**

- A is incorrect — Hive partitioning uses `PARTITIONED BY`, creating directories. `CLUSTER BY` = Liquid Clustering, it DOES NOT create directories.
- **B is correct** — Liquid Clustering organizes data within files, enables data skipping on region/order_date filters. You can use ALTER CLUSTER BY to change the key without fully rewriting.
- C is incorrect — PRIMARY KEY uses a different syntax and is only informational in Databricks.
- D is incorrect — Z-ORDER is a legacy approach and must be run manually via `OPTIMIZE ... ZORDER BY`. </details>

---

## Question 14

In a Lakeflow Jobs DAG, Task A and Task B both succeed. Task C depends on both A and B. Task C fails after all retries. Task D depends on Task C. What is Task D's status?

A. Failed  
B. Running  
C. Skipped  
D. Cancelled

<details><summary>Answer</summary>

**C**

- A is incorrect — Task D never ran → so it cannot be "Failed" (Failed = ran and crashed).
- B is incorrect — dependency is not met → cannot be Running.
- **C is correct** — Dependency (Task C) failed → Task D = **Skipped** (never attempted). This is cascading behavior: failed → downstream skipped.
- D is incorrect — Cancelled = user explicitly stopped it. This is not the case here. </details>

---

## Question 15

`spark.sql.autoBroadcastJoinThreshold` is set to 10MB (default). A 50MB lookup table is joined with a 2TB fact table using SortMergeJoin. Which approach forces a BroadcastHashJoin?

A. Increase `spark.sql.shuffle.partitions` to 2000  
B. Use `broadcast(lookup_df)` hint in PySpark  
C. Set `spark.executor.memory` to 64g  
D. Disable AQE with `spark.sql.adaptive.enabled = false`

<details><summary>Answer</summary>

**B**

- A is incorrect — `shuffle.partitions` controls partition count AFTER a join, it doesn't change the join strategy.
- **B is correct** — `broadcast()` hint forces Spark to broadcast the table regardless of autoBroadcastJoinThreshold.
- C is incorrect — executor memory does not affect join strategy selection.
- D is incorrect — disabling AQE makes things WORSE, not better. </details>

---

## Question 16

An Automation Bundle has this configuration:

```yaml
variables:
  catalog:
    default: dev_catalog
targets:
  prod:
    variables:
      catalog: prod_catalog
```

When deployed with `databricks bundle deploy --target prod`, what value does `${var.catalog}` resolve to?

A. dev_catalog  
B. prod_catalog  
C. Empty string (undefined)  
D. Error — must specify via CLI flag

<details><summary>Answer</summary>

**B**

- A is incorrect — `dev_catalog` is the default, but target-specific overrides win.
- **B is correct** — Resolution priority: CLI flag > **target override** > variable default. Target `prod` overrides catalog to `prod_catalog`.
- C is incorrect — a default exists, so it's never empty.
- D is incorrect — a default exists, no error. </details>

---

## Question 17

Which statement about Predictive Optimization is TRUE?

A. It only runs OPTIMIZE, not VACUUM  
B. It runs both OPTIMIZE and VACUUM automatically when it detects the table would benefit  
C. It executes immediately when files are written  
D. It replaces the need for Liquid Clustering

<details><summary>Answer</summary>

**B**

- A is incorrect — Predictive Optimization handles BOTH: OPTIMIZE (compact) + VACUUM (cleanup old files).
- **B is correct** — Proactively detects fragmentation → auto OPTIMIZE. Detects old unreferenced files → auto VACUUM.
- C is incorrect — NOT immediate. Runs asynchronously when the system detects it's beneficial (could be delayed hours).
- D is incorrect — Liquid Clustering = data LAYOUT (how data is organized). Predictive Optimization = MAINTENANCE (when to compact/clean). They are used together. </details>

---

## Question 18

What happens when you run `DROP TABLE catalog.schema.my_table` on a **managed** table?

A. Only metadata is deleted; data files remain in cloud storage  
B. Both metadata AND data files are deleted (recoverable via UNDROP for 7 days)  
C. An error occurs — managed tables cannot be dropped  
D. The table is converted to an external table

<details><summary>Answer</summary>

**B**

- A is incorrect — this is the behavior of an EXTERNAL table (data files preserved).
- **B is correct** — Managed table: UC owns the data → DROP deletes metadata + data files. However, UNDROP TABLE can recover it within 7 days.
- C is incorrect — managed tables CAN be dropped.
- D is incorrect — DROP = delete, it does not convert. </details>

---

## Question 19

A data engineer needs to pass a computed value from Task 1 to Task 2 within the same Lakeflow Job run. Which mechanism is correct?

A. Write to a Delta table in Task 1, read in Task 2  
B. Use `dbutils.jobs.taskValues.set()` in Task 1, and `dbutils.jobs.taskValues.get()` in Task 2  
C. Use Spark configuration: `spark.conf.set()` in Task 1  
D. Use `dbutils.widgets.set()` in Task 1

<details><summary>Answer</summary>

**B**

- A is incorrect — works but overkill for a single value. Requires table I/O.
- **B is correct** — `taskValues` = native mechanism for passing data between tasks. Lightweight, built for this purpose.
- C is incorrect — Spark config lives on ONE cluster. If tasks use different clusters, the config is not shared. And this is not its intended use.
- D is incorrect — widgets are notebook parameters for user input, not inter-task communication. </details>

---

## Question 20

The Spark UI shows a stage where 199 tasks complete in 2 seconds, but 1 task takes 35 minutes. What is this symptom?

A. Disk spilling  
B. Excessive shuffling  
C. Data skew  
D. Cluster resource contention

<details><summary>Answer</summary>

**C**

- A is incorrect — disk spilling = all tasks slow (uniform), not one outlier.
- B is incorrect — excessive shuffle affects ALL tasks similarly.
- **C is correct** — One task >>> others = one partition has disproportionate data = **DATA SKEW**. Fix: AQE skew join, salting, or isolate hot key.
- D is incorrect — resource contention causes scheduler delays, not extreme task duration variance. </details>

---

## Question 21

Which Auto Loader schema evolution mode captures new/unexpected columns in a `_rescued_data` column WITHOUT stopping the stream?

A. `addNewColumns`  
B. `rescue`  
C. `failOnNewColumns`  
D. `none`

<details><summary>Answer</summary>

**B**

- A is incorrect — `addNewColumns` STOPS the stream, updates schema, then restarts. Not "without stopping."
- **B is correct** — `rescue` mode: new/mismatched data goes to the `_rescued_data` column. Stream continues without interruption.
- C is incorrect — `failOnNewColumns` makes stream FAIL (error).
- D is incorrect — `none` silently DROPS new columns (not captured anywhere). </details>

---

## Question 22

A production job should run using a non-human identity for security and auditability. Which Automation Bundle configuration achieves this?

A. `default: true` in the target  
B. `run_as: service_principal_name: "prod-etl-sp"` in the prod target  
C. `variables: { user: "admin" }`  
D. `workspace: { host: "prod-host" }`

<details><summary>Answer</summary>

**B**

- A is incorrect — `default: true` only sets the default target when `--target` is not specified.
- **B is correct** — `run_as: service_principal_name` = job runs under a service principal (non-human, permanent, auditable).
- C is incorrect — variables only parameterize config values, they do not set execution identity.
- D is incorrect — workspace host only sets the target URL, not the identity. </details>

---

## Question 23

What is the correct command sequence for a CI/CD pipeline deploying an Automation Bundle?

A. `deploy` → `validate` → `run`  
B. `validate` → `deploy` → `run`  
C. `init` → `run` → `deploy`  
D. `run` → `validate` → `deploy`

<details><summary>Answer</summary>

**B**

- A is incorrect — deploying before validating = risk deploying a broken config.
- **B is correct** — Always: **validate** (check syntax, zero cost) → **deploy** (create/update resources) → **run** (trigger execution).
- C is incorrect — `init` = create new project (one-time), not part of a CI/CD pipeline.
- D is incorrect — can't `run` before `deploy` (resources don't exist yet). </details>

---

## Question 24

`count("*")` vs `count("email")` on a table where 10 out of 100 rows have NULL email. What does each return?

A. Both return 100  
B. `count("*")` = 100, `count("email")` = 90  
C. `count("*")` = 90, `count("email")` = 100  
D. Both return 90

<details><summary>Answer</summary>

**B**

- A is incorrect — `count("email")` skips NULLs.
- **B is correct** — `count("*")` = counts ALL rows regardless of nulls = 100. `count("email")` = counts only non-null values = 90.
- C is incorrect — backward logic.
- D is incorrect — `count("*")` ALWAYS counts all rows. </details>

---

## Question 25

Which SQL command correctly grants read-only access to ALL current and FUTURE tables in a schema?

A. `GRANT SELECT ON ALL TABLES IN SCHEMA gold TO 'analysts'`  
B. `GRANT SELECT ON SCHEMA gold TO 'analysts'`  
C. `GRANT READ ON SCHEMA gold TO 'analysts'`  
D. `GRANT ALL PRIVILEGES ON SCHEMA gold TO 'analysts'`

<details><summary>Answer</summary>

**B**

- A is incorrect — `ON ALL TABLES` only grants to current tables, DOES NOT include future tables.
- **B is correct** — Schema-level GRANT automatically applies to all current + future objects in the schema.
- C is incorrect — `READ` is not a valid privilege name. The correct one is `SELECT`.
- D is incorrect — `ALL PRIVILEGES` = read + write + create + more. The question asks for "read-only." </details>

---

## Question 26

COPY INTO requires which prerequisite before it can load data?

A. Auto Loader must be configured first  
B. The target table must already exist with a defined schema  
C. A streaming checkpoint must be initialized  
D. The source files must be in Delta format

<details><summary>Answer</summary>

**B**

- A is incorrect — COPY INTO and Auto Loader are 2 separate tools, not dependent on each other.
- **B is correct** — COPY INTO CANNOT create tables. The table must pre-exist with a schema defined. (Unlike Auto Loader which can infer the schema.)
- C is incorrect — a checkpoint is a streaming concept. COPY INTO = batch.
- D is incorrect — COPY INTO supports CSV, JSON, Parquet, Avro, ORC, TEXT. Delta is not required. </details>

---

## Question 27

A cluster starts successfully but terminates within 2 minutes. No notebook code ever executes. What is the most likely cause?

A. Spark version incompatibility  
B. Init script failure (non-zero exit code)  
C. Network connectivity timeout to external APIs  
D. Out of memory in driver

<details><summary>Answer</summary>

**B**

- A is incorrect — version incompatibility usually causes an error when a job runs, it doesn't kill the cluster.
- **B is correct** — Init scripts run during startup. Non-zero exit code → cluster terminates immediately. Check cluster events for `INIT_SCRIPTS_FAILED`.
- C is incorrect — network timeout usually causes a slow start, not immediate termination.
- D is incorrect — driver OOM happens when code runs, not before notebook execution. </details>

---

## Question 28

In a Lakeflow Spark Declarative Pipeline, what does `EXPECT (amount > 0) ON VIOLATION DROP ROW` do?

A. Logs a warning and keeps the row  
B. Removes rows where amount ≤ 0 and continues the pipeline  
C. Fails the entire pipeline update immediately  
D. Sets amount to NULL for violating rows

<details><summary>Answer</summary>

**B**

- A is incorrect — that is the behavior of `EXPECT(...)` WITHOUT an `ON VIOLATION` clause (just logs, keeps row).
- **B is correct** — `ON VIOLATION DROP ROW` = remove violating rows, pipeline continues processing the remaining data.
- C is incorrect — that is the behavior of `ON VIOLATION FAIL UPDATE` (stop pipeline).
- D is incorrect — expectations don't modify values, they only filter or fail. </details>

---

## Question 29

Serverless compute in Databricks supports which languages?

A. Python, SQL, R, and Scala  
B. Python and SQL only  
C. Python, SQL, and Scala  
D. All languages plus custom native libraries

<details><summary>Answer</summary>

**B**

- A is incorrect — R and Scala are NOT supported on Serverless.
- **B is correct** — Serverless = Python + SQL only. Need R/Scala → must use a Classic cluster.
- C is incorrect — Scala is also not supported.
- D is incorrect — custom native libraries are also not allowed on Serverless (no init scripts). </details>

---

## Question 30

Which trigger type should be used when a downstream job MUST wait until an upstream Delta table receives new data before executing?

A. Scheduled trigger (cron: every hour)  
B. File arrival trigger  
C. Table update trigger  
D. Manual trigger (run-now API)

<details><summary>Answer</summary>

**C**

- A is incorrect — a scheduled trigger fires REGARDLESS of data readiness. It may run on stale data.
- B is incorrect — file arrival monitors cloud STORAGE paths, not Delta tables.
- **C is correct** — Table update trigger monitors Delta table version changes. It fires only when the table gets new data (INSERT, UPDATE, MERGE).
- D is incorrect — a manual trigger requires human/external intervention. Not automated. </details>

---

## Question 31

What does `spark.sql.shuffle.partitions` control?

A. The number of input partitions when reading files  
B. The number of output partitions after shuffle operations like groupBy and join  
C. The maximum number of concurrent tasks  
D. The number of Delta table partitions on disk

<details><summary>Answer</summary>

**B**

- A is incorrect — input partitions are determined by file count/size, not this config.
- **B is correct** — Controls partition count AFTER wide transformations (groupBy, join, orderBy, distinct). Default = 200.
- C is incorrect — concurrent tasks are determined by executor cores, not shuffle.partitions.
- D is incorrect — Delta table physical partitions use `PARTITIONED BY` or Liquid Clustering. Unrelated. </details>

---

## Question 32

A user belongs to the `analysts` group which has `GRANT SELECT` on `gold.revenue`. An admin runs: `DENY SELECT ON TABLE gold.revenue TO 'user@company.com'`. Can the user query the table?

A. Yes — the group GRANT overrides individual DENY  
B. No — DENY always overrides GRANT regardless of source  
C. Yes — DENY only blocks direct grants, not inherited ones  
D. Error — cannot DENY to a user who has access through a group

<details><summary>Answer</summary>

**B**

- A is incorrect — DENY > GRANT. Always. No exceptions.
- **B is correct** — DENY overrides ALL grants (direct, group-inherited, any source). One DENY blocks everything.
- C is incorrect — DENY blocks inherited access too. That's its whole purpose.
- D is incorrect — perfectly valid operation. Designed for this exact use case. </details>

---

## Question 33

What is the key advantage of Liquid Clustering over traditional Hive-style partitioning?

A. Liquid Clustering creates physical directories for each partition value  
B. Clustering keys can be changed with ALTER TABLE without rewriting all data  
C. Liquid Clustering is the only way to achieve data skipping  
D. It automatically partitions data based on query patterns

<details><summary>Answer</summary>

**B**

- A is incorrect — that is Hive-style partitioning behavior. Liquid Clustering DOES NOT create directories.
- **B is correct** — `ALTER TABLE t CLUSTER BY (new_key)` → changes key without full rewrite. Hive partitioning change key = rewrite entire table.
- C is incorrect — data skipping also works with Z-ORDER and statistics-based skipping.
- D is incorrect — Liquid Clustering does not auto-select columns. The user must specify `CLUSTER BY (...)`. </details>

---

## Question 34

Which of the following is TRUE about Delta Lake's transaction log?

A. It stores the actual data rows in the table  
B. It records every change to the table, enabling ACID transactions and time travel  
C. It is stored in a separate cloud database managed by Unity Catalog  
D. It must be manually compacted by the user

<details><summary>Answer</summary>

**B**

- A is incorrect — data rows are stored in Parquet files. The transaction log only stores metadata/operations.
- **B is correct** — `_delta_log/` directory contains JSON/checkpoint files recording every change → enables ACID, time travel, snapshot isolation.
- C is incorrect — transaction log is stored ALONGSIDE data files (same directory), not in a separate database.
- D is incorrect — Delta auto-creates checkpoint files every 10 commits. No manual compaction is needed for the log. </details>

---

## Question 35

A row filter function is applied to a table. When a user runs `SELECT COUNT(*) FROM table`, what does it return?

A. The total count of ALL rows in the table  
B. The count of only the rows visible to that user (after filtering)  
C. An error because aggregate functions aren't allowed with row filters  
D. NULL

<details><summary>Answer</summary>

**B**

- A is incorrect — row filter restricts EVERYTHING, including aggregates.
- **B is correct** — Row filter is transparent. ALL operations (SELECT, COUNT, JOIN, etc.) only see filtered rows. The user doesn't know other rows exist.
- C is incorrect — there is no restriction on aggregate functions with row filters.
- D is incorrect — COUNT returns a number, not NULL. </details>

---

## Question 36

Which correctly describes the relationship between tags and ABAC policies in Unity Catalog?

A. Tags automatically enforce access control when applied to columns  
B. Tags are metadata labels only; they require policies referencing them to enforce access control  
C. ABAC policies cannot reference tags — they use role names instead  
D. Tags replace GRANT/REVOKE entirely

<details><summary>Answer</summary>

**B**

- A is incorrect — Tags alone = JUST LABELS. No enforcement without policies.
- **B is correct** — Tags = labels for classification. Policies reference tags → enforcement. Two separate pieces that work together.
- C is incorrect — ABAC policies are specifically designed to reference tags.
- D is incorrect — Tags + ABAC complement GRANT/REVOKE (RBAC). Used together, not as a replacement. </details>

---

## Question 37

An engineer uses the `Repair Run` feature after Task 3 of 5 failed. Tasks 1 and 2 had succeeded. What tasks will execute during the repair?

A. All 5 tasks from the beginning  
B. Only Task 3  
C. Tasks 3, 4, and 5 (failed + all downstream skipped tasks)  
D. Tasks 1, 2, and 3 only

<details><summary>Answer</summary>

**C**

- A is incorrect — Repair PRESERVES succeeded tasks (1, 2 do not re-run).
- B is incorrect — Repair also runs downstream skipped tasks (4, 5 were skipped because 3 failed).
- **C is correct** — Repair = re-run FAILED task (3) + all DOWNSTREAM SKIPPED tasks (4, 5). Already-succeeded tasks (1, 2) are preserved.
- D is incorrect — Tasks 4 and 5 also need to run since they were skipped. </details>

---

## Question 38

Which Databricks CLI command checks YAML syntax and resource references WITHOUT deploying anything?

A. `databricks bundle deploy --dry-run`  
B. `databricks bundle validate`  
C. `databricks bundle test`  
D. `databricks bundle check`

<details><summary>Answer</summary>

**B**

- A is incorrect — the `--dry-run` flag doesn't exist for bundle deploy.
- **B is correct** — `validate` = parse YAML, resolve variables, check file references. Zero side effects, zero cost, no deployment.
- C is incorrect — the `bundle test` command doesn't exist.
- D is incorrect — the `bundle check` command doesn't exist. </details>

---

## Question 39

A SQL Warehouse has many concurrent users experiencing slow response times. The warehouse size is Medium. What should the engineer increase?

A. The warehouse size (to Large)  
B. The maximum number of clusters (scaling out)  
C. `spark.sql.shuffle.partitions`  
D. The auto-stop timeout

<details><summary>Answer</summary>

**B**

- A is incorrect — increasing SIZE speeds up individual queries on large data, it does not help with concurrency.
- **B is correct** — Concurrency issues = scale OUT (more clusters). Each cluster handles separate queries in parallel.
- C is incorrect — `shuffle.partitions` is a Spark internal config, unrelated to SQL Warehouse concurrency.
- D is incorrect — auto-stop timeout affects idle behavior, not active query performance. </details>

---

## Question 40

What differentiates Lakeflow Connect **standard** connectors from **managed** connectors?

A. Standard connectors are for SaaS apps; managed are for databases  
B. Standard connectors use JDBC for databases; managed connectors use native APIs for SaaS applications  
C. Standard connectors are free; managed connectors require premium tier  
D. Standard connectors don't support CDC; managed connectors do

<details><summary>Answer</summary>

**B**

- A is incorrect — BACKWARDS: Standard = databases, Managed = SaaS.
- **B is correct** — Standard = databases (PostgreSQL, MySQL, etc.) via JDBC. Managed = SaaS apps (Salesforce, Workday, HubSpot) via native API integration.
- C is incorrect — pricing model does not distinguish connector types in this way.
- D is incorrect — BOTH support CDC (standard: log-based CDC, managed: API-based change tracking). </details>

---

## Question 41

A data engineer uses `cast(amount AS INT)` on a column containing the value `"abc"`. What is the result?

A. An error is thrown  
B. The value becomes 0  
C. The value becomes NULL  
D. The value remains as string "abc"

<details><summary>Answer</summary>

**C**

- A is incorrect — Spark `cast()` DOES NOT throw an error. It silently fails.
- B is incorrect — does not default to 0.
- **C is correct** — `cast()` returns **NULL** for values that cannot be converted. Silent failure = dangerous. Always check for unexpected NULLs after casting.
- D is incorrect — column type changes to INT, but the value = NULL (not kept as string). </details>

---

## Question 42

Which deduplication approach guarantees keeping the MOST RECENT record per key?

A. `df.dropDuplicates(["order_id"])`  
B. `df.distinct()`  
C. `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC)` then filter `rn = 1`  
D. `df.groupBy("order_id").first()`

<details><summary>Answer</summary>

**C**

- A is incorrect — `dropDuplicates` is **non-deterministic** — doesn't guarantee WHICH duplicate is kept.
- B is incorrect — `distinct()` removes exact duplicate rows (all columns must match). Doesn't help when only the key is duplicated.
- **C is correct** — `ROW_NUMBER() ORDER BY updated_at DESC` = deterministic, always keeps the latest record (highest updated_at) per partition.
- D is incorrect — `.first()` is also non-deterministic in a distributed context. </details>

---

## Question 43

What is the Databricks Metastore's geographic constraint?

A. One metastore can serve workspaces in any region worldwide  
B. One metastore per region — cannot be assigned to workspaces in other regions  
C. Multiple metastores can be assigned to a single workspace  
D. Metastores are not tied to any region

<details><summary>Answer</summary>

**B**

- A is incorrect — the metastore must be in the same region as the workspace.
- **B is correct** — 1 metastore = 1 region. A workspace in us-east-1 can only use a metastore in us-east-1. Multi-region = multiple metastores.
- C is incorrect — 1 workspace is only assigned 1 metastore.
- D is incorrect — the metastore is tied to a specific cloud region. </details>

---

## Question 44

In a Lakeflow Spark Declarative Pipeline, which object pre-computes and stores query results, automatically refreshing when source data changes?

A. View  
B. Streaming Table  
C. Materialized View  
D. Regular Delta Table

<details><summary>Answer</summary>

**C**

- A is incorrect — View = virtual (no storage), re-executes the query every time it's queried. Not pre-computed.
- B is incorrect — Streaming Table = incremental append-only. Processes NEW data, doesn't recalculate everything.
- **C is correct** — Materialized View = stored pre-computed results + auto-refreshes when the source changes. Fast reads + always up-to-date.
- D is incorrect — Regular table = stored but requires MANUAL refresh (scheduled job). No auto-refresh. </details>

---

## Question 45

To query a table `prod.gold.revenue`, which MINIMUM set of privileges does a user need?

A. `SELECT` on the table only  
B. `USE CATALOG` on `prod` + `USE SCHEMA` on `gold` + `SELECT` on `revenue`  
C. `ALL PRIVILEGES` on the catalog  
D. `OWNER` of the table

<details><summary>Answer</summary>

**B**

- A is incorrect — SELECT alone is NOT enough! Missing permission chain → access denied.
- **B is correct** — Full chain required: USE CATALOG (navigate catalog) + USE SCHEMA (navigate schema) + SELECT (read table). Missing ANY level = denied.
- C is incorrect — `ALL PRIVILEGES` is overkill (includes write permissions). The question asks for MINIMUM.
- D is incorrect — OWNER = maximum privilege, not the minimum needed for read. </details>

---

## 📊 Score Card

|Section|Questions|Total|
|---|---|---|
|1. Platform|29, 34, 39, 43|4|
|2. Ingestion|1, 5, 10, 12, 21, 26, 40|7|
|3. Transformation|2, 8, 15, 24, 31, 41, 42|7|
|4. Lakeflow Jobs|6, 11, 14, 19, 30, 37|6|
|5. CI/CD|3, 16, 22, 23, 38|5|
|6. Troubleshooting|4, 13, 17, 20, 27, 33|6|
|7. Governance|7, 9, 18, 25, 32, 35, 36, 44, 45|9+1|

**Total: 45 questions**