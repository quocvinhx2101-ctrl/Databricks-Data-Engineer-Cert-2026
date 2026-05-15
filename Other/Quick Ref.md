## 🎯 DATABRICKS DE ASSOCIATE — QUICK REFERENCE (Exam Day)

**45 questions | 90 minutes | Pass ≈ 70% (~32/45 correct) | May 4, 2026 format**

---

### SECTION 1 — PLATFORM (~3 questions, easy points)

```
Architecture:  Control Plane (UI, API, metadata) | Data Plane (VMs, data, storage)
Delta Lake:    Parquet + Transaction Log = ACID + Time Travel + Schema Enforce + OPTIMIZE
Unity Catalog: Metastore(1/region) > Catalog > Schema > Table/View/Function
               UC enforced on ALL compute (except No Isolation = legacy)

Quick compute selection:
  Interactive dev    → All-Purpose / Serverless
  Scheduled ETL      → Job Cluster / Serverless
  BI concurrent      → SQL Warehouse (scale OUT = concurrency, UP = speed)
  24/7 streaming     → Dedicated Classic
  R / Scala          → Classic (Serverless = Python+SQL only)
  Fast startup       → Serverless > Pool > All-Purpose

Cost: <6h/day → Serverless is cheaper | >6h → Classic is cheaper
Photon: only accelerates native SQL ops, DOES NOT accelerate Python UDFs
Shared mode: RDD/SparkContext NOT allowed
```

---

### SECTION 2 — INGESTION (~10 questions, focus #1)

```
AUTO LOADER (file streaming, production):
  .format("cloudFiles")                     ← ALWAYS
  .option("cloudFiles.format", "csv/json")  ← file type here
  .option("cloudFiles.schemaLocation", path) ← REQUIRED
  Schema evolution: addNewColumns (stop+restart) | rescue (_rescued_data) | failOnNew | none
  rescuedDataColumn captures: extra cols + type mismatch + malformed
  Trigger: availableNow=True (preferred) > once=True (deprecated)
  File discovery: directory listing (default) vs file notification (millions files)

COPY INTO (batch, simple):
  Table MUST exist first (no schema inference)
  Idempotent by default (tracks loaded files in Delta log)
  force=true → DUPLICATES (bypass tracking)
  FORMAT_OPTIONS: delimiter, header, nullValue, multiLine
  COPY_OPTIONS: mergeSchema, force

LAKEFLOW CONNECT:
  Standard = databases (PostgreSQL, MySQL, Oracle) via JDBC
  Managed  = SaaS apps (Salesforce, Workday, HubSpot)
  Gateway  = on-prem access (outbound connection)

DECISION:
  Files high-vol/streaming → AUTO LOADER
  Files one-off/small      → COPY INTO
  Database ongoing sync    → LAKEFLOW CONNECT (standard)
  SaaS any scenario        → LAKEFLOW CONNECT (managed)
  Custom REST API          → Notebook + Lakeflow Jobs
  Kafka/Event stream       → Structured Streaming
```

---

### SECTION 3 — TRANSFORMATION (~10 questions, focus #1)

```
JOINS: Inner | Left | Right | Full Outer | Cross(dangerous!) | Left Anti(orphans) | Left Semi
  PySpark: df1.join(df2, ["key1","key2"], "left")
  Broadcast: broadcast(small_df) — eliminates shuffle, risk driver OOM if too big
  PySpark operators: & (AND) | (OR) ~ (NOT) + PARENTHESES! (do not use and/or)

CLEANING:
  cast() → NULL on failure (silent!)
  dropna() = drop ANY null | dropna(subset=[]) = targeted
  COALESCE(a,b,c) = first non-null
  union() in PySpark = UNION ALL (NO dedup!) → need .distinct()

AGGREGATION:
  count("*") = all rows (including null) | count("col") = non-null only
  countDistinct = exact (slow) | approx_count_distinct = ~2% error (FAST)
  dropDuplicates = non-deterministic | ROW_NUMBER() ORDER BY = deterministic ✓

TUNING:
  shuffle.partitions = 200 (target 100-200MB/partition)
  default.parallelism = 2× total cores
  executor.memory → Executor OOM fix
  driver.memory → Driver OOM fix (.collect/.toPandas/broadcast)
  autoBroadcastJoinThreshold = 10MB
  AQE = ON by default (auto-coalesce, skew join)

GOLD OBJECTS:
  Table = stored, manual refresh, fast reads
  View = virtual, always fresh, slow on large data
  Materialized View = stored + auto-refresh (SDP only!)
  Streaming Table = incremental append, near real-time

QUALITY:
  NOT NULL/CHECK = enforced (write FAILS) | PRIMARY KEY = informational only
  SDP: EXPECT(log) | ON VIOLATION DROP ROW | ON VIOLATION FAIL UPDATE
```

---

### SECTION 4 — LAKEFLOW JOBS (~5-6 questions)

```
DAG:
  depends_on: [A, B] = BOTH must succeed
  No depends_on = runs immediately (parallel)
  Task fails → downstream = SKIPPED (not failed)
  Repair = rerun failed + skipped only (preserves succeeded!)

CONTROL FLOWS:
  Retry: max_retries + min_retry_interval_millis (task-level)
  If/Else: condition task evaluates {{tasks.X.values.key}}
  For Each: iterate list, parallel by default, independent iterations
  taskValues: .set(key, value) → .get(taskKey, key)

TRIGGERS:
  Scheduled: Quartz Cron (sec min hour dom month dow)
  File arrival: new file in path → fires (set wait_after_last_change!)
  Table update: Delta table modified → fires (⚠️ also fires on OPTIMIZE)
  
  Data unpredictable     → file arrival / table update
  Known schedule         → cron
  Depend on upstream     → table update
  Best practice          → combine data-driven + scheduled (safety net)

CLUSTERS: Shared job_cluster_key = reuse across tasks (no restart between)
max_concurrent_runs = 1 → extra trigger = run SKIPPED (not queued!)
```

---

### SECTION 5 — CI/CD (~5-6 questions)

```
GIT (REPOS):
  CAN do: clone, branch, commit, push, pull, create PR link
  CANNOT: merge, resolve conflicts, rebase, reset (→ external Git tool!)
  Switching branch = workspace files change instantly

AUTOMATION BUNDLES (formerly DAB):
  Key file: databricks.yml (REQUIRED)
  Variables: ${var.name} → resolves at DEPLOY time (not runtime!)
  Targets: dev (default:true) | staging | prod
  Override priority: CLI flag > target override > variable default
  Prod: run_as: service_principal (never user identity!)

CLI:
  validate → deploy → run (NEVER skip validate)
  validate = syntax check, no side effects, no cost
  deploy = sync files + create/update resources (NOT run!)
  destroy = remove all bundle resources
  Auth: DATABRICKS_HOST + TOKEN (or CLIENT_ID + SECRET for SP)
```

---

### SECTION 6 — TROUBLESHOOTING (~6-7 questions, hard)

```
SPARK UI DIAGNOSIS:
  1 task >>> others (duration)     → DATA SKEW (fix: AQE skew join, salting)
  Spill (Disk) > 0                 → MEMORY PRESSURE (fix: ↑memory, ↑partitions)
  Huge Shuffle Read/Write          → SHUFFLE BOTTLENECK (fix: broadcast, pre-filter)
  GC Time > 10%                    → MEMORY PRESSURE (fix: ↑memory)

OOM:
  Driver OOM = .collect() / .toPandas() / broadcast(big)
    Fix: ↑ driver.memory, reduce data before collect
  Executor OOM = skew / big partitions / wide transforms
    Fix: ↑ executor.memory, ↑ shuffle.partitions, AQE

LIQUID CLUSTERING:
  Replaces: PARTITIONED BY + ZORDER
  Syntax: CREATE TABLE t (...) CLUSTER BY (col1, col2)
  Key: ALTER TABLE t CLUSTER BY (new_col) — NO full rewrite!
  + OPTIMIZE to apply clustering to existing data

PREDICTIVE OPTIMIZATION:
  Auto OPTIMIZE (compact small files) + auto VACUUM (delete old files)
  Inheritance: table > schema > catalog
  Not instant → manual OPTIMIZE if time-critical

CLUSTER ISSUES:
  Won't start → cloud quota/VNet/permissions
  Starts then dies (<2min) → init script failure
  Slow start → use Pool or Serverless

VACUUM = delete old files (breaks time travel!) | OPTIMIZE = compact small files
```

---

### SECTION 7 — GOVERNANCE (~5-6 questions)

```
MANAGED vs EXTERNAL:
  Managed: no LOCATION → UC storage → DROP = data DELETED (undrop 7d)
  External: LOCATION specified → your storage → DROP = metadata only (data safe)
  Convert: must DEEP CLONE/CTAS + drop (no ALTER CONVERT command)
  External requires: Storage Credential + External Location in UC

ACCESS CONTROLS:
  Chain REQUIRED: USE CATALOG + USE SCHEMA + SELECT (missing any = denied!)
  GRANT: give access      REVOKE: remove specific grant
  DENY > GRANT always! (one DENY blocks ALL grants, even inherited)
  Schema-level GRANT → auto-applies to future tables too
  SHOW GRANTS ON TABLE / TO principal

COLUMN MASKING:
  CREATE FUNCTION mask_fn(val) → CASE WHEN is_account_group_member(...) THEN val ELSE '***'
  ALTER TABLE t ALTER COLUMN c SET MASK mask_fn
  Transparent: user gets masked value, NOT error
  Only OWNER can add/remove masks

ROW-LEVEL SECURITY:
  CREATE FUNCTION filter_fn(col) RETURNS BOOLEAN → TRUE=visible
  ALTER TABLE t SET ROW FILTER filter_fn ON (col)
  ALL ops see filtered data (SELECT, COUNT, JOIN)
  User doesn't know other rows exist

ABAC:
  Tags = key-value metadata on catalog/schema/table/column
  ALTER TABLE t ALTER COLUMN c SET TAGS ('pii'='true')
  Policy references TAG → auto-applies to all tagged objects
  Tags alone = no enforcement! Need policies referencing them
```

---

### ⚡ TOP 10 TRAPS (most common mistakes)

|#|Trap|Correct Answer|
|---|---|---|
|1|Auto Loader format = ?|`"cloudFiles"` (NOT "csv" or "autoLoader")|
|2|COPY INTO table doesn't exist?|ERROR (must CREATE first)|
|3|PySpark `.union()` dedup?|NO (= UNION ALL, need `.distinct()`)|
|4|`cast()` fail what happens?|Returns NULL (silent, no error)|
|5|`count("*")` vs `count("col")`?|`*` = all rows, `col` = skip nulls|
|6|DENY vs REVOKE?|DENY overrides ALL grants; REVOKE only removes 1 specific grant|
|7|DROP managed table?|Data is DELETED (undrop 7 days)|
|8|Repos can merge?|NO — must go to GitHub/GitLab|
|9|Driver OOM #1 cause?|`.collect()` or `.toPandas()` on large DF|
|10|Materialized View used where?|Only in SDP pipeline (not anywhere)|

---

**Passing formula: Solid on Section 2+3 (~20 questions) + Understand Section 6 (~6 questions) + remember patterns for the rest (~12 questions) = 38/45 ≈ 84% ✅**