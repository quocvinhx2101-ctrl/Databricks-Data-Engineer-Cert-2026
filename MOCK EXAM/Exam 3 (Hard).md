# 📝 HARD MOCK EXAM 3 — Databricks DE Associate

**Difficulty: If you score 65% on this exam ≈ comfortable pass for the real exam**

---

## Question 1

An Auto Loader pipeline has been running for 2 months with:

```python
df = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/mnt/schema/orders")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load("/Volumes/prod/landing/orders/"))
```

A new file arrives with a column `discount` (type: DOUBLE) that didn't exist before. What is the EXACT sequence of events?

A. Stream processes the file normally, adding `discount` column to output on-the-fly  
B. Stream stops with `UnknownFieldException`, requires manual restart after schema update  
C. Stream detects new column → stops → updates schema in schemaLocation → automatically restarts → reprocesses the file with new schema  
D. Stream ignores the `discount` column completely and continues

<details><summary>Answer</summary>

**C**

- A is incorrect — `addNewColumns` does NOT add on-the-fly. It requires a stop-restart cycle.
- B is incorrect — it's not an exception/error. It's a controlled stop for schema evolution.
- **C is correct** — Exact sequence: (1) Auto Loader detects new column in file, (2) stream STOPS gracefully, (3) updates schema in schemaLocation to include `discount DOUBLE`, (4) automatically restarts, (5) reprocesses the triggering file with updated schema. This is the "controlled evolution" pattern.
- D is incorrect — that's `schemaEvolutionMode = "none"` behavior.

**Subtlety:** The stream RESTARTS AUTOMATICALLY (no manual intervention needed). But there IS a brief interruption. In production, this may cause a few seconds/minutes of delay. </details>

---

## Question 2

An engineer observes two queries on the same table:

**Query A** (takes 2 minutes):

```sql
SELECT * FROM gold.sales WHERE region = 'US' AND sale_date = '2024-03-15'
```

**Query B** (takes 45 minutes):

```sql
SELECT * FROM gold.sales WHERE product_name LIKE '%laptop%'
```

The table uses `CLUSTER BY (region, sale_date)`. Why is Query B so much slower?

A. `LIKE` with leading wildcard cannot use any index or optimization  
B. Liquid Clustering only helps queries that filter on the clustering keys; `product_name` is not a clustering key so no data skipping occurs  
C. Query B returns more rows  
D. Query B has a syntax error causing full scan

<details><summary>Answer</summary>

**B**

- A is incorrect — partially true (`LIKE '%...'` can't use indexes) but the ROOT cause is about Liquid Clustering/data skipping, not traditional indexes.
- **B is correct** — Liquid Clustering organizes data by `region, sale_date`. Query A filters on BOTH clustering keys → data skipping eliminates most files (reads tiny subset). Query B filters on `product_name` (not a clustering key) → NO data skipping → FULL TABLE SCAN of all files.
- C is incorrect — even if Query B returns fewer rows, without data skipping it must SCAN everything to find them.
- D is incorrect — no syntax error. Valid query.

**Lesson:** Liquid Clustering only benefits queries filtering on the CLUSTER BY columns. Other filters = full scan. Choose clustering keys based on most common query patterns. </details>

---

## Question 3

A Lakeflow Job with `max_concurrent_runs = 2` has a table update trigger. The following events occur:

- T=0: silver.orders updates → Run 1 starts
- T=1min: silver.orders updates → Run 2 starts
- T=2min: silver.orders updates → ???
- T=5min: Run 1 completes
- T=6min: silver.orders updates → ???

What happens at T=2min and T=6min?

A. T=2min: Run 3 starts. T=6min: Run 4 starts.  
B. T=2min: Run 3 SKIPPED (max reached). T=6min: Run 3 starts (slot freed).  
C. T=2min: Run 3 queued. T=6min: queued run executes.  
D. T=2min: Run 3 SKIPPED. T=6min: Run 3 starts.

<details><summary>Answer</summary>

**D**

- A is incorrect — at T=2min, both slots (max=2) are occupied by Run 1 + Run 2.
- B is incorrect — "slot freed" logic is correct but wording says "Run 3 starts" at T=6min which implies the skipped T=2min run retroactively executes. Skipped runs are LOST. T=6min is a NEW trigger → NEW run.
- C is incorrect — runs are SKIPPED not QUEUED. There is no queue.
- **D is correct** — T=2min: both slots busy → trigger SKIPPED (lost forever). T=6min: Run 1 completed at T=5min, so now only Run 2 active (1/2 slots). New trigger fires → Run 3 starts (NEW run from T=6min trigger, NOT the T=2min one).

**Critical:** Skipped = permanently lost. The T=6min run processes data from T=6min trigger, NOT the data that triggered at T=2min (unless that data is still in the source). </details>

---

## Question 4

An engineer writes a column mask:

```sql
CREATE FUNCTION mask_salary(salary DECIMAL(10,2))
RETURNS DECIMAL(10,2)
RETURN CASE
    WHEN is_account_group_member('hr') THEN salary
    WHEN is_account_group_member('managers') THEN ROUND(salary, -3)  -- round to nearest 1000
    ELSE NULL
END;
```

A user in the `managers` group (but NOT `hr`) runs:

```sql
SELECT department, AVG(salary) as avg_sal FROM employees GROUP BY department
```

What does `avg_sal` represent?

A. True average of actual salaries  
B. Average of salaries rounded to nearest 1000  
C. NULL (because some branch returns NULL)  
D. Error — cannot aggregate masked columns

<details><summary>Answer</summary>

**B**

- A is incorrect — manager sees ROUNDED values, not actual.
- **B is correct** — Manager is not in 'hr' (first WHEN fails), IS in 'managers' (second WHEN matches → salary rounded to nearest 1000). AVG is computed on the MASKED (rounded) values. Result: average of rounded salaries ≈ approximate but not exact.
- C is incorrect — only the ELSE branch returns NULL. Manager hits the second WHEN, not ELSE.
- D is incorrect — aggregation on masked columns works fine.

**Nuance:** Masking happens BEFORE aggregation from the user's perspective. The user computes AVG on what they CAN SEE (rounded values). Result is slightly different from true average. This is a DESIGNED behavior — managers get approximate insights without exact figures. </details>

---

## Question 5

An engineer has this streaming pipeline:

```python
raw = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", "/checkpoints/schema")
    .load("/Volumes/landing/events/"))

clean = raw.filter(col("event_type").isNotNull()).withColumn("processed_at", current_timestamp())

clean.writeStream \
    .format("delta") \
    .option("checkpointLocation", "/checkpoints/events_stream") \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .toTable("silver.events")
```

After running successfully, the engineer modifies the `clean` transformation to add a new column:

```python
clean = raw.filter(...).withColumn("processed_at", current_timestamp()).withColumn("source", lit("auto_loader"))
```

They rerun the job. What happens?

A. Error — cannot change schema of an existing streaming query with existing checkpoint  
B. Stream processes only NEW files since last run, adding `source` column to new rows; existing rows have `source = NULL`  
C. All previously processed files are re-read with the new schema  
D. Error — target table schema doesn't match new DataFrame schema

<details><summary>Answer</summary>

**B**

- A is incorrect — adding a new column to the transformation is generally allowed (schema evolution on the write side). Spark handles this with `mergeSchema`.
- **B is correct** — Checkpoint tracks which files were processed → only NEW files get the transformation with `source` column. Delta table evolves schema (adds `source` column via merge schema). Existing rows: `source = NULL`. New rows: `source = "auto_loader"`.
- C is incorrect — checkpoint ensures files are NEVER reprocessed. Only new files.
- D is incorrect — Delta supports schema evolution by default (adding columns is forward-compatible).

**However:** If the engineer changes a column TYPE or REMOVES a column, this COULD cause errors. Adding new columns = safe. </details>

---

## Question 6

A data engineer is choosing between Lakeflow Connect and a custom JDBC notebook for a PostgreSQL source. The requirements are:

1. Capture hard DELETEs from source (rows deleted in PostgreSQL)
2. Reflect deletes in the Delta target table
3. Handle schema changes automatically
4. Source DBA has ENABLED logical replication (WAL)

Which is TRUE?

A. Both approaches can capture deletes; choose JDBC for simplicity  
B. Lakeflow Connect with log-based CDC captures deletes natively; JDBC query-based approach CANNOT detect hard deletes  
C. Neither approach can capture hard deletes from PostgreSQL  
D. JDBC with `EXCEPT` clause can detect deletes; Lakeflow Connect cannot

<details><summary>Answer</summary>

**B**

- A is incorrect — JDBC query-based approach (e.g., `WHERE updated_at > last_sync`) CANNOT detect hard deletes (deleted row has no `updated_at` to query!).
- **B is correct** — Log-based CDC (WAL) captures ALL changes including DELETEs from the transaction log. JDBC query-based must compare full datasets (`EXCEPT`/`MINUS`) to detect deletes — expensive and complex to maintain.
- C is incorrect — log-based CDC absolutely captures deletes.
- D is incorrect — JDBC with EXCEPT technically works but is NOT simple (full table scan comparison). And Lakeflow Connect DOES capture deletes via WAL.

**Key insight:** Hard DELETEs are invisible to timestamp-based query approaches. Only WAL/binlog (log-based CDC) or full-dataset comparison can detect them. </details>

---

## Question 7

An engineer runs `DESCRIBE HISTORY gold.metrics` and sees:

|version|operation|timestamp|
|---|---|---|
|5|OPTIMIZE|2024-03-15 03:00|
|4|WRITE|2024-03-14 22:00|
|3|WRITE|2024-03-13 22:00|
|2|WRITE|2024-03-12 22:00|
|1|WRITE|2024-03-11 22:00|
|0|CREATE|2024-03-10 10:00|

The engineer then runs:

```sql
VACUUM gold.metrics RETAIN 48 HOURS;
```

Current time is 2024-03-15 10:00. After VACUUM, which `VERSION AS OF` queries will STILL work?

A. All versions (0-5)  
B. Only versions 4 and 5  
C. Only version 5  
D. Versions 3, 4, and 5

<details><summary>Answer</summary>

**D**

- A is incorrect — VACUUM removes files unreferenced by recent versions (within retention).
- B is incorrect — version 3's write was at 2024-03-13 22:00, which is within 48 hours of current time (2024-03-15 10:00). That's ~36 hours ago.
- C is incorrect — version 4 and 3 are also within 48h.
- **D is correct** — RETAIN 48 HOURS = keep files needed by versions within last 48h.
    
    - Current: 2024-03-15 10:00
    - 48h ago: 2024-03-13 10:00
    - Version 3 (2024-03-13 22:00): within 48h ✓
    - Version 2 (2024-03-12 22:00): 60h ago ✗ → files may be deleted
    - Version 1 (2024-03-11 22:00): 84h ago ✗ → files may be deleted
    - Version 0 (2024-03-10 10:00): 120h ago ✗ → files may be deleted
    
    Versions 3, 4, 5 survive. Versions 0, 1, 2 may fail.

**Nuance:** OPTIMIZE (v5) creates new files from v4's files. But v4's original files are still needed by v4's snapshot. VACUUM only removes files not referenced by ANY version within retention. </details>

---

## Question 8

A data engineer has two Auto Loader pipelines writing to the SAME target table `silver.events`:

**Pipeline A:** reads from `/landing/source_a/` (JSON files)  
**Pipeline B:** reads from `/landing/source_b/` (CSV files)

Both use separate checkpoints. Both append to `silver.events`. Under what condition does this setup FAIL?

A. Two streams cannot write to the same Delta table  
B. When Pipeline A and Pipeline B produce different schemas (column name/type conflicts)  
C. When both pipelines run simultaneously (write conflicts)  
D. This setup always works without issues

<details><summary>Answer</summary>

**B**

- A is incorrect — multiple streams CAN write to the same Delta table (Delta supports concurrent appends via optimistic concurrency control).
- **B is correct** — If Pipeline A produces `{id: STRING, amount: INT}` and Pipeline B produces `{id: INT, amount: STRING}`, they conflict. Schema enforcement will reject the second writer whose schema doesn't match. Even with mergeSchema, type conflicts (INT vs STRING for same column) cause errors.
- C is incorrect — concurrent writes are fine. Delta handles this via transaction log (optimistic concurrency). Append-only = no conflicts.
- D is incorrect — can fail if schemas are incompatible.

**Best practice:** When multiple sources write to same table, ensure a common schema contract (or use separate bronze tables and merge in silver). </details>

---

## Question 9

A job DAG:

```
extract ──→ transform ──→ validate ──→ [IF condition] ──→ publish
                                            │
                                       (false)
                                            ▼
                                        alert_team
```

The `validate` task sets: `dbutils.jobs.taskValues.set("quality_score", 0.92)`

The condition task evaluates: `{{tasks.validate.values.quality_score}} >= 0.95`

Since 0.92 < 0.95, condition = FALSE. What are the final statuses?

A. extract=Succeeded, transform=Succeeded, validate=Succeeded, condition=Succeeded, publish=Skipped, alert_team=Succeeded  
B. extract=Succeeded, transform=Succeeded, validate=Succeeded, condition=Failed, publish=Skipped, alert_team=Skipped  
C. extract=Succeeded, transform=Succeeded, validate=Failed, condition=Skipped, publish=Skipped, alert_team=Skipped  
D. extract=Succeeded, transform=Succeeded, validate=Succeeded, condition=Succeeded, publish=Skipped, alert_team=Running

<details><summary>Answer</summary>

**A**

- **A is correct** — Condition task SUCCEEDS regardless of which branch it takes. It successfully evaluated the condition (its job is to decide, not to pass). FALSE branch → `alert_team` runs. TRUE branch (`publish`) is SKIPPED because condition chose the other path.
- B is incorrect — Condition task doesn't FAIL when result is false. Evaluating successfully = Succeeded.
- C is incorrect — `validate` SUCCEEDED (it set the value correctly). Low quality score ≠ task failure.
- D is incorrect — alert_team would be Succeeded (not Running) after completion.

**Critical insight:** Condition task SUCCESS means "it evaluated without error." The branch choice (true/false) doesn't determine condition task's own status. Only if evaluation ITSELF errors → condition = Failed. </details>

---

## Question 10

An engineer creates a table with CHECK constraint:

```sql
CREATE TABLE silver.orders (
    order_id INT NOT NULL,
    amount DECIMAL(10,2),
    CONSTRAINT positive_amount CHECK (amount > 0)
);
```

Then inserts data:

```sql
INSERT INTO silver.orders VALUES (1, 100.00);   -- Statement A
INSERT INTO silver.orders VALUES (2, -50.00);   -- Statement B
INSERT INTO silver.orders VALUES (3, NULL);     -- Statement C
```

Which statements succeed?

A. Only Statement A  
B. Statements A and C  
C. Statements A, B, and C (constraints not enforced)  
D. Only Statement A and B

<details><summary>Answer</summary>

**B**

- A is incorrect — Statement C also succeeds (see below).
- **B is correct** —
    - A: amount=100 > 0 ✓ → succeeds
    - B: amount=-50 NOT > 0 → **FAILS** (CHECK constraint violated)
    - C: amount=NULL → CHECK constraint evaluates NULL > 0 = NULL (unknown) → **constraint passes** (SQL standard: CHECK only rejects when condition is definitively FALSE, not when NULL/unknown)
- C is incorrect — B definitely fails.
- D is incorrect — B fails, C succeeds.

**SQL standard trap:** CHECK constraints follow three-valued logic. `NULL > 0` = UNKNOWN ≠ FALSE. CHECK only blocks when result is explicitly FALSE. NULL passes! This is why you need BOTH `CHECK (amount > 0)` AND `NOT NULL` if you want to prevent NULL amounts. </details>

---

## Question 11

An engineer needs to identify all notebooks, jobs, and dashboards that READ from `prod.gold.revenue`. Which approach gives the most complete picture?

A. Search the workspace for the table name string  
B. Use Unity Catalog lineage to find all downstream consumers  
C. Query `system.access.audit` logs for SELECT statements  
D. Check INFORMATION_SCHEMA.TABLE_PRIVILEGES

<details><summary>Answer</summary>

**B**

- A is incorrect — text search finds string matches but misses dynamic references (e.g., table name in variable), and includes false positives (comments, documentation).
- **B is correct** — UC lineage automatically tracks actual data flow: which notebooks/jobs/queries/dashboards read from a table. Captures runtime dependencies, not just text references.
- C is incorrect — audit logs show WHO accessed, but harder to map to specific assets (notebook IDs, dashboard names). Less structured for this purpose.
- D is incorrect — TABLE_PRIVILEGES shows WHO has permission, not who actually USES the table. </details>

---

## Question 12

A PySpark transformation:

```python
from pyspark.sql.functions import col, when, coalesce

df = spark.table("bronze.users")
# Schema: user_id STRING, email STRING, phone STRING, backup_email STRING

result = df.withColumn("contact",
    coalesce(col("email"), col("phone"), col("backup_email"))
)
```

For a row where: `email=NULL`, `phone=""` (empty string), `backup_email="backup@test.com"`

What is the value of `contact`?

A. `NULL`  
B. `""` (empty string)  
C. `"backup@test.com"`  
D. Error — coalesce cannot mix types

<details><summary>Answer</summary>

**B**

- A is incorrect — coalesce finds a non-null value (empty string is NOT null).
- **B is correct** — `coalesce()` returns the FIRST NON-NULL value. `email` = NULL (skip), `phone` = `""` (empty string ≠ NULL! It's a valid value!) → returns `""`.
- C is incorrect — coalesce stops at `phone` because `""` is not NULL.
- D is incorrect — all columns are STRING type. No type issue.

**Classic trap:** Empty string `""` ≠ NULL. `coalesce` only skips NULLs, not empty strings. To treat empty as null: `coalesce(NULLIF(email, ''), NULLIF(phone, ''), backup_email)`. </details>

---

## Question 13

An engineer's Automation Bundle deploys a job to production. The job uses:

```yaml
tasks:
  - task_key: etl_task
    notebook_task:
      notebook_path: ./src/etl_pipeline.py
      base_parameters:
        target_catalog: ${var.catalog}
```

After deployment, the engineer updates `etl_pipeline.py` locally and pushes to Git. Does the production job automatically use the new code?

A. Yes — the job references the workspace file which is auto-synced from Git  
B. No — must run `databricks bundle deploy --target prod` again to sync the updated file  
C. Yes — if the workspace has Git auto-sync enabled  
D. No — must manually upload the file via UI

<details><summary>Answer</summary>

**B**

- A is incorrect — bundle deploy uploads a COPY of the file to workspace. It's NOT a live Git link.
- **B is correct** — `bundle deploy` syncs files at deploy time. After deploy, the workspace file is a SNAPSHOT. Code changes in Git don't auto-propagate. Must re-deploy to update production code.
- C is incorrect — Databricks Repos auto-sync is a different mechanism from bundle deployments. Bundle deploys to a managed path, not a Repos folder.
- D is incorrect — manual upload works but defeats CI/CD purpose. Should use `bundle deploy`.

**CI/CD flow:** Code change → commit → push → CI/CD pipeline triggers → `bundle deploy --target prod` → production file updated. NO shortcuts. </details>

---

## Question 14

A table uses row-level security:

```sql
CREATE FUNCTION dept_filter(dept STRING) RETURNS BOOLEAN
RETURN is_account_group_member('all-access') OR 
       (current_user() = 'admin@co.com') OR
       (dept = 'Engineering' AND is_account_group_member('eng-team'));
```

User `alice@co.com` is in BOTH `eng-team` AND `all-access` groups. She runs:

```sql
SELECT DISTINCT department FROM employees;
```

What does she see?

A. Only 'Engineering' department  
B. All departments  
C. Error — cannot be in multiple matching groups  
D. Departments that both conditions match

<details><summary>Answer</summary>

**B**

- A is incorrect — she matches a broader condition than just Engineering.
- **B is correct** — Filter uses OR logic. `is_account_group_member('all-access')` = TRUE (Alice is in this group) → entire condition = TRUE for ALL rows regardless of department. She sees everything.
- C is incorrect — multiple group membership is fine. OR logic means ANY match = TRUE.
- D is incorrect — OR (not AND). First condition alone grants all access.

**Key:** Row filters with OR chains — if ANY condition is TRUE, row is visible. `all-access` group essentially bypasses all other conditions. </details>

---

## Question 15

An engineer has a production pipeline that reads from `bronze.raw_events` (10 billion rows). The query:

```sql
SELECT customer_id, event_type, COUNT(*) 
FROM bronze.raw_events 
WHERE event_date BETWEEN '2024-01-01' AND '2024-03-31'
GROUP BY customer_id, event_type
```

The table uses `CLUSTER BY (event_date, customer_id)`. Spark UI shows:

- Input size: 50GB (data skipping worked — only Q1 data read)
- Shuffle partitions: 200 (default)
- Post-shuffle partition size: ~250MB each
- No spill, no skew
- Total time: 8 minutes

Which single change would MOST improve performance?

A. Increase shuffle.partitions to 500  
B. Change to `CLUSTER BY (event_type, customer_id)`  
C. Enable AQE (already enabled by default)  
D. The query is already well-optimized; 8 minutes for 50GB aggregation is reasonable

<details><summary>Answer</summary>

**D**

- A is incorrect — 250MB/partition is slightly above ideal (100-200MB) but NOT causing spill. Increasing to 500 → 100MB each = marginal improvement, not "most" improvement.
- B is incorrect — changing clustering key would BREAK the data skipping that currently eliminates most data (event_date filter). Current clustering is OPTIMAL for this query pattern.
- C is incorrect — AQE is already ON by default in Databricks. No change.
- **D is correct** — No skew, no spill, data skipping working (only 50GB from 10B row table = excellent skipping). 250MB partitions are acceptable. 8 minutes for 50GB groupBy with 200M+ qualifying rows is reasonable. Over-optimizing here = diminishing returns.

**Exam wisdom:** Not every "slow query" needs fixing. If metrics show healthy execution (no pathology), the answer may be "it's fine." Don't change what works. </details>

---

## Question 16

A data engineer deploys a bundle with:

```yaml
targets:
  prod:
    workspace:
      host: https://prod.azuredatabricks.net
    run_as:
      service_principal_name: "etl-prod-sp"
```

The service principal `etl-prod-sp` has:

- `USE CATALOG` on `prod`
- `USE SCHEMA` on `prod.gold`
- `SELECT` on `prod.silver.*` (all silver tables)
- `MODIFY` on `prod.gold.*` (all gold tables)

The job's notebook runs: `spark.table("prod.silver.orders").write.saveAsTable("prod.gold.daily_summary")`

Then later in the same notebook: `display(spark.table("prod.gold.daily_summary"))`

Does the second command succeed?

A. Yes — the SP has MODIFY on gold, which includes read access  
B. No — SP has MODIFY but not SELECT on gold tables  
C. Yes — table owner (creator) always has full access  
D. No — must GRANT SELECT separately after table creation

<details><summary>Answer</summary>

**C**

- A is incorrect — MODIFY grants write (INSERT/UPDATE/DELETE/MERGE) but NOT read (SELECT). They are separate privileges in UC.
- B is incorrect — technically correct reasoning but wrong conclusion because of ownership.
- **C is correct** — The SP CREATED the table (via `saveAsTable`). Creator = OWNER. Owner has ALL privileges on their objects (SELECT, MODIFY, DROP, etc.) regardless of explicit GRANTs.
- D is incorrect — not needed because ownership grants implicit full access.

**Subtle point:** If the table ALREADY EXISTED (created by someone else) and SP only had MODIFY → reading would FAIL. But since SP created it fresh → SP is OWNER → full access. </details>

---

## Question 17

Two engineers are working on the same table concurrently:

**Engineer A** (at 10:00): Starts a long-running UPDATE:

```sql
UPDATE gold.metrics SET amount = amount * 1.1 WHERE region = 'US'
```

**Engineer B** (at 10:01, while A is still running): Runs:

```sql
SELECT AVG(amount) FROM gold.metrics WHERE region = 'US'
```

What does Engineer B see?

A. Blocks until Engineer A's UPDATE completes, then shows updated values  
B. Sees the ORIGINAL values (before A's update) due to snapshot isolation  
C. Error — cannot read table being modified  
D. Sees partially updated values (some rows updated, some not)

<details><summary>Answer</summary>

**B**

- A is incorrect — Delta Lake uses OPTIMISTIC concurrency, NOT locking. Reads never block.
- **B is correct** — Delta Lake snapshot isolation: each reader sees a consistent SNAPSHOT of the table as of the transaction start. Engineer B's query uses the table version BEFORE A's uncommitted update. B sees all original values.
- C is incorrect — readers and writers can operate concurrently without errors.
- D is incorrect — snapshot isolation PREVENTS dirty reads. Never see partial/uncommitted changes.

**Delta ACID in action:** Readers NEVER see uncommitted writes. Only after A's UPDATE commits (new version created) will subsequent queries see updated values. </details>

---

## Question 18

An engineer uses `COPY INTO` with this pattern:

```sql
-- Runs daily via scheduled job
COPY INTO bronze.events
FROM '/Volumes/landing/events/'
FILEFORMAT = JSON
FORMAT_OPTIONS ('multiLine' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');
```

After 6 months, the engineer notices performance degrading (each run takes longer). The source directory now has 180 daily subdirectories with ~100 files each (18,000 total files). What is the MOST LIKELY cause?

A. `mergeSchema` causes full table rewrite each run  
B. COPY INTO must re-list ALL 18,000 files each run to check which are already loaded (directory listing overhead)  
C. `multiLine = true` makes each file read single-threaded  
D. The Delta table has too many small files (needs OPTIMIZE)

<details><summary>Answer</summary>

**B**

- A is incorrect — `mergeSchema` only affects schema, doesn't cause data rewrite.
- **B is correct** — COPY INTO tracks loaded files in the Delta transaction log. But each run must LIST the entire source directory to compare against loaded files. As directory grows (18,000 files), the listing operation itself becomes slow. This is the known scalability limitation of COPY INTO.
- C is incorrect — `multiLine` is per-file overhead, constant per file. Doesn't explain degradation over time.
- D is incorrect — target table small files could slow READS, but COPY INTO performance issue is on the SOURCE scanning side.

**This is exactly why Auto Loader > COPY INTO for growing directories.** Auto Loader with file notification mode doesn't need to re-list. COPY INTO always re-lists. </details>

---

## Question 19

An engineer configures a cluster with an init script that installs `pandas==2.0.3`. A notebook on this cluster runs:

```python
%pip install pandas==2.1.0
```

What version of pandas is available in this notebook session?

A. 2.0.3 (init script takes precedence)  
B. 2.1.0 (`%pip install` overrides for this session)  
C. Error — conflicting versions  
D. 2.0.3 until kernel restart, then 2.1.0

<details><summary>Answer</summary>

**B**

- A is incorrect — `%pip install` overrides at the notebook session level.
- **B is correct** — `%pip install` is session-scoped. It overrides cluster-level libraries for THIS notebook only. After `%pip install pandas==2.1.0`, this session uses 2.1.0. Other notebooks on the same cluster still see 2.0.3.
- C is incorrect — no error. `%pip` cleanly overrides.
- D is incorrect — `%pip install` takes effect immediately in the current session (may require `dbutils.library.restartPython()` in some cases, but version resolves to 2.1.0).

**Scope hierarchy:** `%pip install` (session) > cluster library (cluster-wide) > Databricks Runtime built-in </details>

---

## Question 20

A production table has:

```sql
ALTER TABLE gold.customers SET TAGS ('pii_level' = 'high');
ALTER TABLE gold.customers ALTER COLUMN ssn SET TAGS ('pii' = 'true');
ALTER TABLE gold.customers ALTER COLUMN email SET TAGS ('pii' = 'true');
ALTER TABLE gold.customers ALTER COLUMN name SET TAGS ('pii' = 'false');
```

An auditor runs:

```sql
SELECT column_name, tag_value 
FROM system.information_schema.column_tags 
WHERE catalog_name = 'gold_catalog' 
  AND table_name = 'customers' 
  AND tag_name = 'pii' 
  AND tag_value = 'true';
```

Which columns appear in the result?

A. ssn, email, name  
B. ssn, email  
C. ssn, email, name (because table-level tag propagates)  
D. All columns (table-level tag applies to all)

<details><summary>Answer</summary>

**B**

- A is incorrect — `name` has tag `pii = 'false'`, not 'true'. Filter excludes it.
- **B is correct** — Query filters `tag_value = 'true'`. Only `ssn` and `email` have `pii = 'true'`. `name` has `pii = 'false'` → excluded by WHERE clause.
- C is incorrect — table-level tags (`pii_level = 'high'`) are SEPARATE from column-level tags. They don't propagate to columns. Also, table-level tag is `pii_level`, not `pii` (different key!).
- D is incorrect — table-level tag ≠ column-level tag. They're stored in different information_schema views.

**Important distinction:** `system.information_schema.column_tags` shows COLUMN-level tags only. Table-level tags are in a different view. Tags don't cascade/inherit. </details>

---

## Question 21

A data engineer is comparing `trigger(once=True)` vs `trigger(availableNow=True)` for a backfill of 500,000 files (total 2TB).

The cluster has 8 workers with 16GB executor memory each. Which statement is TRUE?

A. Both produce identical results with identical performance  
B. `once=True` attempts to process ALL 500K files in a SINGLE micro-batch (risk of OOM); `availableNow=True` splits into multiple optimal batches  
C. `availableNow=True` is slower because it adds overhead per micro-batch  
D. `once=True` is preferred for backfill scenarios

<details><summary>Answer</summary>

**B**

- A is incorrect — performance characteristics differ significantly on large backfills.
- **B is correct** — `once=True`: tries to process everything in ONE micro-batch. Planning 500K files in single batch → potential driver OOM (file list metadata) or executor OOM (processing 2TB at once). `availableNow=True`: automatically splits into multiple right-sized micro-batches → processes incrementally → completes and stops. Much safer for large backfills.
- C is incorrect — per-batch overhead is negligible compared to the safety benefit. Overall faster because no OOM/retry.
- D is incorrect — `once=True` is DEPRECATED and riskier. `availableNow=True` is the modern replacement.

**Rule:** `availableNow=True` > `once=True` for ALL scenarios. `once` is deprecated. </details>

---

## Question 22

An engineer creates a view:

```sql
CREATE VIEW gold.revenue_summary AS
SELECT region, SUM(amount) as total, COUNT(*) as orders
FROM silver.orders
GROUP BY region;
```

Then grants:

```sql
GRANT SELECT ON VIEW gold.revenue_summary TO 'analyst@co.com';
```

The analyst does NOT have `SELECT` on `silver.orders`. Can they query the view?

A. Yes — views provide abstraction; the analyst queries the view, not the underlying table  
B. No — the analyst needs SELECT on all underlying tables referenced by the view  
C. Yes — if the view OWNER has SELECT on silver.orders (view executes with definer's permissions)  
D. Error — cannot grant SELECT on a view without underlying table access

<details><summary>Answer</summary>

**C**

- A is incorrect — not automatically. Depends on execution model.
- B is incorrect — this is the "invoker's rights" model. Databricks UC views use **definer's rights** by default.
- **C is correct** — In Unity Catalog, views execute with the **DEFINER's** permissions (the user who created the view). If the view creator has SELECT on `silver.orders`, then anyone with SELECT on the VIEW can query it — regardless of their own access to underlying tables. This is a key security pattern (views as access abstraction).
- D is incorrect — granting on view is perfectly valid.

**Security pattern:** Views as controlled access layer. Users get SELECT on view only → can see aggregated results without accessing raw data. This is INTENTIONAL design in UC. </details>

---

## Question 23

An engineer runs:

```python
df = spark.table("silver.orders")
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.orders_clean")
```

The original `gold.orders_clean` had Liquid Clustering `CLUSTER BY (order_date)` and a CHECK constraint `amount > 0`.

After the overwrite with `overwriteSchema = true`, what is preserved?

A. Both Liquid Clustering config and CHECK constraint are preserved  
B. Data is replaced but table properties (clustering, constraints) are preserved  
C. Everything is replaced — clustering config and constraints are LOST  
D. Constraints preserved, clustering lost

<details><summary>Answer</summary>

**C**

- A is incorrect — `overwriteSchema = true` with `mode("overwrite")` replaces the table definition.
- B is incorrect — table properties may be lost depending on the overwrite method.
- **C is correct** — `saveAsTable` with `mode("overwrite")` + `overwriteSchema = "true"` effectively RECREATES the table. Table properties like clustering configuration and constraints from the ORIGINAL table are NOT automatically carried over from the DataFrame write. Must re-apply after overwrite.
- D is incorrect — neither preserved.

**Safe alternative:** Use `INSERT OVERWRITE` (preserves table definition) instead of `saveAsTable` with overwrite mode when you want to keep table metadata.

```sql
INSERT OVERWRITE gold.orders_clean SELECT * FROM silver.orders;  -- keeps clustering + constraints
```

</details>

---

## Question 24

A Lakeflow Job uses a **file arrival trigger** on `/Volumes/landing/data/`. The trigger has:

- `min_time_between_triggers = 3600` (1 hour)
- `wait_after_last_change = 60`

A run completes at 10:00am. New files arrive at:

- 10:05am — file_1.csv
- 10:06am — file_2.csv (last file)
- No more files after 10:06am

When does the NEXT job run start?

A. 10:08am (last file + 120s wait)  
B. 11:00am (previous run completion + min_time_between = 1 hour)  
C. 11:05am (first file arrival + min_time_between)  
D. 10:07am (last file + 60s wait)

<details><summary>Answer</summary>

**B**

- A is incorrect — wait_after_last_change is met (10:06 + 60s = 10:07) BUT min_time_between_triggers is NOT met.
- **B is correct** — Two conditions must BOTH be satisfied: (1) `wait_after_last_change` met: 10:06 + 60s = 10:07 ✓ (quiet period achieved). (2) `min_time_between_triggers` met: last run ended 10:00, so next earliest = 10:00 + 3600s = 11:00. Since 10:07 less than 11:00, must wait until 11:00.
- C is incorrect — min_time counts from previous RUN COMPLETION, not file arrival.
- D is incorrect — satisfies wait_after_last_change but violates min_time_between.

**Both conditions are AND:** trigger fires when `wait_after_last_change` is met AND `min_time_between_triggers` has elapsed since last run. </details>

---

## Question 25

An engineer creates tables in both development and production catalogs using the same Automation Bundle:

```yaml
variables:
  catalog: { default: dev }
targets:
  dev:
    workspace: { host: https://dev.azuredatabricks.net }
  prod:
    workspace: { host: https://prod.azuredatabricks.net }
    variables: { catalog: prod }
```

Notebook code:

```python
catalog = dbutils.widgets.get("target_catalog")
spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.gold.summary AS SELECT ...")
```

The dev table `dev.gold.summary` is MANAGED. Is `prod.gold.summary` also guaranteed to be managed?

A. Yes — same code produces same table type regardless of catalog  
B. It depends on the STORAGE LOCATION configured for the `prod` catalog's managed storage  
C. No — prod tables are always external for safety  
D. It depends on whether `LOCATION` is specified in the CREATE statement

<details><summary>Answer</summary>

**D**

- A is incorrect — table type depends on presence/absence of LOCATION clause AND catalog storage config.
- B is incorrect — partially relevant but not the direct determinant.
- C is incorrect — no such rule.
- **D is correct** — `CREATE TABLE ... AS SELECT` WITHOUT `LOCATION` clause = MANAGED table (data stored in catalog's managed storage). WITH `LOCATION` clause = EXTERNAL table. Since the code doesn't specify LOCATION, both dev and prod will be MANAGED — assuming both catalogs have managed storage configured. But the DIRECT determinant is the LOCATION clause in the CREATE statement.

**Nuance:** If `prod` catalog has NO managed storage root configured, `CREATE TABLE` without LOCATION would error. But if configured (normal for production), both tables are managed. </details>

---

## Question 26

A data engineer has a Structured Streaming pipeline:

```python
df = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/checkpoints/schema")
    .option("rescuedDataColumn", "_rescued")
    .load("/Volumes/landing/orders/"))

df.writeStream \
    .option("checkpointLocation", "/checkpoints/orders") \
    .trigger(availableNow=True) \
    .toTable("bronze.orders")
```

File `batch_001.json` arrives with: `{"order_id": 1, "amount": "not_a_number", "customer": "John"}`

The INFERRED schema has `amount` as DOUBLE (from previous files). What happens to this record?

A. Record rejected entirely — pipeline fails  
B. Record written: `order_id=1`, `amount=NULL`, `customer="John"`, `_rescued=NULL`  
C. Record written: `order_id=1`, `amount=NULL`, `customer="John"`, `_rescued='{"amount":"not_a_number"}'`  
D. Record written: `order_id=1`, `amount="not_a_number"`, `customer="John"` (type coerced)

<details><summary>Answer</summary>

**C**

- A is incorrect — `rescuedDataColumn` prevents failures. Data that doesn't fit goes to rescue column.
- B is incorrect — `_rescued` is NOT null. It captures the problematic value.
- **C is correct** — `amount = "not_a_number"` cannot cast to DOUBLE → value goes to `_rescued` column as JSON. The main `amount` column gets NULL. Other valid fields (`order_id`, `customer`) populate normally.
- D is incorrect — schema enforcement doesn't allow STRING in a DOUBLE column.

**`rescuedDataColumn` captures THREE things:**

1. Columns not in schema (extra fields)
2. Type mismatches (like this case: STRING value in DOUBLE column)
3. Malformed records (invalid JSON)

The rescued value is stored as JSON string so you can inspect and fix later. </details>

---

## Question 27

An engineer runs `OPTIMIZE` on a table, then immediately queries version N-1 (before optimize):

```sql
SELECT * FROM gold.metrics VERSION AS OF 4;  -- version before OPTIMIZE
```

Does this work?

A. No — OPTIMIZE rewrites files, making old versions inaccessible  
B. Yes — OPTIMIZE creates new files but old files still exist (not yet VACUUMed)  
C. No — VERSION AS OF only works with time travel, not version numbers  
D. Yes — but only if OPTIMIZE ran less than 7 days ago

<details><summary>Answer</summary>

**B**

- A is incorrect — OPTIMIZE doesn't DELETE old files. It creates new compacted files, but old files remain on storage.
- **B is correct** — OPTIMIZE creates NEW (larger, better-organized) files. Old small files still physically exist until VACUUM removes them. `VERSION AS OF 4` references the old files → they're still there → query succeeds.
- C is incorrect — `VERSION AS OF` with integer version number is valid syntax.
- D is incorrect — timing doesn't matter for OPTIMIZE alone. Only VACUUM with retention window affects file deletion.

**Lifecycle:** OPTIMIZE (creates new files) → old files orphaned but present → VACUUM (deletes orphaned old files) → old versions become inaccessible. </details>

---

## Question 28

Two engineers simultaneously run MERGE operations on the same table:

**Engineer A:**

```sql
MERGE INTO gold.customers USING updates_a ON customers.id = updates_a.id
WHEN MATCHED THEN UPDATE SET email = updates_a.email
```

**Engineer B:**

```sql
MERGE INTO gold.customers USING updates_b ON customers.id = updates_b.id  
WHEN MATCHED THEN UPDATE SET phone = updates_b.phone
```

Both MERGE statements target DIFFERENT columns but potentially the SAME rows (same customer IDs). What happens?

A. Both succeed — Delta handles column-level concurrency  
B. One succeeds, one gets `ConcurrentModificationException` and must retry  
C. Both fail — cannot modify same table concurrently  
D. Both succeed if they modify different rows; one fails if they modify same rows

<details><summary>Answer</summary>

**B**

- A is incorrect — Delta doesn't do column-level conflict resolution. Conflict is at FILE level.
- **B is correct** — Delta uses optimistic concurrency control at the FILE level. Both MERGEs read the same initial version. First to commit wins (new version created). Second tries to commit → detects conflict (files it read were modified by first commit) → `ConcurrentModificationException`. Must retry (which re-reads new version and succeeds).
- C is incorrect — first one succeeds.
- D is incorrect — even different rows can conflict if they're in the SAME file (Delta tracks at file granularity, not row granularity).

**Delta concurrency model:** Optimistic concurrency at FILE level. If two writes touch files that overlap → conflict. Retry usually succeeds because the second writer re-reads updated state. </details>

---

## Question 29

A Lakeflow Job has these retry settings on a task:

```yaml
tasks:
  - task_key: api_call
    max_retries: 3
    min_retry_interval_millis: 30000
    retry_on_timeout: true
    timeout_seconds: 120
```

The task calls an external API. Execution timeline:

- Attempt 1: starts, API hangs, timeout at 120s
- Attempt 2: starts after 30s wait, API returns 500 error at 45s
- Attempt 3: starts after 30s wait, API returns 500 error at 10s
- Attempt 4: starts after 30s wait, API returns 200 OK at 5s

What is the task's final status?

A. Succeeded (attempt 4 works)  
B. Failed (max_retries=3 means only 3 RETRIES = 4 total attempts max, attempt 4 is the last retry, succeeds)  
C. Failed (max_retries=3 means only 3 total attempts, attempt 4 never happens)  
D. Succeeded but marked with warning

<details><summary>Answer</summary>

**A**

- **A is correct** — `max_retries = 3` means UP TO 3 RETRY attempts AFTER the initial attempt. Total attempts = 1 (original) + 3 (retries) = 4 maximum. Attempt 4 succeeds → task = Succeeded.
- B is incorrect — conclusion "succeeds" is correct, status reasoning slightly off but result same as A.
- C is incorrect — max_retries=3 ≠ 3 total attempts. It means 3 RETRIES (= 4 total).
- D is incorrect — no "warning" status. Either Succeeded or Failed.

**Breakdown:**

- Attempt 1 (original): timeout → retry
- Attempt 2 (retry 1/3): error → retry
- Attempt 3 (retry 2/3): error → retry
- Attempt 4 (retry 3/3): success → **Succeeded**

If attempt 4 also failed → task = **Failed** (all retries exhausted). </details>

---

## Question 30

An engineer writes:

```sql
CREATE TABLE silver.deduped AS
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) as rn
    FROM bronze.orders
)
WHERE rn = 1;
```

A colleague rewrites using:

```sql
CREATE TABLE silver.deduped AS
SELECT * FROM bronze.orders
QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1;
```

Which is TRUE?

A. Both produce identical results; QUALIFY is just syntactic sugar  
B. The QUALIFY version is more efficient because it avoids a subquery  
C. QUALIFY doesn't exist in Databricks SQL  
D. Both produce identical results, but QUALIFY also eliminates the `rn` column from output automatically

<details><summary>Answer</summary>

**D**

- A is incorrect — results are same, but there's a practical difference in output schema.
- B is incorrect — performance is essentially identical (optimizer converts both to same plan).
- C is incorrect — QUALIFY is supported in Databricks SQL (added in recent runtimes).
- **D is correct** — Both keep the same rows. But the subquery version includes `rn` in output (unless you explicitly exclude it with column list or `DROP`). QUALIFY filters WITHOUT adding any column to the output → cleaner schema, no need to DROP `rn`.

**QUALIFY advantage:** Cleaner syntax + no extra column in output. Same performance.

```sql
-- With subquery: rn column exists, must drop or select specific cols
-- With QUALIFY: no rn column ever appears. Clean output.
```

</details>

---

## Question 31

An engineer configures Lakeflow Connect for MySQL with **incremental CDC** using binlog. After initial sync, the following events happen on MySQL source:

1. INSERT row (id=100)
2. UPDATE row (id=100) → change email
3. DELETE row (id=100)
4. INSERT new row (id=101)

In the Delta target table, what is the FINAL state?

A. Row id=100 exists with updated email; Row id=101 exists  
B. Row id=100 does NOT exist (deleted); Row id=101 exists  
C. Both rows exist; deletes are not replicated  
D. Row id=100 exists with original email (only INSERT replicated); Row id=101 exists

<details><summary>Answer</summary>

**B**

- A is incorrect — the DELETE at step 3 is captured by binlog CDC.
- **B is correct** — Log-based CDC (binlog) captures ALL operations: INSERT, UPDATE, DELETE. Lakeflow Connect applies them in order to the Delta target. After all 4 events: id=100 was inserted, updated, then DELETED (gone). id=101 was inserted (exists).
- C is incorrect — log-based CDC DOES replicate deletes. (Query-based CDC might miss deletes, but log-based captures them.)
- D is incorrect — log-based captures all operations, not just inserts.

**This is the key advantage of log-based CDC over query-based.** Query-based (timestamp column) misses DELETEs. Binlog/WAL captures everything. </details>

---

## Question 32

A table has Liquid Clustering `CLUSTER BY (customer_id)`. The engineer runs:

```sql
OPTIMIZE silver.transactions;
```

Then checks file statistics:

```sql
DESCRIBE DETAIL silver.transactions;
-- numFiles: 50 (down from 5000 small files)
```

Later, another team member runs:

```sql
ALTER TABLE silver.transactions CLUSTER BY (transaction_date);
OPTIMIZE silver.transactions;
```

After the second OPTIMIZE, are ALL 50 files re-organized by `transaction_date`?

A. Yes — OPTIMIZE with new clustering key re-clusters all data  
B. No — OPTIMIZE only clusters NEW/recently-written data; existing well-clustered files are skipped  
C. No — OPTIMIZE after ALTER CLUSTER BY re-clusters incrementally (may take multiple OPTIMIZE runs to fully reorganize)  
D. Error — cannot change clustering key after OPTIMIZE

<details><summary>Answer</summary>

**C**

- A is incorrect — OPTIMIZE doesn't guaranteed full rewrite of all files in one run.
- B is incorrect — it DOES re-cluster existing files, but incrementally (not all at once necessarily).
- **C is correct** — After changing clustering key, OPTIMIZE selects files that would benefit from re-clustering. It may not reorganize ALL files in a single run (especially if files are large/many). Multiple OPTIMIZE runs progressively improve clustering. This is the "incremental" nature of Liquid Clustering.
- D is incorrect — changing cluster key after OPTIMIZE is perfectly valid.

**Liquid Clustering is INCREMENTAL by design:** Doesn't require a massive one-time rewrite. Each OPTIMIZE run improves layout progressively. This is why it's better than partitioning (which requires full rewrite to change). </details>

---

## Question 33

An engineer tests a column mask:

```sql
CREATE FUNCTION mask_card(card_num STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('finance') THEN card_num
    ELSE CONCAT('****-****-****-', RIGHT(card_num, 4))
END;

ALTER TABLE gold.payments ALTER COLUMN card_number SET MASK mask_card;
```

A user NOT in 'finance' runs:

```sql
SELECT * FROM gold.payments WHERE card_number = '4111-1111-1111-1234';
```

How many rows are returned?

A. All rows where card_number = '4111-1111-1111-1234'  
B. Zero rows — the WHERE clause compares against the MASKED value, and '4111-1111-1111-1234' ≠ '****-****-****-1234'  
C. Error — cannot filter on masked columns  
D. Depends on the query optimizer

<details><summary>Answer</summary>

**B**

- A is incorrect — the user can't "see through" the mask, even in WHERE clause.
- **B is correct** — Column mask applies to ALL access including WHERE predicates. From the user's perspective, the column contains values like `****-****-****-1234`. Their WHERE clause compares `'****-****-****-1234' = '4111-1111-1111-1234'` → never matches → 0 rows.
- C is incorrect — no error. Query runs fine, just returns empty result.
- D is incorrect — behavior is deterministic, not optimizer-dependent.

**Critical implication:** Masked columns are effectively un-filterable on exact original values by non-privileged users. They CAN filter on the masked form: `WHERE card_number = '****-****-****-1234'` would work. This is by design — prevents brute-force value discovery. </details>

---

## Question 34

A complex job has this structure:

```
[extract_A] ──┐
              ├──→ [join_AB] ──→ [gold_write] ──→ [dashboard_refresh]
[extract_B] ──┘
```

All tasks use a shared job cluster. `gold_write` fails. The engineer clicks "Repair Run."

During the repair, which cluster is used?

A. A brand new cluster is provisioned  
B. The same shared job cluster from the original run is restarted  
C. The repair creates a new job cluster with the same configuration  
D. Repair reuses the cluster if it's still running; otherwise provisions a new one with same config

<details><summary>Answer</summary>

**C**

- A is incorrect — not "brand new" with different config. Same config.
- B is incorrect — original cluster was terminated when the original run ended/failed.
- **C is correct** — Repair run provisions a NEW cluster instance with the same cluster configuration as the original run. The original cluster was ephemeral (job cluster = terminates when job ends). Repair creates fresh compute with identical config.
- D is incorrect — job clusters terminate after run completion/failure. Never "still running" after failure.

**Job cluster lifecycle:** Starts when job begins → terminates when job completes/fails. Repair = new run = new cluster instance (same spec). Shared cluster between tasks = alive during ONE run only. </details>

---

## Question 35

An engineer has:

```python
from pyspark.sql.functions import col, broadcast

# Table A: 2TB (fact table)
# Table B: 500MB (dimension, fits in executor memory but NOT in driver memory default)

result = spark.table("fact_orders").join(
    broadcast(spark.table("dim_products")),
    "product_id"
)
```

What happens?

A. BroadcastHashJoin succeeds — table B sent to all executors efficiently  
B. Driver OOM — broadcast collects 500MB table to driver first, exceeding default driver memory  
C. Executor OOM — 500MB table doesn't fit in single executor memory  
D. Spark ignores broadcast hint because table exceeds autoBroadcastJoinThreshold

<details><summary>Answer</summary>

**B**

- A is incorrect — 500MB may be too large for default driver memory (typically 1-4GB with other overhead).
- **B is correct** — `broadcast()` hint works in 2 steps: (1) collect the table to the DRIVER, (2) driver broadcasts to all executors. Step 1 pulls 500MB to driver. If default driver memory is 2GB with ~1GB already used by Spark overhead, 500MB may push it over → Driver OOM.
- C is incorrect — executors receive a READ-ONLY copy. 500MB fits in executor memory (16GB typical).
- D is incorrect — explicit `broadcast()` hint OVERRIDES autoBroadcastJoinThreshold. Spark won't ignore it.

**Broadcast gotcha:** People think "500MB is small" but the driver must serialize the ENTIRE table → occupies driver heap. Default driver memory = 1-4GB. With Spark overhead, ~500MB+ broadcast can be dangerous. Fix: increase driver memory OR don't broadcast tables > ~200MB. </details>

---

## Question 36

An engineer uses COPY INTO daily. After 1 year, they realize 3 days of data from 6 months ago was CORRUPTED at source and the files have been replaced with corrected versions (same filenames, same paths, new content).

Running COPY INTO again will:

A. Re-load the corrected files because their modification timestamps changed  
B. Skip those files because COPY INTO tracks by file PATH (already loaded)  
C. Re-load ALL files from the beginning  
D. Detect the content change via checksum and only reload corrected files

<details><summary>Answer</summary>

**B**

- A is incorrect — COPY INTO tracks by file PATH, not modification time (implementation detail may vary, but generally path-based).
- **B is correct** — COPY INTO records loaded file PATHS in Delta transaction log. Same paths = already tracked = SKIPPED. Even though content changed, COPY INTO considers them "already loaded."
- C is incorrect — doesn't reload everything.
- D is incorrect — no content checksumming.

**Fix for this scenario:** Use `COPY INTO ... COPY_OPTIONS ('force' = 'true')` to reload (but this reloads ALL files → duplicates for non-corrupted files). Better: manually delete bad records from target, then selectively load only the 3 corrected files using a pattern filter.

**This is a real-world limitation of COPY INTO** — it tracks "was this file processed?" not "was this file's content correct?" </details>

---

## Question 37

A table `gold.report` has:

- CHECK constraint: `amount > 0`
- NOT NULL constraint on `customer_id`
- PRIMARY KEY on `order_id`

An engineer runs:

```sql
INSERT INTO gold.report VALUES 
(1001, 'C100', 500),    -- row A
(1001, 'C200', 300),    -- row B (duplicate PK!)
(1002, NULL, 200),      -- row C (null customer_id!)
(1003, 'C300', -50);    -- row D (negative amount!)
```

What is the result?

A. All 4 rows rejected — single INSERT is atomic  
B. Row A inserted; rows B, C, D rejected  
C. Rows A and B inserted (PK not enforced); C and D rejected (NULL and CHECK enforced)  
D. Only row A inserted; entire statement fails on first constraint violation

<details><summary>Answer</summary>

**A**

This answer depends on how Databricks handles multi-row INSERTs:

**If evaluating EACH ROW independently (batch semantics):**

- Row A: PK=1001, customer='C100', amount=500 → all constraints pass ✓
- Row B: PK=1001 duplicate → PK is **INFORMATIONAL ONLY** (not enforced) → passes ✓
- Row C: customer_id=NULL → NOT NULL **enforced** → **FAILS** ✗
- Row D: amount=-50 → CHECK `amount > 0` **enforced** → **FAILS** ✗

**However**, a single INSERT statement = **atomic transaction**. If ANY row violates an enforced constraint → **the entire statement FAILS, 0 rows inserted**.

→ Most accurate answer: **Entire statement fails. Zero rows inserted.**

In the exam context, **A** is the most correct behavior.

**3 KEY POINTS for the exam:**

1. PRIMARY KEY = informational (NOT enforced, duplicates allowed!)
2. NOT NULL = enforced (write fails)
3. CHECK = enforced (write fails) </details>

---

## Question 38

An engineer has a notebook in Databricks Repos (branch: `feature/pipeline-v2`). They make significant changes to ETL logic, commit, and push. Then they realize they've been editing in the **PRODUCTION workspace** (not development).

The production job still references the `main` branch. Is production affected?

A. Yes — changes are immediately visible in production because it's the same workspace  
B. No — production job references `main` branch; changes are on `feature/pipeline-v2` branch only  
C. Yes — commits auto-deploy to production  
D. Depends on whether the job uses Repos or bundle-deployed notebooks

<details><summary>Answer</summary>

**D**

- A is incorrect — depends on how production job references the code.
- B is incorrect — partially correct for Repos-based jobs that pin to `main`, but not the full picture.
- C is incorrect — commits don't auto-deploy.
- **D is correct** — Two scenarios:
    - **If job uses Repos path pinned to `main` branch:** Production NOT affected. Changes on `feature/pipeline-v2` are invisible to jobs reading from `main`.
    - **If job uses bundle-deployed notebooks (file path, not Repos):** Production NOT affected either. Bundle-deployed files are independent snapshots.
    - **If job references the Repos folder WITHOUT branch pinning (current branch):** Could be affected IF someone switches the workspace Repos folder to the feature branch!

The safest answer acknowledges the nuance: it depends on deployment method. </details>

---

## Question 39

A data engineer creates:

```sql
CREATE OR REPLACE VIEW gold.secure_revenue AS
SELECT region, SUM(amount) as total_revenue
FROM silver.orders
GROUP BY region;
```

Then adds a row filter on `silver.orders`:

```sql
ALTER TABLE silver.orders SET ROW FILTER region_access ON (region);
```

User A (can see region='US' only) queries the VIEW:

```sql
SELECT * FROM gold.secure_revenue;
```

What does User A see?

A. All regions' revenue (view was created before filter; filter doesn't apply retroactively to views)  
B. Only US region revenue (row filter on underlying table applies when view is queried)  
C. Error — views cannot reference tables with row filters  
D. All regions but with amount=0 for non-US regions

<details><summary>Answer</summary>

**B**

- A is incorrect — row filters are evaluated at QUERY TIME, not at view creation time.
- **B is correct** — View is a saved query (virtual). When User A queries the view, it expands to `SELECT region, SUM(amount) FROM silver.orders GROUP BY region`. The row filter on `silver.orders` activates at query time → User A only sees US rows from silver.orders → aggregation only on US data → result: only US revenue.
- C is incorrect — views work fine with row-filtered tables.
- D is incorrect — non-US rows are completely invisible, not zeroed.

**Key insight:** Row filters on BASE TABLES propagate through views. The view doesn't "cache" unfiltered results — it re-executes the query each time, subject to the querying user's filters.

**EXCEPTION:** If the view was created by a user with `all-access` and it's a MATERIALIZED view (pre-computed) → the stored results might include all data. But for regular views (virtual), filters always apply at query time. </details>

---

## Question 40

An engineer has a Lakeflow Job with:

- Task A: extract (5 min)
- Task B: transform (depends on A, 15 min)
- Task C: quality_check (depends on B, 2 min)
- Task D: publish (depends on C, 3 min)

Total sequential time: 25 min. SLA requires completion within 20 min.

Which redesign meets the SLA?

A. Add more workers to each task's cluster  
B. Split Task B into B1 and B2 running in PARALLEL (each 8 min), then merge before C  
C. Remove Task C (quality check) to save 2 minutes  
D. Use trigger(availableNow=True) instead of scheduled trigger

<details><summary>Answer</summary>

**B**

- A is incorrect — adding workers might speed up individual tasks but 15 min transform is unlikely to halve just from more workers (depends on bottleneck).
- **B is correct** — Split transform into parallel sub-tasks:
    
    ```
    A (5min) → B1 (8min) ──┐
                B2 (8min) ──┤──→ merge (1min) → C (2min) → D (3min)
    ```
    
    Total: 5 + 8 + 1 + 2 + 3 = **19 min** less than 20 min SLA ✓
- C is incorrect — removing quality checks saves 2 min (23 min total) but still exceeds 20 min SLA. And bad practice.
- D is incorrect — trigger type doesn't affect execution duration.

**Parallelism is the key to meeting SLAs** when sequential pipeline is too slow. Split the bottleneck task into parallel sub-tasks. </details>

---

## Question 41

A `databricks bundle validate` command reports:

```
Error: notebook ./src/transform.py references table 'silver.cleaned_orders' 
which does not exist in the target workspace
```

What does this tell the engineer?

A. The table must be created manually before deploying  
B. `validate` checks RUNTIME dependencies and found a missing table  
C. This is a warning, not an error — deployment will still succeed  
D. `validate` checks file existence and notebook syntax, NOT runtime table dependencies — this error indicates something else

<details><summary>Answer</summary>

**D**

- A is incorrect — `validate` doesn't actually check if TABLES exist in the workspace.
- B is incorrect — `validate` does NOT check runtime dependencies (tables, schemas, etc.).
- C is incorrect — this error shouldn't come from standard `validate`.
- **D is correct** — Standard `bundle validate` checks: YAML syntax, file references (do referenced .py files exist in the bundle?), variable resolution. It does NOT connect to the workspace to verify table existence. If you see this "error" about a table, it's either: a custom validation step, a linting tool, or a different phase of deployment. Standard `validate` wouldn't catch missing tables.

**What `validate` actually checks:**

- YAML syntax valid ✓
- File paths resolve (referenced notebooks exist in bundle) ✓
- Variables can be resolved ✓
- Resource configs are valid ✓
- **NOT:** table existence, permission checks, cluster availability, runtime dependencies ✗ </details>

---

## Question 42

A streaming pipeline writes to `silver.events` using:

```python
.option("checkpointLocation", "/checkpoints/events_v1")
.outputMode("append")
.toTable("silver.events")
```

After 3 months, the engineer needs to add a new transformation (filter out bot traffic). They update the code and want to KEEP existing data but apply the filter only to NEW data going forward.

Which approach is correct?

A. Update code and restart with SAME checkpoint — new filter applies to new files only  
B. Delete checkpoint, update code, restart — reprocesses everything with new filter  
C. Update code, create NEW checkpoint path — loses track of processed files, causes duplicates  
D. Cannot change transformation logic on a running stream without reprocessing

<details><summary>Answer</summary>

**A**

- **A is correct** — Keeping the same checkpoint means the stream remembers which files were already processed. Updated filter code applies to NEW files going forward. Existing data in `silver.events` (processed without filter) remains unchanged. This is the standard pattern for evolving streaming logic.
- B is incorrect — works but reprocesses 3 months of data (slow, expensive, duplicates unless you TRUNCATE target first).
- C is incorrect — new checkpoint = stream "forgets" all processed files → tries to process ALL files again → duplicates.
- D is incorrect — you absolutely CAN change transformation logic.

**Rule:** Same checkpoint + updated code = new logic for new data only. This is SAFE because:

1. Checkpoint tracks: "which files have I seen?"
2. New code: "what do I do with each file?"
3. These are independent concerns.

**Exception:** If you change the OUTPUT SCHEMA (add/remove columns), you may need to handle schema evolution on the target table. </details>

---

## Question 43

An engineer observes a job that ran successfully for 6 months suddenly starts failing every day at 2am with:

```
CLOUD_PROVIDER_LAUNCH_FAILURE: Unable to acquire instances
```

The job ran fine at 10am when manually triggered. What is the MOST likely cause?

A. Code regression deployed recently  
B. The cluster's instance type has limited capacity at 2am (spot/preemptible instances unavailable during maintenance windows)  
C. Network connectivity issues at 2am  
D. Unity Catalog permissions expire at midnight

<details><summary>Answer</summary>

**B**

- A is incorrect — code regression would fail at ALL times, not just 2am. Manual 10am run succeeded.
- **B is correct** — `CLOUD_PROVIDER_LAUNCH_FAILURE` = cloud (Azure/AWS/GCP) cannot provision requested VMs. At 2am, many batch jobs across the region run simultaneously → spot/preemptible pool depleted OR specific instance types in high demand. At 10am (off-peak for batch), instances available.
- C is incorrect — network issues would show different error messages.
- D is incorrect — UC permissions don't have time-based expiration.

**Fixes:**

1. Use a fallback instance type (configure in cluster spec)
2. Switch from spot to on-demand for critical 2am jobs
3. Use cluster pools (pre-reserves instances)
4. Change schedule to off-peak time for batch workloads in that region </details>

---

## Question 44

An engineer needs to understand the difference between these two operations:

**Operation A:**

```sql
INSERT OVERWRITE gold.daily_metrics
SELECT date, SUM(amount) FROM silver.orders GROUP BY date;
```

**Operation B:**

```python
df.write.format("delta").mode("overwrite").saveAsTable("gold.daily_metrics")
```

Assuming `gold.daily_metrics` has Liquid Clustering `CLUSTER BY (date)` and a CHECK constraint `amount > 0`. Which is TRUE?

A. Both are identical in behavior  
B. Operation A preserves table metadata (clustering, constraints); Operation B may lose them if `overwriteSchema` is used  
C. Operation B is faster because it bypasses constraint checking  
D. Operation A cannot overwrite — INSERT only appends

<details><summary>Answer</summary>

**B**

- A is incorrect — behavior differs regarding metadata preservation.
- **B is correct** —
    - `INSERT OVERWRITE` = replaces DATA but preserves TABLE DEFINITION (clustering config, constraints, column comments, table properties). The table "shell" remains intact.
    - `saveAsTable` with `mode("overwrite")` = depending on options, may RECREATE the table entirely. With `overwriteSchema=true`, table properties/constraints/clustering can be LOST.
- C is incorrect — both check constraints on write. Can't bypass.
- D is incorrect — `INSERT OVERWRITE` is valid syntax that replaces all data.

**Best practice for production:** Use `INSERT OVERWRITE` (SQL) or `df.write.mode("overwrite").insertInto("table")` (PySpark) to preserve table metadata. Avoid `saveAsTable("overwrite")` on tables with important configurations. </details>

---

## Question 45

A complex governance scenario:

Table: `prod.gold.employee_data`

- Row filter: `dept_filter(department)` — users see only their department
- Column mask on `salary`: masked to NULL for non-HR
- Column mask on `ssn`: masked to `***-**-XXXX` for non-HR
- Tag: `pii_level = 'critical'` on table

User `manager@co.com`:

- In groups: `managers`, `engineering-dept`
- NOT in groups: `hr`, `all-access`, `pii-authorized`

The manager runs:

```sql
SELECT department, COUNT(*) as headcount, AVG(salary) as avg_sal
FROM prod.gold.employee_data
GROUP BY department;
```

What is the COMPLETE result?

A. One row: `Engineering`, headcount of engineering dept, NULL avg_sal  
B. All departments, headcounts, NULL avg_sal for each  
C. One row: `Engineering`, headcount, actual avg_sal (aggregation bypasses mask)  
D. Error — cannot aggregate with both row filter and column mask active

<details><summary>Answer</summary>

**A**

- **A is correct** — Step by step:
    1. **Row filter:** manager is in `engineering-dept` → only sees Engineering department rows
    2. **Column mask on salary:** manager NOT in `hr` → salary = NULL for all visible rows
    3. **Query executes on filtered+masked data:**
        - GROUP BY department → only 'Engineering' group exists
        - COUNT(*) → counts Engineering rows (works, unaffected by mask)
        - AVG(salary) → AVG(NULL, NULL, NULL, ...) = **NULL**
    4. Result: `| Engineering | <count> | NULL |`
- B is incorrect — row filter limits to Engineering only (one department visible).
- C is incorrect — aggregation does NOT bypass mask. It operates on masked values (NULLs).
- D is incorrect — no error. Both work together transparently.

**Execution order confirmed:** Row filter (reduce rows) → Column mask (transform values) → Query computation (on filtered+masked data). User never sees unfiltered/unmasked data at any stage. </details>

---

## 📊 ANSWER KEY — Full 45 Questions (Exam 3)

| Question | Answer | Section | Topic |
|---|---|---|---|
| 1 | C | 2 | Schema evolution addNewColumns exact sequence |
| 2 | B | 6 | Liquid Clustering data skipping limitations |
| 3 | D | 4 | max_concurrent_runs=2 + skipped runs |
| 4 | B | 7 | Column mask + aggregation on rounded values |
| 5 | B | 2 | Streaming schema evolution (add column) |
| 6 | B | 2 | Log-based CDC vs query-based (hard deletes) |
| 7 | D | 6 | VACUUM retention + version availability |
| 8 | B | 2 | Multiple streams same target (schema conflict) |
| 9 | A | 4 | Condition task status (Succeeded regardless of branch) |
| 10 | A | 7/3 | CHECK/NOT NULL enforced, PK informational, atomic |
| 11 | B | 1 | UC lineage for downstream discovery |
| 12 | B | 3 | coalesce + empty string ≠ NULL |
| 13 | B | 5 | Bundle deploy = snapshot (not live Git link) |
| 14 | B | 7 | Row filter + multiple group membership (OR logic) |
| 15 | D | 6 | Knowing when NOT to optimize |
| 16 | C | 7 | Table creator = OWNER = full access |
| 17 | B | 1 | Delta snapshot isolation (concurrent read/write) |
| 18 | B | 2 | COPY INTO directory listing degradation |
| 19 | B | 6 | %pip install session scope override |
| 20 | B | 7 | ABAC tags information_schema query |
| 21 | B | 2 | availableNow vs once (backfill safety) |
| 22 | C | 7 | View definer's rights (access abstraction) |
| 23 | C | 3/6 | overwriteSchema loses table properties |
| 24 | B | 4 | File arrival both conditions AND (min_time + wait) |
| 25 | D | 5 | Managed table determinant = LOCATION clause |
| 26 | C | 2 | rescuedDataColumn captures type mismatches |
| 27 | B | 6 | OPTIMIZE doesn't delete files (vs VACUUM) |
| 28 | B | 1 | Delta optimistic concurrency (file-level conflicts) |
| 29 | A | 4 | max_retries = retries AFTER initial (4 total attempts) |
| 30 | D | 3 | QUALIFY eliminates extra column |
| 31 | B | 2 | Log-based CDC captures DELETE |
| 32 | C | 6 | Liquid Clustering incremental re-clustering |
| 33 | B | 7 | Column mask affects WHERE clause |
| 34 | C | 4 | Repair run provisions NEW cluster (same config) |
| 35 | B | 3/6 | broadcast() collects to driver first → OOM |
| 36 | B | 2 | COPY INTO tracks by path (can't detect content change) |
| 37 | A | 7/3 | PK informational + atomic INSERT |
| 38 | D | 5 | Repos branch vs bundle deploy (depends on method) |
| 39 | B | 7 | Row filter on base table propagates through views |
| 40 | B | 4 | Parallelism to meet SLA |
| 41 | D | 5 | bundle validate scope (doesn't check tables) |
| 42 | A | 2 | Same checkpoint + new code = new logic for new data |
| 43 | B | 6 | CLOUD_PROVIDER_LAUNCH_FAILURE (spot/capacity) |
| 44 | B | 3/6 | INSERT OVERWRITE vs saveAsTable (metadata preservation) |
| 45 | A | 7 | Row filter + column mask + aggregation combined |

---

**Section distribution:**

| Section | Questions |
|---|---|
| 1. Platform | 3 |
| 2. Ingestion | 9 |
| 3. Transformation | 6 |
| 4. Lakeflow Jobs | 5 |
| 5. CI/CD | 4 |
| 6. Troubleshooting | 9 |
| 7. Governance | 9 |