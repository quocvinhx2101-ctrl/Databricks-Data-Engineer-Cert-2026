# 📝 MOCK EXAM 5 (Ultra) — Databricks DE Associate

**Focus: Tricky scenarios + combined concepts.**

---

## Question 1

A job has this DAG:

```
ingestion (5 min) ──→ transform ──→ [For Each: regions] ──→ publish
```

The For Each task iterates over `["US", "EU", "APAC"]` with `max_concurrency = 2`. Each iteration takes 10 minutes.

What is the MINIMUM total time for the For Each task to complete (excluding other tasks)?

A. 10 minutes (all parallel)  
B. 20 minutes (2 parallel + 1 sequential)  
C. 30 minutes (all sequential)  
D. 15 minutes (overlapping execution)

<details><summary>Answer</summary>

**B**

- A is incorrect — `max_concurrency = 2`, only 2 run in parallel at once, not 3.
- **B is correct** — Wave 1: US + EU run parallel (10 min). Wave 2: APAC runs alone (10 min). Total: 20 min.
- C is incorrect — that's `max_concurrency = 1` (sequential).
- D is incorrect — no overlap between waves.

**Exam math:** For Each with N items + max_concurrency = C → waves = ⌈N/C⌉ → time = waves × per-iteration time. Here: ⌈3/2⌉ = 2 waves × 10 min = 20 min. </details>

---

## Question 2

An engineer observes Auto Loader ingesting CSV files. A file contains:

```csv
id,name,amount
1,Alice,100
2,Bob,xyz
3,Charlie,300
```

Schema has `amount` as INT. Pipeline uses `rescuedDataColumn = "_rescued"`. What does the target table look like for row 2?

A. `id=2, name="Bob", amount=NULL, _rescued=NULL`  
B. `id=2, name="Bob", amount=NULL, _rescued='{"amount":"xyz"}'`  
C. Row completely rejected (not in table)  
D. `id=2, name="Bob", amount="xyz", _rescued=NULL`

<details><summary>Answer</summary>

**B**

- A is incorrect — rescued column IS populated when type mismatch occurs.
- **B is correct** — `amount = "xyz"` can't cast to INT → value goes to `_rescued` as JSON. Main column `amount = NULL`. Other valid columns (id, name) populate normally.
- C is incorrect — row is NOT rejected. It's "rescued" — partially written.
- D is incorrect — schema enforcement prevents STRING in INT column.

**rescuedDataColumn captures:** (1) type mismatches, (2) extra columns not in schema, (3) malformed records. The invalid value is preserved as JSON for debugging. </details>

---

## Question 3

A table has these grants:

```sql
GRANT SELECT ON SCHEMA prod.gold TO `data_team`;
DENY SELECT ON TABLE prod.gold.salaries TO `intern@co.com`;
-- intern@co.com is member of data_team
```

The intern queries `prod.gold.revenue` (a different table). What happens?

A. Access denied — DENY on one table blocks all tables in schema  
B. Succeeds — DENY is only on `salaries`, schema-level GRANT covers `revenue`  
C. Access denied — DENY on any object propagates to parent scope  
D. Error — cannot have both schema GRANT and table DENY

<details><summary>Answer</summary>

**B**

- A is incorrect — DENY is per-object. Doesn't cascade to sibling objects.
- **B is correct** — DENY on `prod.gold.salaries` blocks ONLY that specific table. Intern still has schema-level SELECT (via `data_team` group) → can query all OTHER tables including `revenue`.
- C is incorrect — DENY doesn't propagate upward or sideways. Only blocks the specific object.
- D is incorrect — perfectly valid combination.

**DENY scope:** Applies to the EXACT object specified + its children (if any). Does NOT affect siblings or parent objects. </details>

---

## Question 4

An engineer runs:

```python
df = spark.table("bronze.events")  # 10B rows
sampled = df.sample(fraction=0.001)  # ~10M rows
sampled.write.saveAsTable("silver.sample_events")
```

They rerun the EXACT same code. Does `silver.sample_events` have identical data?

A. Yes — same fraction on same table = same result  
B. No — `sample()` is non-deterministic (random). Different rows each run.  
C. Yes — if the table hasn't changed between runs  
D. No — unless a `seed` parameter is provided

<details><summary>Answer</summary>

**D**

- A is incorrect — sample is random by default.
- B is incorrect — partially correct but incomplete. CAN be deterministic.
- C is incorrect — even same unchanged table → different random rows without seed.
- **D is correct** — `df.sample(fraction=0.001)` = random sampling WITHOUT reproducibility. `df.sample(fraction=0.001, seed=42)` = SAME rows every run (deterministic). Without `seed`, each execution picks different random rows.

**Exam context:** If question asks about "reproducible" sampling → need `seed`. If asks "same results" without seed → answer is NO. </details>

---

## Question 5

A streaming pipeline writes to `silver.orders` with `outputMode("append")`. The engineer needs to UPDATE existing rows (correct historical errors). They attempt:

```python
spark.readStream.format("delta").table("bronze.corrections")
    .writeStream.format("delta")
    .outputMode("update")  # Changed from append to update
    .toTable("silver.orders")
```

What happens?

A. Existing rows in silver.orders are updated in place  
B. Error — `outputMode("update")` is only valid for aggregation queries, not non-aggregate streams  
C. Works — update mode overwrites matching rows  
D. Error — cannot write to an existing table with different output mode

<details><summary>Answer</summary>

**B**

- A is incorrect — output modes don't work like SQL UPDATE.
- **B is correct** — `outputMode("update")` is ONLY valid for queries WITH aggregation/stateful operations. For a simple read-write stream without aggregation, only `"append"` is valid. Using `"update"` without aggregation → `AnalysisException`.
- C is incorrect — output mode ≠ Delta MERGE/UPDATE semantics.
- D is incorrect — error is about output mode compatibility with query type, not existing table.

**To actually UPDATE existing rows from stream:** Use `foreachBatch` + MERGE pattern:

```python
def upsert(df, batch_id):
    df.createOrReplaceTempView("updates")
    spark.sql("MERGE INTO silver.orders ...")
```

</details>

---

## Question 6

A table `gold.metrics` was created 3 months ago. An engineer runs:

```sql
SELECT * FROM gold.metrics TIMESTAMP AS OF '2024-01-15T10:00:00';
```

The table's VACUUM retention is 7 days. Predictive Optimization runs VACUUM weekly. What is the MOST LIKELY result?

A. Returns data as it existed on Jan 15  
B. Error — files from Jan 15 were VACUUMed (older than 7 days)  
C. Returns current data (TIMESTAMP AS OF ignored)  
D. Returns empty table

<details><summary>Answer</summary>

**B**

- A is incorrect — 3 months ago >> 7 day retention. Files are gone.
- **B is correct** — Predictive Optimization runs VACUUM with the table's retention (7 days). Files from 3 months ago have been deleted long ago. Query fails: `FileNotFoundException` — data files for that version no longer exist on storage.
- C is incorrect — TIMESTAMP AS OF is not silently ignored.
- D is incorrect — returns error, not empty table.

**Key:** Time travel + VACUUM = limited window. DESCRIBE HISTORY still SHOWS old versions (metadata preserved in log), but QUERYING them fails if data files were VACUUMed. </details>

---

## Question 7

An Automation Bundle has:

```yaml
resources:
  jobs:
    daily_etl:
      tasks:
        - task_key: ingest
          notebook_task:
            notebook_path: ./notebooks/ingest.py
        - task_key: transform
          depends_on: [{task_key: ingest}]
          notebook_task:
            notebook_path: ./notebooks/transform.py
```

The engineer runs `databricks bundle deploy --target prod`. Then MANUALLY edits the job in the Databricks UI (adds a new task via UI). Next day, they run `databricks bundle deploy --target prod` again. What happens to the manually-added task?

A. Preserved — bundle only manages tasks it defines  
B. REMOVED — bundle deploy overwrites job definition entirely with what's in YAML  
C. Error — conflict detected between UI changes and bundle definition  
D. Merged — bundle adds its tasks alongside UI-added tasks

<details><summary>Answer</summary>

**B**

- A is incorrect — bundle manages the ENTIRE job definition, not individual tasks.
- **B is correct** — `bundle deploy` is DECLARATIVE. It ensures the job matches EXACTLY what's defined in YAML. Manual UI changes not in YAML → treated as "drift" → REMOVED on next deploy. The bundle is the source of truth.
- C is incorrect — no conflict detection. Bundle just overwrites.
- D is incorrect — no merge logic. Full replacement.

**Production rule:** Once a job is managed by a bundle, ALL changes must go through YAML + deploy. UI changes are temporary and will be reverted on next deploy. This is by design (GitOps/IaC philosophy). </details>

---

## Question 8

An engineer has a column mask + row filter on same table:

```sql
-- Row filter: department-based access
-- Column mask on email: shows hash(email) for non-admin
```

A non-admin user from Engineering runs:

```sql
SELECT COUNT(DISTINCT email) FROM employees WHERE department = 'Engineering'
```

What does `COUNT(DISTINCT email)` represent?

A. Count of distinct ACTUAL emails (mask doesn't affect COUNT)  
B. Count of distinct HASHED emails (mask applies, then COUNT DISTINCT on hashed values)  
C. Always 1 (all hashes are the same)  
D. Error

<details><summary>Answer</summary>

**B**

- A is incorrect — mask applies BEFORE any operation the user performs.
- **B is correct** — User sees `hash(email)` values. `COUNT(DISTINCT hash(email))` = count of distinct hashes. Since hash is deterministic (same email → same hash), this COUNT EQUALS the count of distinct actual emails. So the NUMBER is correct, even though user sees hashes!
- C is incorrect — different emails → different hashes. Not all the same.
- D is incorrect — no error.

**Subtle insight:** `hash()` is deterministic → `COUNT(DISTINCT hash(x)) = COUNT(DISTINCT x)`. The mask preserves cardinality for COUNT DISTINCT! But would NOT preserve values for JOIN (hash(email) won't match raw email in another table — unless both sides are hashed). </details>

---

## Question 9

A data engineer uses CDF (Change Data Feed):

```sql
SELECT * FROM table_changes('gold.customers', 5) 
WHERE _change_type = 'update_postimage';
```

They get 1000 rows. They then run:

```sql
SELECT * FROM gold.customers VERSION AS OF 5;
```

This returns 50,000 rows. What is the relationship?

A. The 1000 update_postimage rows are a subset of the 50,000 rows (post-update state is in the current snapshot)  
B. The 1000 rows are NOT in the version 5 snapshot  
C. They're completely independent datasets  
D. Both return the same 50,000 rows

<details><summary>Answer</summary>

**A**

- **A is correct** — `update_postimage` = the row's state AFTER the update at version 5. Version 5 snapshot = complete table state at version 5 (includes ALL rows: unchanged + newly updated). The 1000 updated rows (with their NEW values) ARE present in the version 5 snapshot.
- B is incorrect — post-image IS the current state after update → definitely in snapshot.
- C is incorrect — directly related. CDF shows WHAT CHANGED; VERSION AS OF shows the FULL STATE.
- D is incorrect — CDF only shows changes (1000 rows). Snapshot shows ALL rows (50,000).

**CDF vs Snapshot:**

- `table_changes()` = DIFF (what changed between versions)
- `VERSION AS OF` = FULL STATE (entire table at that version)
- Post-images from CDF ⊂ corresponding version snapshot </details>

---

## Question 10

An engineer writes:

```python
df = spark.read.table("bronze.events")  # Batch read

# Stream write attempt
df.writeStream \
    .format("delta") \
    .option("checkpointLocation", "/checkpoints/test") \
    .toTable("silver.events")
```

What happens?

A. Works — writes batch data as a single streaming micro-batch  
B. Error — cannot use `writeStream` with a batch DataFrame (created by `spark.read`, not `spark.readStream`)  
C. Works — automatically converts to streaming  
D. Writes successfully but checkpoint is ignored

<details><summary>Answer</summary>

**B**

- A is incorrect — batch and streaming DataFrames are different types.
- **B is correct** — `spark.read` creates a BATCH DataFrame. `.writeStream` requires a STREAMING DataFrame (from `spark.readStream`). Mixing them → `AnalysisException: 'writeStream' can be called only on streaming Dataset/DataFrame`.
- C is incorrect — no automatic conversion.
- D is incorrect — error, not success.

**Rule:** Read method must match write method:

- `spark.read` → `df.write` (batch)
- `spark.readStream` → `df.writeStream` (streaming)

Cannot mix. </details>

---

## Question 11

A table has:

```sql
CLUSTER BY (customer_id, order_date)
```

Which query benefits MOST from Liquid Clustering?

A. `SELECT * FROM orders WHERE amount > 1000`  
B. `SELECT * FROM orders WHERE customer_id = 'C001'`  
C. `SELECT * FROM orders WHERE order_date = '2024-03-15' AND customer_id = 'C001'`  
D. `SELECT * FROM orders ORDER BY amount DESC LIMIT 10`

<details><summary>Answer</summary>

**C**

- A is incorrect — `amount` is not a clustering key. No data skipping benefit.
- B is incorrect — filters on first clustering key only. Good but not best.
- **C is correct** — Filters on BOTH clustering keys (`customer_id` AND `order_date`). Maximum data skipping — eliminates most files based on both dimensions. Tightest possible filter on clustered columns.
- D is incorrect — ORDER BY + LIMIT needs full scan (or at minimum, reading enough data to find top 10). Clustering doesn't help ORDER BY.

**Liquid Clustering benefit hierarchy:** Filter on ALL cluster keys > filter on FIRST key > filter on LATER key only > no filter on cluster keys. </details>

---

## Question 12

An engineer creates a streaming table in SDP:

```sql
CREATE OR REFRESH STREAMING TABLE bronze.raw_orders
AS SELECT * FROM STREAM read_files('/Volumes/landing/orders/', format => 'json');
```

They run a FULL REFRESH. Then new files arrive. They run a REFRESH (not full). What data does the table contain?

A. Only the new files (full refresh cleared everything, refresh picks up new only)  
B. All historical files + new files  
C. Only new files after the full refresh checkpoint  
D. Full refresh data + new files (full refresh = reprocess all, then incremental picks up new)

<details><summary>Answer</summary>

**D**

- A is incorrect — full refresh processes ALL existing files, not just clears.
- B is incorrect — sounds like D but wording implies no full refresh re-processing happened.
- C is incorrect — full refresh DOES process historical files.
- **D is correct** —
    - FULL REFRESH: drops existing data, reprocesses ALL files from scratch (as if table is new). Table now has all historical data.
    - Subsequent REFRESH (incremental): checkpoint resumes from where full refresh left off → picks up ONLY new files since full refresh.
    - Final state: all historical + all new = complete dataset.

**FULL vs incremental REFRESH in SDP:**

- FULL: reset + recompute everything from source
- REFRESH: incremental (streaming tables append new data only) </details>

---

## Question 13

A PySpark job runs this code:

```python
from pyspark.sql.functions import col, lit, when

df = spark.table("silver.orders")
result = df.withColumn("category",
    when(col("amount") > 1000, "high")
    .when(col("amount") > 500, "medium")
    .when(col("amount") > 100, "low")
)
```

For a row where `amount = NULL`, what is `category`?

A. "low"  
B. NULL  
C. Error — NULL comparison  
D. "" (empty string)

<details><summary>Answer</summary>

**B**

- A is incorrect — NULL > 100 = NULL (unknown), not true.
- **B is correct** — `when()` chain: NULL > 1000 = NULL (not true, skip) → NULL > 500 = NULL (skip) → NULL > 100 = NULL (skip) → no `.otherwise()` specified → returns **NULL** as default.
- C is incorrect — no error. NULL comparisons evaluate to NULL/unknown, silently skipped by when().
- D is incorrect — default without `.otherwise()` is NULL, not empty string.

**Rule:** `when()` chain without `.otherwise()` → unmatched rows get NULL. NULL comparisons are NEVER true → always fall through all conditions. Always add `.otherwise("unknown")` if you want explicit handling. </details>

---

## Question 14

An engineer runs `OPTIMIZE` on a table immediately followed by another `OPTIMIZE`:

```sql
OPTIMIZE gold.metrics;  -- Run 1
OPTIMIZE gold.metrics;  -- Run 2 (immediately after)
```

What does Run 2 do?

A. Compacts files again (smaller result)  
B. No-op — OPTIMIZE detects files are already optimally sized, does nothing  
C. Error — cannot OPTIMIZE twice in a row  
D. Creates a new version with identical content (empty commit)

<details><summary>Answer</summary>

**B**

- A is incorrect — files are already at target size from Run 1. Nothing to compact further.
- **B is correct** — OPTIMIZE is IDEMPOTENT. If files are already at optimal size (from Run 1), Run 2 finds nothing to compact → metrics show 0 files added, 0 removed. Effectively a no-op. May still create a version entry but with no actual file changes.
- C is incorrect — no error. Valid operation, just does nothing.
- D is incorrect — typically no new version if nothing changed (implementation detail).

**Practical impact:** Running OPTIMIZE on an already-optimized table = harmless but wasted compute time scanning file metadata. </details>

---

## Question 15

An engineer needs the notebook to behave differently when run interactively vs when run as a job task. They write:

```python
is_job_run = dbutils.notebook.entry_point.getDbutils().notebook().getContext().tags().get("jobId").isDefined()

if is_job_run:
    catalog = dbutils.widgets.get("catalog")  # From job parameters
else:
    catalog = "dev"  # Default for interactive
```

A simpler, RECOMMENDED approach for this same pattern is:

A. Check `spark.conf.get("spark.databricks.isJobRun")`  
B. Use widgets with defaults — job params override, interactive uses defaults (no if/else needed)  
C. Use environment variables  
D. Check cluster type (job cluster vs all-purpose)

<details><summary>Answer</summary>

**B**

- A is incorrect — `spark.databricks.isJobRun` is not a standard/reliable config key.
- **B is correct** — Standard pattern:
    
    ```python
    dbutils.widgets.text("catalog", "dev")  # Default = "dev" for interactive
    catalog = dbutils.widgets.get("catalog")  # Returns "dev" interactively, job param in scheduled run
    ```
    
    No if/else needed! Widget defaults serve interactive mode; job parameters automatically override for production.
- C is incorrect — env vars are cluster-level, not job-parameter-level.
- D is incorrect — fragile approach. Cluster type detection is unreliable.

**This is the idiomatic Databricks parameterization pattern.** One code path, dual behavior via widget defaults + job param overrides. </details>

---

## Question 16

A MERGE operation:

```sql
MERGE INTO gold.customers t
USING new_data s
ON t.id = s.id
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```

The `new_data` source has 100 rows. `gold.customers` has 10,000 rows (including 100 matching IDs). After MERGE, how many rows are in gold.customers?

A. 10,000 (no change)  
B. 100 (only matched rows survive)  
C. 9,900 (unmatched source rows deleted... wait, wrong direction)  
D. Error — `NOT MATCHED BY SOURCE` is invalid syntax

<details><summary>Answer</summary>

**B**

- A is incorrect — DELETE clause removes rows.
- **B is correct** — `WHEN NOT MATCHED BY SOURCE` means: target rows that have NO corresponding source row.
    - 100 target rows match source (id exists in both) → kept (no action specified for MATCHED)
    - 9,900 target rows have NO match in source → **DELETED** by the clause
    - Result: only 100 rows remain.
- C is incorrect — wrong calculation direction.
- D is incorrect — valid syntax in Databricks SQL (Delta Lake extension).

**`NOT MATCHED BY SOURCE` = target rows without a source match.** This is a "sync" pattern: target becomes a mirror of source. Dangerous if source is a subset!

**Versus `NOT MATCHED [BY TARGET]`** (default) = source rows without a target match → INSERT. </details>

---

## Question 17

An engineer configures 3 triggers on the SAME job:

```yaml
trigger:
  file_arrival:
    path: /Volumes/landing/orders/
    wait_after_last_change: 60
schedule:
  quartz_cron_expression: "0 0 6 * * ?"  # Daily at 6am
```

Plus a table update trigger on `silver.events`. Is this valid?

A. Yes — job fires on whichever trigger happens first  
B. Error — can only have ONE trigger type per job  
C. Yes — all three work independently, potentially multiple concurrent runs  
D. Only file_arrival + schedule combination is valid; table_update is separate

<details><summary>Answer</summary>

**B**

- A is incorrect — can't configure multiple trigger types.
- **B is correct** — A job can have ONLY ONE trigger configuration. You must choose: schedule (cron), file arrival, OR table update. Cannot combine multiple trigger types on the same job.
- C is incorrect — invalid config.
- D is incorrect — no partial combinations allowed.

**Workaround for multiple triggers:** Create separate jobs for each trigger type, all running the same notebook/task. Or use schedule as "safety net" + one data-driven trigger (this IS supported as a single combined config in some implementations, but the YAML above is invalid as shown).

**Exam note:** The "best practice" of combining scheduled + data-driven trigger = configuring ONE data-driven trigger with a scheduled "safety net" option (single config block), NOT two separate trigger blocks. </details>

---

## Question 18

A streaming query reads from Delta table `bronze.events` as a stream source:

```python
spark.readStream.format("delta").table("bronze.events")
```

Upstream, `bronze.events` undergoes a `DELETE` operation (removing old records for GDPR). What happens to the stream?

A. Stream processes the DELETE as a negative record  
B. Stream fails — `DELETE` on streaming source causes `UnsupportedOperationException`  
C. Stream ignores the DELETE and continues (only sees new appends)  
D. Stream restarts from beginning to account for deleted data

<details><summary>Answer</summary>

**B**

- A is incorrect — standard Delta streaming doesn't propagate deletes as records.
- **B is correct** — By default, Delta streaming source only supports APPEND operations on the source table. A DELETE (or UPDATE/MERGE with deletes) on the source creates a version that removes rows → stream fails with `UnsupportedOperationException: Detected a data update in the source table`.
- C is incorrect — doesn't silently ignore. Fails.
- D is incorrect — doesn't restart. Fails.

**Fixes:**

1. `option("skipChangeCommits", "true")` — skip versions containing deletes (may miss data)
2. `option("ignoreChanges", "true")` — reprocess entire files touched by delete (may produce duplicates)
3. Use CDF (`readChangeFeed = true`) to properly handle all change types </details>

---

## Question 19

An engineer writes:

```sql
SELECT 
    customer_id,
    ARRAY_AGG(product_name) as products_bought,
    COLLECT_SET(category) as unique_categories
FROM silver.orders
GROUP BY customer_id;
```

For customer C001 with orders: (Laptop, Electronics), (Mouse, Electronics), (Laptop, Electronics). What are the values?

A. products_bought = [Laptop, Mouse, Laptop], unique_categories = [Electronics, Electronics, Electronics]  
B. products_bought = [Laptop, Mouse, Laptop], unique_categories = [Electronics]  
C. products_bought = [Laptop, Mouse], unique_categories = [Electronics]  
D. Both contain unique values only

<details><summary>Answer</summary>

**B**

- A is incorrect — `COLLECT_SET` removes duplicates.
- **B is correct** —
    - `ARRAY_AGG`: collects ALL values including duplicates → [Laptop, Mouse, Laptop] (order may vary)
    - `COLLECT_SET`: collects UNIQUE values only → [Electronics] (deduplicates)
- C is incorrect — `ARRAY_AGG` keeps duplicates. Laptop appears twice.
- D is incorrect — only `COLLECT_SET` deduplicates.

**Collection functions:**

- `ARRAY_AGG` / `COLLECT_LIST` = all values (with duplicates), order non-deterministic
- `COLLECT_SET` = unique values only, order non-deterministic </details>

---

## Question 20

An engineer deploys a bundle with a job that uses a **job cluster**. The cluster spec includes:

```yaml
job_clusters:
  - job_cluster_key: etl_cluster
    new_cluster:
      spark_version: 15.4.x-scala2.12
      num_workers: 4
      node_type_id: Standard_DS3_v2
      spark_conf:
        spark.sql.shuffle.partitions: "400"
```

At runtime, AQE is enabled (default). Will the static `shuffle.partitions = 400` still be respected?

A. Yes — static config always overrides AQE  
B. No — AQE completely ignores static shuffle.partitions  
C. AQE uses 400 as the INITIAL partition count, then coalesces at runtime if partitions are too small  
D. Error — cannot set shuffle.partitions when AQE is enabled

<details><summary>Answer</summary>

**C**

- A is incorrect — AQE CAN override the static value at runtime.
- B is incorrect — AQE doesn't completely ignore it. Uses it as starting point.
- **C is correct** — With AQE enabled: `shuffle.partitions = 400` sets the INITIAL number of shuffle partitions. After shuffle, AQE observes actual partition sizes. If many are too small → coalesces them (reduces count). If some are too large (skew) → may split. Static config is the STARTING POINT, not the final word.
- D is incorrect — perfectly valid to set both.

**AQE + static config interaction:** Static config = "plan with this many partitions." AQE = "at runtime, adjust if needed." They complement each other. </details>

---

## Question 21

A data engineer has a table that receives both INSERT and UPDATE operations via MERGE (SCD Type 1). They enable CDF:

```sql
ALTER TABLE silver.customers SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
```

BEFORE enabling CDF, the table had 50 versions. Can they query changes from before CDF was enabled?

A. Yes — CDF retroactively generates change records from transaction log  
B. No — CDF only captures changes AFTER it's enabled. Historical changes are not available.  
C. Yes — but only INSERT changes, not UPDATEs  
D. Partially — changes from versions with data files still available (not VACUUMed)

<details><summary>Answer</summary>

**B**

- A is incorrect — CDF doesn't retroactively generate anything.
- **B is correct** — CDF writes additional `_change_data` files for each commit AFTER enabling. Previous 50 versions have NO CDF data (those files were never created). `table_changes('silver.customers', 1, 50)` → error or empty (no CDF data available for those versions).
- C is incorrect — no historical changes of any type available.
- D is incorrect — not about VACUUM. CDF data simply doesn't exist for pre-enable versions.

**CDF timeline:** Enable at version 50 → versions 51+ have CDF data. Versions 1-50 = no CDF. Can't go back in time. </details>

---

## Question 22

An engineer writes a query using `QUALIFY`:

```sql
SELECT customer_id, order_date, amount,
    SUM(amount) OVER (PARTITION BY customer_id) as customer_total
FROM gold.orders
QUALIFY SUM(amount) OVER (PARTITION BY customer_id) > 10000;
```

What does this query return?

A. All orders from customers whose total spending exceeds 10,000  
B. Only orders where the individual amount > 10,000  
C. Error — cannot use window function in QUALIFY  
D. One row per customer with total > 10,000

<details><summary>Answer</summary>

**A**

- **A is correct** — QUALIFY filters rows AFTER window functions are computed. `SUM(amount) OVER (PARTITION BY customer_id)` computes each customer's total. QUALIFY keeps only rows where that customer total > 10,000. Since ALL rows of a qualifying customer have the same window sum, ALL their orders are kept.
- B is incorrect — filtering on window result (total), not individual amount.
- C is incorrect — window functions ARE valid in QUALIFY (that's its purpose!).
- D is incorrect — returns ALL rows (orders) for qualifying customers, not one row per customer.

**QUALIFY = WHERE clause for window functions.** Just like HAVING filters after GROUP BY, QUALIFY filters after window computation. </details>

---

## Question 23

An engineer has Auto Loader running with `cloudFiles.schemaEvolutionMode = "addNewColumns"`. The stream is running in CONTINUOUS mode (`trigger(processingTime="30 seconds")`).

A new column appears in source files. What is the user experience?

A. Stream seamlessly adds column with zero downtime  
B. Stream stops, updates schema, requires MANUAL restart by engineer  
C. Stream stops, updates schema, automatically restarts (brief interruption)  
D. New column silently dropped until manual schema update

<details><summary>Answer</summary>

**C**

- A is incorrect — `addNewColumns` requires a stop-restart cycle. Not seamless.
- B is incorrect — restart is AUTOMATIC, not manual (key difference from generic Structured Streaming).
- **C is correct** — Auto Loader detects new column → stops stream → updates schema in schemaLocation → automatically restarts from checkpoint. For continuous trigger, there's a brief interruption (seconds to minutes) then resumes. No human intervention needed.
- D is incorrect — that's mode `"none"` behavior.

**Important distinction for exam:** "addNewColumns" = AUTO restart (no manual intervention) but NOT zero-downtime. There IS a brief interruption during schema update. </details>

---

## Question 24

A data engineer accesses a secret:

```python
password = dbutils.secrets.get(scope="prod", key="db_password")
connection_string = f"jdbc:postgresql://host:5432/db?password={password}"
print(connection_string)
```

What appears in the notebook output?

A. `jdbc:postgresql://host:5432/db?password=actual_password_here`  
B. `jdbc:postgresql://host:5432/db?password=[REDACTED]`  
C. Error — cannot embed secrets in strings  
D. Nothing — print of secrets is blocked entirely

<details><summary>Answer</summary>

**B**

- A is incorrect — secrets are NEVER displayed in plain text in outputs.
- **B is correct** — Even when embedded in a larger string via f-string, the secret VALUE is detected and replaced with `[REDACTED]` in the output. Databricks tracks which variables hold secret values and redacts them in any display context.
- C is incorrect — embedding in strings is allowed (code works), just display is redacted.
- D is incorrect — print works, just shows redacted version.

**Security depth:** Redaction applies to: print(), display(), logging, driver logs, stdout, stderr, error messages, stack traces. The actual value IS usable in code (JDBC connection works), just never SHOWN to the user in any output. </details>

---

## Question 25

An engineer configures a job with:

- Task A: `max_retries = 2`
- Task A has `timeout_seconds = 60`
- Task A's code takes 90 seconds to complete normally

What happens?

A. Task A succeeds on first attempt (timeout only applies to hanging tasks)  
B. Task A times out at 60s → retries → times out again → retries → times out → FAILS (all 3 attempts timeout)  
C. Task A runs to completion (90s) ignoring the timeout  
D. Task A times out at 60s → fails permanently (timeout failures don't trigger retries)

<details><summary>Answer</summary>

**B**

- A is incorrect — timeout kills task at 60s regardless of whether it's "hanging" or doing real work.
- **B is correct** —
    - Attempt 1: runs 60s → killed (timeout) → retry
    - Attempt 2 (retry 1/2): runs 60s → killed (timeout) → retry
    - Attempt 3 (retry 2/2): runs 60s → killed (timeout) → FAILED (all retries exhausted)
    
    Task never completes because it needs 90s but is killed at 60s every time. All 3 attempts timeout.
- C is incorrect — timeout is enforced. Cannot override by just running longer.
- D is incorrect — `retry_on_timeout = true` by default. Timeouts DO trigger retries.

**Fix:** Either increase `timeout_seconds` to > 90s, or optimize the code to finish within 60s. </details>

---

## Question 26

A streaming pipeline uses `foreachBatch` to write to 2 tables:

```python
def process(df, batch_id):
    # Write 1: append raw
    df.write.mode("append").saveAsTable("silver.raw_events")
    # Write 2: merge aggregated
    agg = df.groupBy("region").agg(sum("amount").alias("total"))
    agg.createOrReplaceTempView("batch_agg")
    spark.sql("""
        MERGE INTO gold.region_totals t USING batch_agg s
        ON t.region = s.region
        WHEN MATCHED THEN UPDATE SET t.total = t.total + s.total
        WHEN NOT MATCHED THEN INSERT *
    """)

stream.writeStream.foreachBatch(process).option("checkpointLocation", "/cp").start()
```

The stream fails BETWEEN Write 1 and Write 2 (after append succeeds, before MERGE). On automatic retry, what problem occurs?

A. No problem — checkpoint ensures exactly-once  
B. `silver.raw_events` gets DUPLICATE rows (Write 1 re-executes on retry)  
C. `gold.region_totals` gets DOUBLE-counted (MERGE runs twice)  
D. Both B and C

<details><summary>Answer</summary>

**B**

- A is incorrect — foreachBatch is NOT atomic across multiple writes within the function.
- **B is correct** — Failure after Write 1 → checkpoint NOT committed (batch incomplete) → retry re-executes ENTIRE function → Write 1 runs AGAIN → same data appended TWICE to `silver.raw_events`.
- C is incorrect — MERGE is idempotent for this batch (if it didn't execute first time, it runs once on retry). But if it DID partially execute... Actually, since failure was BETWEEN writes, MERGE never ran → runs once on retry → correct for gold. Only silver has duplicates.
- D is incorrect — only Write 1 (append) is non-idempotent.

**Fix:** Make Write 1 idempotent:

- Use MERGE instead of append, OR
- Use `batch_id` as dedup key: `df.withColumn("batch_id", lit(batch_id))` + MERGE with batch_id in condition </details>

---

## Question 27

An engineer has a table with 3 levels of governance:

```sql
-- 1. Row filter: users see only their region's data
-- 2. Column mask on salary: non-HR sees ROUND(salary, -4)  
-- 3. DENY SELECT on table for intern@co.com
```

A new policy is added:

```sql
GRANT SELECT ON TABLE employees TO `intern@co.com`;
```

Can the intern now query the table?

A. Yes — new GRANT overrides the DENY  
B. No — DENY always overrides GRANT, regardless of order  
C. Yes — latest operation wins (GRANT came after DENY)  
D. Depends on whether GRANT is direct or inherited

<details><summary>Answer</summary>

**B**

- A is incorrect — DENY cannot be overridden by GRANT. Ever.
- **B is correct** — DENY > GRANT. Always. Regardless of: (1) order of operations, (2) whether GRANT is direct or inherited, (3) how many GRANTs exist. The ONLY way to restore access: `REVOKE DENY SELECT ON TABLE employees FROM 'intern@co.com'` (remove the DENY itself).
- C is incorrect — no "last writer wins" for permissions.
- D is incorrect — DENY overrides ALL types of GRANT (direct, inherited, group-based).

**To restore access:** Must REVOKE the DENY. Adding more GRANTs is futile.

```sql
REVOKE DENY SELECT ON TABLE employees FROM `intern@co.com`;
```

</details>

---

## Question 28

An engineer has a notebook that creates a Delta table:

```python
df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("region") \
    .saveAsTable("gold.sales_by_region")
```

A colleague later runs:

```sql
ALTER TABLE gold.sales_by_region CLUSTER BY (order_date);
```

What is the state of the table now?

A. Table has BOTH Hive partitioning (region) AND Liquid Clustering (order_date)  
B. Error — cannot add Liquid Clustering to an already-partitioned table  
C. Liquid Clustering replaces the partitioning  
D. Table has Liquid Clustering but partitioning is still physically present

<details><summary>Answer</summary>

**B**

- A is incorrect — cannot have both simultaneously.
- **B is correct** — Liquid Clustering and Hive-style partitioning are MUTUALLY EXCLUSIVE on the same table. A table created with `partitionBy()` cannot later have `CLUSTER BY` added. Must choose one at table creation time.
- C is incorrect — no automatic replacement/migration.
- D is incorrect — error prevents this state.

**Migration path:** Must create a NEW table with `CLUSTER BY`, then copy data:

```sql
CREATE TABLE gold.sales_v2 CLUSTER BY (order_date) AS SELECT * FROM gold.sales_by_region;
```

Then drop old table and rename. </details>

---

## Question 29

An engineer sets up a job with email notifications:

```yaml
email_notifications:
  on_start: ["team@co.com"]
  on_success: ["team@co.com"]
  on_failure: ["oncall@co.com", "team@co.com"]
```

The job has 3 tasks: A → B → C. Task B fails. Task C is skipped. The overall job status is FAILED. Which emails are sent and to whom?

A. on_start to team + on_failure to oncall+team = 2 email events  
B. on_start to team + on_failure to oncall+team + on_success to team (for task A) = 3 events  
C. Only on_failure to oncall+team  
D. on_start + on_failure + an email for each skipped task

<details><summary>Answer</summary>

**A**

- **A is correct** — Job-level notifications:
    - `on_start`: fires when job RUN begins → email to team@co.com ✓
    - `on_success`: fires when job RUN succeeds → NOT fired (job FAILED)
    - `on_failure`: fires when job RUN fails → email to oncall + team ✓
    - Total: 2 notification events (start + failure)
- B is incorrect — `on_success` is JOB-level, not task-level. Individual task success doesn't trigger it.
- C is incorrect — `on_start` also fires.
- D is incorrect — no per-task-skipped notifications in this config.

**Key:** Email notifications are at JOB RUN level (overall status), NOT per-task. Task A succeeding doesn't trigger on_success — only the overall job completing successfully would. </details>

---

## Question 30

An engineer writes:

```python
from pyspark.sql.functions import explode_outer, col

df = spark.createDataFrame([
    (1, ["a", "b"]),
    (2, []),
    (3, None),
], ["id", "tags"])

result = df.select("id", explode_outer("tags").alias("tag"))
```

How many rows and what values?

A. 2 rows: (1,"a"), (1,"b") — empty/null dropped  
B. 4 rows: (1,"a"), (1,"b"), (2,NULL), (3,NULL)  
C. 3 rows: (1,"a"), (1,"b"), (3,NULL)  
D. 5 rows: one per element plus NULLs

<details><summary>Answer</summary>

**B**

- A is incorrect — that's `explode()` behavior (drops empty/null).
- **B is correct** — `explode_outer()` vs `explode()`:
    - id=1: ["a","b"] → 2 rows: (1,"a"), (1,"b")
    - id=2: [] → `explode_outer` KEEPS the row with tag=NULL (explode would drop it)
    - id=3: None → `explode_outer` KEEPS the row with tag=NULL
    - Total: 4 rows
- C is incorrect — empty array [] also produces a NULL row with `explode_outer`.
- D is incorrect — only 4, not 5.

**explode vs explode_outer:**

| |Empty array|NULL array|
|---|---|---|
|`explode`|Row DROPPED|Row DROPPED|
|`explode_outer`|Row KEPT (value=NULL)|Row KEPT (value=NULL)|

</details>

---

## Question 31

An engineer configures two separate jobs to maintain the same pipeline:

**Job 1:** Runs every hour, writes to `silver.orders` (append new data) **Job 2:** Runs daily at 3am, runs `OPTIMIZE silver.orders`

Job 1 has a **table update trigger** on `silver.orders` for a downstream job. After Job 2's OPTIMIZE runs at 3am, what happens?

A. Nothing — OPTIMIZE doesn't trigger downstream  
B. Downstream job triggers (OPTIMIZE creates a new table version)  
C. Error — OPTIMIZE conflicts with streaming writes  
D. OPTIMIZE is blocked because another job writes to the table

<details><summary>Answer</summary>

**B**

- A is incorrect — OPTIMIZE DOES create a new version.
- **B is correct** — OPTIMIZE creates a new Delta version (even though no NEW data was added — it rewrites/compacts files). Table update trigger monitors version changes → fires → downstream job starts unnecessarily (processing "changes" that are just file reorganization, not new data).
- C is incorrect — OPTIMIZE and streaming writes can coexist (Delta handles concurrency).
- D is incorrect — not blocked. Delta supports concurrent operations.

**This is the "noisy trigger" problem from Exam 2 Question 22!** OPTIMIZE triggers downstream jobs even when no new data arrived. Fix: add logic in downstream notebook to check if actual data changed (e.g., compare row counts or max timestamps) before processing. </details>

---

## Question 32

A data engineer writes a complex MERGE with ALL clause types:

```sql
MERGE INTO gold.products t
USING staging.updates s
ON t.product_id = s.product_id
WHEN MATCHED AND s.is_deleted = true THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.last_seen < '2024-01-01' THEN DELETE;
```

Source has 500 rows. Target has 10,000 rows. 200 rows match. Of those 200: 50 have `is_deleted=true`, 150 have `is_deleted=false`. Of the 9,800 unmatched target rows: 3,000 have `last_seen < '2024-01-01'`.

After MERGE, how many rows in target?

A. 10,000 (no net change)  
B. 7,150 (10000 - 50 deleted matched - 3000 deleted by source + 300 inserted)  
C. 7,250  
D. 10,250

<details><summary>Answer</summary>

**C**

Let me calculate step by step:

**Starting:** 10,000 rows in target

**MATCHED (200 target rows have matching source):**

- 50 with is_deleted=true → DELETED from target (-50)
- 150 with is_deleted=false → UPDATED (still exist, just updated) (net 0)

**NOT MATCHED [BY TARGET] (source rows without target match):**

- Source has 500 rows. 200 matched → 300 NOT matched → INSERTED (+300)

**NOT MATCHED BY SOURCE (target rows without source match):**

- 10,000 - 200 = 9,800 unmatched target rows
- 3,000 have last_seen < '2024-01-01' → DELETED (-3,000)
- 6,800 remaining → no action (kept)

**Final:** 10,000 - 50 - 3,000 + 300 = **7,250**

- A is incorrect — significant deletes happen.
- B is incorrect — math error.
- **C is correct** — 10,000 - 50 (matched deletes) - 3,000 (source-unmatched deletes) + 300 (inserts) = 7,250.
- D is incorrect — not accounting for deletes. </details>

---

## Question 33

An engineer runs:

```sql
CREATE TABLE gold.summary
CLUSTER BY (region)
AS SELECT region, SUM(amount) as total
FROM silver.orders
GROUP BY region;
```

Later they run:

```sql
INSERT INTO gold.summary
SELECT region, SUM(amount) FROM silver.new_orders GROUP BY region;
```

The INSERT adds rows with regions that ALREADY EXIST in the table. What is the table state?

A. Existing region rows updated with new totals (automatic dedup by cluster key)  
B. DUPLICATE region rows (old + new rows coexist). Clustering is just data layout, NOT a unique constraint.  
C. Error — cannot insert duplicate clustering key values  
D. New rows replace old rows (UPSERT behavior from CLUSTER BY)

<details><summary>Answer</summary>

**B**

- A is incorrect — CLUSTER BY is NOT a unique constraint. No automatic merge/update.
- **B is correct** — `CLUSTER BY` = physical data LAYOUT optimization only (co-locates similar values for faster queries). It is NOT a primary key, NOT a unique constraint, NOT an upsert mechanism. INSERT adds new rows regardless of existing values.
- C is incorrect — no uniqueness enforcement from clustering.
- D is incorrect — no implicit upsert behavior.

**Common misconception:** CLUSTER BY ≠ GROUP BY ≠ PRIMARY KEY. It's purely about HOW data is physically organized in files for query performance. Multiple rows with same cluster key values = perfectly normal. </details>

---

## Question 34

An engineer needs to read from a Delta table BUT only process rows that were INSERTED (not updated or deleted) since the last run. They use CDF:

```python
changes = spark.read.format("delta") \
    .option("readChangeFeed", "true") \
    .option("startingVersion", last_processed_version + 1) \
    .table("silver.orders") \
    .filter(col("_change_type") == "insert")
```

This works. But the source table does NOT have CDF enabled. What happens?

A. Works — CDF is always available on Delta tables  
B. Error — must enable CDF on source table first (`delta.enableChangeDataFeed = true`)  
C. Returns empty DataFrame (no CDF data exists)  
D. Falls back to reading all rows without change tracking

<details><summary>Answer</summary>

**B**

- A is incorrect — CDF is NOT enabled by default.
- **B is correct** — `readChangeFeed = true` on a table WITHOUT CDF enabled → error: `Change data feed is not enabled for table silver.orders`. Must first run:
    
    ```sql
    ALTER TABLE silver.orders SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
    ```
    
- C is incorrect — error, not empty result.
- D is incorrect — no fallback behavior. Hard error.

**CDF requirement:** Must be EXPLICITLY enabled on the source table BEFORE you can read change feed. And only captures changes AFTER enabling (not retroactive). </details>

---

## Question 35

An engineer notices their streaming job's checkpoint directory is at `/checkpoints/pipeline_v1`. They want to completely change the transformation logic (different columns, different aggregation). They:

1. Stop the stream
2. Change the code completely
3. Restart with SAME checkpoint `/checkpoints/pipeline_v1`

What happens?

A. Stream resumes processing new data with new logic (seamless)  
B. Error — new query plan is incompatible with checkpoint state (different schema/operations)  
C. Stream ignores checkpoint and starts fresh  
D. Works but produces corrupted data (mixing old and new schema)

<details><summary>Answer</summary>

**B**

- A is incorrect — not seamless when query plan fundamentally changes.
- **B is correct** — Structured Streaming checkpoints store the QUERY PLAN (schema, operations, state schema). If new code has incompatible changes (different aggregation keys, different output schema, different stateful operations), checkpoint validation fails: `StreamingQueryException: cannot resume query from checkpoint — schema mismatch`.
- C is incorrect — doesn't ignore checkpoint. Tries to validate against it → fails.
- D is incorrect — error prevents corrupt data.

**When CAN you reuse checkpoint:**

- Adding filter (compatible)
- Adding new output column (usually compatible)
- Changing non-stateful transformation (usually compatible)

**When CANNOT:**

- Changing GROUP BY keys
- Changing window specification
- Changing output schema significantly
- Adding/removing stateful operations

**Fix:** Use NEW checkpoint path + clear/recreate target table. </details>

---

## Question 36

An engineer runs:

```sql
SELECT * FROM gold.orders
WHERE order_date = '2024-03-15'
  AND region IN ('US', 'EU')
  AND amount BETWEEN 100 AND 500;
```

Table has `CLUSTER BY (order_date, region)`. The table has 1000 files total. Approximately how many files does Spark READ?

A. All 1000 (no optimization possible)  
B. ~10-50 (data skipping on BOTH order_date AND region eliminates most files)  
C. ~200 (data skipping on order_date only, region not used)  
D. Exactly 2 (one file per region value)

<details><summary>Answer</summary>

**B**

- A is incorrect — Liquid Clustering enables data skipping.
- **B is correct** — Liquid Clustering on (order_date, region) means: data is co-located by both columns. Min/max statistics on both columns in file metadata → Spark skips files where:
    - `order_date` range doesn't include 2024-03-15, AND
    - `region` values don't include US or EU
    
    Both filters contribute to file pruning → very few files read (perhaps 1-5% of total).
- C is incorrect — Liquid Clustering uses ALL cluster keys for skipping (not just first).
- D is incorrect — files don't map 1:1 to values.

**Note:** `amount BETWEEN 100 AND 500` does NOT benefit from clustering (amount is not a cluster key). But the first two conditions already eliminated most files. </details>

---

## Question 37

A data engineer's job has:

```
Task A (shared cluster) ──→ Task B (shared cluster) ──→ Task C (NEW cluster)
```

Task B uses `dbutils.jobs.taskValues.set("row_count", 50000)`. Task C reads: `dbutils.jobs.taskValues.get(taskKey="B", key="row_count")`.

Task C runs on a DIFFERENT cluster than A and B. Does taskValues still work?

A. No — taskValues only work within the same cluster  
B. Yes — taskValues are stored in the job run metadata, accessible across clusters  
C. No — must use Delta table to pass data between clusters  
D. Yes — but only if clusters are in the same workspace

<details><summary>Answer</summary>

**B**

- A is incorrect — taskValues are NOT cluster-bound.
- **B is correct** — `taskValues` are stored in the Lakeflow Jobs service (run metadata), NOT in Spark/cluster memory. Any task in the same job run can read any other task's values, regardless of which cluster each task uses.
- C is incorrect — Delta tables work but are overkill. taskValues is the native mechanism.
- D is incorrect — same workspace is given (same job = same workspace). The differentiator is cluster, not workspace.

**taskValues architecture:** Stored server-side in the job run context. Cluster-independent. The API call goes to the Jobs service, not to Spark. </details>

---

## Question 38

An engineer creates a table:

```sql
CREATE TABLE silver.events (
    event_id STRING NOT NULL,
    event_time TIMESTAMP NOT NULL,
    payload STRING
);
```

Then attempts:

```sql
ALTER TABLE silver.events ADD CONSTRAINT pk PRIMARY KEY (event_id);
ALTER TABLE silver.events ADD CONSTRAINT unique_time UNIQUE (event_time);
```

Existing data has duplicate `event_time` values. What happens?

A. Both constraints added and enforced; INSERT with duplicates fails going forward  
B. Both constraints added as INFORMATIONAL only; existing duplicates remain, future duplicates also allowed  
C. PRIMARY KEY added (informational); UNIQUE constraint errors because duplicates already exist  
D. Both error — constraints require clean data

<details><summary>Answer</summary>

**B**

- A is incorrect — PK and UNIQUE are NOT enforced in Databricks Delta.
- **B is correct** — In Databricks/Delta Lake, PRIMARY KEY and UNIQUE constraints are **INFORMATIONAL ONLY**:
    - Added successfully regardless of existing data (no validation on ADD)
    - NOT enforced on INSERT/UPDATE (duplicates allowed in the future too)
    - Purpose: query optimizer hints, documentation, BI tool metadata
- C is incorrect — UNIQUE is also informational. No error on duplicates.
- D is incorrect — no validation against existing data.

**Enforced constraints in Delta:** ONLY `NOT NULL` and `CHECK` are enforced. PK, UNIQUE, FOREIGN KEY = informational metadata only. </details>

---

## Question 39

An engineer has a Lakeflow Job that runs a notebook. The notebook takes a `date` parameter. The job is scheduled daily. On Monday, the job fails. On Tuesday, the engineer clicks "Repair Run" for Monday's failed run.

What value does `dbutils.widgets.get("date")` return during the repair?

A. Tuesday's date (current date at repair time)  
B. Monday's date (original run's parameter value is preserved)  
C. Error — parameters not available during repair  
D. Empty string (parameters reset on repair)

<details><summary>Answer</summary>

**B**

- A is incorrect — repair doesn't use current date.
- **B is correct** — Repair Run re-executes with the EXACT SAME parameters as the original run. Monday's run had `date = "Monday's date"` → repair uses that same value. This ensures repair produces the same result as if the original run had succeeded.
- C is incorrect — parameters fully available.
- D is incorrect — parameters preserved, not reset.

**Repair = replay with original context.** Same parameters, same cluster config, same code version (at time of original run). Only difference: failed/skipped tasks re-execute. </details>

---

## Question 40

An engineer has a medallion pipeline. Bronze table receives data from Auto Loader. The engineer notices Bronze has 50,000 small files (100KB each = 5GB total) because source sends many tiny files hourly.

What is the BEST combination to fix this?

A. Run OPTIMIZE manually every hour  
B. Enable `delta.autoOptimize.optimizeWrite = true` on Bronze + let Predictive Optimization handle compaction  
C. Increase Auto Loader's `maxFilesPerTrigger` to batch more files per micro-batch  
D. Switch from Append to Overwrite mode

<details><summary>Answer</summary>

**B**

- A is incorrect — works but manual hourly OPTIMIZE = operational overhead. Not automated.
- **B is correct** — Two-layer fix:
    - `optimizeWrite = true`: Auto Loader's writes produce fewer, larger files from the start (coalesces within each write)
    - Predictive Optimization: automatically runs OPTIMIZE when it detects fragmentation (handles whatever small files still accumulate)
    - Together = self-healing, zero manual intervention.
- C is incorrect — `maxFilesPerTrigger` controls how many SOURCE files are read per batch, but doesn't directly control OUTPUT file size. Could still produce small files if individual source files are tiny.
- D is incorrect — Overwrite destroys historical data. Bronze should be append-only (source of truth).

**Best practice for Bronze:** `autoOptimize` (optimizeWrite + autoCompact) + Predictive Optimization = hands-off file management. </details>

---

## Question 41

An engineer queries:

```sql
SELECT 
    customer_id,
    order_date,
    amount,
    SUM(amount) OVER (
        PARTITION BY customer_id 
        ORDER BY order_date 
        ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ) as rolling_3_sum
FROM gold.orders;
```

For a customer with orders: (Jan 1, $100), (Jan 5, $200), (Jan 10, $150), (Jan 15, $300). What is `rolling_3_sum` for the Jan 15 row?

A. $750 (sum of all 4 orders)  
B. $650 (sum of last 3: $200 + $150 + $300)  
C. $300 (only current row)  
D. $450 (sum of $100 + $200 + $150 — 3 PRECEDING rows)

<details><summary>Answer</summary>

**B**

- A is incorrect — window is only 3 rows (2 preceding + current), not all rows.
- **B is correct** — `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW`:
    - For Jan 15 (row 4): window includes rows 2, 3, 4 (2 preceding + current)
    - Row 2: $200 + Row 3: $150 + Row 4 (current): $300 = **$650**
- C is incorrect — includes 2 preceding rows too.
- D is incorrect — "2 PRECEDING AND CURRENT ROW" = 3 rows total (not 3 preceding = 4 rows).

**Frame specification:**

- `2 PRECEDING AND CURRENT ROW` = 3 rows total (current + 2 before)
- `3 PRECEDING AND CURRENT ROW` = 4 rows total
- `UNBOUNDED PRECEDING AND CURRENT ROW` = all rows from start to current (running total) </details>

---

## Question 42

A team uses Databricks Repos. Engineer A pushes a commit. Engineer B (same branch, same repo) hasn't pulled yet. Engineer B makes changes to the SAME file and tries to commit.

What happens?

A. Commit succeeds — Databricks auto-merges  
B. Commit succeeds locally, but push will fail with conflict  
C. Commit fails — Databricks detects unpulled remote changes  
D. Commit succeeds AND push succeeds (last writer wins)

<details><summary>Answer</summary>

**B**

- A is incorrect — Databricks cannot auto-merge (merging requires external Git tool).
- **B is correct** — Commit is LOCAL only (doesn't interact with remote). Commit succeeds. When Engineer B tries to PUSH → Git detects remote has commits not in local history → **push rejected** (non-fast-forward). Must PULL first → likely causes conflict → must resolve in external Git tool (Databricks can't merge).
- C is incorrect — commit doesn't check remote. It's purely local.
- D is incorrect — push fails if remote has diverged.

**Workflow to fix:**

1. Pull (may show conflict notification)
2. Resolve conflict in external Git tool (GitHub, etc.)
3. Push resolved version </details>

---

## Question 43

A data engineer writes a notebook that runs on a **Serverless** cluster:

```python
# Cell 1
spark.conf.set("spark.sql.shuffle.partitions", "500")

# Cell 2
df = spark.table("silver.orders")
result = df.groupBy("region").count()
result.show()
```

What happens?

A. Works normally — shuffle.partitions set to 500  
B. Error in Cell 1 — cannot set Spark configs on Serverless  
C. Cell 1 silently ignored; Cell 2 uses Databricks-managed default (config not user-accessible)  
D. Works but performance is worse than default (Serverless auto-tunes better)

<details><summary>Answer</summary>

**C**

- A is incorrect — Serverless restricts many Spark configs.
- B is incorrect — may not throw an error, but silently ignores.
- **C is correct** — Serverless compute: many `spark.conf.set()` calls are **silently ignored** (no error, no effect). Databricks manages these configs internally for optimal performance. `shuffle.partitions` is one such managed config — Serverless auto-tunes it with AQE. User setting has no effect.
- D is incorrect — Serverless auto-tuning is generally better than static values.

**Serverless limitations:**

- Many Spark configs not user-settable (silently ignored)
- No custom native libraries / init scripts
- Python + SQL only (no Scala, no R)
- Trade-off: less control, but zero-management + auto-optimized </details>

---

## Question 44

An engineer creates a STREAMING TABLE in SDP and a downstream MATERIALIZED VIEW:

```sql
CREATE OR REFRESH STREAMING TABLE silver.orders
AS SELECT * FROM STREAM read_files('/landing/orders/');

CREATE OR REFRESH MATERIALIZED VIEW gold.daily_revenue AS
SELECT order_date, SUM(amount) as total
FROM silver.orders
GROUP BY order_date;
```

New data arrives in `/landing/orders/`. After a pipeline refresh:

- `silver.orders` processes NEW files only (incremental)
- What about `gold.daily_revenue`?

A. Also incremental — only aggregates new rows  
B. FULL recomputation — re-reads all of silver.orders and recomputes all aggregations  
C. Incremental if possible (only affected date partitions recomputed); full if needed  
D. Error — MV cannot depend on streaming table

<details><summary>Answer</summary>

**C**

- A is incorrect — Materialized Views don't simply "add" to aggregations (what if existing dates got new data?).
- B is incorrect — not always full recomputation. SDP optimizes.
- **C is correct** — SDP engine determines whether incremental or full refresh is needed:
    - If new data only adds new dates → can incrementally compute just those dates
    - If new data adds to existing dates → must recompute affected dates
    - Engine optimizes to minimize recomputation
    
    This is the key advantage of MV in SDP: the engine DECIDES the optimal refresh strategy.
- D is incorrect — MV CAN depend on streaming tables within same pipeline.

**Streaming Table vs Materialized View in SDP:**

- Streaming Table: ALWAYS incremental (append-only processing)
- Materialized View: SMART refresh (engine decides incremental vs full per partition/group) </details>

---

## Question 45

Final boss question. A production environment has:

```
Job: daily_pipeline (runs at 6am)
├── Task 1: ingest (Auto Loader, availableNow=True)
├── Task 2: transform (depends on Task 1, shared cluster)
├── Task 3: quality_check (depends on Task 2)
│   └── Sets taskValue: quality_score = 0.87
├── Condition Task: evaluates {{tasks.quality_check.values.quality_score}} >= 0.95
│   ├── TRUE branch: Task 5 (publish to gold)
│   └── FALSE branch: Task 6 (alert + write to quarantine)
└── Task 7: cleanup (depends on Task 5 OR Task 6, runs always)
```

Today's run: Tasks 1-3 succeed. Quality score = 0.87 < 0.95. Condition evaluates to FALSE. What are ALL task statuses?

A. T1=✓, T2=✓, T3=✓, Condition=✓, T5=Skipped, T6=✓, T7=✓  
B. T1=✓, T2=✓, T3=✓, Condition=✓, T5=Skipped, T6=✓, T7=Skipped (depends on T5 which was skipped)  
C. T1=✓, T2=✓, T3=✓, Condition=Failed, T5=Skipped, T6=Skipped, T7=Skipped  
D. T1=✓, T2=✓, T3=✓, Condition=✓, T5=✓, T6=Skipped, T7=✓

<details><summary>Answer</summary>

**A**

- **A is correct** —
    - T1, T2, T3: all succeed ✓
    - Condition: evaluates successfully (regardless of TRUE/FALSE result) → **Succeeded** ✓
    - T5 (TRUE branch): condition chose FALSE → T5 = **Skipped**
    - T6 (FALSE branch): condition chose FALSE → T6 **runs** → Succeeded ✓
    - T7 (depends on T5 OR T6): configured to run if EITHER dependency succeeds. T6 succeeded → T7 **runs** ✓
- B is incorrect — T7 depends on T5 OR T6 (not AND). T6 succeeded → T7 runs.
- C is incorrect — Condition succeeded (it evaluated correctly). FALSE result ≠ task failure.
- D is incorrect — T5 is on TRUE branch, condition was FALSE → T5 skipped.

**Key takeaways:**

1. Condition task SUCCEEDS when it evaluates without error (regardless of true/false result)
2. Unchosen branch = Skipped
3. "depends on X OR Y" (run_if: AT_LEAST_ONE_SUCCESS) → runs if either dependency succeeds </details>

---

## 📊 FINAL ANSWER KEY — Exam 5 (Ultra)

| Question | Answer | Core Concept |
|---|---|---|
| 1 | B | For Each max_concurrency math |
| 2 | B | rescuedDataColumn type mismatch |
| 3 | B | DENY scope (per-object, not siblings) |
| 4 | D | sample() non-deterministic without seed |
| 5 | B | outputMode("update") requires aggregation |
| 6 | B | VACUUM + time travel window |
| 7 | B | Bundle deploy = declarative (overwrites UI changes) |
| 8 | B | Column mask + COUNT DISTINCT (hash preserves cardinality) |
| 9 | A | CDF postimage ⊂ version snapshot |
| 10 | B | Cannot mix batch read + writeStream |
| 11 | C | CLUSTER BY: both keys = maximum skipping |
| 12 | D | SDP: FULL REFRESH + incremental |
| 13 | B | when() chain + NULL = falls through all |
| 14 | B | OPTIMIZE is idempotent |
| 15 | B | Widget defaults = interactive/job dual pattern |
| 16 | B | MERGE NOT MATCHED BY SOURCE = sync/delete |
| 17 | B | One trigger type per job only |
| 18 | B | Delta stream source + DELETE = error |
| 19 | B | ARRAY_AGG (dupes) vs COLLECT_SET (unique) |
| 20 | C | AQE uses shuffle.partitions as starting point |
| 21 | B | CDF not retroactive |
| 22 | A | QUALIFY filters after window computation |
| 23 | C | addNewColumns = auto restart (brief interruption) |
| 24 | B | Secrets redacted even in f-strings |
| 25 | B | Timeout < execution time = repeated timeout on all retries |
| 26 | B | foreachBatch: append non-idempotent on retry |
| 27 | B | DENY cannot be overridden by GRANT |
| 28 | B | partitionBy + CLUSTER BY mutually exclusive |
| 29 | A | Job notifications are run-level, not task-level |
| 30 | B | explode_outer keeps NULL/empty rows |
| 31 | B | OPTIMIZE triggers table update trigger |
| 32 | C | Complex MERGE math (all clause types) |
| 33 | B | CLUSTER BY ≠ unique constraint |
| 34 | B | CDF must be explicitly enabled first |
| 35 | B | Incompatible checkpoint = error |
| 36 | B | Multi-column clustering = compound file pruning |
| 37 | B | taskValues = server-side, cluster-independent |
| 38 | B | PK + UNIQUE = informational only |
| 39 | B | Repair preserves original parameters |
| 40 | B | autoOptimize + Predictive Optimization combo |
| 41 | B | Window frame: 2 PRECEDING + CURRENT = 3 rows |
| 42 | B | Commit local → push fails if remote diverged |
| 43 | C | Serverless ignores Spark config silently |
| 44 | C | MV in SDP: smart refresh (incremental when possible) |
| 45 | A | Full DAG: condition + branches + OR dependency |

---

## 🏆 COMPLETE SUMMARY

| Exam | Questions | Difficulty | Target to pass real exam |
|---|---|---|---|
| Exam 1 (easy) | 45 | ⭐ | 90% |
| Exam 2 (Hard) | 45 | ⭐⭐⭐⭐ | 60-65% |
| Exam 3 (Hard) | 45 | ⭐⭐⭐⭐ | 60-65% |
| Exam 4 (Edge cases)| 45 | ⭐⭐⭐⭐ | 60-65% |
| **Exam 5 (Ultra)** | **45** | **⭐⭐⭐⭐⭐** | **55-60%** |

