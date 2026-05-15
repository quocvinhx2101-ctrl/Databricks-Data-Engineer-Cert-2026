# 📝 HARD MOCK EXAM 2 — Databricks DE Associate 

## Question 1

A data engineer has an Auto Loader pipeline ingesting JSON files. The pipeline has been running for 3 months. A new upstream system starts sending files with 2 additional columns. The engineer wants the stream to **continue without interruption** and capture the new columns for later analysis without modifying the existing table schema immediately.

Which configuration achieves this?

A. `cloudFiles.schemaEvolutionMode = "addNewColumns"`  
B. `cloudFiles.schemaEvolutionMode = "rescue"` with `rescuedDataColumn = "_rescued_data"`  
C. `cloudFiles.schemaEvolutionMode = "none"` with `rescuedDataColumn = "_rescued_data"`  
D. `cloudFiles.schemaEvolutionMode = "failOnNewColumns"`

<details><summary>Answer</summary>

**B**

- A is incorrect — `addNewColumns` **STOPS** the stream temporarily to update the schema, then restarts. The requirement is "continue without interruption."
- **B is correct** — `rescue` mode: stream continues uninterrupted. New columns go into the `_rescued_data` JSON column. The table schema DOES NOT change. Data is captured for later analysis.
- C is incorrect — `none` + `rescuedDataColumn`: mode `none` silently **ignores** new columns. `rescuedDataColumn` only captures TYPE mismatches, NOT extra columns when mode=none. Subtle trap!
- D is incorrect — `failOnNewColumns` makes the stream CRASH. Opposite of the requirement.

**Trap:** Many people mistake C because they think `rescuedDataColumn` always catches everything. But the behavior depends on `schemaEvolutionMode`. With mode=`none`, extra columns are DROPPED before the rescue column can capture them. </details>

---

## Question 2

A job has the following DAG:

```
extract_A (3 min) ──┐
                    ├──► join_AB (20 min) ──► validate ──► publish
extract_B (3 min) ──┘
```

`extract_A` and `extract_B` use a **shared job cluster**. `join_AB` uses a **separate job cluster with 16 workers**.

The job consistently takes 26 minutes total. The engineer wants to reduce it to under 15 minutes. `join_AB` accounts for 77% of runtime. Which approach is MOST cost-effective?

A. Double the shared cluster size for extract tasks  
B. Increase `join_AB` cluster to 32 workers  
C. Add `broadcast()` hint in `join_AB` if one source is small, and set `spark.sql.shuffle.partitions` based on data volume  
D. Switch all tasks to Serverless compute

<details><summary>Answer</summary>

**C**

- A is incorrect — extract tasks only take 3 mins (12%). Doubling them might save 1.5 mins. Does not meet the target.
- B is incorrect — doubling workers from 16→32 helps but is EXPENSIVE and not guaranteed to halve the time (Amdahl's law). If the bottleneck is shuffle/skew, more workers help little.
- **C is correct** — Most cost-effective: broadcast join eliminates shuffle entirely for 1 side (if applicable). Tuning shuffle.partitions ensures optimal partition sizes. Zero additional cost — just changing code logic.
- D is incorrect — Serverless has faster startup but not inherently faster execution for heavy joins. And you lose control over cluster sizing.

**Key insight:** Optimization (broadcast, partition tuning) > brute-force scaling. The exam often tests you on choosing "tune code/config" over "add more hardware." </details>

---

## Question 3

An Automation Bundle defines:

```yaml
variables:
  catalog:
    default: dev_catalog
targets:
  prod:
    variables:
      catalog: prod_catalog
```

The CI/CD pipeline runs: `databricks bundle deploy --target prod --var="catalog=hotfix_catalog"`

What value does `${var.catalog}` resolve to?

A. `dev_catalog`  
B. `prod_catalog`  
C. `hotfix_catalog`  
D. Error — cannot override target variables via CLI

<details><summary>Answer</summary>

**C**

- A is incorrect — default has lowest priority.
- B is incorrect — target override loses to CLI flag.
- **C is correct** — Resolution priority: **CLI flag** (highest) > target override > variable default. `--var="catalog=hotfix_catalog"` wins over everything.
- D is incorrect — CLI override is valid and supported.

**Priority chain:** CLI `--var` > `targets.X.variables` > `variables.X.default` </details>

---

## Question 4

A data engineer's notebook contains:

```python
df = spark.read.table("silver.orders")  # 500M rows
result = df.filter(col("region") == "US").groupBy("product_id").agg(sum("amount"))
result.collect()
```

The job fails with Driver OOM. The engineer changes to:

```python
result.write.format("delta").mode("overwrite").saveAsTable("gold.us_product_revenue")
```

This fix works. **Why?**

A. `saveAsTable` uses less memory than `collect`  
B. `collect()` pulls all aggregated result rows to the driver; `saveAsTable` keeps data distributed on workers  
C. `saveAsTable` automatically increases driver memory  
D. `write` operations bypass the driver entirely

<details><summary>Answer</summary>

**B**

- A is incorrect — technically true but vague. The REASON matters: where data flows.
- **B is correct** — `.collect()` brings ALL result rows to the single driver JVM → OOM if the result is large. `.saveAsTable()` writes directly from executors to storage → data never touches the driver.
- C is incorrect — saveAsTable doesn't change memory settings.
- D is incorrect — the driver still coordinates the write (creates transaction log entry), but DATA doesn't flow through it.

**Nuance:** Even after filter+groupBy, if there are millions of unique product_ids, the aggregated result can still be GBs → driver OOM on collect. The data must stay distributed. </details>

---

## Question 5

A streaming Auto Loader pipeline uses `trigger(availableNow=True)` and runs as a Lakeflow Job scheduled every hour. Between runs, 10,000 new files arrive. The job processes all files and stops. Next hour, 10,000 more files arrive.

A colleague suggests changing to `trigger(processingTime="60 seconds")` with a continuously-running job. Which statement is TRUE about this trade-off?

A. `availableNow` processes files faster because it uses a single large batch  
B. Continuous trigger provides lower latency but costs more due to always-on compute; `availableNow` is more cost-effective for hourly batch patterns  
C. They produce identical results with identical costs  
D. `availableNow` cannot handle 10,000 files — it's limited to small batches

<details><summary>Answer</summary>

**B**

- A is incorrect — `availableNow` actually uses MULTIPLE optimal-sized micro-batches (not one huge batch). It's efficient, not faster per-file.
- **B is correct** — Continuous = always-on cluster (pay 24/7) but sub-minute latency. `availableNow` = cluster only runs during the job (pay ~minutes/hour) but data is up to 1 hour stale. Trade-off: latency vs cost.
- C is incorrect — costs are very different (24/7 vs intermittent).
- D is incorrect — `availableNow` handles any number of files (splits into batches internally).

**Exam insight:** When the exam asks "which is better" between streaming modes → the answer depends on the latency requirement vs cost budget. </details>

---

## Question 6

A table `silver.events` has a row filter applied:

```sql
CREATE FUNCTION region_filter(r STRING) RETURNS BOOLEAN
RETURN is_account_group_member('global') OR (is_account_group_member('us') AND r = 'US');

ALTER TABLE silver.events SET ROW FILTER region_filter ON (region);
```

A user in ONLY the `us` group runs:

```sql
SELECT region, COUNT(*) FROM silver.events GROUP BY region;
```

What does the result show?

A. All regions with their counts  
B. Only one row: `region = 'US'` with its count  
C. Error — cannot GROUP BY on filtered column  
D. All regions but counts are masked to 0 for non-US

<details><summary>Answer</summary>

**B**

- A is incorrect — row filter restricts ALL visible rows. Non-US rows are invisible.
- **B is correct** — The user can only see rows where `region = 'US'`. GROUP BY on visible data → only one group exists. Result: a single row showing the US count.
- C is incorrect — no restriction on operations. Filter is transparent.
- D is incorrect — a row filter doesn't mask values. It completely HIDES rows. Other regions don't appear at all.

**Key:** A row filter is like a permanent invisible WHERE clause. The user literally cannot know other regions exist. </details>

---

## Question 7

A Lakeflow Job has:

- `max_concurrent_runs = 1`
- Table update trigger on `silver.orders`
- Scheduled trigger: daily at 6am (safety net)

At 2:00am, `silver.orders` updates → job starts running.  
At 2:15am, `silver.orders` updates AGAIN (another upstream write).  
At 6:00am, the scheduled trigger fires. The job from 2:00am is still running.

How many total job runs occur?

A. 3 (one for each trigger event)  
B. 2 (2:00am run + 6:00am run)  
C. 1 (only the 2:00am run; others are skipped)  
D. 2 (2:00am run + 2:15am queued, 6:00am skipped)

<details><summary>Answer</summary>

**C**

- A is incorrect — `max_concurrent_runs = 1` prevents concurrent execution.
- B is incorrect — the 6:00am trigger also fires during an active run → skipped.
- **C is correct** — The 2:00am run starts. The 2:15am trigger fires but a run is active → **SKIPPED** (not queued!). The 6:00am trigger fires but STILL running → **SKIPPED**. Only 1 run total.
- D is incorrect — runs are SKIPPED, not QUEUED. `max_concurrent_runs = 1` = drop new triggers if busy.

**Critical trap:** Skipped runs are LOST. They don't queue. If the 2:15am data was important, it won't be processed until the NEXT trigger fires (after the current run completes). </details>

---

## Question 8

A PySpark notebook contains:

```python
from pyspark.sql.functions import col

df = spark.table("bronze.orders")
filtered = df.filter(col("status") == "active" & col("amount") > 100)
```

This code throws: `TypeError: unsupported operand type(s) for &: 'str' and 'Column'`. What is the fix?

A. Use `and` instead of `&`  
B. Add parentheses: `(col("status") == "active") & (col("amount") > 100)`  
C. Use `.where()` instead of `.filter()`  
D. Cast `"active"` to a Column: `col("status") == col("active")`

<details><summary>Answer</summary>

**B**

- A is incorrect — Python `and` CANNOT be used with Column objects (raises "ambiguous truth value" error).
- **B is correct** — Operator precedence: `&` binds tighter than `==`. Without parentheses: `"active" & col("amount")` is evaluated first (string & Column = TypeError). Parentheses fix the evaluation order.
- C is incorrect — `.where()` is an alias for `.filter()`. The same error occurs.
- D is incorrect — `col("active")` looks for a COLUMN named "active", not the string value.

**This is a VERY common exam question.** Remember: PySpark compound conditions ALWAYS need `()` around each condition when using `&`, `|`, `~`. </details>

---

## Question 9

A data engineer runs VACUUM on a Delta table with 7-day retention:

```sql
VACUUM gold.sales RETAIN 168 HOURS;
```

After VACUUM completes, which statement is TRUE?

A. Time travel to any version is still available  
B. `SELECT * FROM gold.sales VERSION AS OF 3` will fail if version 3 is older than 7 days  
C. All historical data is permanently deleted  
D. VACUUM only removes the transaction log entries, not data files

<details><summary>Answer</summary>

**B**

- A is incorrect — VACUUM deletes old data files → time travel to versions referencing those files FAILS.
- **B is correct** — Files backing version 3 may have been deleted by VACUUM if version 3 > 7 days old. The query fails with a "file not found" error.
- C is incorrect — VACUUM only removes UNREFERENCED files (not needed by the current version). Current data remains intact.
- D is incorrect — VACUUM removes DATA files (Parquet), not the transaction log. Log entries remain (`DESCRIBE HISTORY` still shows old versions, but querying them fails).

**Subtle point:** `DESCRIBE HISTORY` still shows ALL versions. But QUERYING old versions fails if VACUUM deleted their backing files. Log ≠ data. </details>

---

## Question 10

An engineer creates a Lakeflow Connect standard connector to PostgreSQL. The source table `orders` has 200M rows and receives ~5000 new/updated rows per hour.

Which ingestion mode should they choose?

A. Snapshot mode (full copy every hour)  
B. Incremental mode with CDC  
C. Append-only mode  
D. Manual JDBC extraction scheduled hourly

<details><summary>Answer</summary>

**B**

- A is incorrect — copying 200M rows every hour for 5000 changes = 99.997% wasted work. Extremely inefficient.
- **B is correct** — Incremental CDC: only transfers ~5000 changed rows/hour. Captures inserts AND updates. Most efficient for this pattern.
- C is incorrect — Append-only captures NEW rows but MISSES updates to existing rows. If orders get status changes (shipped, cancelled), those would be lost.
- D is incorrect — A JDBC notebook works but requires manual coding of CDC logic, error handling, and monitoring. Lakeflow Connect handles all this automatically.

**Decision rule:** Large table + few changes + updates matter → Incremental CDC. </details>

---

## Question 11

A For Each task iterates over `["US", "EU", "APAC"]`. The `US` iteration completes in 5 minutes. The `EU` iteration fails after 3 minutes. The `APAC` iteration completes in 4 minutes.

The downstream `publish` task depends on the For Each task. What is the FINAL state?

A. US=Succeeded, EU=Failed, APAC=Cancelled, publish=Skipped  
B. US=Succeeded, EU=Failed, APAC=Succeeded, For Each=Failed, publish=Skipped  
C. US=Succeeded, EU=Failed, APAC=Skipped, publish=Skipped  
D. All iterations retry until EU succeeds

<details><summary>Answer</summary>

**B**

- A is incorrect — APAC is NOT cancelled. Iterations are **independent** — EU failing doesn't stop APAC.
- **B is correct** — Each iteration runs independently. US ✓, EU ✗, APAC ✓. But For Each OVERALL = Failed (because at least 1 iteration failed). publish depends on For Each → publish = Skipped.
- C is incorrect — APAC is NOT skipped. It has no dependency on EU. It continues and completes.
- D is incorrect — no automatic retry of iterations (unless retry is configured on the nested task).

**Key insight:** For Each iterations are INDEPENDENT (one fails ≠ others stop). But For Each OVERALL fails if ANY iteration fails → downstream is skipped. </details>

---

## Question 12

A data engineer needs to convert an existing **managed** table to an **external** table at a new location. Which approach is correct?

A. `ALTER TABLE catalog.schema.t SET LOCATION 'abfss://...'`  
B. `ALTER TABLE catalog.schema.t CONVERT TO EXTERNAL`  
C. Deep clone the table to the external location, then drop the original managed table  
D. Simply drop and recreate with LOCATION clause (data auto-migrates)

<details><summary>Answer</summary>

**C**

- A is incorrect — `SET LOCATION` cannot convert managed → external in Databricks UC.
- B is incorrect — The `CONVERT TO EXTERNAL` command doesn't exist.
- **C is correct** — Must: (1) `CREATE TABLE ext_t DEEP CLONE managed_t LOCATION 'abfss://...'` (copies data to new location), (2) `DROP TABLE managed_t` (removes original). No single-command conversion exists.
- D is incorrect — DROP managed table **DELETES data**. Can't recreate from deleted data. Must clone FIRST, then drop.

**Order matters:** Copy first → then delete. Never delete before copying. </details>

---

## Question 13

Which is TRUE about the `Shared` access mode for clusters?

A. Multiple users can use the cluster, and RDD/SparkContext APIs are fully available  
B. Multiple users can use the cluster, but RDD/SparkContext APIs are blocked  
C. Only one user can use the cluster at a time with full API access  
D. UC governance is not enforced on Shared mode clusters

<details><summary>Answer</summary>

**B**

- A is incorrect — Shared mode BLOCKS RDD/SparkContext for security isolation between users.
- **B is correct** — Shared mode: multi-user, UC enforced, but RDD API is blocked (no `sc.parallelize()`, no `spark.sparkContext`). Trade-off for multi-tenancy security.
- C is incorrect — that describes Single User mode.
- D is incorrect — Shared mode HAS full UC governance enforcement.

**Access modes recap:** Shared=multi-user+no RDD, Single User=one user+full API, No Isolation=legacy+no UC (avoid). </details>

---

## Question 14

A pipeline reads from a REST API that returns paginated JSON (100 records per page, 50,000 total records). No Lakeflow Connect connector exists for this API. The engineer needs this to run daily.

Which architecture is recommended?

A. Auto Loader monitoring the API endpoint  
B. Custom Python notebook using `requests` library with pagination logic, scheduled via Lakeflow Jobs  
C. COPY INTO from the REST API URL  
D. Lakeflow Connect managed connector with custom endpoint configuration

<details><summary>Answer</summary>

**B**

- A is incorrect — Auto Loader reads FILES from cloud storage. Cannot hit HTTP APIs.
- **B is correct** — Custom notebook: call API with pagination → collect all pages → create DataFrame → write to Delta table. Schedule with Lakeflow Jobs for daily execution.
- C is incorrect — COPY INTO reads files from storage paths. Cannot call REST APIs.
- D is incorrect — Lakeflow Connect only supports listed connectors. Cannot configure custom arbitrary endpoints.

**Rule:** Unsupported source = custom notebook code. Always a last resort. </details>

---

## Question 15

Table `bronze.events` has 2 billion rows. The engineer runs:

```sql
SELECT customer_id, COUNT(*) as event_count
FROM bronze.events
GROUP BY customer_id
```

Spark UI shows: all tasks complete in ~5 seconds EXCEPT one task that runs for 45 minutes. The AQE skew join setting is already enabled.

Why doesn't AQE fix this?

A. AQE is disabled on this cluster  
B. AQE skew handling only applies to JOIN operations, not GROUP BY aggregations  
C. The data is not actually skewed  
D. AQE requires explicit hints to activate

<details><summary>Answer</summary>

**B**

- A is incorrect — the prompt says "AQE skew join setting already enabled."
- **B is correct** — `spark.sql.adaptive.skewJoin.enabled` specifically handles **JOIN skew** (splits skewed partition during shuffle join). It does NOT help GROUP BY skew. For aggregation skew, need to: increase `shuffle.partitions`, or manually salt the key, or use two-stage aggregation.
- C is incorrect — 1 task taking 45min vs 5s = clear skew.
- D is incorrect — AQE doesn't need hints (it's automatic).

**Advanced insight:** AQE skew handling = only for JOINs. Aggregation skew = different problem, different solution. </details>

---

## Question 16

An engineer commits changes in Databricks Repos and forgets to push. A colleague checks the same repo in their workspace. Can they see the changes?

A. Yes — commits are automatically synced across workspaces  
B. No — the commit is local to the engineer's workspace until pushed to remote  
C. Yes — if they're on the same branch  
D. Yes — after refreshing their workspace

<details><summary>Answer</summary>

**B**

- A is incorrect — Databricks Repos DOES NOT auto-sync between workspaces.
- **B is correct** — Commit = saved LOCALLY in the workspace only. Push = uploads to the remote Git repo. Without a push, no one else sees the changes.
- C is incorrect — being on the same branch doesn't help if the commit never reaches the remote.
- D is incorrect — refresh pulls from the REMOTE. If it was never pushed, there is nothing to pull.

**Remember:** Commit ≠ Push. Two separate steps. Commit = local snapshot. Push = share with the world. </details>

---

## Question 17

A data quality check in SDP uses:

```sql
CONSTRAINT valid_email EXPECT (email IS NOT NULL)
```

100 rows are processed. 3 rows have NULL email. What happens?

A. Pipeline fails immediately  
B. 3 rows are dropped, 97 rows proceed  
C. All 100 rows proceed; a metric records 97% pass rate  
D. The 3 rows are quarantined to a separate error table

<details><summary>Answer</summary>

**C**

- A is incorrect — that's `ON VIOLATION FAIL UPDATE` behavior.
- B is incorrect — that's `ON VIOLATION DROP ROW` behavior.
- **C is correct** — `EXPECT(...)` WITHOUT any `ON VIOLATION` clause = **log metric only**. ALL rows pass through (including the 3 nulls). A data quality metric records 97/100 = 97% compliance.
- D is incorrect — no quarantine feature in base EXPECT.

**This is the #1 EXPECT trap:** No `ON VIOLATION` clause = soft constraint = log only, keep everything. </details>

---

## Question 18

A table has both a column mask AND a row filter:

```sql
-- Row filter: only see rows where department = user's department
-- Column mask: salary shows as NULL for non-HR users
```

A finance user (department='Finance', NOT in HR group) runs:

```sql
SELECT department, AVG(salary) FROM employees GROUP BY department
```

What happens?

A. Sees all departments with real average salaries  
B. Sees only Finance department, with NULL average salary  
C. Sees only Finance department, with real average salary  
D. Error — cannot aggregate masked columns

<details><summary>Answer</summary>

**B**

- A is incorrect — the row filter limits to Finance only. Cannot see other departments.
- **B is correct** — Row filter applies FIRST: only Finance rows are visible. Then column mask: salary = NULL for non-HR users. AVG(NULL, NULL, ...) = NULL. Result: one row, Finance department, NULL average.
- C is incorrect — salary is MASKED to NULL for this user. AVG of NULLs = NULL.
- D is incorrect — no error. Aggregation on a masked column works, it just returns a NULL result.

**Execution order:** Row filter (which rows) → Column mask (which values) → Query (operates on filtered+masked data). </details>

---

## Question 19

Which statement about `databricks bundle deploy` is TRUE?

A. It validates syntax, deploys resources, AND triggers a job run  
B. It syncs code files to workspace AND creates/updates resources (jobs, pipelines), but does NOT trigger execution  
C. It only uploads code files; resources must be created separately via UI  
D. It requires the target workspace to have no existing resources with the same names

<details><summary>Answer</summary>

**B**

- A is incorrect — deploy DOES NOT run jobs. Need a separate `databricks bundle run` command.
- **B is correct** — Deploy = (1) sync files (notebooks, scripts) to workspace + (2) create/update resources (jobs, pipelines, cluster configs). No execution is triggered.
- C is incorrect — deploy handles BOTH files AND resources.
- D is incorrect — deploy can UPDATE existing resources (uses a state file to track). Doesn't require a clean slate.

**Critical distinction:** `deploy` ≠ `run`. Deploy = "put things in place." Run = "trigger execution." </details>

---

## Question 20

A Delta table has these properties:

- 500 small files (1MB each = 500MB total)
- Predictive Optimization is enabled
- Liquid Clustering is configured with `CLUSTER BY (customer_id)`

Which AUTOMATIC maintenance action will Predictive Optimization perform?

A. Only VACUUM (remove old files)  
B. Only OPTIMIZE (compact small files)  
C. OPTIMIZE with Liquid Clustering (compact AND reorganize by customer_id)  
D. Nothing — Predictive Optimization doesn't work with Liquid Clustering

<details><summary>Answer</summary>

**C**

- A is incorrect — VACUUM removes unreferenced old files. These 500 files are CURRENT (referenced by the latest version). VACUUM won't help here.
- B is incorrect — partial answer. OPTIMIZE alone just compacts.
- **C is correct** — When Predictive Optimization runs OPTIMIZE on a table with Liquid Clustering, it performs compaction AND applies the clustering layout (reorganizes data by customer_id). They work together.
- D is incorrect — they work together perfectly. Predictive Optimization triggers OPTIMIZE → OPTIMIZE respects Liquid Clustering config.

**Insight:** OPTIMIZE on a Liquid Clustered table = compact + cluster. They're complementary features. </details>

---

## Question 21

An engineer writes a JDBC partitioned read:

```python
df = spark.read.jdbc(
    url=jdbc_url,
    table="orders",
    column="order_id",
    lowerBound=1,
    upperBound=10000000,
    numPartitions=10,
    properties=props
)
```

The source table has 10M rows with `order_id` from 1 to 10,000,000. However, 8M rows have `order_id` between 1 and 2,000,000 (data is NOT uniformly distributed).

What problem occurs?

A. Error — bounds must match actual data distribution  
B. Data skew — partition 1 gets 8M rows while partitions 2-10 share 2M rows  
C. Data duplication — some rows appear in multiple partitions  
D. No problem — Spark auto-rebalances partitions after read

<details><summary>Answer</summary>

**B**

- A is incorrect — no error. Spark simply divides the range evenly: [1-1M], [1M-2M], ..., [9M-10M].
- **B is correct** — Spark splits the range uniformly: each partition gets a 1M range. But data is concentrated in the first 2M IDs → partitions 1-2 get 8M rows total, partitions 3-10 get 2M total. Severe skew!
- C is incorrect — no duplication. Ranges are non-overlapping.
- D is incorrect — Spark DOES NOT rebalance after JDBC read. What you get = what you process.

**Fix:** Use a more uniformly-distributed column as the partition key (e.g., hash), or manually specify predicates with the `predicates=` parameter. </details>

---

## Question 22

A table `gold.metrics` is used by a BI dashboard refreshed every 5 minutes. The table's source data changes ~10 times per day. Current setup: a Lakeflow Job with table update trigger refreshes `gold.metrics` whenever `silver.events` changes.

Problem: OPTIMIZE runs on `silver.events` at 3am daily → triggers an unnecessary refresh of `gold.metrics` (no actual new data).

What is the BEST solution?

A. Remove the table update trigger and use only a scheduled trigger  
B. Set `min_time_between_triggers` very high (e.g., 6 hours)  
C. Keep table update trigger + add logic in the notebook to check if actual data changed before processing  
D. Disable Predictive Optimization on `silver.events`

<details><summary>Answer</summary>

**C**

- A is incorrect — removing the table update trigger loses the real-time benefit (data changes at unpredictable times).
- B is incorrect — a 6-hour throttle means real data changes could wait 6 hours to be processed. Defeats the purpose.
- **C is correct** — Best of both worlds: trigger fires on OPTIMIZE (can't prevent), but notebook code checks `DESCRIBE HISTORY` or uses CDF to verify actual new data exists before doing expensive refresh. If no real changes → exit early (minimal cost).
- D is incorrect — disabling Predictive Optimization loses automatic maintenance benefits.

**Real-world pattern:** Table update triggers are "noisy" (fire on OPTIMIZE). Production pipelines add idempotency checks inside the job to handle false triggers gracefully. </details>

---

## Question 23

Which permission setup allows a user to query `prod.gold.revenue` with the MINIMUM privileges?

Setup: User is NOT in any group that has existing grants.

A. `GRANT SELECT ON TABLE prod.gold.revenue TO user`  
B. `GRANT USE CATALOG ON CATALOG prod TO user` + `GRANT SELECT ON TABLE prod.gold.revenue TO user`  
C. `GRANT USE CATALOG ON CATALOG prod TO user` + `GRANT USE SCHEMA ON SCHEMA prod.gold TO user` + `GRANT SELECT ON TABLE prod.gold.revenue TO user`  
D. `GRANT ALL PRIVILEGES ON CATALOG prod TO user`

<details><summary>Answer</summary>

**C**

- A is incorrect — missing USE CATALOG + USE SCHEMA. User can't "see" the catalog/schema to navigate to the table.
- B is incorrect — missing USE SCHEMA. User can enter the catalog but can't navigate to the schema.
- **C is correct** — FULL CHAIN required: USE CATALOG (enter catalog) + USE SCHEMA (enter schema) + SELECT (read table). All three are the MINIMUM needed.
- D is incorrect — ALL PRIVILEGES works but is NOT minimum — includes write, create, drop privileges.

**Memory rule: CUS** = Catalog (USE) → Schema (USE) → Select. Miss ANY = denied. </details>

---

## Question 24

A data engineer has a column mask:

```sql
CREATE FUNCTION mask_ssn(ssn STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('hr') THEN ssn
    ELSE CONCAT('***-**-', RIGHT(ssn, 4))
END;
```

Two tables `hr.employees` and `payroll.staff` both have SSN columns with this mask applied. A new table `compliance.audit_records` is created with an SSN column.

Does the mask AUTOMATICALLY apply to the new table's SSN column?

A. Yes — masks follow column names automatically  
B. Yes — if the column has a `pii` tag, ABAC policy applies the mask  
C. No — column masks must be explicitly applied to each table individually  
D. Yes — if all tables are in the same catalog

<details><summary>Answer</summary>

**C**

- A is incorrect — masks are per-table-column, NOT per column name globally.
- B is incorrect — this WOULD work with ABAC policy + tags, but the question doesn't say a tag was set. Without explicit tag + policy, there is no auto-apply.
- **C is correct** — Column masks are applied **per table, per column** via `ALTER TABLE ... ALTER COLUMN ... SET MASK`. Must explicitly apply to each new table. No automatic propagation by column name.
- D is incorrect — same catalog doesn't auto-propagate masks.

**ABAC would solve this** — IF you tag the new column pii=true AND have a policy referencing that tag. But without that setup, masks are manual per-table. </details>

---

## Question 25

An Auto Loader pipeline uses `trigger(availableNow=True)`. It processes 50,000 files successfully and stops. The next scheduled run (1 hour later) finds 0 new files and completes in seconds.

Suddenly, the `cloudFiles.schemaLocation` directory is accidentally deleted by another process. What happens on the NEXT run?

A. Pipeline fails with error — cannot find schema  
B. Pipeline re-infers schema from scratch, potentially with different types, and reprocesses all 50,000 files  
C. Pipeline re-infers schema but does NOT reprocess old files (checkpoint tracks file state separately)  
D. Pipeline uses the schema stored in the Delta table's metadata and continues normally

<details><summary>Answer</summary>

**C**

- A is incorrect — Auto Loader will attempt to re-infer schema if schemaLocation is empty/missing.
- B is incorrect — file tracking is in the CHECKPOINT (separate from schemaLocation), not in schemaLocation. Files won't be reprocessed.
- **C is correct** — Schema and file tracking are SEPARATE concerns. `schemaLocation` = stores inferred schema. `checkpointLocation` (in writeStream) = tracks which files were processed. Deleting schemaLocation → re-infer schema, but checkpoint intact → no reprocessing.
- D is incorrect — Delta table metadata has the TABLE schema, but Auto Loader uses schemaLocation for its own schema inference state. It will re-infer from source files.

**Critical nuance:** schemaLocation ≠ checkpointLocation. They serve different purposes. Losing schema = re-infer (risky: types might change). Losing checkpoint = reprocess everything (dangerous!). </details>

---

## Question 26

A data engineer writes:

```python
df1 = spark.table("silver.orders_2024")   # columns: [order_id, customer_id, amount, region]
df2 = spark.table("silver.orders_2025")   # columns: [order_id, customer_id, amount, region, channel]
combined = df1.union(df2)
```

What happens?

A. Error — schemas don't match (df2 has extra column `channel`)  
B. `channel` column is silently dropped from df2; combined has 4 columns  
C. Error in PySpark — union requires identical schemas  
D. Combined has 4 columns; `channel` values map to wrong column due to positional matching

<details><summary>Answer</summary>

**A**

- **A is correct** — PySpark `.union()` requires the SAME number of columns. 4 vs 5 columns → `AnalysisException`. (Note: some Spark versions may behave differently, but in Databricks UC-enforced environments, schema mismatch errors.)
- B is incorrect — union doesn't silently drop columns.
- C is conceptually correct but A is more specific — it IS an error because column COUNT differs.
- D is incorrect — this would happen if column count matched but ORDER differed. Here count differs → error.

**Fix:** Use `df1.unionByName(df2, allowMissingColumns=True)` → df1 gets `channel=NULL`, combined has 5 columns.

**Trap:** If both dfs had 4 columns but in a DIFFERENT ORDER → `.union()` maps by POSITION (not by name!) → data corruption. Always use `unionByName` when unsure of column order. </details>

---

## Question 27

An engineer configures a file arrival trigger with:

```
path: /Volumes/prod/landing/orders/
min_time_between_triggers: 600  (seconds)
wait_after_last_change: 120  (seconds)
```

Files arrive in this pattern:

- 10:00:00 — file_1.csv lands
- 10:00:30 — file_2.csv lands
- 10:01:00 — file_3.csv lands
- 10:01:45 — no more files

When does the job trigger fire?

A. 10:00:00 (immediately on first file)  
B. 10:02:00 (first file + wait_after_last_change from first)  
C. 10:03:00 (last file + 120s wait_after_last_change)  
D. 10:10:00 (first file + min_time_between_triggers)

<details><summary>Answer</summary>

**C**

- A is incorrect — `wait_after_last_change` prevents immediate fire. Must wait for "quiet period."
- B is incorrect — timer resets on EACH new file. So it restarts at 10:01:00 when file_3 lands.
- **C is correct** — Timer resets on every new file. Last file at 10:01:00 + no more files + 120s quiet = trigger fires at 10:03:00.
- D is incorrect — `min_time_between_triggers` = minimum gap between CONSECUTIVE job runs (throttle), not delay from first file. Since no previous run exists, it doesn't apply here.

**Key:** `wait_after_last_change` timer RESETS on each new file. Only starts counting from the LAST modification. </details>

---

## Question 28

A table `silver.transactions` uses Liquid Clustering with `CLUSTER BY (transaction_date)`. Business requirements change — now most queries filter by `customer_id` instead.

What is the correct action?

A. Drop and recreate the table with new clustering key  
B. `ALTER TABLE silver.transactions CLUSTER BY (customer_id)` then `OPTIMIZE silver.transactions`  
C. Run `OPTIMIZE silver.transactions ZORDER BY (customer_id)`  
D. Cannot change clustering key — must migrate to a new table

<details><summary>Answer</summary>

**B**

- A is incorrect — unnecessary. Liquid Clustering supports key changes without table recreation.
- **B is correct** — ALTER changes the clustering key metadata. OPTIMIZE then physically reorganizes data using the new key. Existing data gets incrementally re-clustered. No full rewrite required.
- C is incorrect — ZORDER is a legacy approach and INCOMPATIBLE with Liquid Clustering. Cannot use both on same table.
- D is incorrect — that's the limitation of HIVE partitioning, not Liquid Clustering.

**This is THE key advantage of Liquid Clustering over legacy approaches:** Change keys without rewriting all data or recreating tables. </details>

---

## Question 29

A Lakeflow Job has 3 tasks using a shared job cluster:

```
Task A (5 min) → Task B (10 min) → Task C (3 min)
```

An identical job uses 3 SEPARATE job clusters (one per task). How do the total runtimes compare?

A. Shared cluster: ~18 min. Separate clusters: ~18 min + startup overhead per cluster  
B. Shared cluster: ~18 min + 3× startup. Separate clusters: ~18 min + 3× startup  
C. Shared cluster: ~18 min + 1× startup. Separate clusters: ~18 min + 3× startup  
D. Both identical — cluster allocation doesn't affect total time

<details><summary>Answer</summary>

**C**

- A is incorrect — shared cluster has startup too (once at beginning).
- B is incorrect — shared cluster starts ONCE, not 3 times.
- **C is correct** — Shared job cluster: starts once before Task A → all 3 tasks reuse the same running cluster → total = 1 startup + 18 min. Separate clusters: each task provisions its own cluster → total = 3 startups (sequential, since tasks are sequential) + 18 min. Startup can be 5-10 min each.
- D is incorrect — startup overhead is significant (5-10 min per cluster on classic compute).

**Shared cluster benefit:** For sequential tasks with same compute needs, saves significant startup time. Trade-off: can't customize cluster per task. </details>

---

## Question 30

An engineer ANALYZES the Spark UI for a failing join operation and sees:

```
Stage 5 (SortMergeJoin):
  Tasks: 200
  Duration (median): 8s
  Duration (max): 8s
  Shuffle Read (total): 400 GB
  Spill (Memory): 120 GB
  Spill (Disk): 180 GB
```

All tasks have SIMILAR duration (no skew). What is happening and what's the BEST fix?

A. Data skew — use AQE skew join  
B. Excessive shuffling — use broadcast join  
C. All partitions are too large (2GB each), causing disk spill — increase `shuffle.partitions` to create smaller partitions  
D. Disk spill due to insufficient executor memory — increase cluster size (more workers)

<details><summary>Answer</summary>

**C**

- A is incorrect — all tasks have SIMILAR duration (8s median = 8s max). NO skew.
- B is incorrect — broadcast join requires one side to be small enough to fit in driver memory. With 400GB total shuffle, both tables are likely large. Broadcasting could cause driver OOM.
- **C is correct** — 400GB / 200 partitions = 2GB per partition. Too large to fit in executor memory → spill to disk. Fix: increase `shuffle.partitions` to 2000 → 200MB per partition → fits in memory → no spill.
- D is incorrect — more workers distributes tasks across more executors but doesn't change PARTITION SIZE. Each task still processes 2GB → still spills. Need more PARTITIONS, not more workers.

**Critical insight:** Spill without skew = partition size problem. Fix = more partitions (smaller each). NOT more workers (same partition size per task). </details>

---

## Question 31

A data engineer creates an external table:

```sql
CREATE TABLE prod.bronze.external_orders
USING DELTA
LOCATION 'abfss://data@storage.dfs.core.windows.net/orders/';
```

Another engineer in a DIFFERENT workspace (same metastore) runs:

```sql
DROP TABLE prod.bronze.external_orders;
```

What is the state of the data files at the storage location?

A. Data files are deleted because DROP was executed  
B. Data files remain intact — DROP only removes metadata for external tables  
C. Data files are moved to a recycle bin  
D. Error — cannot drop external tables from a different workspace

<details><summary>Answer</summary>

**B**

- A is incorrect — that's managed table behavior.
- **B is correct** — External table: DROP = remove UC metadata ONLY. Data files at `abfss://data@storage.dfs.core.windows.net/orders/` are UNTOUCHED. Anyone with storage access can still read them. Can re-create table pointing to same location.
- C is incorrect — no recycle bin concept for external data.
- D is incorrect — any user with DROP privilege can drop tables regardless of workspace. UC is cross-workspace. </details>

---

## Question 32

A data engineer has this PySpark deduplication logic:

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

window = Window.partitionBy("customer_id").orderBy(col("updated_at").desc())
deduped = df.withColumn("rn", row_number().over(window)).filter(col("rn") == 1).drop("rn")
```

The engineer then adds a column mask on `updated_at` that returns NULL for non-admin users. A non-admin user queries the deduplicated view.

What happens to the deduplication logic?

A. Deduplication still works correctly — masks don't affect internal processing  
B. ROW_NUMBER ordering becomes non-deterministic because `updated_at` is NULL for all rows  
C. Error — cannot use masked columns in window functions  
D. Only admin results are correct; non-admin sees random row per customer

<details><summary>Answer</summary>

**A**

- **A is correct** — Column masks are applied at QUERY OUTPUT time (when the user SELECTs the data), NOT during internal computation. The deduplication logic (if stored as a table or MV) was computed with REAL values. Masks only affect what the USER SEES in the final results.
- B is incorrect — if this is a materialized table (precomputed), masking doesn't affect the computation that already happened.
- C is incorrect — no such restriction.
- D is incorrect — results are the same for everyone (deduplication is already done). Mask only hides the `updated_at` VALUES in the output.

**HOWEVER:** If this logic runs as a VIEW (computed at query time), and the VIEW is queried by a non-admin, then the mask WOULD apply during computation → B would be correct. The answer depends on whether it's a stored table or live view. In the exam context, deduplication is typically a write-to-table pattern (A). </details>

---

## Question 33

An engineer configures JDBC partitioned read:

```python
df = spark.read.jdbc(url, "large_table",
    column="created_date",  # DATE column
    lowerBound="2020-01-01",
    upperBound="2025-01-01",
    numPartitions=5,
    properties=props)
```

The table has rows from 2018 to 2025. What happens to rows with `created_date` before 2020-01-01?

A. Those rows are excluded (not read)  
B. Those rows are included in the first partition (partition boundaries are inclusive on the lower end)  
C. Error — lowerBound must match the actual minimum value  
D. Those rows are distributed randomly across all partitions

<details><summary>Answer</summary>

**B**

- A is incorrect — lowerBound/upperBound are only HINTS for partitioning, NOT filters!
- **B is correct** — All rows are ALWAYS read. `lowerBound` and `upperBound` only define partition boundaries. Rows below lowerBound go to the first partition. Rows above upperBound go to the last partition. NO DATA IS EXCLUDED.
- C is incorrect — no validation on bounds vs actual data.
- D is incorrect — not random. Deterministic: below lower = first partition.

**Critical exam trap:** JDBC `lowerBound`/`upperBound` ≠ WHERE clause. They ONLY control how ranges are split for parallel reads. ALL data is still read. </details>

---

## Question 34

An Automation Bundle has:

```yaml
targets:
  dev:
    default: true
    workspace:
      host: https://dev.azuredatabricks.net
  prod:
    workspace:
      host: https://prod.azuredatabricks.net
```

An engineer accidentally runs `databricks bundle destroy` without specifying `--target`. What happens?

A. Error — must specify target for destructive operations  
B. All resources in BOTH dev and prod are destroyed  
C. All resources in the **dev** workspace are destroyed (dev is default target)  
D. Nothing happens — destroy requires confirmation flag

<details><summary>Answer</summary>

**C**

- A is incorrect — destroy without target uses the DEFAULT target.
- B is incorrect — operations only affect ONE target per command.
- **C is correct** — No `--target` specified → uses `default: true` target → **dev**. All bundle resources (jobs, pipelines, uploaded files) in dev workspace are removed.
- D is incorrect — in CI/CD automation context, destroy may not prompt (depends on terminal/CI environment).

**Lesson:** `default: true` should ALWAYS be dev (least damage if accidentally run without target). Production should REQUIRE explicit `--target prod`. </details>

---

## Question 35

Table `fact_orders` has 10 billion rows. An analyst runs:

```sql
SELECT COUNT(DISTINCT customer_id) FROM fact_orders;
```

Query runs for 25 minutes. The analyst only needs an approximate count for a report (±2% acceptable). What's the best optimization?

A. Add an index on `customer_id`  
B. Use `SELECT approx_count_distinct(customer_id) FROM fact_orders`  
C. Use `SELECT count(customer_id) FROM fact_orders`  
D. Create a materialized view with the pre-computed count

<details><summary>Answer</summary>

**B**

- A is incorrect — Delta Lake doesn't support traditional indexes (uses data skipping + Liquid Clustering instead).
- **B is correct** — `approx_count_distinct()` uses HyperLogLog algorithm: single pass, O(1) memory, ~2% error margin. Orders of magnitude faster than exact `COUNT(DISTINCT)`.
- C is incorrect — `count(customer_id)` counts NON-NULL values (not distinct). Returns total rows with non-null customer_id, not unique count.
- D is incorrect — works but overkill for a one-time report. MV requires SDP setup, ongoing refresh. `approx_count_distinct` is immediate fix.

**When to use:** Report says "approximately X million customers" → `approx_count_distinct`. Report says "exactly 12,345,678 customers" → `COUNT(DISTINCT)`. </details>

---

## Question 36

A streaming Auto Loader pipeline has been running for 6 months. The engineer discovers the checkpoint directory has grown to 50GB. What is stored there and can it be safely cleaned?

A. Processed data cache — can be deleted safely; data will be re-read from source  
B. File tracking metadata (which files were processed) — deleting causes ALL files to be reprocessed from scratch  
C. Schema inference results — deleting causes schema to be re-inferred  
D. Output data backup — can be safely deleted without impact

<details><summary>Answer</summary>

**B**

- A is incorrect — checkpoint doesn't store data. And deleting would NOT safely re-read (would cause duplicates).
- **B is correct** — Checkpoint stores: (1) which files have been processed, (2) streaming offsets, (3) commit log. Deleting → Auto Loader "forgets" all processed files → RE-INGESTS everything from the beginning → MASSIVE DUPLICATES in target table.
- C is incorrect — schema is stored in schemaLocation (separate from checkpoint).
- D is incorrect — not a backup. Critical state for exactly-once semantics.

**NEVER delete checkpoint** unless you intend to reprocess everything (and you've truncated the target table first). </details>

---

## Question 37

A data engineer needs to create a Gold table for BI. Requirements:

1. Must always show the latest data (no stale reads)
2. Must handle complex multi-table JOINs
3. Query latency must be under 2 seconds for dashboards
4. Data source tables update ~10 times per day

Which object type BEST meets ALL requirements?

A. Regular View (always fresh, but slow on complex joins)  
B. Materialized View in SDP (pre-computed, auto-refresh, fast reads)  
C. Regular Delta Table refreshed by hourly scheduled job  
D. Streaming Table

<details><summary>Answer</summary>

**B**

- A is incorrect — View is always fresh BUT complex multi-table JOINs on large data → violates "under 2 seconds" requirement.
- **B is correct** — Materialized View: pre-computed (fast reads ✓), auto-refreshes when source changes (always latest ✓), handles complex JOINs (computed once, not per-query ✓). All 4 requirements met.
- C is incorrect — hourly refresh means data can be up to 1 hour stale. Violates "always latest" when source updates 10x/day.
- D is incorrect — Streaming Table is for append-only incremental data. Not designed for complex multi-table aggregations with updates. </details>

---

## Question 38

An engineer writes:

```python
from pyspark.sql.functions import explode, col

df = spark.createDataFrame([
    (1, ["a", "b", "c"]),
    (2, []),           # empty array
    (3, None),         # null array
    (4, ["d"])
], ["id", "tags"])

result = df.select("id", explode("tags").alias("tag"))
result.show()
```

How many rows does `result` have?

A. 7 (one per array element including empty/null)  
B. 4 (one per original row)  
C. 4 (only elements from non-empty, non-null arrays: a, b, c, d)  
D. 5 (a, b, c from id=1, plus empty string from id=2, plus d from id=4)

<details><summary>Answer</summary>

**C**

- A is incorrect — empty arrays and NULL arrays produce 0 rows each with `explode`.
- B is incorrect — id=1 produces 3 rows (one per element), not 1.
- **C is correct** — `explode()` behavior:
    - id=1: ["a","b","c"] → 3 rows
    - id=2: [] → **0 rows (DROPPED!)**
    - id=3: None → **0 rows (DROPPED!)**
    - id=4: ["d"] → 1 row
    - Total: 4 rows (a, b, c, d)
- D is incorrect — empty array [] produces 0 rows, not an empty string row.

**Key trap:** `explode()` DROPS rows with NULL or empty arrays. Use `explode_outer()` to KEEP them (with tag=NULL). </details>

---

## Question 39

A team uses Databricks Repos with this workflow:

1. Engineer creates branch `feature/new-pipeline`
2. Makes changes, commits, and pushes
3. Creates PR in GitHub
4. Reviewer requests changes
5. Engineer makes fixes in Databricks, commits and pushes again
6. PR is approved and merged into `main` in GitHub
7. Engineer switches to `main` branch in Databricks Repos and pulls

After step 7, the engineer's workspace shows the `main` branch content. What happened to the `feature/new-pipeline` branch in their Databricks workspace?

A. It was automatically deleted when merged  
B. It still exists locally — must manually switch to it or delete it  
C. It was archived and read-only  
D. Error — cannot pull after merge

<details><summary>Answer</summary>

**B**

- A is incorrect — Databricks Repos doesn't auto-delete branches even after GitHub merge.
- **B is correct** — Branch still exists in the workspace's local view. Engineer can switch back to it (though it's now merged/stale). Must manually delete if desired. Databricks Repos doesn't sync branch deletions from remote automatically.
- C is incorrect — not archived. Still fully accessible branch.
- D is incorrect — pull on main works fine after merge.

**Practical note:** After PR merge, best practice: switch to main, pull, then delete the feature branch locally. </details>

---

## Question 40

A Delta table has Change Data Feed (CDF) enabled. An engineer runs:

```sql
SELECT * FROM table_changes('silver.orders', 3, 7)
```

This returns rows with `_change_type` column. Which values can `_change_type` have?

A. `insert`, `update`, `delete` only  
B. `insert`, `update_preimage`, `update_postimage`, `delete`  
C. `added`, `removed`, `modified`  
D. `INSERT`, `UPDATE`, `DELETE` (uppercase)

<details><summary>Answer</summary>

**B**

- A is incorrect — missing the pre/post image distinction for updates.
- **B is correct** — CDF tracks changes with:
    - `insert` = new row added
    - `update_preimage` = row BEFORE update (old values)
    - `update_postimage` = row AFTER update (new values)
    - `delete` = row removed
- C is incorrect — not the correct value names.
- D is incorrect — lowercase, and missing pre/post distinction.

**Why preimage + postimage?** Enables downstream systems to see BOTH old and new values for updates (useful for audit, SCD Type 2, replication). </details>

---

## Question 41

A data engineer configures Lakeflow Connect to replicate from PostgreSQL using **Incremental (CDC)** mode. The source table has a column `updated_at` but NO Write-Ahead Log (WAL) replication slot available (DBA won't enable logical replication).

What happens?

A. Lakeflow Connect cannot work without WAL — configuration fails  
B. Lakeflow Connect falls back to query-based CDC using the `updated_at` column  
C. Lakeflow Connect automatically enables WAL on the source  
D. Lakeflow Connect switches to Snapshot mode silently

<details><summary>Answer</summary>

**B**

- A is incorrect — Lakeflow Connect supports multiple CDC mechanisms, not just WAL.
- **B is correct** — Standard connectors support: (1) Log-based CDC (WAL/binlog — most efficient) OR (2) Query-based CDC (uses timestamp/version column to detect changes). If WAL unavailable, falls back to query-based using `updated_at`.
- C is incorrect — Lakeflow Connect cannot modify source database settings.
- D is incorrect — doesn't silently change modes. Will use available mechanism.

**Trade-off:** Log-based CDC = captures ALL changes (including deletes) efficiently. Query-based = may miss hard deletes (row deleted = no `updated_at` change to detect). </details>

---

## Question 42

An engineer notices a production job's Spark UI shows:

```
Executor Tab:
  Executor 1: GC Time = 45% of total time
  Executor 2: GC Time = 42% of total time
  Executor 3: GC Time = 48% of total time
  
  Storage Memory Used: 95% capacity (all executors)
```

What is happening and what's the PRIMARY fix?

A. Data skew — redistribute data more evenly  
B. Garbage Collection thrashing due to excessive memory pressure — increase `spark.executor.memory` or reduce cached data  
C. Network bottleneck — increase bandwidth  
D. Slow disk I/O — switch to SSD instances

<details><summary>Answer</summary>

**B**

- A is incorrect — ALL executors show similar GC time (no skew — skew would show one executor much worse than others).
- **B is correct** — GC Time > 10% = memory pressure. 45%+ = SEVERE. JVM spending half its time collecting garbage instead of processing. Storage memory at 95% confirms: executors are memory-saturated. Fix: increase executor memory OR reduce data being cached/processed.
- C is incorrect — GC is JVM-internal, unrelated to network.
- D is incorrect — GC is a memory issue, not disk.

**GC interpretation:** less than 5% = healthy. 5-10% = acceptable. >10% = problem. >30% = severe, dominating runtime. </details>

---

## Question 43

A data engineer creates a tag-based ABAC policy:

```sql
-- Tag PII columns
ALTER TABLE gold.customers ALTER COLUMN email SET TAGS ('pii' = 'true');
ALTER TABLE gold.customers ALTER COLUMN phone SET TAGS ('pii' = 'true');
```

A NEW table `gold.leads` is created with columns `email` and `phone` but WITHOUT any tags. Will the ABAC policy automatically protect these columns?

A. Yes — ABAC detects column names matching existing PII patterns  
B. Yes — columns inherit tags from same-named columns in other tables  
C. No — tags must be explicitly set on each table's columns independently  
D. Yes — if both tables are in the same schema, tags propagate

<details><summary>Answer</summary>

**C**

- A is incorrect — ABAC doesn't do name-pattern matching. Only explicit tags.
- B is incorrect — NO tag inheritance between tables. Tags are per-table-column.
- **C is correct** — Tags are explicitly set per {table, column} combination. New table's columns have NO tags until someone explicitly adds them. ABAC policy won't apply to untagged columns.
- D is incorrect — same schema doesn't auto-propagate tags.

**Best practice:** Use automated tagging (scripts/jobs that scan new tables and apply tags based on column names/patterns). But this requires engineering effort — not automatic out-of-the-box. </details>

---

## Question 44

An engineer has a CTAS (Create Table As Select) query:

```sql
CREATE OR REPLACE TABLE gold.daily_summary AS
SELECT order_date, region, SUM(amount) as total
FROM silver.orders
GROUP BY order_date, region;
```

This runs daily via Lakeflow Job. Compared to creating a **Materialized View** in SDP with the same query, which statements are TRUE? (Choose the BEST answer)

A. CTAS table and Materialized View behave identically in all scenarios  
B. MV auto-refreshes when source changes; CTAS table only refreshes when the job runs (could be stale between runs)  
C. CTAS is faster because it doesn't track dependencies  
D. MV can be queried from any workspace; CTAS table cannot

<details><summary>Answer</summary>

**B**

- A is incorrect — behavior differs significantly in freshness and maintenance.
- **B is correct** — Key difference: MV knows its source dependencies and auto-refreshes when `silver.orders` changes. CTAS table = static snapshot that only updates when the scheduled job fires. Between runs, CTAS table may be stale.
- C is incorrect — refresh speed is similar. MV may be smarter (incremental refresh) vs CTAS (full recompute every time).
- D is incorrect — both are UC-governed tables queryable from any workspace with appropriate permissions.

**Trade-off:** MV = always fresh but only in SDP. CTAS + Job = works anywhere but may be stale. </details>

---

## Question 45

A complex production environment has:

- Catalog: `prod`
- Schema: `gold`
- Table: `revenue`
- Column mask on `profit_margin` (masked for non-finance users)
- Row filter (users only see their department's data)
- ABAC tag: `sensitivity = 'high'` on the table
- Group `analysts` has `GRANT SELECT` on schema `gold`
- User `intern@co.com` is in group `analysts`
- Admin ran: `DENY SELECT ON TABLE prod.gold.revenue TO 'intern@co.com'`

The intern runs: `SELECT * FROM prod.gold.revenue`. What happens?

A. Returns filtered rows with masked profit_margin values  
B. Access denied — DENY overrides the group GRANT  
C. Returns all rows but profit_margin is masked  
D. Error — conflicting permissions cannot be resolved

<details><summary>Answer</summary>

**B**

- A is incorrect — would be correct WITHOUT the DENY. But DENY blocks everything.
- **B is correct** — Evaluation order: DENY check happens FIRST. DENY exists for this user on this table → **immediate access denied**. Row filter, column mask, ABAC policy — none of these even get evaluated because access is blocked at the permission layer.
- C is incorrect — DENY prevents any data access, not just partial.
- D is incorrect — no conflict. DENY > GRANT is a clear resolution rule.

**Permission evaluation order:**

1. DENY check (if DENY exists → stop, access denied)
2. GRANT check (if no grant → denied)
3. Row filter (which rows)
4. Column mask (which values)

DENY short-circuits the entire chain. </details>

---

## 📊 ANSWER KEY — Full 45 Questions

| Question | Answer | Section | Topic                                         |
| --- | ------ | ------- | --------------------------------------------- |
| 1   | B      | 2       | Auto Loader schema evolution modes            |
| 2   | C      | 6       | Performance optimization (broadcast vs scale) |
| 3   | C      | 5       | Bundle variable resolution priority           |
| 4   | B      | 3/6     | Driver OOM — collect vs saveAsTable           |
| 5   | B      | 2       | availableNow vs continuous trigger trade-off  |
| 6   | B      | 7       | Row filter + GROUP BY behavior                |
| 7   | C      | 4       | max_concurrent_runs + trigger skipping        |
| 8   | B      | 3       | PySpark operator precedence (&)               |
| 9   | B      | 6       | VACUUM + time travel interaction              |
| 10  | B      | 2       | Lakeflow Connect CDC mode selection           |
| 11  | B      | 4       | For Each iteration independence               |
| 12  | C      | 7       | Convert managed → external                    |
| 13  | B      | 1       | Shared access mode limitations                |
| 14  | B      | 2       | REST API ingestion pattern                    |
| 15  | B      | 6       | AQE skew join vs aggregation skew             |
| 16  | B      | 5       | Commit ≠ Push                                 |
| 17  | C      | 3       | SDP EXPECT without ON VIOLATION               |
| 18  | B      | 7       | Row filter + column mask interaction          |
| 19  | B      | 5       | deploy ≠ run                                  |
| 20  | C      | 6       | Predictive Optimization + Liquid Clustering   |
| 21  | B      | 2       | JDBC partitioned read skew                    |
| 22  | C      | 4       | Table update trigger + OPTIMIZE noise         |
| 23  | C      | 7       | Permission chain (USE CATALOG+SCHEMA+SELECT)  |
| 24  | C      | 7       | Column mask scope (per-table, not global)     |
| 25  | C      | 2       | schemaLocation vs checkpointLocation          |
| 26  | A      | 3       | union schema mismatch                         |
| 27  | C      | 4       | File arrival wait_after_last_change           |
| 28  | B      | 6       | Liquid Clustering key change                  |
| 29  | C      | 4       | Shared vs separate job clusters               |
| 30  | C      | 6       | Spill without skew = partition size           |
| 31  | B      | 7       | DROP external table (data preserved)          |
| 32  | A      | 7       | Column mask timing (output, not computation)  |
| 33  | B      | 2       | JDBC lowerBound ≠ filter                      |
| 34  | C      | 5       | Bundle destroy default target                 |
| 35  | B      | 3       | approx_count_distinct                         |
| 36  | B      | 2       | Checkpoint = file tracking (never delete!)    |
| 37  | B      | 3       | MV vs View vs Table vs Streaming Table        |
| 38  | C      | 3       | explode drops NULL/empty arrays               |
| 39  | B      | 5       | Branch persistence after merge                |
| 40  | B      | 3       | CDF change types (preimage/postimage)         |
| 41  | B      | 2       | Lakeflow Connect CDC fallback                 |
| 42  | B      | 6       | GC thrashing = memory pressure                |
| 43  | C      | 7       | ABAC tags don't auto-propagate                |
| 44  | B      | 3       | MV auto-refresh vs CTAS staleness             |
| 45  | B      | 7       | DENY short-circuits all (mask, filter, ABAC)  |

---

**Section distribution:**

|Section|Questions|
|---|---|
|1. Platform|1|
|2. Ingestion|9|
|3. Transformation|9|
|4. Lakeflow Jobs|6|
|5. CI/CD|5|
|6. Troubleshooting|7|
|7. Governance|8|
