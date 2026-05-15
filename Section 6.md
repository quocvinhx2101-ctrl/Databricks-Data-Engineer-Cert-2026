## SECTION 6 — TROUBLESHOOTING, MONITORING, AND OPTIMIZATION (New Format May 2026)

**5 Subsections:**

- **6A**: Job performance trends (run history analysis)
- **6B**: Pipeline health monitoring (statuses, DAG, run times, failure rates)
- **6C**: Identify bottlenecks (data skew, shuffling, disk spilling) via Spark UI
- **6D**: Liquid Clustering & Predictive Optimization
- **6E**: Diagnose cluster issues (startup failures, library conflicts, OOM)

---

## SUBSECTION 6A — Job Performance Trends (Run History)

---

### 6A.1 — Run history metrics

> **A data engineer notices a daily ETL job is taking longer each week. Where do they analyze performance trends?**
> 
> - A. Spark UI only
> - B. Lakeflow Jobs Run History tab (shows duration trends across runs)
> - C. Delta Lake transaction log
> - D. Unity Catalog audit logs

**Answer: B**

Lakeflow Jobs Run History provides:

- **Duration trend** — graph showing run time over days/weeks
- **Success/failure rate** — % of runs that succeeded
- **Start time vs completion time** — identify scheduling delays
- **Per-task breakdown** — which task is getting slower

---

### 6A.2 — Interpreting run duration trends

> **Run history shows this pattern:**
> 
> ```
> Week 1: 15 min avg
> Week 2: 18 min avg
> Week 3: 25 min avg
> Week 4: 42 min avg (↑ growing linearly)
> ```
> 
> **Most likely root cause?**
> 
> - A. Cluster startup is slower
> - B. Data volume is growing (no partitioning/optimization strategy)
> - C. Network latency increasing
> - D. Code regression introduced in Week 2

**Answer: B**

Linear growth in duration typically = **data volume growing without corresponding optimization**. Solutions:

- Add Liquid Clustering
- Enable predictive optimization (auto-OPTIMIZE, auto-VACUUM)
- Partition or filter data more aggressively
- Scale up compute

If it were code regression: sudden jump (not gradual). If cluster startup: adds constant overhead (not growing).

---

### 6A.3 — Run statuses

> **Match each run status to its meaning:**

|Status|Meaning|
|---|---|
|**Succeeded**|All tasks completed successfully|
|**Failed**|At least one task failed (after retries exhausted)|
|**Cancelled**|User or system cancelled the run|
|**Timed out**|Run exceeded configured timeout|
|**Skipped**|Trigger fired but previous run still active (max_concurrent_runs reached)|
|**Running**|Currently executing|
|**Pending**|Waiting for compute resources|

> **Job configured with `max_concurrent_runs = 1`. Trigger fires while previous run is still active. What happens?**
> 
> - A. New run queues behind the active run
> - B. New run is **Skipped** (dropped entirely)
> - C. Active run is cancelled, new run starts
> - D. Both runs execute in parallel

**Answer: B**

`max_concurrent_runs = 1` + trigger fires during active run → new run is **Skipped**. Run is lost (not queued). Important for high-frequency triggers.

---

### 6A.4 — Identifying task-level bottlenecks

> **Job has 5 tasks. Run history shows total duration = 45 min. Task breakdown:**
> 
> ```
> extract_orders:     3 min
> extract_customers:  2 min  (parallel with above)
> join_transform:    35 min  ← BOTTLENECK
> validate:           3 min
> publish:            2 min
> ```
> 
> **The engineer should focus optimization efforts on:**
> 
> - A. All tasks equally
> - B. `join_transform` (accounts for 78% of run time)
> - C. The extract tasks (run first, so optimizing them helps everything)
> - D. `publish` (final step, most critical)

**Answer: B**

Pareto principle: focus on the **longest task**. 35 of 45 minutes = one task dominates. Investigate:

- Is there data skew in the join?
- Can broadcast join be used?
- Is the cluster undersized for this task?
- Are shuffle partitions set appropriately?

---

### 6A.5 — Repair vs Rerun: impact on metrics

> **A job failed at task 4 of 5. Engineer used "Repair Run" to fix and rerun. In run history, this shows as:**
> 
> - A. Two separate runs (one failed, one succeeded)
> - B. One run with "Repaired" status showing original failure + repair attempt
> - C. Original failed run is deleted and replaced
> - D. Run stays as "Failed" with a repair note

**Answer: B**

Repair = updates the **same run record**. Shows:

- Original attempt (failed tasks marked)
- Repair attempt (rerun tasks marked)
- Final status = Succeeded (if repair worked)
- Useful for SLA reporting: counts as ONE run, not two

---

## SUBSECTION 6B — Pipeline Health Monitoring

---

### 6B.1 — Jobs UI monitoring capabilities

> **The Lakeflow Jobs UI provides which monitoring views?**
> 
> - A. DAG visualization showing task dependencies and current status
> - B. Timeline view showing task execution over time (Gantt-style)
> - C. Run history with duration trends and failure rates
> - D. All of the above

**Answer: D**

Jobs UI monitoring:

- **DAG view** — see task graph with color-coded status (green/red/gray)
- **Timeline** — Gantt chart showing parallel vs sequential execution
- **Run history** — trends over time
- **Logs** — per-task stdout/stderr
- **Metrics** — cluster utilization, data read/written

---

### 6B.2 — Pipeline statuses (SDP)

> **Lakeflow Spark Declarative Pipeline statuses:**

|Status|Meaning|
|---|---|
|**IDLE**|Pipeline deployed but not running|
|**RUNNING**|Pipeline update in progress|
|**COMPLETED**|Update finished successfully|
|**FAILED**|Update failed (check event log)|
|**CANCELING**|Stop requested, shutting down|
|**STARTING**|Allocating cluster resources|
|**RECOVERING**|Retrying after transient failure|

> **Pipeline shows FAILED status. Where to find the root cause?**
> 
> - A. Spark UI
> - B. Pipeline Event Log (shows errors, warnings, progress for each dataset)
> - C. Unity Catalog audit log
> - D. Cluster driver log only

**Answer: B**

SDP Event Log = first place to check for pipeline failures. Shows:

- Which dataset/table failed
- Error message and stack trace
- Data quality expectation violations
- Flow progress (records processed per dataset)

---

### 6B.3 — Failure rate analysis

> **Pipeline runs 4x daily. Last 7 days:**
> 
> ```
> Total runs: 28
> Succeeded: 22
> Failed: 6
> Failure rate: 21.4%
> ```
> 
> **All 6 failures occur between 2am-4am. All succeed during business hours.**
> 
> **Most likely cause?**
> 
> - A. Code bug (would fail consistently)
> - B. Upstream data source unavailable during maintenance window (2am-4am)
> - C. Cluster auto-scaling issue
> - D. Memory leak that accumulates over the day

**Answer: B**

Time-correlated failures = external dependency with a maintenance window. Investigation:

- Check if upstream database has scheduled maintenance 2am-4am
- Solution: shift pipeline schedule to run AFTER maintenance window, or add retry with longer delay

---

### 6B.4 — DAG monitoring: identifying parallelism issues

> **Timeline view shows:**
> 
> ```
> Time: 0    5    10    15    20    25    30 min
> Task A: ████████                              (8 min)
> Task B:          ████████████████             (16 min)
> Task C:                           █████████   (9 min)
> ```
> 
> **Tasks A and C have NO dependency on each other. What's wrong?**
> 
> - A. Nothing — this is optimal
> - B. Task C should run **in parallel** with Task A (not after B), saving 8 minutes
> - C. All tasks should be one big task
> - D. Task B should be split into smaller tasks

**Answer: B**

If C doesn't depend on A, it can run parallel. Current DAG likely has unnecessary dependency:

```
Current (suboptimal):  A → B → C (sequential)
Optimal:              A ──→ B
                      C ──→ (runs parallel with A, finishes before B)
```

Fix: Remove false dependency. Total time drops from 33 min to 25 min.

---

## SUBSECTION 6C — Identify Bottlenecks via Spark UI

---

### 6C.1 — Data Skew

> **Spark UI shows a stage with 200 tasks:**
> 
> ```
> 199 tasks: completed in 2 seconds each
> 1 task:   completed in 45 minutes
> Total stage time: 45 minutes
> ```
> 
> **What is this symptom called?**
> 
> - A. Disk spilling
> - B. **Data skew** — one partition has disproportionately more data
> - C. Shuffle overhead
> - D. Driver OOM

**Answer: B**

Data skew = uneven data distribution across partitions. One partition has vastly more rows → one task takes much longer → entire stage waits for it.

**How to identify in Spark UI:**

- Stage details → Task metrics → look for huge variance in duration
- Summary: median = 2s, max = 45min → extreme skew
- Shuffle Read Size: one task reads 10GB, others read 50MB

---

### 6C.2 — Fixing data skew

> **Join between `orders` (1B rows) and `customers` (10M rows). One customer_id = "UNKNOWN" has 500M orders.**
> 
> **Which solutions address this skew?**
> 
> - A. `spark.sql.adaptive.skewJoin.enabled = true` (AQE skew join)
> - B. Salting the skewed key: append random suffix, join, then remove
> - C. Filter out the skewed key, process separately, union results
> - D. All of the above are valid approaches

**Answer: D**

Solutions ranked by ease:

1. **AQE skew join** (easiest) — Spark automatically detects and splits skewed partitions
    
    ```python
    spark.conf.set("spark.sql.adaptive.enabled", "true")  # default ON in DBR
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")  # default ON
    ```
    
2. **Salting** — manually distribute skewed key across multiple partitions
3. **Isolate + union** — handle edge case separately

---

### 6C.3 — Shuffle operations

> **Spark UI shows a job spending 70% of time in "Shuffle Write" and "Shuffle Read" phases.**
> 
> **What causes excessive shuffling?**
> 
> - A. `groupBy()`, `join()`, `repartition()`, `orderBy()` — any operation requiring data redistribution
> - B. `select()`, `filter()`, `withColumn()` — narrow transformations
> - C. `read.parquet()` — file reading
> - D. `display()` — showing results

**Answer: A**

Wide transformations (require shuffle):

- `groupBy()` + aggregate
- `join()` (unless broadcast)
- `repartition()`
- `orderBy()` / `sort()`
- `distinct()`

Narrow transformations (NO shuffle):

- `select()`, `filter()`, `map()`, `withColumn()`, `drop()`

---

### 6C.4 — Reducing shuffle overhead

> **Which configurations help reduce shuffle impact?**

|Configuration|Effect|
|---|---|
|`spark.sql.shuffle.partitions = 200` (default)|Fewer partitions = fewer tasks but larger each; more = smaller but more overhead. Tune to 100-200MB per partition|
|`spark.sql.adaptive.enabled = true`|AQE auto-coalesces small shuffle partitions|
|`spark.sql.adaptive.coalescePartitions.enabled = true`|Merges tiny post-shuffle partitions|
|Broadcast join (small table < 10MB)|Eliminates shuffle entirely for one side|
|Bucketing (pre-shuffle)|Tables pre-organized by join key → no shuffle at join time|

> **Exam question:** **`spark.sql.shuffle.partitions` is set to 200 but post-shuffle each partition is only 1MB (200 partitions × 1MB = 200MB total data). What should you do?**
> 
> - A. Increase to 2000 partitions
> - B. Decrease to 2-4 partitions (target ~50-100MB each)
> - C. Leave as default — always use 200
> - D. Enable AQE (will auto-coalesce small partitions)

**Answer: D**

AQE (Adaptive Query Execution) is the modern answer — automatically coalesces 200 tiny partitions into fewer larger ones at runtime. No manual tuning needed. Enabled by default in Databricks Runtime.

---

### 6C.5 — Disk Spilling

> **Spark UI shows "Spill (Memory)" = 50GB, "Spill (Disk)" = 80GB for a stage.**
> 
> **What does this mean?**
> 
> - A. Data is being written to Delta Lake
> - B. Spark ran out of executor memory and spilled intermediate data to disk (slow!)
> - C. Shuffle data is being written to shuffle service
> - D. The result is too large to display

**Answer: B**

Disk spill = executor memory insufficient to hold intermediate data (e.g., during sort, join, aggregation). Spills to local disk → **massive performance penalty** (disk I/O is 100x slower than memory).

**Fixes:**

- Increase executor memory: `spark.executor.memory`
- Increase memory fraction: `spark.memory.fraction` (default 0.6)
- Reduce partition size: increase `shuffle.partitions`
- Use more executors (distribute data across more nodes)
- Optimize query: filter earlier, use broadcast join

---

### 6C.6 — Spark UI: Key metrics to monitor

> **Where to find each metric in Spark UI:**

|Metric|Where in Spark UI|Problem Indicator|
|---|---|---|
|Task duration variance|Stages → Task table|High max vs median = **skew**|
|Shuffle Read/Write size|Stages → Summary|> 1GB per task = excessive shuffle|
|Spill (Memory/Disk)|Stages → Summary|Any spill > 0 = memory pressure|
|GC Time|Executors tab|> 10% of task time = memory pressure|
|Input/Output size|Stages → Summary|Unexpected size = missing filter pushdown|
|Scheduler Delay|Tasks|> 1s = cluster overloaded|

---

### 6C.7 — Identifying the specific bottleneck

> **Stage metrics show:**
> 
> ```
> Duration (median): 3s
> Duration (max): 3s
> Shuffle Read (total): 500GB
> Spill (Disk): 0
> GC Time: 1%
> ```
> 
> **All tasks take same time (no skew), no spilling, low GC. But stage takes 30 minutes.**
> 
> **What's the likely issue?**
> 
> - A. Data skew
> - B. Too many shuffle partitions creating scheduling overhead
> - C. **Massive shuffle volume** — 500GB of data being redistributed across network
> - D. Disk spilling

**Answer: C**

No skew (uniform duration), no spill, but 500GB shuffle = **network-bound**. Every byte must cross network. Solutions:

- Reduce data BEFORE shuffle (filter, project only needed columns)
- Use broadcast join if one side is small
- Pre-aggregate before joining
- Bucket tables on join key (eliminates shuffle)

---

## SUBSECTION 6D — Liquid Clustering & Predictive Optimization

---

### 6D.1 — Liquid Clustering basics

> **What is Liquid Clustering?**
> 
> - A. Traditional partitioning (Hive-style)
> - B. A flexible, automatic data layout optimization that replaces partitioning and Z-ORDER
> - C. A caching mechanism for frequently accessed tables
> - D. A network optimization for distributed queries

**Answer: B**

Liquid Clustering = **next-generation data layout**:

- Replaces: `PARTITIONED BY` + `ZORDER BY`
- Advantages: can change clustering keys WITHOUT rewriting all data
- Incrementally clusters new data on write
- Works with `OPTIMIZE` to recluster existing data

---

### 6D.2 — Creating a table with Liquid Clustering

> **Correct syntax:**
> 
> ```sql
> CREATE TABLE gold.sales_summary (
>   order_date DATE,
>   region STRING,
>   product_id STRING,
>   total_revenue DECIMAL(18,2)
> )
> CLUSTER BY (region, order_date);
> ```
> 
> **What does `CLUSTER BY (region, order_date)` do?**
> 
> - A. Creates Hive partitions for region and order_date
> - B. Co-locates data with similar region and order_date values for faster filtering
> - C. Creates a composite primary key on region + order_date
> - D. Sorts the table physically by region then order_date (never changes)

**Answer: B**

`CLUSTER BY` = Liquid Clustering. Data is organized so queries filtering on `region` and/or `order_date` skip irrelevant files (data skipping).

---

### 6D.3 — Liquid Clustering vs Partitioning vs Z-ORDER

> **Compare approaches:**

|Feature|Hive Partitioning|Z-ORDER|Liquid Clustering|
|---|---|---|---|
|Change keys later|✗ (must rewrite)|✗ (must re-ZORDER all)|**✓ (ALTER TABLE)**|
|Small files problem|Yes (high cardinality)|No|**No**|
|Auto-applied on writes|✗ (only at write time)|✗ (manual OPTIMIZE)|**✓ (incremental)**|
|Multi-column support|Limited (order matters)|Yes (up to ~4 cols)|**Yes**|
|Works with OPTIMIZE|N/A|Required|**Optional (improves)**|
|Recommended (new tables)|✗|✗|**✓**|

> **Key exam question:** **Engineer has a table partitioned by `date`. Business now queries mostly by `customer_id`. Changing partition key requires full table rewrite.**
> 
> **What's the modern solution?**
> 
> - A. Add a second partition column
> - B. Convert to Liquid Clustering and change cluster key with `ALTER TABLE`
> - C. Create a new table with different partitioning and migrate data
> - D. Add Z-ORDER on customer_id

**Answer: B**

```sql
-- Convert existing table to Liquid Clustering
ALTER TABLE gold.sales SET TBLPROPERTIES ('delta.enableLiquidClustering' = 'true');

-- Change clustering key (no full rewrite!)
ALTER TABLE gold.sales CLUSTER BY (customer_id, date);

-- OPTIMIZE to apply new clustering to existing data (incremental)
OPTIMIZE gold.sales;
```

---

### 6D.4 — Predictive Optimization

> **What is Predictive Optimization?**
> 
> - A. A query optimizer that rewrites SQL for better plans
> - B. **Automated maintenance service** that proactively runs OPTIMIZE and VACUUM on tables
> - C. A machine learning model that predicts query performance
> - D. A cluster auto-scaling algorithm

**Answer: B**

Predictive Optimization = Databricks **automatically**:

- Runs `OPTIMIZE` when it detects fragmented files (many small files)
- Runs `VACUUM` to clean up old versions (after retention period)
- No user intervention needed
- Enabled at account/catalog/schema/table level

---

### 6D.5 — Enabling Predictive Optimization

> **How to enable Predictive Optimization?**
> 
> ```sql
> -- At catalog level (applies to all tables in catalog)
> ALTER CATALOG prod_catalog
> SET TBLPROPERTIES ('delta.enablePredictiveOptimization' = 'true');
> 
> -- At schema level
> ALTER SCHEMA prod_catalog.gold
> SET TBLPROPERTIES ('delta.enablePredictiveOptimization' = 'true');
> 
> -- At table level
> ALTER TABLE prod_catalog.gold.sales
> SET TBLPROPERTIES ('delta.enablePredictiveOptimization' = 'true');
> ```
> 
> **What is the inheritance model?**
> 
> - A. Table setting always overrides schema/catalog
> - B. Most specific level wins (table > schema > catalog)
> - C. Catalog level applies to all — cannot override at table level
> - D. No inheritance — must set on every table individually

**Answer: B**

Inheritance: catalog → schema → table. Most specific wins. Set at catalog level = enable for all, then optionally disable for specific tables.

---

### 6D.6 — When Predictive Optimization runs OPTIMIZE

> **Predictive Optimization decides to OPTIMIZE a table. What triggers this decision?**
> 
> - A. Scheduled on a fixed timer (every 24 hours)
> - B. When the system detects the table has many small files that would benefit from compaction
> - C. When a query is slow
> - D. When the table exceeds a size threshold

**Answer: B**

Predictive Optimization monitors:

- File count and sizes (many small files = fragmented → trigger OPTIMIZE)
- Write patterns (many small appends → likely to benefit)
- Read patterns (table frequently queried → higher priority)
- NOT triggered by slow queries directly — it's proactive, not reactive

---

### 6D.7 — OPTIMIZE manual vs automated

> **When would you still run OPTIMIZE manually instead of relying on Predictive Optimization?**
> 
> - A. Never — Predictive Optimization handles everything
> - B. When you need OPTIMIZE to run IMMEDIATELY before a critical query
> - C. When you want to force Liquid Clustering on recently loaded data
> - D. Both B and C

**Answer: D**

Predictive Optimization runs asynchronously (not guaranteed timing). If you need immediate compaction (e.g., before a time-sensitive dashboard refresh), run manually:

```sql
OPTIMIZE gold.sales;
```

---

### 6D.8 — VACUUM and retention

> **Predictive Optimization auto-vacuums. What does VACUUM do?**
> 
> - A. Compacts small files into larger files
> - B. **Deletes old data files** that are no longer referenced by any table version (within retention period)
> - C. Removes duplicate rows
> - D. Compresses files to reduce storage size

**Answer: B**

VACUUM:

- Removes files older than retention period (default 7 days)
- Frees storage space
- ⚠️ After VACUUM: cannot time travel to versions that referenced deleted files
- Predictive Optimization respects retention period (won't vacuum files still within retention window)

```sql
-- Manual vacuum with custom retention
VACUUM gold.sales RETAIN 168 HOURS;  -- 7 days

-- Check what would be deleted (dry run)
VACUUM gold.sales DRY RUN;
```

---

## SUBSECTION 6E — Diagnose Cluster Issues

---

### 6E.1 — Cluster startup failures

> **Job fails immediately with error: "Cluster failed to start: Cloud provider launch failure."**
> 
> **Most likely causes:**

|Cause|Symptom|Fix|
|---|---|---|
|**Quota exceeded**|Region has no capacity for requested VM type|Use different instance type or region|
|**VNet/subnet exhausted**|No available IP addresses|Expand subnet or use different VNet|
|**Permission issue**|Cross-account role cannot launch instances|Fix IAM/service principal permissions|
|**Instance type unavailable**|Specific VM SKU out of stock|Select alternative instance type|
|**Init script failure**|Cluster starts then terminates quickly|Check init script logs|

> **Exam question:** **Cluster worked yesterday but fails today with "CLOUD_PROVIDER_LAUNCH_FAILURE". Code hasn't changed.**
> 
> **First troubleshooting step?**
> 
> - A. Change the Spark version
> - B. Check cloud provider quotas and capacity in the region
> - C. Reinstall all libraries
> - D. Delete and recreate the cluster

**Answer: B**

Cloud provider failures are usually transient capacity issues. Check: quota limits, spot instance availability, subnet capacity.

---

### 6E.2 — Library conflicts

> **Cluster starts successfully, but notebook throws:**
> 
> ```
> ImportError: cannot import name 'XYZFunction' from 'pandas'
> ModuleNotFoundError: No module named 'custom_lib'
> TypeError: function got unexpected keyword argument (version mismatch)
> ```
> 
> **Causes and fixes:**

|Issue|Symptom|Fix|
|---|---|---|
|**Version conflict**|Function signature changed between versions|Pin library versions: `pandas==2.0.3`|
|**Missing library**|ModuleNotFoundError|Install via cluster library or `%pip install`|
|**Conflicting dependencies**|Library A needs numpy 1.x, Library B needs numpy 2.x|Use version-compatible set, or isolated environments|
|**Init script installs wrong version**|Works locally, fails on cluster|Check init script execution order|

> **Best practice for library management?**
> 
> - A. Always install latest versions
> - B. Pin exact versions in a requirements.txt and install at cluster/notebook level
> - C. Use only built-in libraries
> - D. Install libraries in every notebook cell

**Answer: B**

```python
# In notebook (scoped to session):
%pip install pandas==2.0.3 scikit-learn==1.3.2

# Or cluster-level: attach requirements.txt or individual libraries
```

---

### 6E.3 — Out of Memory: Driver vs Executor

> **Key distinction for OOM errors:**

|OOM Type|Caused By|Error Location|Fix|
|---|---|---|---|
|**Driver OOM**|`.collect()`, `.toPandas()`, broadcast too-large table, too many `display()`|Driver logs|Increase `spark.driver.memory` or reduce data sent to driver|
|**Executor OOM**|Large partitions, skew, wide transformations, insufficient memory per task|Executor logs|Increase `spark.executor.memory`, add executors, increase partitions|

> **Notebook runs: `df.toPandas()` on a 50GB DataFrame. Error: "java.lang.OutOfMemoryError" in DRIVER.**
> 
> **Fix?**
> 
> - A. Increase `spark.executor.memory`
> - B. Increase `spark.driver.memory` and/or reduce DataFrame before converting
> - C. Add more worker nodes
> - D. Increase `spark.sql.shuffle.partitions`

**Answer: B**

`.toPandas()` = pulls ALL data to the **driver** as a Pandas DataFrame. 50GB → needs 50GB+ driver memory. Solutions:

1. Filter/aggregate BEFORE `.toPandas()` (reduce data)
2. Use `.limit(1000).toPandas()` for sampling
3. Increase driver memory (if data truly needed)

---

### 6E.4 — OOM patterns and solutions

> **Classify each scenario:**
> 
> |Scenario|OOM Type|Solution|
> |---|---|---|
> |`df.collect()` on 100M rows|Driver|Filter first, or use `df.take(100)`|
> |`broadcast(large_table)` where table = 20GB|Driver|Remove broadcast hint, use shuffle join|
> |Join with extreme skew (1 key = 90% data)|Executor|Salt key or enable AQE skew join|
> |`groupBy().agg()` with 10M groups|Executor|Increase memory, more partitions|
> |Storing too many accumulator values|Driver|Reduce accumulator scope|
> 
> **Exam question:** **Error: "org.apache.spark.SparkException: Job aborted due to stage failure... java.lang.OutOfMemoryError: Java heap space" on an executor.**
> 
> **Which TWO actions help?**
> 
> - A. Increase `spark.executor.memory`
> - B. Increase `spark.driver.memory`
> - C. Increase `spark.sql.shuffle.partitions` (more, smaller partitions)
> - D. Decrease number of worker nodes
> - E. Use `spark.sql.autoBroadcastJoinThreshold = -1` (disable broadcast)

**Answer: A, C**

Executor OOM → give executors more memory (A) OR make each partition smaller so each task needs less memory (C). B = driver memory (wrong OOM type). D = fewer nodes makes it worse. E = helpful only if broadcast causing driver OOM.

---

### 6E.5 — Slow cluster startup

> **Job takes 8 minutes just to start the cluster before any task runs.**
> 
> **Solutions to reduce startup time:**

|Solution|Effect|
|---|---|
|**Cluster pool**|Pre-warmed instances → start in seconds instead of minutes|
|**Serverless compute**|No cluster management → near-instant start|
|**All-purpose cluster** (keep running)|Already running → zero start time (but costs $$)|
|**Shared job cluster**|Start once → reuse across tasks in same job|
|**Smaller cluster initially**|Fewer instances = faster to acquire + auto-scale up|

> **For production batch jobs running 4x daily, best approach to reduce startup overhead?**
> 
> - A. Keep an all-purpose cluster running 24/7
> - B. Use a cluster pool with warm instances
> - C. Use serverless compute
> - D. Both B and C are good options depending on workload

**Answer: D**

- Cluster pool = good for custom cluster configs, guaranteed capacity
- Serverless = simplest, no management, but limited to Python/SQL

---

### 6E.6 — Init script failures

> **Cluster starts but terminates within 2 minutes. Notebooks never run.**
> 
> **Most likely cause?**
> 
> - A. Spark configuration error
> - B. Init script failed (non-zero exit code terminates cluster)
> - C. Network timeout
> - D. License expiration

**Answer: B**

Init scripts run during cluster startup. If they fail (exit code ≠ 0), cluster terminates. Diagnosis:

```
Cluster Events → find "INIT_SCRIPTS_FAILED"
Cluster → Driver Logs → check init script output
```

Common init script failures:

- Package download timeout (network issue)
- `apt-get install` fails (missing dependency)
- Script has wrong permissions (`chmod +x` needed)
- Script syntax error (bash error)

---

### 6E.7 — Comprehensive troubleshooting decision tree

> **Given a performance issue, where to look:**
> 
> ```
> Job slow?
> ├── Cluster startup slow → Pool / Serverless
> ├── One task much slower than others → focus on that task
> │   ├── Spark UI → Stage with high duration
> │   │   ├── One task >>> others → DATA SKEW
> │   │   ├── All tasks slow + spill → MEMORY PRESSURE
> │   │   ├── All tasks slow + high shuffle → SHUFFLE BOTTLENECK
> │   │   └── All tasks slow + high GC → MEMORY PRESSURE + GC
> │   └── Task waiting for dependency → DAG optimization needed
> └── All runs getting progressively slower → DATA GROWTH
>     └── Add Liquid Clustering / Predictive Optimization
> 
> Job fails?
> ├── Cluster never starts → Cloud quota / VNet / Permissions
> ├── Cluster starts then dies → Init script failure
> ├── Task fails with OOM → Check Driver vs Executor
> │   ├── Driver OOM → .collect()/.toPandas()/broadcast too large
> │   └── Executor OOM → skew / partition too large / insufficient memory
> └── Task fails with error → Read error message + logs
> ```

---

## GOTCHAS — Section 6

---

**Gotcha #1: Data skew ≠ slow cluster**

- Skew = ONE task slow, rest fast (look at task duration variance)
- Slow cluster = ALL tasks slow (undersized or resource contention)
- Treatment is completely different

**Gotcha #2: AQE is ON by default in Databricks**

- `spark.sql.adaptive.enabled = true` (default)
- Handles: coalescing partitions, skew join, broadcast threshold at runtime
- Still need to tune `shuffle.partitions` for initial plan

**Gotcha #3: `OPTIMIZE` ≠ `VACUUM`**

- OPTIMIZE = compact small files → fewer, larger files (performance)
- VACUUM = delete old unreferenced files → save storage (cleanup)
- Both needed, different purposes. Predictive Optimization handles both.

**Gotcha #4: VACUUM breaks time travel**

- After VACUUM with 7-day retention: cannot query versions > 7 days old
- `DESCRIBE HISTORY table` still shows history, but `VERSION AS OF` will fail for vacuumed versions

**Gotcha #5: Liquid Clustering ≠ partitioning**

- Partitioning creates physical directories (1 dir per value)
- Liquid Clustering organizes data WITHIN files (no directory structure)
- Cannot use both on same table

**Gotcha #6: Spill is ALWAYS bad**

- Any disk spill > 0 = performance degradation
- Small spill (MBs) = minor impact
- Large spill (GBs) = severe impact (10x-100x slower than memory)

**Gotcha #7: Driver OOM most common cause = `.collect()` or `.toPandas()`**

- These pull ALL data to single machine (driver)
- Never call on large DataFrames without `.limit()` or `.filter()` first
- Broadcast join with table > 10GB also causes driver OOM

**Gotcha #8: `max_concurrent_runs = 1` → skipped runs are LOST**

- Not queued — completely dropped
- If trigger fires during active run → new run never happens
- Set higher if runs are short and triggers frequent

**Gotcha #9: Predictive Optimization timing is NOT guaranteed**

- Runs "when beneficial" — could be hours after fragmentation detected
- For time-sensitive workloads: run `OPTIMIZE` manually before critical reads

**Gotcha #10: Cluster pool ≠ shared cluster**

- Pool = reserve idle instances for faster startup (instances assigned to new clusters)
- Shared job cluster = one cluster reused across tasks in SAME job
- Pool spans multiple jobs; shared cluster is within one job

---

## CHEATSHEET — Section 6

| SPARK UI: BOTTLENECK IDENTIFICATION |
|---| 
| SYMPTOM                    → DIAGNOSIS |
| 1 task >>> others (time)   → DATA SKEW |
| Fix: AQE skew join, salting, isolate+union |
| Spill (Disk) > 0           → MEMORY PRESSURE |
| Fix: ↑ executor memory, ↑ partitions, filter earlier |
| Shuffle Read/Write huge    → SHUFFLE BOTTLENECK |
| Fix: broadcast join, pre-filter, bucket tables, ↓ columns |
| GC Time > 10%              → MEMORY PRESSURE (GC thrashing) |
| Fix: ↑ memory, reduce cached data, tune GC |
| All tasks uniform + slow   → UNDERSIZED CLUSTER / big data |
| Fix: more executors, larger instances, optimize data layout |
| Scheduler Delay > 1s       → CLUSTER OVERLOADED |
| Fix: more executors, fewer concurrent jobs |

| OOM DECISION TREE |
|---| 
| Where does error occur? |
| DRIVER OOM: |
| Causes: .collect(), .toPandas(), broadcast(big_table), |
| too many accumulators, large display() |
| Fix: spark.driver.memory ↑, reduce data sent to driver |
| EXECUTOR OOM: |
| Causes: large partition (skew), wide join/agg, |
| insufficient memory per task |
| Fix: spark.executor.memory ↑, shuffle.partitions ↑, |
| AQE skew join, more executors |
| RULE: Operations that move data TO driver = Driver OOM risk |
| Operations across DISTRIBUTED data = Executor OOM risk |

| LIQUID CLUSTERING vs LEGACY |
|---| 
| Partitioning    Z-ORDER    Liquid Clustering |
| Change keys:      ✗              ✗           ✓ (ALTER TABLE) |
| Small files:      YES            No          No |
| Auto on write:    ✗              ✗           ✓ (incremental) |
| Recommendation:   Legacy         Legacy      USE THIS (new) |
| Syntax: |
| CREATE TABLE t (...) CLUSTER BY (col1, col2); |
| ALTER TABLE t CLUSTER BY (new_col);  -- change key, no full |
| OPTIMIZE t;  -- apply clustering to existing data |

| PREDICTIVE OPTIMIZATION |
|---| 
| What: Automated OPTIMIZE + VACUUM (no user action) |
| When: System detects fragmentation or old files |
| Enable: ALTER CATALOG/SCHEMA/TABLE SET TBLPROPERTIES(...) |
| Inheritance: table > schema > catalog (most specific wins) |
| OPTIMIZE trigger: many small files detected |
| VACUUM trigger: old unreferenced files past retention |
| ⚠️ NOT instant — runs asynchronously when beneficial |
| ⚠️ For immediate need: run OPTIMIZE/VACUUM manually |

| CLUSTER TROUBLESHOOTING |
|---| 
| STARTUP FAILURE: |
| Cloud quota exceeded → change instance type / region |
| VNet IP exhausted → expand subnet |
| IAM permission → fix cross-account role |
| STARTS THEN DIES (< 2 min): |
| Init script failed → check init script logs |
| Fix: test init script locally, add error handling |
| SLOW STARTUP: |
| Solution priority: |
| 1. Serverless (instant, no cluster) |
| 2. Cluster Pool (pre-warmed, seconds) |
| 3. Shared job cluster (start once, reuse) |
| 4. Smaller initial + auto-scale |
| LIBRARY CONFLICTS: |
| Pin versions: pandas==2.0.3 |
| Use %pip install (session-scoped) |
| Check dependency compatibility |

| RUN HISTORY & MONITORING |
|---| 
| Jobs UI shows: |
| Duration trend (↑ = growing data or degrading performance) |
| Success/failure rate (identify flaky jobs) |
| Per-task breakdown (find bottleneck task) |
| Timeline/Gantt view (identify parallelism opportunities) |
| Pipeline Event Log: |
| Dataset-level progress |
| Error details per table |
| Data quality violations |
| Key statuses: Succeeded | Failed | Skipped | Timed Out |
| max_concurrent_runs = 1 + active run → new run = SKIPPED |
| Repair Run: re-executes ONLY failed + downstream skipped |
| Preserves succeeded tasks. Shows as single run in history. |


---

**Mnemonics Section 6:**

- **Skew = "one task rules them all"** — max duration >>> median
- **Spill = "data homeless, sleeping on disk"** — always bad performance
- **Driver OOM = COLLECT/PANDAS/BROADCAST** — data going TO one node
- **Executor OOM = SKEW/BIG PARTITIONS** — data too much PER task
- **Liquid Clustering = FLEXIBLE** — change keys with ALTER TABLE, no rewrite
- **Predictive Optimization = AUTOPILOT** — OPTIMIZE + VACUUM automated
- **VACUUM = DELETE old files** (breaks time travel beyond retention)
- **OPTIMIZE = COMPACT small files** (improves read performance)
- **Pool = pre-warmed VMs waiting** — startup in seconds not minutes
- **AQE = Spark's auto-tuner** — coalesce, skew join, broadcast at runtime