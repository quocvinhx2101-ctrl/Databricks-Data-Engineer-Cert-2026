## SECTION 1 — DATABRICKS INTELLIGENCE PLATFORM (New Format May 2026)

**2 Subsections:**

- **1A**: Understand the core components (Architecture, Delta Lake, Unity Catalog)
- **1B**: Understand compute services (characteristics, limitations, cost models, selection)

---

## SUBSECTION 1A — Core Components

---

### 1A.1 — Platform Architecture: Control Plane vs Data Plane

> **A security architect asks: "If Databricks is breached, can attackers access our data?"**
> 
> **Which statement correctly describes the Databricks architecture?**
> 
> - A. All data is stored in the Databricks Control Plane alongside the management services
> - B. Customer data resides in the customer's cloud account (Data Plane); only metadata and management services live in the Control Plane
> - C. Data is split equally between Control Plane and Data Plane for redundancy
> - D. The Data Plane only contains compute resources; all data is in the Control Plane

**Answer: B**

Explanation:

```
| CONTROL PLANE |
|---| 
| (Databricks-managed) |
| • Web Application / UI |
| • Notebook service |
| • Job scheduler / orchestration |
| • Unity Catalog metadata |
| • REST API endpoints |
| • Cluster management |
| (secure connection) |
| DATA PLANE |
| (Customer's cloud account) |
| • Compute (VMs / clusters) |
| • Data files (Delta, Parquet) |
| • Cloud storage (S3/ADLS/GCS) |
| • Network (VPC/VNet) |
| • Serverless compute* |
* Serverless runs on Databricks-managed infra but processes data in customer's storage
```

Key: If Control Plane is compromised → attacker sees metadata but **CANNOT access data files** (located in customer cloud).

---

### 1A.2 — Platform Architecture: Serverless compute placement

> **A data engineer is told that Serverless compute runs on "Databricks-managed infrastructure." They're concerned about data security.**
> 
> **Which statement is TRUE about Serverless compute and data access?**
> 
> - A. Data is copied to Databricks infrastructure for processing, then deleted after
> - B. Serverless compute runs in Databricks-managed VMs but accesses data directly in the customer's cloud storage without copying it
> - C. Serverless compute runs in the customer's VPC/VNet just like classic clusters
> - D. Serverless compute can only access Databricks-internal datasets

**Answer: B**

Explanation: Serverless VMs are managed by Databricks BUT they read/write data directly to customer's storage (S3/ADLS/GCS). Data never persists on Databricks infra. Security = same as classic clusters (UC governance applies).

---

### 1A.3 — Delta Lake: Core capabilities

> **A team currently stores data as raw Parquet files on ADLS. They experience issues with:**
> 
> - Concurrent writes corrupting data
> - No way to rollback bad writes
> - Schema changes breaking downstream jobs
> - Small files accumulating from streaming
> 
> **Which Delta Lake features address EACH of these issues?**

|Problem|Delta Lake Feature|
|---|---|
|Concurrent write corruption|**ACID Transactions** (optimistic concurrency via transaction log)|
|No rollback capability|**Time Travel** (VERSION AS OF, RESTORE)|
|Schema changes breaking jobs|**Schema Enforcement + Schema Evolution**|
|Small file accumulation|**OPTIMIZE** (file compaction)|

> **Exam question format:**
> 
> - A. Delta Lake provides ACID transactions, time travel, schema enforcement, and automatic file compaction
> - B. Delta Lake provides ACID transactions but requires manual file management
> - C. Delta Lake provides schema enforcement but does not support concurrent writes
> - D. Delta Lake provides time travel only for managed tables, not external tables

**Answer: A**

---

### 1A.4 — Delta Lake: Transaction Log deep understanding

> **A data engineer creates a new Delta table and performs 5 operations: CREATE, INSERT, INSERT, UPDATE, DELETE.**
> 
> **How many versions does the table have?**
> 
> - A. 1 (only the final state)
> - B. 4 (excluding CREATE)
> - C. 5 (each operation creates a new version)
> - D. 6 (CREATE = version 0, then 5 operations)

**Answer: C (or D depending on interpretation)**

Explanation:

```
Version 0: CREATE TABLE (empty table created)
Version 1: INSERT (data added)
Version 2: INSERT (more data added)
Version 3: UPDATE (rows modified)
Version 4: DELETE (rows removed)
```

- Every write operation = new version in transaction log
- `DESCRIBE HISTORY table` shows all 5 entries
- CREATE TABLE itself counts as version 0

---

### 1A.5 — Delta Lake: What Delta Lake is NOT

> **Which statement about Delta Lake is INCORRECT?**
> 
> - A. Delta Lake is a storage format built on top of Parquet files
> - B. Delta Lake provides a query engine that replaces Apache Spark
> - C. Delta Lake maintains a transaction log (_delta_log) for ACID guarantees
> - D. Delta Lake supports both batch and streaming reads/writes

**Answer: B**

Explanation: Delta Lake is a **storage layer/format** — NOT a query engine. It still uses Spark (or Photon) as the execution engine. Delta provides: file format + transaction log + protocol. Query execution = Spark/Photon.

---

### 1A.6 — Unity Catalog: Three-level namespace

> **A data engineer writes: `SELECT * FROM orders`. The query fails with "table not found."**
> 
> **The table exists at `prod_catalog.sales_schema.orders`. What is the most likely cause?**
> 
> - A. The user doesn't have SELECT permission on the table
> - B. The user's default catalog and/or default schema don't match where the table lives
> - C. The table is an external table and requires special syntax
> - D. Unity Catalog doesn't support unqualified table names

**Answer: B**

Explanation:

```sql
-- Unqualified name resolution:
-- SELECT * FROM orders
-- → resolves to: <default_catalog>.<default_schema>.orders

-- Fix option 1: Use fully qualified name
SELECT * FROM prod_catalog.sales_schema.orders;

-- Fix option 2: Set defaults
USE CATALOG prod_catalog;
USE SCHEMA sales_schema;
SELECT * FROM orders;  -- Now resolves correctly
```

Best practice: Always use **fully qualified names** (`catalog.schema.table`) in production code.

---

### 1A.7 — Unity Catalog: Hierarchy & purpose

> **Match each Unity Catalog component to its purpose:**

|Component|Purpose|
|---|---|
|**Metastore**|Top-level container; 1 per region; holds all catalogs|
|**Catalog**|Logical grouping (e.g., `dev`, `prod`, `finance`)|
|**Schema** (Database)|Namespace within catalog (e.g., `bronze`, `silver`, `gold`)|
|**Table/View/Function**|Actual data objects|

> **Exam question:** **Which Unity Catalog object is the highest level in the namespace hierarchy?**
> 
> - A. Catalog
> - B. Metastore
> - C. Schema
> - D. Workspace

**Answer: B** — Metastore > Catalog > Schema > Table

---

### 1A.8 — Unity Catalog: Key value propositions

> **A CTO asks: "Why do we need Unity Catalog? We already have IAM policies on our cloud storage."**
> 
> **Which THREE capabilities does Unity Catalog provide that cloud IAM alone cannot? (Choose three.)**
> 
> - A. Fine-grained table/column/row-level access control
> - B. Automated data lineage tracking across tables, notebooks, and dashboards
> - C. Centralized audit logging of all data access
> - D. Faster query performance through caching
> - E. Data discovery and search across the organization
> - F. Automatic data backup and disaster recovery

**Answer: A, B, C (also E)**

Explanation:

- Cloud IAM = file/folder level only (can't do column masking or row filters)
- UC provides: governance + lineage + audit + discovery + sharing — all from one place
- D is false — UC doesn't provide caching (that's Spark/Photon)
- F is false — UC doesn't handle backups

---

### 1A.9 — Delta Lake + Unity Catalog integration

> **A managed table is created in Unity Catalog:**
> 
> ```sql
> CREATE TABLE prod.analytics.customers (id INT, name STRING, email STRING);
> ```
> 
> **Which statements are TRUE? (Choose two.)**
> 
> - A. Data files are stored in the UC-managed storage location (metastore root or catalog/schema location)
> - B. The table owner automatically has ALL PRIVILEGES and can grant to others
> - C. The table is stored in the user's personal workspace directory
> - D. DROP TABLE will only remove metadata, keeping data files intact
> - E. Time travel is disabled for UC-managed tables

**Answer: A, B**

Explanation:

- A ✓ — Managed tables store data in UC-managed location
- B ✓ — Creator = owner, has full control + can GRANT
- C is false — personal directory ≠ UC-managed storage
- D is false — managed table DROP = deletes metadata + data
- E is false — time travel works on ALL Delta tables

---

### 1A.10 — Delta Lake: ACID properties explained

> **Two concurrent processes:**
> 
> - Process A: Reading table `orders` (long-running report, takes 10 minutes)
> - Process B: `DELETE FROM orders WHERE status = 'cancelled'` (runs at minute 5)
> 
> **Does Process A see the deleted rows?**
> 
> - A. Yes — Process A reads a consistent snapshot from when it started (snapshot isolation)
> - B. No — Process B's DELETE is immediately visible to all readers
> - C. Depends on isolation level configuration
> - D. Process A fails because the rows it's reading were deleted mid-query

**Answer: A**

Explanation: Delta Lake uses **snapshot isolation**:

- Process A started reading version N → it reads version N throughout, regardless of new commits
- Process B commits version N+1 (with deletes)
- Process A never sees N+1 changes — its read is **consistent** from start to finish
- No dirty reads, no phantom reads

---

## SUBSECTION 1B — Compute Services

---

### 1B.1 — Compute types overview

> **Match each compute type to its primary use case:**

|Compute Type|Primary Use Case|Key Characteristic|
|---|---|---|
|**All-Purpose Cluster**|Interactive development, exploration|Long-running, manual start/stop|
|**Job Cluster**|Scheduled ETL, production workloads|Auto-terminates after job completes|
|**SQL Warehouse**|BI queries, dashboards, SQL analytics|Optimized for SQL, auto-scaling|
|**Serverless Compute**|Any workload without infra management|Instant start, auto-optimized, pay-per-use|

---

### 1B.2 — Compute characteristics deep dive

> **A team needs to run an interactive PySpark notebook for 8 hours while exploring data. Which compute is LEAST appropriate?**
> 
> - A. All-Purpose Cluster
> - B. Serverless Compute for Notebooks
> - C. Job Cluster
> - D. Single-node All-Purpose Cluster

**Answer: C**

Explanation: Job Clusters are designed to **auto-terminate** after a job completes. They cannot be used interactively — they're only launchable via Jobs/Workflows. For 8-hour interactive work: All-Purpose or Serverless.

---

### 1B.3 — Compute limitations (CRITICAL for exam)

> **Which TWO limitations apply to Serverless compute? (Choose two.)**
> 
> - A. Only supports Python and SQL (no R, no Scala)
> - B. Cannot access Unity Catalog tables
> - C. Cannot run Structured Streaming jobs
> - D. Cannot install custom native libraries (only pip packages)
> - E. Has a maximum execution time of 1 hour

**Answer: A, D**

Explanation:

|Limitation|Serverless|Classic Cluster|
|---|---|---|
|Languages|Python + SQL only|Python, SQL, R, Scala|
|Custom native libs (C/C++)|Limited/Not supported|Full control (init scripts)|
|Streaming|Supported|Supported|
|UC access|Full|Full|
|Max runtime|No hard limit|No hard limit|
|GPU support|Available (GPU serverless)|Available|
|Custom Spark configs|Limited|Full control|
|Init scripts|Not supported|Supported|

---

### 1B.4 — Compute cost models

> **Compare cost models for each compute type:**

|Compute|Cost Model|When Cheapest|
|---|---|---|
|All-Purpose Cluster|Pay per VM-hour (even when idle)|Long interactive sessions|
|Job Cluster|Pay per VM-hour (only during job)|Scheduled batch jobs|
|SQL Warehouse (Classic)|Pay per DBU consumed + VM-hour|Predictable SQL workloads|
|SQL Warehouse (Serverless)|Pay per DBU consumed (no VM cost)|Bursty SQL queries|
|Serverless Compute|Pay per compute-second used|Short, bursty workloads|

> **Exam question:** **A job runs for 15 minutes daily at 2am. Currently uses All-Purpose Cluster (never stopped). What saves the most cost?**
> 
> - A. Switch to Job Cluster
> - B. Switch to Serverless Compute
> - C. Keep All-Purpose but enable auto-terminate after 30 minutes
> - D. Both A and B would save significant cost compared to current setup

**Answer: D**

Explanation:

- Current: All-Purpose running 24/7 = pay 24 hours × cost/hour. Used only 15 min.
- Job Cluster: pay only 15 min (auto-terminates) + ~5 min startup
- Serverless: pay only 15 min (instant start, no startup cost)
- Both save ~95% vs always-on All-Purpose

---

### 1B.5 — SQL Warehouse: Sizing vs Scaling

> **50 analysts run concurrent dashboard queries on a SQL Warehouse (size: Medium, max clusters: 1). They experience long queue times.**
> 
> **Which change resolves the CONCURRENCY issue?**
> 
> - A. Increase warehouse size from Medium to XL
> - B. Increase max clusters from 1 to 10
> - C. Switch from Classic to Serverless warehouse
> - D. Both B and C address concurrency

**Answer: D**

Explanation:

|Action|What it improves|
|---|---|
|Increase **size** (Medium → XL)|Single query speed (more resources per query)|
|Increase **max clusters** (1 → 10)|**Concurrency** (parallel queries across clusters)|
|Switch to **Serverless**|Auto-scales clusters on demand (handles concurrency automatically)|

- "Queue times" = concurrency issue → need more clusters, not bigger cluster
- B = manual scaling; C = automatic scaling. Both solve it.

---

### 1B.6 — SQL Warehouse: Auto Stop

> **A SQL Warehouse refreshes a dashboard once daily at 9am (takes 5 minutes). The warehouse runs 24/7.**
> 
> **Which configuration minimizes cost while maintaining the scheduled refresh?**
> 
> - A. Set Auto Stop to 5 minutes (warehouse stops 5 min after last query)
> - B. Set Auto Stop to 10 minutes and ensure the schedule triggers the warehouse to start
> - C. Disable the warehouse entirely and manually start it each morning
> - D. Reduce warehouse size to 2X-Small

**Answer: B**

Explanation:

- Auto Stop = warehouse auto-shuts down after period of inactivity
- Scheduled queries auto-START the warehouse (even if stopped)
- Flow: 9am → query triggers start → runs 5 min → idle 10 min → auto-stops
- Total running time: ~15 min/day instead of 24 hours

---

### 1B.7 — Serverless vs Classic: When to choose which

> **Match each scenario to the optimal compute:**

|Scenario|Best Compute|Why|
|---|---|---|
|Ad-hoc notebook exploration, unpredictable schedule|Serverless|Instant start, no idle cost|
|24/7 Structured Streaming pipeline|Classic Job Cluster (dedicated)|Continuous = serverless expensive|
|100 analysts running SQL dashboards|Serverless SQL Warehouse|Auto-scale, zero management|
|ML training with custom CUDA libraries|Classic GPU Cluster|Custom libs not supported on serverless|
|Nightly ETL batch job (30 min)|Serverless OR Job Cluster|Both work; serverless = faster start|
|Development with Scala/R|Classic All-Purpose Cluster|Serverless doesn't support R/Scala|

---

### 1B.8 — Photon engine

> **An ETL job scans 2TB of Delta data, performs string transformations, and aggregates results. Photon is enabled on the cluster.**
> 
> **Which statement about Photon is TRUE?**
> 
> - A. Photon replaces Apache Spark entirely with a new query engine
> - B. Photon is a vectorized query engine written in C++ that accelerates Spark SQL operations on Delta tables
> - C. Photon only works with Parquet files, not Delta
> - D. Photon requires manual configuration for each query

**Answer: B**

Explanation:

- Photon = C++ vectorized engine that **works alongside Spark** (not replacement)
- Automatically accelerates: scans, filters, joins, aggregations, string operations
- Best performance on: Delta Lake tables with columnar operations
- Does NOT accelerate: Python UDFs, RDD API, non-SQL operations
- Enabled at cluster level → all queries benefit automatically

---

### 1B.9 — Cluster Pool concept

> **A team runs 20 short-lived jobs throughout the day. Each job needs a 4-worker cluster. Currently, each job waits 5-8 minutes for cluster startup.**
> 
> **Which solution reduces startup time to ~30 seconds?**
> 
> - A. Use an always-running All-Purpose cluster shared across jobs
> - B. Create a Cluster Pool with 4 pre-warmed instances
> - C. Switch all jobs to Serverless compute
> - D. Both B and C achieve near-instant startup

**Answer: D**

Explanation:

- **Cluster Pool**: Pre-allocates idle VMs → jobs attach instantly (~30s)
- **Serverless**: Databricks manages warm pools internally → instant start
- A works but expensive (idle 24/7 paying for unused time between jobs)
- Both B and D eliminate cold start. Serverless = zero management; Pool = more control.

---

### 1B.10 — Compute selection: Complex multi-workload

> **Organization has these simultaneous workloads:**
> 
> |#|Workload|Language|Duration|Frequency|Data Size|
> |---|---|---|---|---|---|
> |1|Real-time fraud detection|Python (streaming)|24/7|Continuous|10GB/hour|
> |2|Nightly sales ETL|SQL + Python|45 min|Daily 2am|500GB|
> |3|Executive BI dashboard|SQL|On-demand|Hundreds of times/day|50GB|
> |4|Data science experimentation|Python + R|Unpredictable|Ad-hoc|5-50GB|
> |5|Quarterly model retraining|Python (GPU)|8 hours|Quarterly|200GB|
> 
> **Match each workload to optimal compute:**

|#|Workload|Optimal Compute|Reasoning|
|---|---|---|---|
|1|Fraud detection 24/7|**Classic Job Cluster (dedicated)**|Continuous streaming = fixed cost better than serverless per-second billing|
|2|Nightly ETL|**Serverless Compute** or **Job Cluster**|Short-lived, scheduled, auto-terminate|
|3|BI Dashboard|**Serverless SQL Warehouse**|High concurrency, auto-scale, SQL optimized|
|4|DS experimentation|**Classic All-Purpose** (supports R)|Needs R support, interactive, unpredictable|
|5|Model retraining|**Classic GPU Job Cluster**|Needs GPU + custom CUDA libs, ephemeral|

---

### 1B.11 — Cost trap: Over-provisioned compute

> **A data engineer uses a 32-worker cluster for a job that processes 10GB of data in 3 minutes. The cluster startup takes 7 minutes. Total cost: $15 per run.**
> 
> **Which change reduces cost the MOST while maintaining similar performance?**
> 
> - A. Reduce to 4 workers (job takes 8 minutes, startup still 7 min, total cost: $3)
> - B. Switch to Serverless (job takes 3 minutes, 0 startup, total cost: $2)
> - C. Switch to single-node cluster (job takes 15 minutes, startup 5 min, total cost: $1.50)
> - D. Keep 32 workers but use spot instances (total cost: $5)

**Answer: B**

Explanation:

- 10GB = small data, doesn't need 32 workers
- Serverless: auto-sizes to workload, no startup delay, pay only 3 min of compute
- A also saves but still pays startup time
- C saves most $ but 15 min runtime may not meet SLA
- B = best balance of cost + performance

---

### 1B.12 — Warehouse types: Classic vs Pro vs Serverless

> **Which SQL Warehouse type supports each feature?**

|Feature|Classic|Pro|Serverless|
|---|---|---|---|
|SQL query execution|✓|✓|✓|
|Predictive I/O|✗|✓|✓|
|Query acceleration|✗|✓|✓|
|Serverless auto-scaling|✗|✗|✓|
|Customer-managed keys|✓|✓|✓|
|Intelligent workload management|✗|✓|✓|

> **Exam question:** **Which SQL Warehouse type provides query acceleration AND eliminates infrastructure management?**
> 
> - A. Classic
> - B. Pro
> - C. Serverless
> - D. Both Pro and Serverless

**Answer: C** — Serverless = query acceleration + zero infra management. Pro has query acceleration but still requires cluster configuration.

---

### 1B.13 — Cluster configuration: Driver vs Worker

> **A PySpark job collects 50GB of data to the driver using `.collect()`. The job fails with OOM on the driver node.**
> 
> **Which fix is correct?**
> 
> - A. Increase worker node memory
> - B. Increase driver node memory
> - C. Add more worker nodes
> - D. Avoid `.collect()` and use `.write` or `display()` instead

**Answer: D (best practice), B (immediate fix)**

Explanation:

- `.collect()` pulls ALL data to **driver node** memory → OOM if data > driver memory
- A/C are false — workers are not involved in `.collect()` (data already on driver)
- B = temporary fix (increase driver RAM)
- D = correct approach: never collect large datasets to driver
- Rule: `.collect()` only for small results (<1GB). For large data: write to table or use `display()` (which limits output).

---

### 1B.14 — Spot instances / Preemptible VMs

> **A job cluster uses spot instances (Azure: Low Priority VMs) for workers. Mid-job, the cloud provider reclaims 3 of 8 spot workers.**
> 
> **What happens?**
> 
> - A. The entire job fails immediately
> - B. Spark automatically retries failed tasks on remaining workers (job continues but slower)
> - C. The job is paused until spot instances become available again
> - D. Data is corrupted because tasks were interrupted mid-write

**Answer: B**

Explanation:

- Spark has built-in **task retry** mechanism
- Lost workers → their in-progress tasks are re-scheduled on remaining workers
- Job continues with reduced parallelism (slower but still completes)
- Best practice: Use spot for workers, **on-demand for driver** (driver loss = job failure)
- D is false — Delta's ACID transactions ensure no partial/corrupt writes

---

### 1B.15 — Compute auto-termination behavior

> **An All-Purpose Cluster has auto-terminate set to 30 minutes. A data engineer runs a cell, waits 45 minutes, then runs another cell.**
> 
> **What happens when they run the second cell?**
> 
> - A. The cell runs immediately on the existing cluster
> - B. The cluster restarts (5-8 min wait), then the cell runs. All previous variables are lost.
> - C. An error occurs — the engineer must manually restart the cluster
> - D. The cluster auto-restarts with all previous session variables preserved

**Answer: B**

Explanation:

- 45 min idle > 30 min auto-terminate → cluster terminated
- Running new cell → triggers auto-restart (takes 5-8 min)
- Previous SparkSession, variables, imports → ALL LOST (new process)
- To avoid: increase auto-terminate timeout or use Serverless (manages lifecycle automatically)

---

### 1B.16 — Unity Catalog + Compute interaction

> **A user attached to a Serverless SQL Warehouse tries to access table `prod.finance.salaries`. They get "permission denied."**
> 
> **Where is access control enforced?**
> 
> - A. At the cloud storage level (IAM policy blocks the warehouse)
> - B. At the Unity Catalog level (user lacks GRANT on the table)
> - C. At the warehouse level (warehouse configuration blocks the table)
> - D. At the network level (firewall rules)

**Answer: B**

Explanation: Unity Catalog is the **single enforcement point** for all data access:

- Regardless of compute type (All-Purpose, Job, SQL Warehouse, Serverless)
- User needs: `USE CATALOG` + `USE SCHEMA` + `SELECT` on table
- Cloud IAM = handles infra access (compute → storage connectivity)
- UC = handles data access (who can read/write which table)

---

### 1B.17 — Databricks Runtime versions

> **A data engineer's notebook fails with error: "Function ai_query is not supported in this runtime version."**
> 
> **Which action resolves this?**
> 
> - A. Install the ai_query package via pip
> - B. Upgrade the cluster to a newer Databricks Runtime that supports ai_query
> - C. Switch from Python to SQL
> - D. Enable Unity Catalog on the cluster

**Answer: B**

Explanation:

- Each Databricks Runtime (DBR) version includes specific features/functions
- Newer features (like AI functions) require newer runtime versions
- `ai_query`, `ai_generate_text` etc. require recent DBR versions
- Can't pip install built-in SQL functions — they're part of the runtime
- Serverless always runs latest runtime → this issue typically only on classic clusters

---

### 1B.18 — Compute: Access modes

> **A shared All-Purpose cluster is used by 5 team members. One member tries to use `spark.sparkContext` (RDD API).**
> 
> **What happens?**
> 
> - A. The RDD operation executes normally
> - B. Error: RDD API is not supported in Shared access mode
> - C. The operation runs but without Unity Catalog governance
> - D. Only the cluster admin can use RDD API

**Answer: B**

Explanation:

|Access Mode|UC Governed|RDD API|Supports|
|---|---|---|---|
|**Shared**|Yes|**NO** (blocked)|Python, SQL, R, Scala|
|**Single User**|Yes|Yes|All languages + RDD|
|**No Isolation Shared** (legacy)|No|Yes|All (no governance)|

- Shared mode enforces UC → blocks certain low-level APIs (RDD, SparkContext) that could bypass governance
- If user needs RDD: switch to Single User mode

---

## QUICK SUMMARY SECTION 1 (New Format)

**Subsection 1A — Core Components:**

| Must-Know                 | Key Fact                                                          |
| ------------------------- | ----------------------------------------------------------------- |
| Architecture              | Control Plane = management; Data Plane = customer data + compute  |
| Serverless data access    | Processes data in customer's storage, VMs managed by Databricks   |
| Delta Lake features       | ACID, time travel, schema enforcement/evolution, OPTIMIZE         |
| Delta Lake ≠ query engine | Delta = storage layer; Spark/Photon = execution                   |
| Transaction log           | Every write = new version; enables time travel + concurrent reads |
| Snapshot isolation        | Readers see consistent snapshot regardless of concurrent writes   |
| UC three-level namespace  | Metastore > Catalog > Schema > Table                              |
| UC value                  | Governance + lineage + audit + discovery (not caching or backup)  |

**Subsection 1B — Compute Services:**

|Must-Know|Key Fact|
|---|---|
|Serverless limitations|Python + SQL only; no custom native libs; no init scripts; limited Spark configs|
|SQL Warehouse sizing vs scaling|Size = single query speed; Max clusters = concurrency|
|Auto Stop|Warehouse stops after inactivity; scheduled queries auto-restart it|
|Cost model|Serverless = per-second; Classic = per-hour (even idle)|
|24/7 streaming|Classic dedicated cheaper than serverless|
|Short bursty jobs|Serverless cheaper (instant start, no idle)|
|Cluster Pool|Pre-warmed VMs → ~30s startup|
|`.collect()` risk|Data goes to driver → OOM if too large|
|Shared access mode|Blocks RDD/SparkContext for UC governance|
|Spot instances|Workers can be reclaimed → Spark retries tasks|
|Photon|C++ vectorized engine, accelerates SQL on Delta, not Python UDFs|

---

Total: **18 scenarios** covering every angle of Section 1 (new format). Each subsection objective has at least 3-4 questions from different angles.

## SECTION 1 — GOTCHAS (Common Traps)

---

**Gotcha #1: Serverless ≠ always cheaper**

- Streaming 24/7 on Serverless = more expensive than dedicated cluster (continuous per-second billing)
- Rule: Serverless is cheaper when workload < 4-6 hours/day. Above that → dedicated cluster.

**Gotcha #2: SQL Warehouse size vs clusters**

- Question asks "queries run slow due to CONCURRENT users" → increase **max clusters** (scaling out)
- Question asks "single query runs slow on large data" → increase **size** (scaling up)
- Don't confuse: concurrency ≠ performance

**Gotcha #3: Shared access mode blocks RDD**

- If code uses `spark.sparkContext` or `sc.parallelize()` on Shared cluster → **Error**
- Only Single User mode can run RDD API

**Gotcha #4: Delta Lake ≠ Query Engine**

- Delta = storage FORMAT (Parquet + transaction log)
- Spark/Photon = execution ENGINE
- Question asks "Delta Lake provides..." → only true if related to storage/ACID/versioning
- False if it says Delta "executes queries" or "provides caching"

**Gotcha #5: Auto-terminate kills session variables**

- Cluster shuts down → restarts → loses all variables, imports, temp views
- Scenario "user runs cell after long idle" → must re-run setup cells

**Gotcha #6: Photon does not accelerate Python UDF**

- Photon only accelerates **native Spark SQL operations** (scan, filter, join, agg)
- Python UDF, pandas UDF, custom ML code → **NOT** optimized by Photon

**Gotcha #7: .collect() sends data to DRIVER, not worker**

- OOM on driver → fix = increase driver memory or (best) **don't collect**
- OOM on worker → fix = increase worker memory or increase partitions

**Gotcha #8: Spot/Low-priority instance should only be used for WORKER**

- Driver reclaimed = **entire job fails** (cannot retry)
- Worker reclaimed = tasks retry on remaining workers (job continues)

**Gotcha #9: Metastore = 1 per region**

- Cannot assign metastore in us-east-1 to workspace in eu-west-1
- Multi-region = multiple metastores + Delta Sharing between regions

**Gotcha #10: `USE CATALOG` + `USE SCHEMA` are PREREQUISITES**

- Having `SELECT` on table but missing `USE CATALOG` or `USE SCHEMA` → **still access denied**
- Permission chain must be complete top-down

---

## SECTION 1 — CHEATSHEET

| ARCHITECTURE |
|---| 
| Control Plane: UI, API, UC metadata, scheduler, notebook svc |
| Data Plane: VMs, data files, cloud storage, customer VNet |
| Serverless: Databricks VMs → reads customer's storage |

| DELTA LAKE |
|---| 
| = Parquet files + Transaction Log (_delta_log/) |
| ACID ✓ Time Travel ✓ Schema Enforce ✓ OPTIMIZE ✓ |
| Snapshot isolation: readers NEVER see partial writes |
| Every write = new version (tracked in JSON/checkpoint files) |

| UNITY CATALOG |
|---| 
| Metastore (1/region) > Catalog > Schema > Table/View/Function |
| Provides: Governance + Lineage + Audit + Discovery + Sharing |
| Does NOT: Cache queries, backup data, execute queries |
| Enforcement: Same regardless of compute type |

| COMPUTE SELECTION |
|---| 
| Interactive dev → All-Purpose / Serverless Notebook |
| Scheduled ETL → Job Cluster / Serverless |
| BI/SQL (concurrent) → Serverless SQL Warehouse |
| 24/7 Streaming → Dedicated Classic Cluster |
| R / Scala required → Classic Cluster (Serverless = no R/Scala) |
| GPU / Custom libs → Classic GPU Cluster |
| Fast startup needed → Serverless or Cluster Pool |

| COST RULES |
|---| 
| Serverless = per-second billing, 0 startup, 0 idle cost |
| Classic = per-hour billing, 5-10min startup, idle cost |
| Always-on < 6h/day → Serverless cheaper |
| Always-on > 6h/day → Classic cheaper |
| SQL Warehouse concurrency → scale OUT (more clusters) |
| SQL Warehouse speed → scale UP (bigger size) |
| Auto Stop = saves cost for infrequent queries |
| Cluster Pool = saves STARTUP TIME (not running cost) |

| ACCESS MODES |
|---| 
| Shared → UC enforced, NO RDD/SparkContext, multi-user |
| Single User → UC enforced, full API access, 1 user only |
| No Isolation → NO UC governance, full API (legacy, avoid) |

| QUICK DECISION TREE |
|---| 
| "Reduce cost" → Serverless / Job Cluster / Auto Stop |
| "Reduce startup time" → Serverless / Cluster Pool |
| "Handle concurrency" → Increase max clusters (SQL Warehouse) |
| "Need R or Scala" → Classic cluster (not Serverless) |
| "Need custom C libs" → Classic cluster with init scripts |
| "Need GPU" → Classic GPU or GPU Serverless |
| "Avoid infra mgmt" → Serverless (any type) |
| "OOM on driver" → Don't .collect(), or increase driver |
| "OOM on worker" → Increase partitions or worker memory |

---

**Mnemonics for quick recall:**

- **DELTA = ATOS** — ACID, Time travel, OPTIMIZE, Schema enforcement
- **UC = GLADS** — Governance, Lineage, Audit, Discovery, Sharing
- **Serverless = PS only** — Python + SQL (no R, no Scala)
- **Cost rule: 6-hour cutoff** — under 6h/day = serverless cheaper
- **Concurrency = OUT, Speed = UP** — scale clusters out for users, size up for single query
- **Permission chain: CUS** — Catalog → (Use) → Schema → (Use) → Select