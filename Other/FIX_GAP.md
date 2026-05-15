## COMPREHENSIVE REVIEW OF GAPS — Full Details for the New Exam

---

# GAP 1: LAKEFLOW CONNECT ⭐⭐⭐

_Section 2 — Completely new, not yet in Udemy_

---

### What is Lakeflow Connect?

Managed ingestion service — ingests data from databases + SaaS apps into Unity Catalog Delta tables **without writing code**.

```
┌─────────────────┐         ┌──────────────────┐         ┌───────────────┐
│ Source Systems   │ ──────► │ Lakeflow Connect │ ──────► │ UC Delta Table│
│ (DB / SaaS)     │         │ (managed by DBX) │         │ (governed)    │
└─────────────────┘         └──────────────────┘         └───────────────┘
```

### Two types of connectors:

||Standard Connectors|Managed Connectors|
|---|---|---|
|**Sources**|Databases: PostgreSQL, MySQL, SQL Server, Oracle, DB2|SaaS apps: Salesforce, Workday, HubSpot, SAP, ServiceNow, Dynamics 365|
|**Mechanism**|JDBC-based extraction|Native SaaS API integration|
|**CDC support**|Log-based CDC (WAL/binlog) or query-based|API-based change tracking|
|**Schema evolution**|Auto-detect new columns|Auto-detect new fields|
|**Setup**|Connection string + select tables|OAuth/API key + select objects|

### 3 Ingestion modes:

|Mode|Behavior|When to use|
|---|---|---|
|**Snapshot**|Full copy every sync|Small tables, no CDC mechanism|
|**Incremental (CDC)**|Only fetches changes (insert/update/delete)|Large tables, needs real-time sync|
|**Append-only**|Only fetches new rows (does not track updates)|Log tables, event tables|

### Setup flow:

```
1. Create Connection (credentials to source system)
2. Select Source (tables/objects to replicate)  
3. Choose Destination (UC catalog.schema)
4. Select Mode (snapshot / incremental / append)
5. Configure Schedule (continuous or interval)
→ Done! No code. Fully managed.
```

### Gateway for on-premises:

```
On-prem Database ──► [Lakeflow Connect Gateway] ──outbound──► Databricks Cloud
                     (deployed in customer network)
                     (NO inbound firewall rules needed)
```

### When to choose Lakeflow Connect vs alternatives:

|Scenario|Choose what|Reason|
|---|---|---|
|Sync 50 tables from PostgreSQL ongoing|**Lakeflow Connect (standard)**|No code, managed CDC, 50 tables = 1 config|
|Ingest Salesforce contacts daily|**Lakeflow Connect (managed)**|Native Salesforce API, no code|
|One-time migration 1 table from Oracle|JDBC notebook|Simple, one-off, don't need managed service|
|Files landing in S3|Auto Loader|Lakeflow Connect = databases/SaaS only, not files|
|Custom REST API (no connector exists)|Notebook + requests|Lakeflow Connect only supports listed connectors|
|Kafka/Event Hub real-time|Structured Streaming|Lakeflow Connect ≠ event streaming|

### Exam traps:

- Lakeflow Connect **DOES NOT** ingest files (that is Auto Loader / COPY INTO)
- Lakeflow Connect **DOES NOT** support Kafka/event streams
- Standard = databases (JDBC-based), Managed = SaaS (API-based) — do not confuse them
- Output **is always a UC Delta table** (fully governed)
- Gateway for on-prem: **outbound only** (no need to open inbound firewall)

---

### Common exam scenarios:

**S1:** "Team needs to continuously replicate 30 tables from SQL Server with CDC. Doesn't want to write code. Choose what?" → **Lakeflow Connect standard connector**

**S2:** "Marketing team needs data from HubSpot CRM into Databricks. Choose what?" → **Lakeflow Connect managed connector** (HubSpot = SaaS)

**S3:** "Database is on-prem, behind firewall. Can Lakeflow Connect be used?" → **Yes — use Gateway** (outbound connection, no inbound firewall changes)

**S4:** "Source table is 500M rows, only ~1000 rows change/hour. Which mode?" → **Incremental (CDC)** — only transfers 1000 rows instead of 500M

**S5:** "Source is CSV files on S3. Use Lakeflow Connect?" → **NO** — Lakeflow Connect = databases + SaaS only. Files → Auto Loader

---

# GAP 2: CONDITIONAL TASKS — If/Else Branching & For Each Looping ⭐⭐⭐

_Section 4 — New, Udemy likely hasn't covered_

---

### IF/ELSE BRANCHING (Condition Task)

**Concept:** A special task that evaluates a condition → routes to different branches.

```
                    validate_data
                         │
                         ▼
               ┌── [IF condition] ──┐
               │                    │
          (true)│                    │(false)
               ▼                    ▼
         transform_data        send_alert
               │                    │
               ▼                    ▼
           publish              quarantine
```

**How to pass data between tasks:**

```python
# Upstream task: validate_data notebook
null_rate = df.filter(col("email").isNull()).count() / df.count()
dbutils.jobs.taskValues.set(key="null_rate", value=null_rate)
dbutils.jobs.taskValues.set(key="is_valid", value=(null_rate < 0.05))
```

**Condition task evaluates:**

```
Expression: {{tasks.validate_data.values.is_valid}} == true
  → True branch:  run transform_data
  → False branch: run send_alert
```

**How to read taskValues downstream:**

```python
# Downstream task: transform_data notebook
null_rate = dbutils.jobs.taskValues.get(taskKey="validate_data", key="null_rate")
print(f"Null rate was: {null_rate}")
```

### FOR EACH LOOPING

**Concept:** Iterate over a list → run the same task for each element, **parallel by default**.

```
  get_regions ──► [For Each: regions_list]
                       │
                       ├── transform(region="US")     ← parallel
                       ├── transform(region="EU")     ← parallel
                       ├── transform(region="APAC")   ← parallel
                       └── transform(region="LATAM")  ← parallel
                       │
                       ▼
                  aggregate_all
```

**Setup:**

```python
# Task 1: get_regions notebook
regions = ["US", "EU", "APAC", "LATAM"]
dbutils.jobs.taskValues.set(key="regions_list", value=regions)
```

**For Each task config:**

- Input: `{{tasks.get_regions.values.regions_list}}`
- Nested task: `transform` notebook
- Parameter passed: current element from list
- Concurrency: configurable (default = all parallel)

### Key behaviors:

|Behavior|If/Else|For Each|
|---|---|---|
|Only one branch runs|✓ (true OR false)|N/A|
|Iterations independent|N/A|✓ (one fails ≠ others stop)|
|For Each overall status|N/A|Failed if ANY iteration fails|
|Downstream of For Each|N/A|Skipped if For Each = Failed|
|Condition upstream fails|Condition = Skipped|N/A|

### Exam traps:

- `taskValues` **only works within a Job run** — running interactively = error/default
- Condition task evaluates **AFTER** upstream completes — not before
- Upstream fails → condition task = **Skipped** (never evaluates)
- For Each: 1 iteration fail → For Each = Failed → downstream = Skipped
- For Each iterations run **parallel by default** (configurable concurrency)

---

### Scenarios:

**S1:** "Pipeline needs: if data quality > 95% then transform, else alert. Which feature?" → **If/Else condition task** evaluating `{{tasks.validate.values.quality_score}} > 0.95`

**S2:** "Same ETL logic must run for 10 countries. Each country is independent. Most efficient way?" → **For Each task** iterate over countries list → run notebook per country (parallel)

**S3:** "For Each runs 5 iterations. Iteration 3 fails. Iterations 1,2,4,5 succeeded. Status?" → Iterations 1,2,4,5 = Succeeded. Iteration 3 = Failed. **For Each overall = Failed**. Downstream = **Skipped**.

**S4:** "Task A sets a taskValue. Task B reads taskValue from Task A. But Task A failed. Task B?" → Task B = **Skipped** (dependency not met). If Task B doesn't depends_on Task A but still gets taskValue → **Error**.

---

# GAP 3: DATA-DRIVEN TRIGGERS ⭐⭐

_Section 4 — File Arrival & Table Update_

---

### 3 types of triggers:

```
┌─────────────────────────────────────────────────────────┐
│ SCHEDULED (time-based)                                   │
│   Quartz Cron: sec min hour dom month dow                │
│   0 0 8 ? * MON-FRI = weekdays at 8am                  │
│   Fires regardless of data readiness                     │
├─────────────────────────────────────────────────────────┤
│ FILE ARRIVAL (data-driven)                               │
│   Monitors: cloud storage path or Volume                 │
│   Fires: when NEW file(s) detected                       │
│   Config:                                                │
│     min_time_between_triggers = 300s (throttle)          │
│     wait_after_last_change = 60s (batch window)          │
├─────────────────────────────────────────────────────────┤
│ TABLE UPDATE (data-driven)                               │
│   Monitors: specific Delta table(s)                      │
│   Fires: when table version changes (INSERT/UPDATE/      │
│           DELETE/MERGE... ⚠️ also OPTIMIZE!)             │
│   Config:                                                │
│     min_time_between_triggers = 300s                     │
│     table_names = ["catalog.schema.table"]               │
└─────────────────────────────────────────────────────────┘
```

### File arrival — configuration details:

```
Scenario: 100 small files uploading over 2 minutes

Without wait_after_last_change:
  File 1 lands → trigger fires immediately → misses files 2-100!

With wait_after_last_change = 60s:
  File 1 lands → timer starts
  File 50 lands → timer RESETS
  File 100 lands → timer resets
  60s of quiet → THEN trigger fires (all 100 files available)
```

### Table update — behaviors:

```
Silver table gets INSERT → trigger fires ✓
Silver table gets MERGE  → trigger fires ✓
Silver table gets OPTIMIZE → trigger fires ⚠️ (maybe unwanted!)
Silver table gets VACUUM  → does NOT fire (metadata-only change)
```

### Decision framework:

|Scenario|Best Trigger|
|---|---|
|Data arrives at unpredictable times|File arrival / Table update|
|Data arrives on known schedule (daily dump)|Scheduled|
|Job depends on upstream job's output table|**Table update**|
|SLA: process within 5 min of file landing|**File arrival**|
|Must run regardless of data presence|Scheduled|
|Best practice|**Combine: data-driven + scheduled (safety net)**|

### Multiple triggers on same job:

- Allowed — each fires independently
- Example: Table update (primary) + Scheduled daily 6am (safety net)
- If data-driven fires at 2am → job runs at 2am. Scheduled still fires at 6am (may be no-op or double-check)

### Exam traps:

- `max_concurrent_runs = 1` + trigger fires during active run → new run is **SKIPPED (lost, not queued!)**
- Table update fires on **OPTIMIZE** too (may cause unnecessary runs)
- File arrival without `wait_after_last_change` → fires on FIRST file (misses rest of batch)
- Multiple table triggers = **OR logic** (ANY table changes → fires). NOT AND logic.

---

### Scenarios:

**S1:** "Gold job must run AFTER silver.orders has new data. Doesn't want redundant runs. Which trigger?" → **Table update** on `silver.orders`

**S2:** "Files upload in batches (100 files over 5 min). Job fires after first file, misses 99 files. Fix?" → Set `wait_after_last_change = 120s` (wait for 2 mins of "quiet" before firing)

**S3:** "Job scheduled hourly. Upstream sometimes finishes late → job processes stale data. Fix?" → Switch to **table update trigger** on upstream table (data-driven, fires only when ready)

**S4:** "Table update trigger fires when someone runs OPTIMIZE. Unwanted. How to reduce?" → Set a higher `min_time_between_triggers` (throttle) or accept it running (idempotent pipeline)

---

# GAP 4: DENY PRIVILEGE ⭐⭐

_Section 7 — New in UC_

---

### GRANT vs REVOKE vs DENY:

```sql
-- GRANT: give permission
GRANT SELECT ON TABLE gold.revenue TO `analysts`;

-- REVOKE: remove granted permission
REVOKE SELECT ON TABLE gold.revenue FROM `analysts`;

-- DENY: ACTIVELY BLOCK access (overrides all GRANTs!)
DENY SELECT ON TABLE gold.revenue TO `intern-bob`;
```

### Priority hierarchy:

```
DENY  >>>  GRANT  >>>  (no permission = denied by default)

User has:
  - GRANT SELECT through group "analysts" ✓
  - GRANT SELECT direct ✓
  - DENY SELECT direct ✗
  → Result: ACCESS DENIED (DENY wins over ALL grants)
```

### When to use DENY vs REVOKE:

|Scenario|Use what|Reason|
|---|---|---|
|Remove a grant you created|REVOKE|Deletes specific grant|
|User has access via GROUP, need to block that specific user|**DENY**|REVOKE doesn't block inherited access|
|Block specific user from specific table|**DENY**|Surgical override|
|Remove all access from former employee|REVOKE all + remove from groups|DENY not needed (no access left)|

### Practical example:

```sql
-- Group "all-staff" has SELECT on schema gold (all tables)
-- Intern should NOT see salary table
-- REVOKE from intern? Doesn't work (access comes from group)

DENY SELECT ON TABLE gold.employee_salaries TO `intern@company.com`;
-- Now intern can't see this table even though group has access ✓
```

### Exam traps:

- DENY overrides **ALL** grants (direct, inherited, from ANY group)
- Only **1 DENY** is needed to block all access — even if there are 10 different GRANTs
- REVOKE only deletes **that specific grant** — does not block inherited access
- DENY ≠ "remove grant" — DENY = **actively block**
- No DENY needed → if user has no GRANT, they are denied (default deny). DENY is only needed to override existing GRANTs.

---

# GAP 5: COLUMN MASKING & ROW-LEVEL SECURITY ⭐⭐

_Section 7 — New_

---

### COLUMN MASKING = Same table, different VALUES per user

```sql
-- Step 1: Create masking function
CREATE OR REPLACE FUNCTION mask_email(email STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('data-admins') THEN email      -- full value
    WHEN is_account_group_member('analysts') THEN 
        CONCAT(LEFT(email, 2), '***@***.com')                   -- partial
    ELSE '***REDACTED***'                                        -- fully masked
END;

-- Step 2: Apply to column
ALTER TABLE gold.customers ALTER COLUMN email SET MASK mask_email;

-- Step 3: Users query normally (transparent!)
SELECT email FROM gold.customers;
-- Admin sees: john.doe@company.com
-- Analyst sees: jo***@***.com
-- Others see: ***REDACTED***
```

**Masking patterns:**

|Pattern|When to use|JOINable?|
|---|---|---|
|Full mask (`***`)|Hide completely|❌|
|Partial (`jo***@***.com`)|Show hint but protect|❌|
|Hash (SHA2)|Need consistent value for JOIN/GROUP BY|✓ (deterministic)|
|NULL|Completely invisible|❌|

### ROW-LEVEL SECURITY = Same table, different ROWS per user

```sql
-- Step 1: Create filter function
CREATE OR REPLACE FUNCTION region_filter(region_col STRING)
RETURNS BOOLEAN
RETURN CASE
    WHEN is_account_group_member('global-team') THEN TRUE         -- see all
    WHEN is_account_group_member('us-team') AND region_col = 'US' THEN TRUE
    WHEN is_account_group_member('eu-team') AND region_col = 'EU' THEN TRUE
    ELSE FALSE
END;

-- Step 2: Apply to table
ALTER TABLE gold.orders SET ROW FILTER region_filter ON (region);

-- Step 3: User queries (transparent!)
SELECT COUNT(*) FROM gold.orders;
-- Global sees: 1,000,000
-- US team sees: 400,000 (only US rows)
-- EU team sees: 350,000 (only EU rows)
```

### Key behaviors:

||Column Mask|Row Filter|
|---|---|---|
|User gets error?|**NO** — gets masked value|**NO** — just sees fewer rows|
|User knows it exists?|Usually not (transparent)|Usually not (transparent)|
|Affects JOIN/WHERE?|Masked value used in expressions|Filtered rows invisible to all ops|
|Affects COUNT(*)?|No (rows still there)|**YES** (filtered rows not counted)|
|Who can add/remove?|Table **OWNER** only|Table **OWNER** only|
|Combine both on same table?|✓|✓|

### Remove:

```sql
ALTER TABLE gold.customers ALTER COLUMN email DROP MASK;
ALTER TABLE gold.orders DROP ROW FILTER;
```

### Exam traps:

- Masks are **transparent** — user gets modified value, NOT "access denied" error
- Row filter applies to **ALL operations**: SELECT, COUNT, JOIN, agg — user thinks table only has their data
- Only table **OWNER** (or admin) can add/remove masks & filters
- `is_account_group_member('group')` checks the **querying user's** membership at runtime
- Can stack: row filter + column mask on same table = double protection

---

# GAP 6: ABAC POLICIES (Tag-Based Governance) ⭐⭐

_Section 7 — Completely new_

---

### RBAC vs ABAC:

```
RBAC (traditional):
  "User bob → group analysts → GRANT SELECT on table X"
  → Must grant per table, per group manually
  → 500 tables × 10 groups = management nightmare

ABAC (new):
  "Column tagged pii=true → auto-mask for non-privileged users"
  → Tag once → policy applies everywhere automatically
  → New table with pii tag → instant protection
```

### Tags: how to apply

```sql
-- Tag a column
ALTER TABLE gold.customers ALTER COLUMN email SET TAGS ('pii' = 'true');
ALTER TABLE gold.customers ALTER COLUMN ssn SET TAGS ('pii' = 'true', 'sensitivity' = 'high');

-- Tag a table
ALTER TABLE gold.financial_data SET TAGS ('classification' = 'restricted');

-- Tag a schema
ALTER SCHEMA gold SET TAGS ('environment' = 'production');

-- View tags
SELECT * FROM system.information_schema.column_tags WHERE tag_name = 'pii';
```

### ABAC policy logic:

```
Tags (metadata labels)  →  Policies (reference tags)  →  Enforcement (automatic)

Example:
  1. Tag columns: email, phone, ssn → pii=true
  2. Policy: "columns with pii=true → apply mask for non-pii-authorized users"
  3. New table gold.leads has column phone tagged pii=true
     → Policy AUTO-APPLIES (no manual grant needed!)
```

### Key points:

- Tags = **just labels** — they don't enforce anything by themselves!
- Tags + **Policies** = enforcement
- Benefits: scale (1 policy → hundreds of objects), dynamic (new tagged objects auto-protected)
- Query tags programmatically: `system.information_schema.column_tags`

### Exam traps:

- Tags **alone** = no security effect (just metadata labels for discovery)
- Tags need **policies referencing them** to enforce access
- ABAC complements RBAC — use BOTH together (not a replacement)
- New object with matching tag → **auto-inherits** policy restrictions
- Tags searchable in Catalog Explorer (data discovery)

---

# GAP 7: SPARK UI DIAGNOSIS ⭐⭐

_Section 6 — Needs deeper understanding than Udemy_

---

### 3 main Bottlenecks to identify:

#### 1. DATA SKEW

```
Symptom in Spark UI:
  Stage → Tasks tab:
    Task 1:   2 seconds
    Task 2:   2 seconds
    ...
    Task 199: 2 seconds
    Task 200: 45 MINUTES ← one task dominates!

  Summary metrics:
    Duration (median): 2s
    Duration (max): 45min
    Shuffle Read (max): 10GB vs (median): 50MB
```

**Root cause:** One partition key has disproportionate data (e.g., customer_id = "UNKNOWN" has 50% of rows)

**Fixes (ranked by ease):**

1. `spark.sql.adaptive.skewJoin.enabled = true` (AQE, default ON)
2. Salting: append random suffix to skewed key
3. Isolate skewed key, process separately, union results

#### 2. DISK SPILLING

```
Symptom in Spark UI:
  Stage → Summary:
    Spill (Memory): 50 GB
    Spill (Disk):   80 GB  ← ANY spill > 0 = BAD

  Meaning: Not enough executor memory to hold intermediate data
           → overflow to local disk → 100x slower than memory
```

**Root cause:** Partition data exceeds available executor memory during sort/join/agg

**Fixes:**

1. Increase `spark.executor.memory`
2. Increase `spark.sql.shuffle.partitions` (smaller partitions → less memory per task)
3. Filter data earlier in pipeline (reduce volume before shuffle)
4. Use broadcast join (eliminates shuffle entirely for small table side)

#### 3. EXCESSIVE SHUFFLING

```
Symptom in Spark UI:
  Stage → Summary:
    Shuffle Write: 200 GB
    Shuffle Read:  200 GB
  
  Job spending 70% time in shuffle phases

  Meaning: Massive data redistribution across network
           → network-bound, slow
```

**Root cause:** Wide transformations moving too much data: `groupBy`, `join`, `orderBy`, `distinct`

**Fixes:**

1. Broadcast join (small table → eliminates shuffle for one side)
2. Filter/select BEFORE shuffle (reduce columns and rows early)
3. Pre-aggregate before joining
4. Bucket tables on join key (pre-shuffle at write time)
5. Enable AQE coalesce (auto-merge small post-shuffle partitions)

### Quick identification table:

|Spark UI Metric|Healthy|Problem|Diagnosis|
|---|---|---|---|
|Task duration variance|Low (all tasks similar)|1 task >>> others|**SKEW**|
|Spill (Memory/Disk)|0|Any > 0|**MEMORY PRESSURE**|
|Shuffle Read/Write|Reasonable|> 1GB per task|**SHUFFLE BOTTLENECK**|
|GC Time|< 5%|> 10% of task time|**MEMORY PRESSURE**|
|Scheduler Delay|< 100ms|> 1s|**CLUSTER OVERLOADED**|

### Exam scenarios:

**S1:** "Stage has 200 tasks. 199 finish in 3s. 1 task takes 30min. What's wrong?" → **Data skew** (one partition has too much data)

**S2:** "Spark UI shows Spill (Disk) = 100GB. All tasks take similar time. Fix?" → **Increase executor memory** or **increase shuffle.partitions** (smaller partitions)

**S3:** "Job runs slow. Spark UI shows 500GB shuffle read, no spill, no skew. Fix?" → **Reduce shuffle volume** (filter earlier, broadcast small table, project fewer columns)

---

# GAP 8: GIT/REPOS WORKFLOW ⭐

_Section 5 — Not hard but need to remember_

---

### Workflow in Databricks:

```
1. Clone repo ─────────────────────── (first time)
2. Create feature branch ────────────── (never edit main directly!)
3. Edit notebooks/files ──────────────── (develop + test)
4. Commit (local snapshot) ────────────── (saves version in workspace)
5. Push (upload to remote) ────────────── (Git provider receives code)
6. Create PR (link to GitHub/GitLab) ─── (open review)
7. Review + Merge ─────────────────────── (done in EXTERNAL tool!)
```

### CAN vs CANNOT in Databricks UI:

|✅ CAN do in Databricks|❌ CANNOT (must use GitHub/GitLab)|
|---|---|
|Clone repo|**Merge branches**|
|Create/switch branches|**Resolve conflicts**|
|Commit changes|**Rebase**|
|Push to remote|**Reset / Revert**|
|Pull from remote|**PR review / approve**|
|Create PR link (opens external)|**Git blame / diff history**|

### Key behaviors:

- Switching branches = workspace files **change instantly** (one branch visible at a time)
- Commit ≠ Push (commit = local, push = remote — TWO STEPS!)
- Save notebook ≠ Commit (auto-save ≠ git commit)
- Unsaved changes can be lost on branch switch — **always commit first**

### Exam traps:

- **"Can you merge in Databricks?"** → NO! Must go to external Git tool
- **"Can you resolve conflicts?"** → NO!
- **"Commit = pushes to remote?"** → NO! Commit is local. Push is separate step.
- **"All team members see changes after commit?"** → NO! Only after PUSH.

---

# GAP 9: SPARK TUNING PARAMETERS ⭐⭐

_Section 3 — Explicit in exam_

---

### 5 parameters to remember:

|Parameter|Default|Controls|Increase when|Decrease when|
|---|---|---|---|---|
|`spark.sql.shuffle.partitions`|**200**|Number of partitions after shuffle (groupBy, join)|Data > 40GB, spill occurs|Data < 1GB, too many small tasks|
|`spark.default.parallelism`|**2× total cores**|Default parallelism for RDD|Cluster under-utilized|Over-scheduled|
|`spark.executor.memory`|1-4g|Heap memory per executor|**Executor OOM**|Waste memory|
|`spark.driver.memory`|1-4g|Heap memory for driver|**Driver OOM** (.collect, broadcast)|Rarely decrease|
|`spark.sql.autoBroadcastJoinThreshold`|**10MB**|Max table size for auto-broadcast|Known small tables > 10MB|Driver OOM from broadcast|

### When to tune what:

```
Executor OOM? 
  → Option 1: ↑ spark.executor.memory
  → Option 2: ↑ spark.sql.shuffle.partitions (smaller partitions = less memory/task)

Driver OOM?
  → Option 1: ↑ spark.driver.memory
  → Option 2: STOP calling .collect()/.toPandas() on large data
  → Option 3: ↓ autoBroadcastJoinThreshold (or = -1 to disable)

Joins slow (no skew)?
  → Option 1: ↑ autoBroadcastJoinThreshold (if small table > 10MB)
  → Option 2: broadcast(small_df) hint explicitly
  → Option 3: ANALYZE TABLE to refresh statistics

Too many small tasks (overhead)?
  → ↓ shuffle.partitions (200 → 20 for small data)
  → Or: enable AQE (auto-coalesces small partitions)

Tasks too large (slow/spill)?
  → ↑ shuffle.partitions (200 → 2000 for big data)
  → Target: 100-200MB per partition after shuffle
```

### Partition size rule of thumb:

```
Total shuffle data / shuffle.partitions = partition size

Example: 40GB data / 200 partitions = 200MB per partition ← OK (target range)
Example: 200GB data / 200 partitions = 1GB per partition ← TOO BIG (spill!)
  → Set shuffle.partitions = 1000 → 200MB per partition ✓

Example: 500MB data / 200 partitions = 2.5MB per partition ← TOO SMALL (overhead!)
  → Set shuffle.partitions = 5 → 100MB per partition ✓
  → Or: let AQE auto-coalesce
```

### AQE (Adaptive Query Execution):

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")  # DEFAULT ON in Databricks!
```

AQE automatically:

- Coalesces small post-shuffle partitions → fewer, larger partitions
- Detects skew joins → splits skewed partitions
- Converts sort-merge join → broadcast join at runtime (if data smaller than expected)
- **Best answer when exam asks "how to auto-optimize without manual tuning"**

### Exam scenarios:

**S1:** "Cluster: 10 workers × 4 cores. Recommended spark.default.parallelism?" → **80** (2 × 10 × 4 = 80)

**S2:** "`df.toPandas()` on 50GB DataFrame → Driver OOM. Fix?" → **Increase driver.memory** OR (better) **filter/aggregate before toPandas()**

**S3:** "After groupBy, each partition = 2GB (200 partitions × 2GB = 400GB total). Tasks slow + spilling." → **Increase shuffle.partitions** to 2000-4000 (target 100-200MB per partition)

**S4:** "50MB lookup table joined with 2TB fact table. SortMergeJoin used (slow). Fix?" → **Increase autoBroadcastJoinThreshold to 60m** OR use `broadcast(lookup_df)` hint OR `ANALYZE TABLE lookup COMPUTE STATISTICS`

**S5:** "Data only 100MB. shuffle.partitions = 200. There are 200 tiny tasks each 0.5MB. Huge overhead." → **Enable AQE** (auto-coalesce) OR manually ↓ shuffle.partitions to 1-2

---

## QUICK SUMMARY — 9 GAPS

|#|Topic|1-line summary|
|---|---|---|
|1|Lakeflow Connect|Standard=DB(JDBC), Managed=SaaS(API), Gateway=on-prem|
|2|Conditional tasks|If/Else=condition task, For Each=parallel loop, taskValues=glue|
|3|Data-driven triggers|File arrival + Table update, combine with scheduled as safety net|
|4|DENY|DENY > GRANT always, use when need to override group access|
|5|Masking + Row filter|Transparent (user gets value, not error), only OWNER can set|
|6|ABAC|Tag + Policy = auto-enforce, tags alone = just labels|
|7|Spark UI|Skew=1 task slow, Spill=memory pressure, Shuffle=network-bound|
|8|Git/Repos|CAN'T merge/resolve conflicts in Databricks, commit≠push|
|9|Tuning params|Executor OOM=memory/partitions, Driver OOM=memory/no-collect|