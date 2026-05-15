## SECTION 4 — WORKING WITH LAKEFLOW JOBS (New Format May 2026)

**4 Subsections:**

- **4A**: Control flows (retries, conditional tasks, branching, looping)
- **4B**: Configure tasks & dependencies (notebook, SQL, dashboard, pipeline tasks + DAG)
- **4C**: Job schedules & trigger types (scheduled, file arrival, table update)
- **4D**: Time-based vs data-driven triggers

---

## SUBSECTION 4A — Control Flows

---

### 4A.1 — Retry configuration

> **A notebook task calls an external API that occasionally returns HTTP 503 (service unavailable). The engineer wants the task to automatically retry up to 3 times with 60-second intervals before marking as failed.**
> 
> **Which configuration achieves this?**
> 
> - A. Set `max_retries = 3` and `min_retry_interval_millis = 60000` on the task
> - B. Add a try/except block in the notebook code
> - C. Create 3 duplicate tasks in sequence
> - D. Set the entire job to retry 3 times

**Answer: A**

Explanation:

```yaml
tasks:
  - task_key: call_api
    notebook_task:
      notebook_path: /path/to/api_notebook
    max_retries: 3                      # retry up to 3 times
    min_retry_interval_millis: 60000    # wait 60s between retries
    retry_on_timeout: true              # also retry if task times out
```

|Setting|Purpose|
|---|---|
|`max_retries`|Number of automatic retry attempts|
|`min_retry_interval_millis`|Wait time between retries|
|`retry_on_timeout`|Whether timeout counts as retriable failure|

- B = application-level retry (works but doesn't handle notebook crashes/infra issues)
- A = platform-level retry (handles ALL failure modes including cluster issues)

---

### 4A.2 — Conditional tasks: Branching (If/Else)

> **Pipeline needs different behavior based on data quality:**
> 
> - If validation passes → continue to transform task
> - If validation fails → send alert and skip transform
> 
> **Which Lakeflow Jobs feature implements this?**
> 
> - A. Run all tasks and handle logic in notebook code
> - B. Use an **If/Else condition task** that evaluates the output of the validation task
> - C. Create two separate jobs and manually trigger the correct one
> - D. Use a Python script to conditionally submit job runs via API

**Answer: B**

Explanation:

```
Job DAG:
  validate_data ──→ [IF condition_task]
                        │
                    ┌───┴───┐
                    │       │
              (true)│       │(false)
                    ▼       ▼
              transform   send_alert
                    │
                    ▼
                 publish
```

Condition task evaluates:

- Output of upstream task (task return value)
- Expression on parameters
- Example: `{{tasks.validate_data.values.quality_score}} > 0.95`

---

### 4A.3 — Conditional task: How it works

> **Validation notebook returns a value:**
> 
> ```python
> # In validate_data notebook:
> null_rate = df.filter(col("email").isNull()).count() / df.count()
> 
> # Return value for downstream condition
> dbutils.jobs.taskValues.set(key="null_rate", value=null_rate)
> dbutils.jobs.taskValues.set(key="is_valid", value=null_rate < 0.05)
> ```
> 
> **Condition task configuration:**
> 
> - Condition: `{{tasks.validate_data.values.is_valid}} == true`
> - If true → run `transform` task
> - If false → run `send_alert` task
> 
> **What does `dbutils.jobs.taskValues.set()` do?**
> 
> - A. Writes a value to a Delta table for persistence
> - B. Sets a task output value that downstream tasks and conditions can reference
> - C. Sets a Spark configuration parameter
> - D. Creates a widget parameter

**Answer: B**

`taskValues` = mechanism for **passing data between tasks** within a job run. Downstream tasks reference via `{{tasks.task_key.values.key_name}}`.

---

### 4A.4 — Looping (For Each task)

> **Engineer has a list of 10 regions. For each region, they need to run the same transformation notebook with different parameters.**
> 
> **Which approach is most efficient in Lakeflow Jobs?**
> 
> - A. Create 10 separate tasks, one per region
> - B. Use a **For Each task** that iterates over the region list and runs the notebook for each
> - C. Write a single notebook that loops through all regions sequentially
> - D. Create 10 separate jobs

**Answer: B**

Explanation:

```
Job DAG:
  get_regions ──→ [For Each: regions]
                       │
                       ├── run_notebook(region="US")
                       ├── run_notebook(region="EU")
                       ├── run_notebook(region="APAC")
                       └── ... (parallel by default!)
                       │
                       ▼
                   aggregate_results
```

For Each task:

- Input: array/list from upstream task output or parameter
- Runs specified task **for each element** in the list
- Can run iterations **in parallel** (configurable concurrency)
- Much better than 10 separate tasks (dynamic, maintainable)

---

### 4A.5 — Combining control flows

> **Complex pipeline with retry + branching + looping:**
> 
> ```
> Job:
>   1. ingest (max_retries: 2)
>   2. validate
>   3. [IF valid]:
>        true  → 4a. [For Each region]: transform_region
>        false → 4b. quarantine + alert
>   4. publish (depends on 4a completing)
> ```
> 
> **If `transform_region` for "APAC" fails after all retries, what happens to other regions?**
> 
> - A. All regions stop immediately
> - B. Other regions continue; only APAC is marked failed; `publish` is skipped
> - C. The entire For Each task is retried from the beginning
> - D. Only the APAC iteration is retried; others already completed successfully

**Answer: B**

Explanation:

- For Each task: each iteration is independent
- APAC fails → APAC marked failed
- US, EU iterations already succeeded → remain successful
- `publish` depends on For Each completing → since one iteration failed, For Each = failed → `publish` skipped
- To change behavior: configure For Each `on_failure` policy

---

## SUBSECTION 4B — Configure Tasks & Dependencies

---

### 4B.1 — Task types available

> **Match each task type to its purpose:**

|Task Type|Runs|Output|
|---|---|---|
|**Notebook task**|Python/SQL notebook|Task values, exit status|
|**SQL task**|SQL query or dashboard refresh|Query results|
|**Pipeline task**|Lakeflow SDP pipeline update|Pipeline status|
|**Python script task**|Standalone .py file|Exit code|
|**dbt task**|dbt models/tests|dbt results|
|**Condition task**|If/Else logic|Routes to branch|
|**For Each task**|Loop over list|Aggregated results|

> **Exam question:** **Which task type should be used to trigger a refresh of a Lakeflow Spark Declarative Pipeline?**
> 
> - A. Notebook task running `dbutils.pipeline.run()`
> - B. Pipeline task
> - C. SQL task with `REFRESH PIPELINE`
> - D. Python script calling REST API

**Answer: B**

Pipeline task = native integration for triggering SDP pipeline runs within a Job.

---

### 4B.2 — DAG-based task dependencies

> **A Job has 5 tasks with these requirements:**
> 
> - `extract_orders` and `extract_customers` can run in parallel (no dependency)
> - `join_data` needs BOTH extracts to complete first
> - `validate` runs after `join_data`
> - `publish` runs after `validate`
> 
> **Which DAG structure is correct?**
> 
> ```
> A.  extract_orders ──┐
>                      ├──→ join_data ──→ validate ──→ publish
>     extract_customers┘
> 
> B.  extract_orders ──→ extract_customers ──→ join_data ──→ validate ──→ publish
> 
> C.  extract_orders ──→ join_data ──→ validate ──→ publish
>     extract_customers ──→ (no connection)
> 
> D.  All 5 tasks run in parallel
> ```

**Answer: A**

Configuration:

```yaml
tasks:
  - task_key: extract_orders
    # no depends_on → starts immediately

  - task_key: extract_customers
    # no depends_on → starts immediately (parallel with extract_orders)

  - task_key: join_data
    depends_on:
      - task_key: extract_orders
      - task_key: extract_customers    # BOTH must succeed

  - task_key: validate
    depends_on:
      - task_key: join_data

  - task_key: publish
    depends_on:
      - task_key: validate
```

---

### 4B.3 — Task failure impact on DAG

> **Using DAG A above: `extract_orders` succeeds, `extract_customers` FAILS.**
> 
> **What is the status of each task?**

|Task|Status|Reason|
|---|---|---|
|`extract_orders`|**Succeeded**|Ran and completed|
|`extract_customers`|**Failed**|Error in execution|
|`join_data`|**Skipped**|Dependency not met (extract_customers failed)|
|`validate`|**Skipped**|Upstream skipped|
|`publish`|**Skipped**|Upstream skipped|

> **Key:**
> 
> - Failed task → all **downstream** tasks are **Skipped** (not Failed)
> - Parallel tasks NOT dependent on failed task → continue running
> - `extract_orders` succeeded because it has NO dependency on `extract_customers`

---

### 4B.4 — Repair Run behavior

> **After fixing the bug in `extract_customers` notebook, engineer clicks "Repair Run".**
> 
> **Which tasks will execute?**
> 
> - A. Only `extract_customers`
> - B. `extract_customers`, `join_data`, `validate`, `publish`
> - C. All 5 tasks from beginning
> - D. `extract_customers` and `join_data` only

**Answer: B**

Repair = rerun **failed + all downstream skipped tasks**:

- `extract_orders` (succeeded) → **NOT rerun** (result preserved)
- `extract_customers` (failed) → rerun
- `join_data` (skipped) → rerun (now both deps satisfied)
- `validate` (skipped) → rerun
- `publish` (skipped) → rerun

---

### 4B.5 — Shared Job Clusters

> **Job has 4 tasks. Tasks 1-3 need the same cluster config. Task 4 needs GPU.**
> 
> **Most cost-efficient configuration?**
> 
> - A. 4 separate job clusters (one per task)
> - B. 1 all-purpose cluster shared across all tasks
> - C. 2 job clusters: one shared by tasks 1-3, one GPU for task 4
> - D. Serverless for all tasks

**Answer: C**

```yaml
job_clusters:
  - job_cluster_key: etl_cluster
    new_cluster:
      num_workers: 4
      spark_version: "16.4.x-scala2.12"
  - job_cluster_key: gpu_cluster
    new_cluster:
      num_workers: 2
      spark_version: "16.4.x-gpu-ml-scala2.12"
      node_type_id: Standard_NC6s_v3

tasks:
  - task_key: task_1
    job_cluster_key: etl_cluster     # shared
  - task_key: task_2
    job_cluster_key: etl_cluster     # same cluster, no restart
  - task_key: task_3
    job_cluster_key: etl_cluster     # same cluster, no restart
  - task_key: task_4
    job_cluster_key: gpu_cluster     # separate GPU cluster
```

Benefits: Tasks 1-3 **share** one cluster → no startup delay between them. Task 4 gets purpose-specific GPU cluster.

---

### 4B.6 — Task Values: passing data between tasks

> **Task 1 computes a date range. Task 2 needs that date range as input.**
> 
> **How to pass data between tasks?**
> 
> ```python
> # Task 1: set_dates notebook
> start_date = "2024-01-01"
> end_date = "2024-03-31"
> dbutils.jobs.taskValues.set(key="start_date", value=start_date)
> dbutils.jobs.taskValues.set(key="end_date", value=end_date)
> 
> # Task 2: process_data notebook (references Task 1 output)
> start = dbutils.jobs.taskValues.get(taskKey="set_dates", key="start_date")
> end = dbutils.jobs.taskValues.get(taskKey="set_dates", key="end_date")
> df = spark.sql(f"SELECT * FROM orders WHERE order_date BETWEEN '{start}' AND '{end}'")
> ```
> 
> **What happens if Task 2 tries to get a taskValue from a task that hasn't run yet?**
> 
> - A. Returns None
> - B. Returns empty string
> - C. Raises an error
> - D. Waits until the task completes

**Answer: C**

If referenced task hasn't run (or failed), `taskValues.get()` raises error. That's why dependency configuration matters — ensure upstream tasks run first.

---

### 4B.7 — SQL Task configuration

> **A Job includes a SQL task that refreshes a dashboard. How is it configured?**
> 
> - A. SQL task → specify the SQL query text directly
> - B. SQL task → reference a saved Databricks SQL query by ID
> - C. SQL task → reference a dashboard to refresh
> - D. All of the above are valid SQL task configurations

**Answer: D**

SQL tasks support:

- **Query**: Run a specific saved SQL query
- **Dashboard**: Refresh all queries in a dashboard
- **Alert**: Evaluate a SQL alert condition
- **File**: Run SQL from a file in workspace/repo

---

## SUBSECTION 4C — Job Schedules & Trigger Types

---

### 4C.1 — Trigger types overview

> **Three trigger types in Lakeflow Jobs:**

|Trigger Type|Fires When|Example|
|---|---|---|
|**Scheduled** (time-based)|Cron schedule|Every day at 2am, every hour|
|**File arrival**|New file detected in cloud storage path|File lands in `/Volumes/landing/`|
|**Table update**|Specific Delta table is modified|`bronze.orders` gets new data|

---

### 4C.2 — Scheduled trigger (Cron)

> **Configure a job to run:**
> 
> - Every weekday at 8am UTC
> - Never on weekends
> 
> **Which Cron expression is correct?**
> 
> - A. `0 0 8 * * ?` (every day at 8am)
> - B. `0 0 8 ? * MON-FRI` (weekdays only at 8am)
> - C. `0 8 * * 1-5` (standard cron, weekdays)
> - D. Both B and C depending on format

**Answer: B** (Databricks uses Quartz Cron format)

Quartz Cron: `seconds minutes hours day-of-month month day-of-week`

```
0 0 8 ? * MON-FRI
│ │ │ │ │ └── day-of-week: Monday through Friday
│ │ │ │ └──── month: every month
│ │ │ └────── day-of-month: ? (ignored, using day-of-week)
│ │ └──────── hour: 8
│ └────────── minute: 0
└──────────── second: 0
```

Common patterns:

- `0 0 2 * * ?` = daily at 2am
- `0 0 */6 * * ?` = every 6 hours
- `0 0 8 ? * MON-FRI` = weekdays at 8am
- `0 30 9 1 * ?` = 1st of every month at 9:30am

---

### 4C.3 — File arrival trigger (NEW in exam)

> **A job should run automatically whenever new CSV files are uploaded to a specific Volume path.**
> 
> **Which trigger configuration achieves this?**
> 
> - A. Scheduled trigger checking every minute
> - B. File arrival trigger monitoring `/Volumes/catalog/schema/vol/landing/`
> - C. Auto Loader built into the job
> - D. Notebook with `dbutils.fs.ls()` polling loop

**Answer: B**

File arrival trigger:

- Monitors a specified cloud storage path or Volume
- Fires job run when **new file(s)** are detected
- No polling needed — event-driven
- Configuration: specify path + optional file pattern (e.g., `*.csv`)
- More efficient than scheduled polling

```
Trigger config:
  type: file_arrival
  path: /Volumes/catalog/schema/vol/landing/
  min_time_between_triggers: 60s    # don't fire more than once per minute
  wait_after_last_change: 30s       # wait for batch to complete uploading
```

---

### 4C.4 — Table update trigger (NEW in exam)

> **Gold layer job should run ONLY when the upstream Silver table `silver.orders` receives new data.**
> 
> **Which trigger is most appropriate?**
> 
> - A. Scheduled trigger (hourly)
> - B. File arrival trigger on Silver table's storage path
> - C. Table update trigger on `silver.orders`
> - D. Continuous streaming job

**Answer: C**

Table update trigger:

- Monitors specific Delta table(s)
- Fires when table version changes (INSERT, UPDATE, DELETE, MERGE)
- Perfect for **dependency-driven** pipelines (run only when data is ready)
- More efficient than time-based polling

```
Trigger config:
  type: table_update
  table: silver.orders
  min_time_between_triggers: 300s   # at most once per 5 minutes
  condition: "new data"              # optional: only on inserts
```

---

### 4C.5 — Multiple triggers on same job

> **Can a single job have multiple trigger types?**
> 
> - A. Yes — all triggers fire the same job independently
> - B. No — only one trigger per job
> - C. Yes — but triggers are evaluated with AND logic (all must be true)
> - D. No — but you can create multiple jobs pointing to the same tasks

**Answer: A**

A job can have multiple triggers:

- Scheduled: daily at 2am (catch-all)
- File arrival: whenever new file lands (real-time)
- Table update: when dependency table changes

Each trigger independently fires a new job run. Useful for: "run on schedule, but ALSO run immediately if data arrives."

---

## SUBSECTION 4D — Time-based vs Data-driven Triggers

---

### 4D.1 — Decision framework

> **When to use each trigger type:**

|Scenario|Best Trigger|Why|
|---|---|---|
|Data arrives at unpredictable times|**File arrival / Table update**|React when data is ready|
|Data arrives on a known schedule (daily dump at midnight)|**Scheduled** (e.g., 1am daily)|Simple, predictable|
|Downstream job depends on upstream job output|**Table update**|Ensures data exists before processing|
|SLA requires processing within 5 min of data arrival|**File arrival**|Lowest latency|
|Job must run regardless of data presence (even if no new data)|**Scheduled**|Guaranteed execution|
|Multiple upstream tables must ALL update before job fires|**Table update (multiple tables)**|Data-driven dependency|

---

### 4D.2 — Time-based trigger pitfalls

> **Job scheduled at 2am daily. Upstream data pipeline sometimes finishes at 1:30am, sometimes at 3:30am.**
> 
> **What problems can occur?**
> 
> - A. If upstream finishes at 3:30am → job runs with STALE data (yesterday's data)
> - B. If upstream finishes at 1:30am → job processes correctly
> - C. If upstream fails entirely → job runs on empty/incomplete data
> - D. All of the above

**Answer: D**

Time-based triggers are **blind to data readiness**:

- Run regardless of upstream status
- May process incomplete data
- May waste resources when no new data exists

Fix: Switch to **table update trigger** on upstream table → job only fires AFTER upstream completes successfully.

---

### 4D.3 — Data-driven trigger advantages

> **Which THREE advantages do data-driven triggers (file arrival, table update) have over scheduled triggers? (Choose three.)**
> 
> - A. Lower latency — process data as soon as it's available
> - B. Resource efficiency — no wasted runs when no new data exists
> - C. Data consistency — guaranteed that upstream data is ready
> - D. Simpler configuration — no cron expressions needed
> - E. Works without Unity Catalog
> - F. Guaranteed exactly-once processing

**Answer: A, B, C**

- D partially true but not a major advantage
- E — both trigger types work with UC
- F — not related to trigger type (that's checkpoint/idempotency concern)

---

### 4D.4 — Combining time-based and data-driven

> **Best practice: use BOTH triggers together.**
> 
> ```
> Job: refresh_gold_metrics
>   Trigger 1: Table update on silver.orders (data-driven)
>   Trigger 2: Scheduled daily at 6am (safety net)
> 
> Logic:
>   - Normal flow: silver.orders updated at 2:15am → job fires at 2:15am ✓
>   - Delayed flow: silver.orders updated at 5:45am → job fires at 5:45am ✓
>   - Failure case: silver pipeline breaks → 6am schedule fires anyway
>     (processes whatever data is available, or fails fast alerting the team)
> ```
> 
> **Why add a scheduled trigger as safety net?**
> 
> - A. Ensures job runs at least once per day even if table update trigger doesn't fire
> - B. Provides a guaranteed SLA to downstream consumers
> - C. Catches edge cases where table update events are missed
> - D. All of the above

**Answer: D**

---

### 4D.5 — File arrival: configuration details

> **File arrival trigger monitors `/Volumes/landing/orders/`. Multiple small files arrive throughout the day (one per transaction). Running a job per file = too many runs.**
> 
> **How to batch file arrivals?**
> 
> - A. Set `min_time_between_triggers = 300` (seconds) — at most 1 run per 5 minutes
> - B. Set `wait_after_last_change = 60` (seconds) — wait for batch upload to finish
> - C. Combine both for optimal behavior
> - D. File arrival trigger always fires once per file (cannot batch)

**Answer: C**

Configuration:

```
min_time_between_triggers: 300s
  → After a run starts, wait at least 5 min before next trigger
  
wait_after_last_change: 60s
  → After last file modification detected, wait 60s (batch window)
  → If more files arrive within 60s, timer resets
  → Job fires only after 60s of "quiet" time
```

Result: Files arriving in bursts are batched into single job runs.

---

### 4D.6 — Table update: monitoring multiple tables

> **Gold job depends on BOTH `silver.orders` AND `silver.customers` being updated.**
> 
> **How to configure table update trigger for multiple dependencies?**
> 
> - A. Create separate triggers for each table (job fires when EITHER updates)
> - B. Configure a single trigger monitoring both tables (job fires when BOTH update)
> - C. Table update trigger can only monitor one table
> - D. Use a condition task to check both tables at the beginning of the job

**Answer: A (current behavior — fires on ANY update)**

Important nuance:

- Currently: multiple table triggers use **OR** logic (any table change → fire)
- For **AND** logic (ALL tables must update): use condition tasks or orchestration patterns
- Alternative: table update on the LAST table in upstream chain (if sequential)

---

## GOTCHAS — Section 4

---

**Gotcha #1: Repair ≠ Rerun All**

- Repair = only failed + downstream skipped tasks (preserves successful results)
- Rerun = everything from scratch (wastes work already done)

**Gotcha #2: Skipped ≠ Failed**

- Task with unmet dependency = **Skipped** (never attempted)
- Task that ran and crashed = **Failed**
- Both prevent downstream from running

**Gotcha #3: For Each iterations are independent**

- One iteration failing does NOT cancel other iterations
- But the For Each task overall = Failed if ANY iteration fails
- Downstream of For Each = Skipped

**Gotcha #4: `dbutils.jobs.taskValues` only works within a Job run**

- Running notebook interactively → `taskValues.get()` returns default or error
- Only meaningful when executed as part of a Lakeflow Job

**Gotcha #5: Shared job cluster ≠ All-purpose cluster**

- Shared job cluster = lives only during the job run (auto-terminates)
- All-purpose = persists after job (costs more)
- Always use Job Clusters for production jobs

**Gotcha #6: File arrival trigger needs "quiet period"**

- Without `wait_after_last_change`, trigger fires immediately on FIRST file
- If batch of 100 files uploading → fires after file 1, misses files 2-100
- Always set `wait_after_last_change` for batch uploads

**Gotcha #7: Table update trigger fires on ANY write (incl. OPTIMIZE)**

- `OPTIMIZE table` creates new version → trigger fires
- Might cause unnecessary downstream job runs
- Consider using `min_time_between_triggers` to throttle

**Gotcha #8: Cron = Quartz format in Databricks (7 fields possible)**

- Standard cron = 5 fields (min hour dom month dow)
- Quartz cron = 6-7 fields (sec min hour dom month dow [year])
- `?` in day-of-month OR day-of-week = "no specific value"

**Gotcha #9: Retry applies to TASK, not entire Job**

- `max_retries` on a task = retries that specific task
- Job-level has `max_concurrent_runs` (different concept!)
- If task retries exhaust → task = Failed → downstream = Skipped

**Gotcha #10: Condition task evaluates AFTER upstream completes**

- Cannot evaluate condition before upstream task finishes
- If upstream fails → condition task = Skipped (never evaluates)

---

## CHEATSHEET — Section 4

| CONTROL FLOWS |
|---| 
| Retry: |
| max_retries = N         → retry failed task up to N times |
| min_retry_interval_millis → wait between retries |
| retry_on_timeout = true → retry on timeout too |
| Branching (If/Else): |
| Condition task → evaluates expression |
| True branch → runs one set of tasks |
| False branch → runs alternative tasks |
| Expression: {{tasks.X.values.key}} == value |
| Looping (For Each): |
| Iterates over list/array |
| Runs task for EACH element (parallel by default) |
| Individual failures don't cancel other iterations |
| For Each = Failed if ANY iteration fails |

| TASK TYPES |
|---| 
| Notebook    → runs .py/.sql notebook |
| SQL         → runs saved query / refreshes dashboard / alert |
| Pipeline    → triggers SDP pipeline update |
| Python      → runs standalone .py file |
| Condition   → If/Else branching logic |
| For Each    → Loop over list |
| dbt         → runs dbt models |
| Pass data between tasks: dbutils.jobs.taskValues.set/get |

| DAG DEPENDENCIES |
|---| 
| depends_on: [task_a, task_b] → BOTH must succeed |
| No depends_on → runs immediately (parallel) |
| Failure cascade: |
| Task fails → all downstream = SKIPPED |
| Parallel tasks without dependency → UNAFFECTED |
| Repair Run: |
| Reruns: failed tasks + skipped downstream |
| Preserves: already succeeded tasks (no re-execution) |
| Shared clusters: multiple tasks → same job_cluster_key |
| → No restart between tasks, saves startup time |

| TRIGGER TYPES |
|---| 
| SCHEDULED (time-based): |
| Quartz Cron format: sec min hour dom month dow |
| 0 0 8 ? * MON-FRI = weekdays at 8am |
| 0 0 */6 * * ? = every 6 hours |
| Fires regardless of data readiness |
| FILE ARRIVAL (data-driven): |
| Monitors cloud storage path / Volume |
| Fires when new file(s) detected |
| min_time_between_triggers → throttle (don't fire too often) |
| wait_after_last_change → batch window (wait for upload) |
| TABLE UPDATE (data-driven): |
| Monitors Delta table version changes |
| Fires on INSERT, UPDATE, DELETE, MERGE |
| ⚠️ Also fires on OPTIMIZE (may be unwanted) |
| min_time_between_triggers → throttle |

| TRIGGER DECISION |
|---| 
| Data arrives on known schedule  → SCHEDULED |
| Data arrives unpredictably      → FILE ARRIVAL or TABLE UPDATE |
| Depend on upstream table        → TABLE UPDATE |
| Depend on upstream file landing → FILE ARRIVAL |
| SLA: process ASAP after arrival → FILE ARRIVAL (lowest latency) |
| Must run daily regardless       → SCHEDULED (safety net) |
| Best practice                   → COMBINE: data-driven + sched |


---

**Mnemonics Section 4:**

- **Repair = FSD** — Failed + Skipped + Downstream (not already Succeeded)
- **Task failure cascade = dominos downstream, not sideways**
- **For Each = parallel by default, independent iterations**
- **Trigger types = SCF — Scheduled, (table) Change, File arrival**
- **Cron Quartz = S-M-H-D-M-W** (second, minute, hour, day, month, weekday)
- **Data-driven > Time-based** when: data arrives unpredictably, care about freshness
- **Time-based > Data-driven** when: known schedule, need guaranteed execution
- **TaskValues = glue between tasks** (`set` in upstream, `get` in downstream)
- **Shared job cluster = same `job_cluster_key`** → no restart between tasks