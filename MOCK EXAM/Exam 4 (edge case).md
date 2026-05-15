# 📝 MOCK EXAM 4 (Edge Cases) — Databricks DE Associate


---

## Question 1

A data engineer implements SCD Type 2 using MERGE:

```sql
MERGE INTO gold.dim_customer AS target
USING silver.customer_updates AS source
ON target.customer_id = source.customer_id AND target.is_current = true
WHEN MATCHED AND target.email <> source.email THEN
    UPDATE SET is_current = false, end_date = current_date()
WHEN NOT MATCHED THEN
    INSERT (customer_id, email, is_current, start_date, end_date)
    VALUES (source.customer_id, source.email, true, current_date(), null);
```

Customer C001 exists in target (email='old@co.com', is_current=true). Source has C001 with email='new@co.com'. After MERGE, what is the state of `gold.dim_customer`?

A. One row: C001, new@co.com, is_current=true  
B. Two rows: (C001, old@co.com, is_current=false) + (C001, new@co.com, is_current=true)  
C. One row: C001, old@co.com, is_current=false (new row NOT inserted because MATCHED took priority)  
D. Error — cannot UPDATE and INSERT for same source row in one MERGE

<details><summary>Answer</summary>

**C**

- A is incorrect — WHEN MATCHED updates existing row, doesn't replace it.
- B is incorrect — this is what SCD Type 2 SHOULD produce, but the MERGE statement has a logical BUG.
- **C is correct** — MERGE processes each source row ONCE. C001 matches the ON condition → goes to WHEN MATCHED → old row updated to is_current=false. The WHEN NOT MATCHED clause only fires for source rows with NO match. Since C001 DID match, the INSERT clause is NEVER triggered. Result: only the updated old row exists. The NEW record is never inserted!
- D is incorrect — no error, just wrong logic.

**Fix for proper SCD Type 2:** Need a two-step approach:

1. MERGE to close old records (UPDATE is_current=false)
2. Separate INSERT for new current records

OR use SDP's `APPLY CHANGES INTO` which handles this automatically. </details>

---

## Question 2

A streaming pipeline uses watermarking:

```python
events = (spark.readStream.format("delta").table("bronze.events")
    .withWatermark("event_time", "10 minutes")
    .groupBy(window("event_time", "5 minutes"), "user_id")
    .count())
```

Current watermark = 14:30 (based on max event_time seen = 14:40). A late event arrives with `event_time = 14:18`.

What happens to this event?

A. Included in the 14:15-14:20 window aggregation  
B. Dropped silently — event_time (14:18) < watermark (14:30)  
C. Placed in a "late data" buffer for next micro-batch  
D. Error — events before watermark cause stream failure

<details><summary>Answer</summary>

**B**

- A is incorrect — event is too late. Watermark = 14:30 means all windows ≤ 14:30 are finalized.
- **B is correct** — Watermark logic: event_time (14:18) < current watermark (14:30) → event is considered "too late" → **silently dropped**. No error, no notification. The 14:15-14:20 window may have already been emitted and cannot be updated.
- C is incorrect — no "late data buffer" concept in Spark watermarking.
- D is incorrect — no error. Graceful drop.

**Watermark formula:** `watermark = max(event_time seen) - threshold = 14:40 - 10min = 14:30` **Rule:** Events with event_time < watermark → dropped.

**Key exam point:** Watermark is a TRADE-OFF: larger threshold = more late data accepted but higher memory usage. Smaller threshold = less memory but more data loss. </details>

---

## Question 3

A data engineer needs to deduplicate a streaming source. They write:

```python
deduped = (spark.readStream.format("delta").table("bronze.events")
    .withWatermark("event_time", "1 hour")
    .dropDuplicatesWithinWatermark(["event_id"]))
```

Versus a colleague who uses:

```python
deduped = (spark.readStream.format("delta").table("bronze.events")
    .dropDuplicates(["event_id"]))
```

Which statement is TRUE?

A. Both are identical in streaming context  
B. `dropDuplicates` keeps ALL seen IDs in state forever (unbounded state growth); `dropDuplicatesWithinWatermark` only tracks IDs within the watermark window (bounded state)  
C. `dropDuplicatesWithinWatermark` is less accurate because it can miss duplicates  
D. `dropDuplicates` doesn't work in streaming mode

<details><summary>Answer</summary>

**B**

- A is incorrect — critically different in state management.
- **B is correct** —
    - `dropDuplicates` in streaming: maintains state of ALL event_ids ever seen → state grows FOREVER → eventually OOM or slow checkpoint.
    - `dropDuplicatesWithinWatermark`: only tracks IDs within the watermark window (1 hour). After watermark advances, old state is cleaned up → BOUNDED memory.
- C is incorrect — partially true (can miss duplicates arriving after watermark window) but B is more complete and accurate.
- D is incorrect — `dropDuplicates` works in streaming but with unbounded state.

**Production rule:** ALWAYS use `dropDuplicatesWithinWatermark` for streaming deduplication. `dropDuplicates` is a ticking time bomb in production (state grows until failure). </details>

---

## Question 4

An engineer creates an SDP pipeline with expectations:

```sql
CREATE OR REFRESH STREAMING TABLE silver.clean_orders (
    CONSTRAINT valid_amount EXPECT (amount > 0) ON VIOLATION DROP ROW,
    CONSTRAINT valid_date EXPECT (order_date IS NOT NULL) ON VIOLATION FAIL UPDATE
)
AS SELECT * FROM STREAM(bronze.raw_orders);
```

A micro-batch of 1000 rows arrives:

- 950 rows: valid (amount > 0 AND order_date NOT NULL)
- 30 rows: amount ≤ 0 (but order_date is NOT NULL)
- 20 rows: order_date IS NULL (but amount > 0)

What happens?

A. 950 rows written; 50 rows dropped  
B. 980 rows written (only 20 NULL-date rows cause failure); pipeline halts  
C. Pipeline FAILS immediately — `FAIL UPDATE` triggers on the 20 NULL-date rows; NO rows written from this batch  
D. 950 rows written, then pipeline fails on the 20 NULL-date rows

<details><summary>Answer</summary>

**C**

- A is incorrect — `FAIL UPDATE` prevents ANY write if violated.
- B is incorrect — `FAIL UPDATE` doesn't write partial results.
- **C is correct** — `ON VIOLATION FAIL UPDATE` = if ANY row violates this constraint, the ENTIRE micro-batch update FAILS. The pipeline halts with an error. Zero rows from this batch are committed (atomic — all or nothing). The 30 DROP ROW violations don't matter because FAIL UPDATE triggers first (or rather, since FAIL exists, entire batch aborted).
- D is incorrect — no partial write. Atomic batch.

**Constraint priority:**

- `DROP ROW`: silently remove violating rows, continue processing
- `FAIL UPDATE`: ABORT entire update, write NOTHING, halt pipeline

If both constraints exist and FAIL UPDATE is violated → entire update fails (DROP ROW never gets a chance to act on its violations). </details>

---

## Question 5

An engineer uses `foreachBatch` for a complex write pattern:

```python
def write_micro_batch(df, batch_id):
    df.persist()
    # Write to Delta table
    df.write.format("delta").mode("append").saveAsTable("silver.events")
    # Write metrics to another table
    metrics = df.groupBy("event_type").count()
    metrics.write.format("delta").mode("append").saveAsTable("gold.event_metrics")
    df.unpersist()

(spark.readStream.format("delta").table("bronze.raw_events")
    .writeStream
    .foreachBatch(write_micro_batch)
    .option("checkpointLocation", "/checkpoints/dual_write")
    .trigger(availableNow=True)
    .start())
```

The write to `silver.events` succeeds, but `gold.event_metrics` write fails. What is the stream's state?

A. Both writes rolled back — foreachBatch is atomic  
B. `silver.events` has the data; `gold.event_metrics` does not; micro-batch is marked as FAILED and will be RETRIED on next run  
C. `silver.events` has the data; `gold.event_metrics` does not; micro-batch marked as SUCCEEDED (committed); data inconsistency  
D. Stream fails permanently — must reset checkpoint

<details><summary>Answer</summary>

**B**

- A is incorrect — foreachBatch is NOT automatically atomic across multiple writes. Each write is independent.
- **B is correct** — When the function throws an exception (gold write fails), the micro-batch is NOT committed to the checkpoint. On retry, the ENTIRE function runs again (including silver write → potential DUPLICATES in silver!). This is the classic `foreachBatch` pitfall.
- C is incorrect — if the function throws, checkpoint is NOT advanced.
- D is incorrect — not permanent. Will retry.

**Critical insight:** `foreachBatch` with multiple writes is NOT atomic. If write 1 succeeds and write 2 fails → retry re-executes write 1 (DUPLICATES!).

**Fix:** Make each write IDEMPOTENT (use MERGE instead of append, or use batch_id to deduplicate). </details>

---

## Question 6

An engineer compares Python UDF vs Pandas UDF:

```python
# Python UDF
@udf(returnType=StringType())
def clean_email_python(email):
    return email.strip().lower() if email else None

# Pandas UDF
@pandas_udf(StringType())
def clean_email_pandas(emails: pd.Series) -> pd.Series:
    return emails.str.strip().str.lower()
```

Both are applied to a 100 million row DataFrame. Which is TRUE about performance?

A. Identical performance — both execute in Python  
B. Pandas UDF is 10-100x faster because it uses Apache Arrow for batch serialization and vectorized execution  
C. Python UDF is faster because it avoids Pandas overhead  
D. Pandas UDF is faster only for numeric operations, not string operations

<details><summary>Answer</summary>

**B**

- A is incorrect — execution model is fundamentally different.
- **B is correct** —
    - Python UDF: serializes each row individually (Java → Python → Java), row-by-row processing. Massive serialization overhead for 100M rows.
    - Pandas UDF: batches rows via Apache Arrow (columnar, zero-copy), processes entire batch vectorized in Pandas. 10-100x less serialization overhead.
- C is incorrect — row-by-row serialization is the bottleneck, not Pandas overhead.
- D is incorrect — Pandas UDF is faster for ALL operations due to reduced serialization, including strings.

**Hierarchy (fastest to slowest):**

1. Built-in Spark functions (no Python at all) — FASTEST
2. Pandas UDFs (vectorized, Arrow batches)
3. Python UDFs (row-by-row serialization) — SLOWEST

**Rule:** ALWAYS prefer built-in functions > Pandas UDF > Python UDF. </details>

---

## Question 7

A data engineer needs to access nested JSON data:

```python
# Schema: root
#  |-- order_id: string
#  |-- customer: struct
#  |    |-- name: string
#  |    |-- address: struct
#  |    |    |-- city: string
#  |    |    |-- zip: string
#  |-- items: array<struct<product_id:string, qty:int, price:double>>

# Query: Get customer city and total order value
result = df.select(
    col("customer.address.city"),
    expr("aggregate(items, 0D, (acc, x) -> acc + x.qty * x.price) as total_value")
)
```

What does `aggregate` (higher-order function) do here?

A. Filters the items array  
B. Transforms each element in items array  
C. Reduces/folds the items array into a single scalar value (sum of qty*price for each item)  
D. Explodes the array into multiple rows

<details><summary>Answer</summary>

**C**

- A is incorrect — that's `filter()` higher-order function.
- B is incorrect — that's `transform()` higher-order function.
- **C is correct** — `aggregate(array, initial_value, merge_function)` = fold/reduce. Starts with 0.0 (`0D` = double literal), iterates each item, accumulates `acc + item.qty * item.price`. Returns single value = total order value.
- D is incorrect — that's `explode()`.

**Higher-order functions on arrays:**

- `transform(arr, x -> expr)` — map each element → same-size array
- `filter(arr, x -> boolean)` — keep elements matching condition → smaller array
- `aggregate(arr, init, (acc, x) -> expr)` — reduce to single value
- `exists(arr, x -> boolean)` — returns true if any element matches </details>

---

## Question 8

An engineer runs:

```sql
SELECT 
    customer_id,
    order_date,
    amount,
    LAG(amount, 1) OVER (PARTITION BY customer_id ORDER BY order_date) as prev_amount,
    amount - LAG(amount, 1) OVER (PARTITION BY customer_id ORDER BY order_date) as change
FROM gold.orders;
```

For a customer with only ONE order, what are `prev_amount` and `change`?

A. prev_amount = 0, change = amount  
B. prev_amount = NULL, change = NULL  
C. prev_amount = NULL, change = amount  
D. Error — LAG requires at least 2 rows per partition

<details><summary>Answer</summary>

**B**

- A is incorrect — LAG doesn't default to 0. It defaults to NULL.
- **B is correct** — `LAG(amount, 1)` looks at previous row. Only 1 row → no previous row → returns NULL. `amount - NULL = NULL` (any arithmetic with NULL = NULL).
- C is incorrect — `amount - NULL = NULL`, not `amount`.
- D is incorrect — no minimum row requirement. LAG gracefully returns NULL.

**Key rule:** NULL propagation in arithmetic: `X - NULL = NULL`, `X + NULL = NULL`, `X * NULL = NULL`. Must use `COALESCE` or `IFNULL` to handle: `amount - COALESCE(LAG(amount, 1) OVER(...), 0)`.

**Alternative:** `LAG(amount, 1, 0)` — third parameter = default value when no previous row exists. </details>

---

## Question 9

A data engineer creates:

```python
# Temp view
df.createOrReplaceTempView("temp_orders")

# Global temp view
df.createOrReplaceGlobalTempView("global_orders")
```

In the SAME notebook, two different cells run:

- Cell A: `%sql SELECT * FROM temp_orders`
- Cell B: `%sql SELECT * FROM global_temp.global_orders`

A SECOND notebook (attached to SAME cluster) tries:

- Cell C: `%sql SELECT * FROM temp_orders`
- Cell D: `%sql SELECT * FROM global_temp.global_orders`

Which cells succeed?

A. All four succeed  
B. A, B, D succeed; C fails  
C. A, B succeed; C, D fail  
D. Only A, B succeed

<details><summary>Answer</summary>

**B**

- A is incorrect — temp views are session-scoped, not cluster-scoped.
- **B is correct** —
    - Cell A: temp view in same session → ✓
    - Cell B: global temp view, correct syntax (`global_temp.`) → ✓
    - Cell C: `temp_orders` is scoped to notebook 1's SparkSession → **FAILS** (table not found in notebook 2's session)
    - Cell D: Global temp view is shared across sessions on same cluster → ✓
- C is incorrect — D succeeds because global temp views are cluster-wide.
- D is incorrect — D also succeeds.

**Scope comparison:**

|Type|Scope|Prefix required|Lifetime|
|---|---|---|---|
|Temp View|Single SparkSession (notebook)|None|Until session ends|
|Global Temp View|All sessions on cluster|`global_temp.`|Until cluster terminates|

</details>

---

## Question 10

An engineer wants to RESTORE a table after accidentally running a bad UPDATE 3 hours ago:

```sql
RESTORE TABLE gold.metrics TO VERSION AS OF 42;
```

After RESTORE, what version number does the table have?

A. 42 (reverts to that version)  
B. The LATEST version + 1 (RESTORE creates a NEW version with the data from version 42)  
C. The table history is rewritten — versions after 42 disappear  
D. Error — RESTORE only works within VACUUM retention period

<details><summary>Answer</summary>

**B**

- A is incorrect — doesn't "go back in time." Creates new version.
- **B is correct** — RESTORE creates a NEW transaction (new version number) that makes the table's content IDENTICAL to version 42's content. History is PRESERVED (all intermediate versions still visible in DESCRIBE HISTORY). For example: if current version is 50, after RESTORE → version 51 exists with operation="RESTORE", containing version 42's data.
- C is incorrect — history is never rewritten. All versions preserved.
- D is incorrect — RESTORE works if the DATA FILES from version 42 still exist (not VACUUMed). Within retention = files exist.

**Key:** RESTORE is NON-DESTRUCTIVE. It adds a new version, doesn't delete history. You can even RESTORE the RESTORE if needed. </details>

---

## Question 11

An engineer uses DEEP CLONE vs SHALLOW CLONE:

```sql
-- Deep Clone
CREATE TABLE gold.metrics_backup DEEP CLONE gold.metrics;

-- Shallow Clone
CREATE TABLE gold.metrics_dev SHALLOW CLONE gold.metrics;
```

After both clones are created, the engineer runs `VACUUM gold.metrics RETAIN 0 HOURS` (after disabling safety check). What happens?

A. Both clones unaffected  
B. Deep clone unaffected; shallow clone BROKEN (references vacuumed files)  
C. Both clones broken  
D. Deep clone broken; shallow clone unaffected

<details><summary>Answer</summary>

**B**

- A is incorrect — shallow clone depends on source files.
- **B is correct** —
    - DEEP CLONE: copies ALL data files to a new location. Completely independent. VACUUM on source has zero effect.
    - SHALLOW CLONE: only copies METADATA (log). Data files are REFERENCED from the source table. VACUUM on source DELETES those referenced files → shallow clone queries FAIL (FileNotFoundException).
- C is incorrect — deep clone is independent.
- D is incorrect — reversed.

**When to use:**

- DEEP CLONE: backups, production copies, archival (independent but uses 2x storage)
- SHALLOW CLONE: dev/test (fast, no storage cost, but FRAGILE — depends on source) </details>

---

## Question 12

An engineer has a notebook with:

```python
dbutils.widgets.text("catalog", "dev", "Target Catalog")
dbutils.widgets.dropdown("mode", "append", ["append", "overwrite"], "Write Mode")

catalog = dbutils.widgets.get("catalog")
mode = dbutils.widgets.get("mode")

spark.sql(f"USE CATALOG {catalog}")
df.write.mode(mode).saveAsTable(f"{catalog}.gold.metrics")
```

This notebook is called from a Lakeflow Job with parameters: `{"catalog": "prod", "mode": "overwrite"}`. What happens?

A. Widget defaults are used (dev, append) — job parameters ignored  
B. Job parameters override widget defaults: catalog=prod, mode=overwrite  
C. Error — widgets and job parameters are incompatible  
D. Widget definitions are skipped; only job parameters available

<details><summary>Answer</summary>

**B**

- A is incorrect — job parameters take precedence over widget defaults.
- **B is correct** — When a notebook is called from a Job (or `dbutils.notebook.run`) with parameters, those parameters OVERRIDE widget default values. Widget definition still exists (for interactive use) but `.get()` returns the job-supplied value.
- C is incorrect — fully compatible. This is the standard parameterization pattern.
- D is incorrect — widget definitions still execute (no error), but their defaults are overridden.

**Pattern:** Widgets serve dual purpose:

1. **Interactive:** Shows UI input with defaults → user can change
2. **Scheduled:** Job parameters override defaults → automated runs use production values </details>

---

## Question 13

A table with delta.autoOptimize enabled:

```sql
ALTER TABLE silver.events SET TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);
```

The table receives 1000 small writes (1MB each) over 24 hours. With autoOptimize enabled, how does the file layout compare to WITHOUT autoOptimize?

A. Identical — autoOptimize has no effect on append workloads  
B. Without: 1000 tiny files (1MB each). With: fewer, optimally-sized files (~128MB-1GB each)  
C. With autoOptimize: exactly 1 file (everything compacted into one)  
D. autoOptimize only works with MERGE, not append

<details><summary>Answer</summary>

**B**

- A is incorrect — autoOptimize specifically targets this scenario.
- **B is correct** —
    - `optimizeWrite = true`: coalesces small writes into optimally-sized files at WRITE time (reduces small files created).
    - `autoCompact = true`: after each write, checks if there are too many small files → automatically compacts them in background.
    - Result: instead of 1000 × 1MB files, you get a manageable number of well-sized files.
- C is incorrect — not a single file. Target size is ~128MB-1GB depending on table properties.
- D is incorrect — works with all write operations (append, merge, overwrite).

**autoOptimize vs manual OPTIMIZE:**

- autoOptimize: automatic, incremental, best-effort (less aggressive)
- manual OPTIMIZE: on-demand, thorough (bin-packs all files in partition/table)
- Predictive Optimization: fully managed by Databricks (auto OPTIMIZE + VACUUM) </details>

---

## Question 14

An engineer wants to pivot data:

```sql
SELECT * FROM (
    SELECT customer_id, product_category, amount
    FROM silver.orders
)
PIVOT (
    SUM(amount) FOR product_category IN ('Electronics', 'Clothing', 'Food')
);
```

Source has 5 categories: Electronics, Clothing, Food, Books, Sports. What appears in the result?

A. 5 columns (one per category), all populated  
B. 3 columns (only Electronics, Clothing, Food); Books and Sports values are LOST  
C. 3 columns + an "Other" column containing Books + Sports totals  
D. Error — must include all categories in IN clause

<details><summary>Answer</summary>

**B**

- A is incorrect — only IN-listed categories become columns.
- **B is correct** — `PIVOT ... IN ('Electronics', 'Clothing', 'Food')` explicitly defines which values become columns. ONLY these 3 become pivot columns. Rows with Books/Sports categories are excluded from the aggregation entirely (effectively filtered out). Their amounts do NOT appear anywhere in the result.
- C is incorrect — no automatic "Other" bucket. Must create manually if needed.
- D is incorrect — no requirement to list all values. Subset is valid.

**If you want ALL categories without hardcoding:** Use dynamic SQL or PySpark's `.groupBy().pivot()` without specifying values (Spark will discover all unique values — but can be expensive on large datasets). </details>

---

## Question 15

An engineer creates a SQL UDF:

```sql
CREATE FUNCTION gold.calculate_tax(amount DOUBLE, state STRING)
RETURNS DOUBLE
RETURN CASE
    WHEN state = 'CA' THEN amount * 0.0725
    WHEN state = 'TX' THEN amount * 0.0625
    WHEN state = 'OR' THEN 0.0
    ELSE amount * 0.05
END;
```

Versus a Python UDF registered via:

```python
@udf(returnType=DoubleType())
def calculate_tax_py(amount, state):
    rates = {'CA': 0.0725, 'TX': 0.0625, 'OR': 0.0}
    return amount * rates.get(state, 0.05)
```

Both are applied to 50 million rows. Which is TRUE?

A. Identical performance  
B. SQL UDF is significantly faster — it's inlined by the optimizer and runs natively in Spark's Catalyst engine  
C. Python UDF is faster because Python dict lookup is O(1)  
D. SQL UDF cannot be used in PySpark DataFrames

<details><summary>Answer</summary>

**B**

- A is incorrect — fundamentally different execution model.
- **B is correct** — SQL UDFs (scalar) are INLINED by Catalyst optimizer. They execute as native Spark expressions — no serialization, no Python interpreter. Python UDF requires: serialize row → send to Python process → compute → serialize result → send back to JVM. For 50M rows = massive overhead.
- C is incorrect — O(1) dict is irrelevant compared to serialization overhead dominating Python UDF cost.
- D is incorrect — SQL UDFs can be used anywhere via `spark.sql()` or `expr("gold.calculate_tax(amount, state)")`.

**Performance hierarchy:**

1. SQL UDF / built-in functions (native Catalyst) — fastest
2. Pandas UDF (vectorized Arrow batches)
3. Python UDF (row-by-row serialization) — slowest </details>

---

## Question 16

An engineer writes:

```python
from pyspark.sql.functions import regexp_extract, col

df = spark.createDataFrame([
    ("Order #12345 confirmed",),
    ("Order #ABC99 processing",),
    ("No order reference",),
], ["message"])

result = df.withColumn("order_num", regexp_extract(col("message"), r"#(\d+)", 1))
result.show()
```

What are the values in `order_num`?

A. `"#12345"`, `"#ABC99"`, `NULL`  
B. `"12345"`, `""`, `""`  
C. `"12345"`, `"99"`, `NULL`  
D. `"12345"`, `"99"`, `""`

<details><summary>Answer</summary>

**D**

- A is incorrect — group 1 captures without `#`. And non-match returns empty string, not NULL.
- B is incorrect — row 2: `#(\d+)` matches `#99` in "ABC**99**"? Wait — pattern is `#(\d+)` which means `#` followed by one or more digits. In "Order #ABC99 processing", after `#` comes `ABC` (not digits). So `#(\d+)` does NOT match. Result = `""`.

Actually wait, let me re-read: "#ABC99" — the `#` is followed by `ABC`, not digits. So `#(\d+)` pattern doesn't match in row 2.

- **D is correct** —
    - Row 1: `#(\d+)` matches `#12345` → group 1 = `"12345"`
    - Row 2: `#` is followed by `ABC` (not \d) → no match → returns `""` (empty string)
    - Row 3: no `#` at all → no match → returns `""` (empty string)
- C is incorrect — `regexp_extract` returns `""` on no match, NOT NULL. And row 2 doesn't match `#(\d+)`.

**Critical trap:** `regexp_extract` returns EMPTY STRING (not NULL) when pattern doesn't match. Must handle: `NULLIF(regexp_extract(...), '')` if you want NULL for non-matches. </details>

---

## Question 17

An engineer compares Auto Loader's two modes:

**Directory Listing mode** (default):

```python
.option("cloudFiles.useNotifications", "false")
```

**File Notification mode:**

```python
.option("cloudFiles.useNotifications", "true")
```

The landing directory receives 5 million files per day. Which is TRUE?

A. Both modes perform identically regardless of file count  
B. Directory Listing = lists ALL files each trigger (5M file listing = slow). File Notification = event-driven (only sees NEW files via cloud events = fast)  
C. File Notification requires additional cloud infrastructure (event queue) but is the only viable option at this scale  
D. Both B and C are true

<details><summary>Answer</summary>

**D**

- A is incorrect — at 5M files/day, directory listing becomes prohibitively expensive.
- B is incorrect — partially correct but incomplete.
- C is incorrect — partially correct but incomplete.
- **D is correct** — Both B and C are true:
    - B: Directory listing re-scans the entire directory → O(n) with file count → at 5M files/day, listing overhead becomes the bottleneck.
    - C: File Notification uses cloud-native events (AWS SNS/SQS, Azure Event Grid, GCP Pub/Sub) → only processes NEW file notifications → O(1) per new file regardless of total directory size. BUT requires setting up the notification infrastructure.

**Decision matrix:**

- < 10K files total → Directory Listing (simpler, no setup)
- > 10K files or high-velocity → File Notification (scalable, but needs cloud event setup)
    

Note: Auto Loader auto-configures cloud resources when `useNotifications=true` (in most cases, requires appropriate IAM permissions). </details>

---

## Question 18

A data engineer must handle data arriving in MULTIPLE formats in the same directory:

- `/landing/mixed/` contains: `.csv`, `.json`, and `.parquet` files

They want ONE Auto Loader stream to ingest everything. Is this possible?

A. Yes — set `cloudFiles.format = "auto"` to auto-detect format per file  
B. No — Auto Loader requires a SINGLE format per stream. Must create 3 separate streams.  
C. Yes — use `cloudFiles.format = "*"` wildcard  
D. Yes — use `pathGlobFilter` to process all formats together

<details><summary>Answer</summary>

**B**

- A is incorrect — no "auto" format option exists.
- **B is correct** — Each Auto Loader stream is configured with ONE `cloudFiles.format` (csv, json, parquet, etc.). Cannot process mixed formats in a single stream. Solution: create 3 streams, each filtering by file extension:
    
    ```python
    # Stream 1
    .option("cloudFiles.format", "csv")
    .option("pathGlobFilter", "*.csv")
    
    # Stream 2
    .option("cloudFiles.format", "json")
    .option("pathGlobFilter", "*.json")
    ```
    
- C is incorrect — no wildcard format.
- D is incorrect — `pathGlobFilter` filters files but doesn't solve format parsing.

**Architecture pattern:** One Auto Loader stream per format → all write to same bronze table (same schema). Or separate bronze tables per format → UNION in silver. </details>

---

## Question 19

An engineer uses `.cache()` on a large DataFrame:

```python
df = spark.table("silver.orders").filter(col("year") == 2024)  # 50GB after filter
df.cache()
df.count()   # Action 1: triggers caching
df.groupBy("region").sum("amount").show()  # Action 2: reads from cache
```

The cluster has 8 executors × 4GB memory each (32GB total executor memory, ~15GB usable for caching after overhead). What happens?

A. 50GB cached entirely in memory — Spark compresses data  
B. As much as fits in memory is cached (~15GB); rest spills to disk (default MEMORY_AND_DISK)  
C. First 15GB cached; remaining 35GB re-computed from source on every action  
D. OOM error — cannot cache 50GB in 15GB memory

<details><summary>Answer</summary>

**C**

- A is incorrect — caching doesn't compress enough to fit 50GB in 15GB.
- B is incorrect — `.cache()` uses `MEMORY_ONLY` storage level by default (NOT MEMORY_AND_DISK).
- **C is correct** — `.cache()` = `persist(StorageLevel.MEMORY_ONLY)`. Partitions that fit in memory are cached. Partitions that DON'T fit are NOT stored at all — they are re-computed from source each time they're needed. No spill to disk with MEMORY_ONLY.
- D is incorrect — no OOM. Spark gracefully handles: cache what fits, recompute the rest.

**To enable disk spill:** Use `df.persist(StorageLevel.MEMORY_AND_DISK)` — cached partitions overflow to disk instead of being recomputed.

**Trap:** Many people assume `.cache()` = MEMORY_AND_DISK. It's actually MEMORY_ONLY. Use `.persist()` with explicit storage level for production. </details>

---

## Question 20

An engineer grants permissions:

```sql
GRANT USE CATALOG ON CATALOG prod TO `analysts`;
GRANT USE SCHEMA ON SCHEMA prod.gold TO `analysts`;
GRANT SELECT ON TABLE prod.gold.sales TO `analysts`;
GRANT SELECT ON TABLE prod.gold.customers TO `analysts`;
```

Later, a new table `prod.gold.marketing` is created. Can `analysts` query it?

A. Yes — GRANT on schema covers all tables within it  
B. No — GRANT SELECT was given on specific tables, not schema-level SELECT  
C. Yes — USE SCHEMA implies SELECT on all tables  
D. Depends on whether GRANT was given with `WITH GRANT OPTION`

<details><summary>Answer</summary>

**B**

- A is incorrect — `USE SCHEMA` ≠ `SELECT ON ALL TABLES`. They are separate privileges.
- **B is correct** — Grants were explicitly on `prod.gold.sales` and `prod.gold.customers`. New table `prod.gold.marketing` has NO SELECT grant for `analysts`. They have `USE CATALOG` + `USE SCHEMA` (can "see" the table exists) but NOT `SELECT` (cannot read its data).
- C is incorrect — `USE SCHEMA` only allows navigating into the schema (seeing table names). NOT reading data.
- D is incorrect — `WITH GRANT OPTION` is about delegating permission to grant to others, not about scope.

**To cover future tables automatically:** `GRANT SELECT ON SCHEMA prod.gold TO analysts` — grants SELECT on ALL current AND future tables in the schema. </details>

---

## Question 21

An engineer needs to process EXACTLY ONCE semantics in a streaming pipeline. They write:

```python
raw.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "/checkpoints/stream_a") \
    .toTable("silver.events")
```

Under which scenario does exactly-once semantics BREAK?

A. Stream restarts after failure (checkpoint handles reprocessing)  
B. The engineer manually deletes and recreates the TARGET table without deleting the checkpoint  
C. Network partition during write (Spark retries transparently)  
D. Cluster auto-scales during processing

<details><summary>Answer</summary>

**B**

- A is incorrect — checkpoint ensures failed micro-batches are replayed → exactly once maintained.
- **B is correct** — Scenario: checkpoint says "micro-batch 5 committed to silver.events." Engineer drops+recreates silver.events (data gone). Stream resumes from checkpoint → skips micro-batches 1-5 (already "committed" per checkpoint) → starts from batch 6. Batches 1-5 data is PERMANENTLY LOST from the target. Exactly-once broken.
- C is incorrect — Spark handles retries + idempotent writes to Delta → exactly once maintained.
- D is incorrect — autoscaling doesn't affect exactly-once semantics.

**Rule:** Checkpoint and target table are COUPLED. If you touch one, you must handle the other:

- Delete checkpoint → stream reprocesses from beginning (duplicates unless target also deleted)
- Delete target → stream skips already-committed batches (data loss unless checkpoint also deleted)
- Delete BOTH → clean restart (safe but reprocesses everything) </details>

---

## Question 22

An engineer sets up a cluster pool:

```json
{
    "min_idle_instances": 5,
    "max_capacity": 20,
    "idle_instance_autotermination_minutes": 30
}
```

At 9:00am, the pool has 5 idle instances. Between 9:00-9:15am, 3 jobs start:

- Job A requests 8 workers
- Job B requests 4 workers
- Job C requests 6 workers

Total demand: 18 workers. What happens?

A. All from pool (5 idle) + 13 new instances provisioned outside pool  
B. 5 from pool (instant) + 13 new instances provisioned INTO pool (slower), total pool grows to 18  
C. First 5 instant from pool + remaining 13 provisioned normally (same as without pool). All within pool capacity (18 < 20).  
D. Job C fails — pool max_capacity (20) applies to total instances including workers

<details><summary>Answer</summary>

**C**

- A is incorrect — new instances are provisioned within the pool (up to max_capacity), not outside.
- B is incorrect — close but nuance: pool grows to accommodate, instances stay "in" the pool.
- **C is correct** —
    - 5 idle instances → attached INSTANTLY (zero startup time = pool benefit)
    - 13 additional instances needed. Pool max_capacity = 20. Currently using 5 + requesting 13 = 18 < 20 → pool provisions 13 new instances (normal cloud startup time ~2-5 min).
    - NET benefit: 5 instances had zero startup latency. 13 still need normal provisioning.
- D is incorrect — 18 < 20 (max_capacity). Within limits.

**Pool value:** Pre-warmed instances eliminate startup latency. But ONLY for the `min_idle_instances` count. Beyond that, normal cloud provisioning applies. </details>

---

## Question 23

An engineer uses `APPLY CHANGES INTO` in SDP for CDC:

```sql
APPLY CHANGES INTO LIVE.silver_customers
FROM STREAM(LIVE.bronze_cdc)
KEYS (customer_id)
SEQUENCE BY updated_at
STORED AS SCD TYPE 2;
```

Source CDC records arrive OUT OF ORDER:

- Record A: customer_id=1, name="Alice", updated_at=10:00
- Record B: customer_id=1, name="Alice Smith", updated_at=10:05
- Record C: customer_id=1, name="A. Smith", updated_at=10:02 (LATE, out of order!)

What is the final state for customer_id=1?

A. Latest by arrival order: name="A. Smith" (Record C arrived last)  
B. Latest by SEQUENCE (updated_at): name="Alice Smith" (10:05 is latest)  
C. Three SCD2 rows (one per change)  
D. Error — out-of-order records not supported

<details><summary>Answer</summary>

**B**

- A is incorrect — APPLY CHANGES uses SEQUENCE BY, not arrival order.
- **B is correct** — `SEQUENCE BY updated_at` determines the LOGICAL order. Regardless of physical arrival order, the record with the HIGHEST updated_at (10:05, Record B) is treated as the CURRENT state. Out-of-order Record C (10:02) is recognized as OLDER than B and placed in correct chronological position in the SCD2 history.
- C is incorrect — SCD2 would have versioned rows but the CURRENT row is determined by SEQUENCE, not arrival.
- D is incorrect — `SEQUENCE BY` explicitly handles out-of-order delivery.

**SEQUENCE BY is the key:** It provides a logical ordering guarantee regardless of physical arrival order. This is critical for CDC where records may arrive via different paths with different latencies. </details>

---

## Question 24

An engineer notices a Databricks SQL query:

```sql
SELECT date_trunc('month', order_date) as month,
       SUM(amount) as monthly_total
FROM gold.orders
WHERE order_date >= '2024-01-01'
GROUP BY 1
ORDER BY 1;
```

Returns 12 rows (Jan-Dec 2024). But when they check:

```sql
SELECT DISTINCT YEAR(order_date) FROM gold.orders WHERE order_date >= '2024-01-01';
```

This returns: 2024, 2025. Why does the first query only show 2024 months?

A. `date_trunc('month', ...)` only works for one calendar year  
B. First query is correct — 2025 months are also included but not visible (display truncation)  
C. The first query DOES include 2025 months. If it only shows 12 rows, the issue is elsewhere (data or display)  
D. `GROUP BY 1` only groups by first year of data

<details><summary>Answer</summary>

**C**

- A is incorrect — `date_trunc` works across any date range.
- B is incorrect — "display truncation" is not a real database behavior.
- **C is correct** — The SQL is correct and would include ALL months (2024 + 2025). If only 12 rows appear, possible causes:
    - Display limit (LIMIT 12 somewhere, or tool shows only 12 rows by default)
    - Data issue (2025 rows have amounts but exist in a different table/partition)
    - The question is a TRICK — the query IS correct. 12 rows only if there's literally only Jan-Dec 2024 data matching the filter.
- D is incorrect — `GROUP BY 1` = group by first SELECT column (the date_trunc expression). Works for all values.

**Exam lesson:** Don't assume the SQL is wrong. Read carefully — sometimes the question tests whether you can recognize CORRECT code when presented with a misleading premise. </details>

---

## Question 25

An engineer compares SQL Warehouse types for their workload:

Workload: Ad-hoc BI queries, 20 concurrent analysts, queries average 30 seconds, usage 6-8 hours/day, need sub-second startup.

Which warehouse type is MOST cost-effective?

A. Classic SQL Warehouse (always-on)  
B. Pro SQL Warehouse with auto-stop after 10 minutes  
C. Serverless SQL Warehouse  
D. All-Purpose Compute cluster

<details><summary>Answer</summary>

**C**

- A is incorrect — Classic always-on means paying 24h when usage is only 6-8h.
- B is incorrect — Pro with auto-stop saves cost during idle BUT cold-start when analysts resume = bad UX (2-5 min wait).
- **C is correct** — Serverless SQL Warehouse:
    - Instant startup (sub-second) ✓ — no cold start penalty
    - 6-8h/day usage → at roughly this usage level, serverless and classic are comparable cost, but serverless wins on UX (instant scale)
    - Auto-scales with concurrent users ✓
    - Pay per second of actual compute ✓
    - No cluster management ✓
- D is incorrect — All-Purpose = general compute, not optimized for SQL BI. More expensive per query.

**Decision framework:**

- less than 6h/day usage → Serverless (pay-per-use wins)
- > 6h/day continuous heavy usage → Classic/Pro MAY be cheaper per-hour
- Need instant start + auto-scale → Serverless regardless of cost </details>

---

## Question 26

An engineer writes a MERGE with multiple MATCHED clauses:

```sql
MERGE INTO gold.inventory AS t
USING silver.updates AS s
ON t.product_id = s.product_id
WHEN MATCHED AND s.action = 'DELETE' THEN DELETE
WHEN MATCHED AND s.quantity <> t.quantity THEN UPDATE SET t.quantity = s.quantity, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT *;
```

A source row has: `product_id=100, action='DELETE', quantity=50`. Target has: `product_id=100, quantity=30`. Which MATCHED clause fires?

A. Both DELETE and UPDATE fire (action='DELETE' AND quantity differs)  
B. Only DELETE — first matching WHEN MATCHED clause wins (evaluated top-to-bottom, first match stops)  
C. Only UPDATE — quantity difference takes priority  
D. Error — cannot have multiple WHEN MATCHED clauses

<details><summary>Answer</summary>

**B**

- A is incorrect — only ONE WHEN MATCHED clause fires per source-target pair.
- **B is correct** — Multiple WHEN MATCHED clauses are evaluated TOP-TO-BOTTOM. First clause where condition is TRUE wins. `s.action = 'DELETE'` is true → DELETE fires → evaluation STOPS. The UPDATE clause is never considered, even though its condition (`quantity <> t.quantity`) is also true.
- C is incorrect — order matters. DELETE clause comes first.
- D is incorrect — multiple WHEN MATCHED clauses are valid syntax (with conditions).

**Rule:** MERGE clause evaluation = short-circuit top-to-bottom. Order your clauses from MOST SPECIFIC to LEAST SPECIFIC. If DELETE should always win over UPDATE, put it first.
</details>

---

## Question 27

An engineer schedules a notebook that uses:

```python
dbutils.notebook.run("./child_notebook", timeout_seconds=300, arguments={"date": "2024-03-15"})
```

Versus scheduling the same work as separate tasks in a Lakeflow Job DAG. Which statement is TRUE?

A. Identical behavior — both run notebooks with parameters  
B. `dbutils.notebook.run` executes on the SAME cluster as parent (shared context). Job tasks CAN use separate clusters.  
C. `dbutils.notebook.run` is preferred for production because it's simpler  
D. Job tasks cannot pass parameters between them

<details><summary>Answer</summary>

**B**

- A is incorrect — resource isolation is fundamentally different.
- **B is correct** —
    - `dbutils.notebook.run`: child runs on SAME cluster as parent. Shares compute resources. If child OOMs, parent's cluster is affected. Single point of failure.
    - Job DAG tasks: each task CAN use its own cluster (or shared job cluster). Independent failure domains. Better monitoring, retry per task.
- C is incorrect — Job DAG is preferred for production (better observability, retry, isolation).
- D is incorrect — job tasks pass parameters via `taskValues` API.

**When to use each:**

- `dbutils.notebook.run`: simple orchestration, shared data, prototyping
- Job DAG: production, need isolation, independent retry, monitoring per task
</details>

---

## Question 28

An engineer configures job alerts:

```yaml
email_notifications:
  on_failure: ["team@company.com"]
  on_duration_threshold_exceeded:
    threshold_seconds: 1800
    emails: ["oncall@company.com"]
```

The job normally takes 20 minutes. Today it runs for 35 minutes (2100 seconds) and then SUCCEEDS. Which notifications are sent?

A. None — job succeeded  
B. Only duration threshold alert to oncall@company.com  
C. Both failure (because slow) and duration alerts  
D. Only failure alert to team@company.com

<details><summary>Answer</summary>

**B**

- A is incorrect — duration threshold alert fires regardless of success/failure.
- **B is correct** — Job took 2100s > threshold 1800s → duration alert fires → email to oncall@company.com. Job SUCCEEDED → `on_failure` does NOT fire (no email to team@company.com).
- C is incorrect — slow ≠ failure. on_failure only triggers on actual failure status.
- D is incorrect — job didn't fail.

**Alert types are INDEPENDENT:**

- `on_failure`: fires when job status = Failed
- `on_success`: fires when job status = Succeeded
- `on_duration_threshold_exceeded`: fires when runtime exceeds threshold, REGARDLESS of final status (can fire even if job ultimately succeeds)
</details>

---

## Question 29

An engineer compares cluster autoscaling:

```json
{
    "autoscale": {
        "min_workers": 2,
        "max_workers": 16
    }
}
```

A job starts with 2 workers. A stage has 800 pending tasks. Autoscaling scales to 16 workers. Midway through the stage, 700 tasks complete and only 100 remain. What happens to workers?

A. Stays at 16 workers until all tasks complete, then scales down  
B. Immediately scales down to 2 workers (100 tasks don't need 16 workers)  
C. Gradually scales down — removes workers that have completed their tasks (graceful decommission), maintaining enough for remaining tasks  
D. Never scales down during a stage — only between stages

<details><summary>Answer</summary>

**C**

- A is incorrect — autoscaling proactively scales down when demand decreases.
- B is incorrect — not immediate. Graceful process.
- **C is correct** — Databricks uses OPTIMIZED autoscaling with graceful decommissioning. When demand drops (fewer pending tasks), workers that finish their current tasks are removed (won't receive new tasks). Workers with active tasks are NOT killed mid-task. Scale-down happens gradually as workers become idle.
- D is incorrect — can scale down during a stage.

**Autoscaling behavior:**

- Scale UP: aggressive (responds quickly to pending task backlog)
- Scale DOWN: conservative (waits for tasks to finish, graceful decommission, avoids shuffle data loss)
</details>

---

## Question 30

A data engineer writes:

```python
from pyspark.sql.functions import from_json, schema_of_json, col

sample = '{"name": "John", "scores": [85, 92, 78], "address": {"city": "NYC"}}'
schema = schema_of_json(sample)

df = spark.table("bronze.raw_events") \
    .withColumn("parsed", from_json(col("json_payload"), schema))
```

A row has `json_payload = '{"name": "Jane", "scores": [90], "address": {"city": "LA", "zip": "90001"}}'` (extra field `zip` not in sample). What happens to `zip`?

A. Included in the parsed struct automatically  
B. Silently dropped — schema derived from sample doesn't include `zip`  
C. Error — extra fields cause parsing failure  
D. Placed in a `_corrupt_record` column

<details><summary>Answer</summary>

**B**

- A is incorrect — `from_json` only extracts fields defined in the schema.
- **B is correct** — Schema was inferred from sample which has `address: {city}`. `from_json` applies this FIXED schema. `zip` field exists in the JSON but NOT in the schema → silently ignored/dropped. `parsed.address.city = "LA"`. `zip` is lost.
- C is incorrect — no error. Extra fields simply not extracted.
- D is incorrect — `_corrupt_record` is for completely invalid JSON, not extra fields.

**Production risk:** If source adds new fields, `from_json` with fixed schema silently loses data. Solutions:

1. Use broader schema (include possible fields)
2. Parse without schema → variant/map type
3. Use Auto Loader with schema evolution for ingestion (not mid-pipeline)
</details>

---

## Question 31

An engineer sets table properties:

```sql
ALTER TABLE silver.events SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.logRetentionDuration' = 'interval 90 days'
);
```

A user runs `VACUUM silver.events RETAIN 7 DAYS`. What retention is actually applied?

A. 7 days (VACUUM command overrides table property)  
B. 30 days (table property overrides VACUUM command)  
C. 7 days — but only if `delta.deletedFileRetentionDuration` check is disabled  
D. Error — cannot use RETAIN shorter than `deletedFileRetentionDuration`

<details><summary>Answer</summary>

**A**

- **A is correct** — The `RETAIN` clause in the VACUUM command **explicitly overrides** the table-level `deletedFileRetentionDuration` property. The table property serves as the DEFAULT when `RETAIN` is not specified. Explicit always beats default.
- B is incorrect — table property is the default, not a minimum.
- C is incorrect — there IS a safety check, but it's `delta.retentionDurationCheck.enabled` which prevents RETAIN < 7 days by default. 7 days passes the safety check.
- D is incorrect — no such restriction from `deletedFileRetentionDuration`. The safety check is a GLOBAL config (default minimum = 7 days regardless of table property).

**Clarification:**

- `deletedFileRetentionDuration` = default for VACUUM when no RETAIN specified
- `delta.retentionDurationCheck.enabled` = safety net preventing dangerously short retention (< 7 days)
- Explicit `RETAIN X` in command = overrides table default (but still subject to safety check)

</details>

---

## Question 32

A Spark job processes a 1TB dataset. The engineer sets:

```python
spark.conf.set("spark.sql.shuffle.partitions", "2000")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
```

After a GROUP BY, AQE observes that most of the 2000 post-shuffle partitions are tiny (1MB each) with only a few large ones (500MB). What does AQE do?

A. Nothing — respects the configured 2000 partitions  
B. Coalesces tiny partitions into fewer, larger partitions; leaves the large ones alone  
C. Splits all partitions to uniform size  
D. Reduces to exactly 200 partitions (default)

<details><summary>Answer</summary>

**B**

- A is incorrect — AQE overrides static configuration at runtime when beneficial.
- **B is correct** — AQE coalesce partitions: detects that most 2000 partitions are tiny → merges adjacent tiny partitions until they reach target size (~64-128MB). Large partitions (500MB) are left alone (they're already appropriately sized). Result: far fewer tasks for the next stage, each with reasonable data volume.
- C is incorrect — AQE doesn't SPLIT partitions in coalesce mode (that's skew join handling).
- D is incorrect — doesn't revert to static default. Dynamically determines optimal count.

**AQE coalescing in practice:**

- 2000 partitions configured → shuffle produces 1950 tiny + 50 large
- AQE merges tiny partitions: 1950 × 1MB → ~15 partitions × 130MB
- Final partition count: ~65 (15 coalesced + 50 original large)
- Next stage runs 65 tasks instead of 2000 → much less scheduler overhead

</details>

---

## Question 33

An engineer uses `NULLIF` and `COALESCE` together:

```sql
SELECT 
    customer_id,
    COALESCE(
        NULLIF(primary_email, ''),
        NULLIF(secondary_email, ''),
        'no-email@placeholder.com'
    ) as contact_email
FROM silver.customers;
```

For a row where: `primary_email = ''`, `secondary_email = NULL`. What is `contact_email`?

A. `''` (empty string)  
B. `NULL`  
C. `'no-email@placeholder.com'`  
D. Error — NULLIF and COALESCE cannot be nested

<details><summary>Answer</summary>

**C**

- A is incorrect — NULLIF converts '' to NULL.
- B is incorrect — COALESCE has a fallback value.
- **C is correct** — Step by step:
    1. `NULLIF(primary_email, '')` = `NULLIF('', '')` → values are equal → returns **NULL**
    2. `NULLIF(secondary_email, '')` = `NULLIF(NULL, '')` → first arg is NULL → returns **NULL** (NULLIF returns NULL if first arg IS NULL, regardless of second arg)
    3. `COALESCE(NULL, NULL, 'no-email@placeholder.com')` → first non-NULL = **`'no-email@placeholder.com'`**
- D is incorrect — perfectly valid SQL nesting.

**NULLIF(a, b) logic:**

- If a = b → returns NULL
- If a ≠ b → returns a
- If a IS NULL → returns NULL (regardless of b)

**Pattern:** `COALESCE(NULLIF(col, ''), ...)` = treat empty strings AS IF they were NULLs for fallback logic. </details>

---

## Question 34

An engineer configures Photon on their cluster. Which workload benefits MOST from Photon?

A. Machine learning model training with scikit-learn  
B. Spark SQL queries with heavy scans, filters, joins, and aggregations on Delta tables  
C. Python UDF-heavy transformations  
D. Streaming micro-batches with minimal data per batch

<details><summary>Answer</summary>

**B**

- A is incorrect — scikit-learn runs in Python process, not Spark SQL engine. Photon doesn't help.
- **B is correct** — Photon is a C++ vectorized execution engine that replaces Spark's JVM-based SQL execution for: scans, filters, joins, aggregations, sorts, window functions on columnar data (Parquet/Delta). Exactly this workload.
- C is incorrect — Python UDFs execute in Python interpreter. Photon optimizes the SPARK engine, not Python code.
- D is incorrect — minimal data per batch means Photon overhead (initialization) may outweigh benefits. Photon shines with LARGE data volumes.

**Photon accelerates:**

- Scan + filter (vectorized predicate evaluation)
- Hash joins, sort-merge joins
- Aggregations (SUM, COUNT, AVG, etc.)
- Delta-specific ops (data skipping, file pruning)

**Photon does NOT help:**

- Python/R code execution
- UDFs (unless SQL UDFs inlined by Catalyst)
- I/O-bound workloads (network/storage is bottleneck, not CPU)

</details>

---

## Question 35

An engineer accidentally runs:

```sql
UPDATE gold.sales SET amount = amount * 100;  -- Meant to multiply by 1.0 (no-op), typo!
```

They immediately realize the error. The table has 500 million rows. What is the FASTEST recovery?

A. Run `UPDATE gold.sales SET amount = amount / 100` (reverse the operation)  
B. `RESTORE TABLE gold.sales TO VERSION AS OF <previous_version>`  
C. Restore from backup (DEEP CLONE created yesterday)  
D. Drop and recreate from source silver table

<details><summary>Answer</summary>

**B**

- A is incorrect — works logically but must SCAN and UPDATE 500M rows again (slow). Also risky if concurrent writes happened between the bad UPDATE and the fix.
- **B is correct** — `RESTORE TABLE` is a METADATA operation that changes which files the table points to. Almost instant regardless of table size. Points back to pre-UPDATE files. No data movement or row scanning required.
- C is incorrect — restoring from yesterday's backup loses TODAY's valid changes (before the mistake).
- D is incorrect — expensive full recompute from source.

**RESTORE is O(1) — metadata only.** It creates a new version that references the old version's files. Fastest possible recovery for any Delta table modification mistake.

**Caveat:** RESTORE only works if old files haven't been VACUUMed. Since error was "immediately" realized → files definitely still exist. </details>

---

## Question 36

An engineer has a table with a GENERATED column:

```sql
CREATE TABLE gold.orders (
    order_id BIGINT,
    amount DOUBLE,
    tax_rate DOUBLE,
    total DOUBLE GENERATED ALWAYS AS (amount * (1 + tax_rate)),
    order_date DATE,
    year_month STRING GENERATED ALWAYS AS (date_format(order_date, 'yyyy-MM'))
);
```

Which operations are valid?

A. `INSERT INTO gold.orders (order_id, amount, tax_rate, order_date) VALUES (1, 100, 0.08, '2024-03-15')` ✓  
B. `INSERT INTO gold.orders VALUES (1, 100, 0.08, 108, '2024-03-15', '2024-03')` ✓  
C. `UPDATE gold.orders SET total = 200 WHERE order_id = 1` ✓  
D. All of the above

<details><summary>Answer</summary>

**A**

- **A is correct** — Only specify non-generated columns. `total` and `year_month` are auto-computed. Result: total = 100 * 1.08 = 108, year_month = '2024-03'. ✓
- B is incorrect — `GENERATED ALWAYS` columns CANNOT be explicitly provided in INSERT. Even if the value matches what would be computed, it's still rejected. (Would work with `GENERATED BY DEFAULT` in some databases, but not in Delta.)
- C is incorrect — Cannot UPDATE generated columns. They're always derived from source columns.
- D is incorrect — only A is valid.

**GENERATED ALWAYS rules:**

- Cannot INSERT explicit values for generated columns
- Cannot UPDATE generated columns directly
- Must exclude from INSERT column list (or use DEFAULT keyword)
- Auto-maintained on any INSERT/UPDATE affecting source columns

</details>

---

## Question 37

A data engineer's production job uses secrets:

```python
password = dbutils.secrets.get(scope="prod", key="db_password")
spark.read.jdbc(url, table, properties={"password": password})
```

What is TRUE about secret handling in Databricks?

A. Secret values are visible in notebook output and logs  
B. Secret values are REDACTED in notebook output (shows `[REDACTED]`) but stored in plain text in job logs  
C. Secret values are REDACTED in ALL outputs — notebook cells, Spark logs, driver logs, and job outputs  
D. Secrets are encrypted at rest but visible in plain text at runtime

<details><summary>Answer</summary>

**C**

- A is incorrect — secrets are protected from exposure.
- B is incorrect — redacted everywhere, not just notebook output.
- **C is correct** — Databricks REDACTS secret values in: notebook cell output, print statements, Spark driver/executor logs, job stdout/stderr. If you `print(password)`, output shows `[REDACTED]`. Even in stack traces, the value is hidden. This is a security feature.
- D is incorrect — redacted at runtime display too.

**Implications:**

- Cannot "accidentally" expose secrets in outputs
- Makes debugging tricky (can't verify exact secret value in logs)
- To test if secret is correct: use it (e.g., try to connect) rather than printing it
- Secrets ARE accessible as actual values in code (variable works normally), just display is redacted

</details>

---

## Question 38

An engineer writes a streaming MERGE (Type 1 upsert):

```python
def upsert_micro_batch(df, batch_id):
    df.createOrReplaceTempView("updates")
    spark.sql("""
        MERGE INTO gold.customers t
        USING updates s
        ON t.customer_id = s.customer_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

(spark.readStream.format("delta").table("silver.customer_changes")
    .writeStream
    .foreachBatch(upsert_micro_batch)
    .option("checkpointLocation", "/checkpoints/customer_upsert")
    .trigger(availableNow=True)
    .start())
```

Two micro-batches arrive:

- Batch 1: `{customer_id: 1, name: "Alice"}`
- Batch 2: `{customer_id: 1, name: "Alice Smith"}`

After both batches complete, gold.customers has:

A. Two rows for customer_id=1 (one per batch)  
B. One row: customer_id=1, name="Alice Smith" (latest update wins)  
C. One row: customer_id=1, name="Alice" (first insert wins, MATCHED UPDATE fails)  
D. Depends on batch order — non-deterministic

<details><summary>Answer</summary>

**B**

- A is incorrect — MERGE with MATCHED UPDATE = upsert pattern (not append).
- **B is correct** —
    - Batch 1: customer_id=1 NOT in target → NOT MATCHED → INSERT → row exists: {1, "Alice"}
    - Batch 2: customer_id=1 EXISTS in target → MATCHED → UPDATE SET * → row updated: {1, "Alice Smith"}
    - Final: one row, latest name.
- C is incorrect — MATCHED clause fires on batch 2 (row exists from batch 1) → UPDATE succeeds.
- D is incorrect — streaming batches are processed SEQUENTIALLY (batch 1 commits before batch 2 starts). Deterministic.

**This is the standard streaming upsert pattern.** `foreachBatch` + MERGE = exactly-once upsert semantics (when combined with checkpoint). </details>

---

## Question 39

An engineer creates a table with `TBLPROPERTIES`:

```sql
CREATE TABLE gold.metrics (
    metric_id BIGINT,
    value DOUBLE,
    recorded_at TIMESTAMP
)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.columnMapping.mode' = 'name',
    'delta.minReaderVersion' = '2',
    'delta.minWriterVersion' = '5'
);
```

What does `delta.columnMapping.mode = 'name'` enable?

A. Columns can be referenced by name in queries (standard SQL behavior — always works)  
B. Allows RENAMING and DROPPING columns without rewriting all data files  
C. Maps column names to different storage names for backward compatibility  
D. Enables case-insensitive column matching

<details><summary>Answer</summary>

**B**

- A is incorrect — that's standard SQL (always works regardless of this property).
- **B is correct** — Column mapping by name: Delta stores a mapping between logical column names and physical column IDs in files. This allows:
    - `ALTER TABLE DROP COLUMN` — without rewriting Parquet files (logical drop, physical column ignored)
    - `ALTER TABLE RENAME COLUMN` — just updates the mapping (zero I/O)
    - Without column mapping: DROP/RENAME require full table rewrite.
- C is incorrect — partially correct description but B captures the practical benefit.
- D is incorrect — not about case sensitivity.

**Why it matters:** Without column mapping (legacy mode='none'), Delta maps columns by POSITION in Parquet files. Dropping a column shifts positions → requires full rewrite. Name mapping uses column IDs → position-independent. </details>

---

## Question 40

An engineer analyzes a slowly degrading streaming job. Spark UI shows:

```
Streaming Statistics:
  Input Rate: 10,000 records/sec
  Processing Rate: 8,000 records/sec
  Batch Duration: increasing linearly (5s → 15s → 25s → ...)
  State Rows: growing from 1M → 5M → 10M → ...
```

What is the diagnosis?

A. Source is sending data too fast — need to throttle input  
B. Unbounded state growth — stateful operation (aggregation/dedup) without watermark to expire old state  
C. Target table needs OPTIMIZE  
D. Checkpoint corruption

<details><summary>Answer</summary>

**B**

- A is incorrect — input rate is constant (10K/sec). Processing rate is dropping = processing problem, not input problem.
- **B is correct** — Classic symptom: state rows growing linearly + batch duration growing linearly = stateful operation WITHOUT cleanup mechanism. Each batch: reads/writes larger state → takes longer. Eventually processing rate less than input rate → stream falls behind forever.
- C is incorrect — target table optimization wouldn't cause state growth.
- D is incorrect — corruption would cause failure, not gradual degradation.

**Root cause patterns:**

- `dropDuplicates` without watermark → state stores ALL seen keys forever
- Aggregation without watermark → keeps ALL groups forever
- Stream-stream join without watermark → buffers grow forever

**Fix:** Add watermark → enables state cleanup → bounded state → stable batch duration. </details>

---

## Question 41

An engineer writes:

```sql
SELECT 
    order_id,
    FIRST_VALUE(status) OVER (PARTITION BY order_id ORDER BY updated_at DESC) as latest_status,
    LAST_VALUE(status) OVER (PARTITION BY order_id ORDER BY updated_at DESC) as earliest_status
FROM silver.order_events;
```

For order_id=1 with events: (pending, 10:00), (shipped, 11:00), (delivered, 12:00). ORDER BY updated_at DESC means: delivered(12), shipped(11), pending(10).

What are `latest_status` and `earliest_status`?

A. latest_status = 'delivered', earliest_status = 'pending'  
B. latest_status = 'delivered', earliest_status = 'delivered'  
C. latest_status = 'pending', earliest_status = 'delivered'  
D. latest_status = 'delivered', earliest_status varies per row

<details><summary>Answer</summary>

**D**

- A is incorrect — this seems logical but ignores the DEFAULT WINDOW FRAME.
- B is incorrect — partially correct for some rows but not all.
- C is incorrect — reversed logic.
- **D is correct** — The trap: `LAST_VALUE` uses the DEFAULT window frame: `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. This means for each row, `LAST_VALUE` only sees up to the CURRENT ROW (not the entire partition!).

For the 3 rows (ordered by updated_at DESC):

| Row | FIRST_VALUE | LAST_VALUE (up to current) |
|---|---|---|
| delivered (current row 1) | delivered | delivered |
| shipped (current row 2) | delivered | shipped |
| pending (current row 3) | delivered | pending |

`FIRST_VALUE` is always 'delivered' (first in window = first ever). `LAST_VALUE` VARIES per row (last seen SO FAR).

**Fix for true "earliest":** `LAST_VALUE(status) OVER (PARTITION BY order_id ORDER BY updated_at DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)` </details>

---

## Question 42

An engineer manages a Delta table that receives 100 MERGE operations daily (each updating ~10K rows). After 1 month:

```sql
DESCRIBE HISTORY gold.accounts;
-- Shows 3000+ versions
-- Transaction log: 3000 JSON files + checkpoints every 10 versions
```

Which is TRUE about the transaction log impact?

A. 3000 versions cause read performance degradation — need to VACUUM the log  
B. Transaction log is auto-managed — checkpoint files enable fast reads regardless of version count  
C. Must manually compact the transaction log every 100 versions  
D. 3000 versions means time travel can access all 3000 versions forever

<details><summary>Answer</summary>

**B**

- A is incorrect — VACUUM removes DATA files, not log files. Log management is separate.
- **B is correct** — Delta automatically creates checkpoint files (Parquet) every 10 commits. When reading table state, Spark reads the LATEST checkpoint + only the JSON files after it (max 10). Never reads all 3000 JSON files. Read performance is O(1), not O(versions).
- C is incorrect — checkpointing is automatic. No manual compaction needed.
- D is incorrect — time travel availability depends on DATA FILE retention (VACUUM), not log retention. `delta.logRetentionDuration` controls how long LOG entries are kept (default 30 days), but you can still access recent versions.

**Log lifecycle:**

- Every commit → new JSON file in `_delta_log/`
- Every 10th commit → checkpoint Parquet file created
- After `logRetentionDuration` → old JSON files cleaned up
- Checkpoints keep table readable even after old JSONs are removed

</details>

---

## Question 43

An engineer writes a complex query with CTE:

```sql
WITH ranked_orders AS (
    SELECT *, 
           DENSE_RANK() OVER (PARTITION BY customer_id ORDER BY amount DESC) as rank
    FROM gold.orders
),
top_orders AS (
    SELECT * FROM ranked_orders WHERE rank <= 3
)
SELECT customer_id, SUM(amount) as top3_total
FROM top_orders
GROUP BY customer_id
HAVING SUM(amount) > 10000;
```

What is the difference between `DENSE_RANK()` and `ROW_NUMBER()` in this context if a customer has two orders with IDENTICAL amounts (tied at rank 2)?

A. Both give the same result — ties don't affect top-3 selection  
B. DENSE_RANK: both tied orders get rank=2, potentially returning 4+ orders per customer. ROW_NUMBER: arbitrary tiebreak, always exactly 3 orders per customer.  
C. DENSE_RANK returns NULL for ties  
D. ROW_NUMBER skips rank 3 after a tie at rank 2

<details><summary>Answer</summary>

**B**

- A is incorrect — ties create different behavior.
- **B is correct** — Example: amounts = [500, 300, 300, 100]
    - DENSE_RANK: 1, 2, 2, 3 → rank ≤ 3 includes ALL FOUR rows (both 300s at rank 2 + 100 at rank 3)
    - ROW_NUMBER: 1, 2, 3, 4 → rank ≤ 3 includes exactly 3 rows (arbitrary which 300 gets rank 2 vs 3)
    - Also RANK(): 1, 2, 2, 4 → rank ≤ 3 includes 3 rows (rank 4 is skipped after tie)
- C is incorrect — DENSE_RANK never returns NULL.
- D is incorrect — that's RANK() behavior, not ROW_NUMBER().

**Summary:**

| Function | Tied at 2 | Next rank | Rows with rank ≤ 3 |
|---|---|---|---|
| ROW_NUMBER | 2, 3 (arbitrary) | 4 | Exactly 3 |
| RANK | 2, 2 | 4 (skip 3) | 3 rows (rank 4 excluded) |
| DENSE_RANK | 2, 2 | 3 (no skip) | 4+ rows possible |

</details>

---

## Question 44

An engineer has a medallion architecture:

- Bronze: raw ingestion (append-only, schema-on-read)
- Silver: cleaned, deduplicated, typed
- Gold: business aggregations

A critical bug is discovered in the Silver transformation logic (incorrect JOIN condition caused 5% of rows to be duplicated for the past 2 weeks). All Gold tables depend on Silver.

What is the recommended recovery approach?

A. Fix Silver logic, rerun only Silver → Gold auto-updates  
B. Fix Silver logic, full REFRESH of affected Silver tables, then full refresh of all downstream Gold tables  
C. RESTORE all tables to 2 weeks ago, fix logic, replay from Bronze  
D. Fix only Gold tables (filter out duplicates at Gold level)

<details><summary>Answer</summary>

**B**

- A is incorrect — if Silver is materialized (not a view), Gold won't "auto-update" unless it's a Materialized View in SDP. For regular tables, must explicitly refresh Gold.
- **B is correct** — Correct recovery:
    1. Fix the JOIN logic in Silver transformation
    2. Full refresh Silver (recompute from Bronze with correct logic → replaces corrupted Silver data)
    3. Full refresh Gold (recompute from corrected Silver)
    
    Bronze is untouched (it's the source of truth, append-only, never modified).
- C is incorrect — RESTORE to 2 weeks ago loses 2 weeks of VALID new data that arrived since then. Overkill.
- D is incorrect — fixing at Gold level = band-aid. Duplicates still exist in Silver → affects any future Gold table or any other consumer of Silver.

**Medallion principle:** Bronze = immutable source of truth. If Silver/Gold are wrong, recompute from Bronze. Never fix downstream without fixing the source of corruption. </details>

---

## Question 45

An engineer needs to create an UNPIVOT operation:

```sql
-- Source: gold.quarterly_revenue
-- Columns: region, q1_revenue, q2_revenue, q3_revenue, q4_revenue

-- Desired output: region, quarter, revenue (one row per quarter per region)
```

Which SQL achieves this?

A. `SELECT region, quarter, revenue FROM gold.quarterly_revenue UNPIVOT (revenue FOR quarter IN (q1_revenue, q2_revenue, q3_revenue, q4_revenue))`  
B. `SELECT region, quarter, revenue FROM gold.quarterly_revenue PIVOT (revenue FOR quarter IN ('Q1', 'Q2', 'Q3', 'Q4'))`  
C. `SELECT region, explode(array(q1_revenue, q2_revenue, q3_revenue, q4_revenue)) as revenue FROM gold.quarterly_revenue`  
D. `SELECT region, stack(4, 'Q1', q1_revenue, 'Q2', q2_revenue, 'Q3', q3_revenue, 'Q4', q4_revenue) as (quarter, revenue) FROM gold.quarterly_revenue`

<details><summary>Answer</summary>

**A**

- **A is correct** — Standard SQL UNPIVOT syntax. Converts columns to rows. `IN` clause lists which columns to unpivot. Result: each column becomes a row with `quarter` = column name, `revenue` = column value.
- B is incorrect — PIVOT converts rows to columns (opposite direction).
- C is incorrect — `explode(array(...))` creates rows but LOSES which quarter each value belongs to. Only gets revenue values without labels.
- D is incorrect — `stack()` works (Hive-style) and produces correct results, BUT it's legacy syntax. UNPIVOT (option A) is the standard, cleaner approach supported in Databricks SQL.

**PIVOT vs UNPIVOT:**

- PIVOT: rows → columns (aggregate multiple rows into one wide row)
- UNPIVOT: columns → rows (one wide row into multiple tall rows)

Both A and D produce correct results, but A is the STANDARD approach for Databricks exam purposes. </details>

---

## 📊 ANSWER KEY — Full 45 Questions (Exam 4)

| Question | Answer | Topic (NEW — not in Exams 1&2) |
|---|---|---|
| 1 | C | SCD Type 2 MERGE logic bug |
| 2 | B | Watermarking — late data dropped |
| 3 | B | dropDuplicatesWithinWatermark vs dropDuplicates |
| 4 | C | SDP FAIL UPDATE = atomic batch failure |
| 5 | B | foreachBatch non-atomic multi-write |
| 6 | B | Python UDF vs Pandas UDF performance |
| 7 | C | Higher-order functions (aggregate/fold) |
| 8 | B | LAG with NULL + arithmetic propagation |
| 9 | B | Temp view vs Global temp view scope |
| 10 | B | RESTORE creates new version (non-destructive) |
| 11 | B | DEEP CLONE vs SHALLOW CLONE + VACUUM |
| 12 | B | Widgets + Job parameters override |
| 13 | B | delta.autoOptimize (optimizeWrite + autoCompact) |
| 14 | B | PIVOT — only IN-listed values become columns |
| 15 | B | SQL UDF inlined by Catalyst vs Python UDF |
| 16 | D | regexp_extract returns "" on no match |
| 17 | D | Auto Loader notification vs directory listing mode |
| 18 | B | One format per Auto Loader stream |
| 19 | C | .cache() = MEMORY_ONLY (no disk spill) |
| 20 | B | Schema-level vs table-level GRANT (future tables) |
| 21 | B | Exactly-once breaks: delete target without checkpoint |
| 22 | C | Cluster pools — pre-warmed instances |
| 23 | B | APPLY CHANGES INTO — SEQUENCE BY handles out-of-order |
| 24 | C | Trick question — SQL is correct |
| 25 | C | Serverless SQL Warehouse use case |
| 26 | B | MERGE multiple MATCHED — top-to-bottom evaluation |
| 27 | B | dbutils.notebook.run vs Job DAG tasks |
| 28 | B | Job alerts — duration threshold independent of status |
| 29 | C | Autoscaling — graceful decommission |
| 30 | B | from_json fixed schema — extra fields silently dropped |
| 31 | A | VACUUM RETAIN overrides table property |
| 32 | B | AQE coalesce partitions |
| 33 | C | NULLIF + COALESCE chaining |
| 34 | B | Photon — SQL scan/join/agg acceleration |
| 35 | B | RESTORE = O(1) metadata operation |
| 36 | A | GENERATED ALWAYS — cannot INSERT explicit values |
| 37 | C | Secrets REDACTED in all outputs |
| 38 | B | Streaming MERGE upsert pattern |
| 39 | B | Column mapping mode = rename/drop without rewrite |
| 40 | B | Unbounded state growth diagnosis |
| 41 | D | LAST_VALUE default frame trap |
| 42 | B | Transaction log auto-checkpoint every 10 commits |
| 43 | B | DENSE_RANK vs ROW_NUMBER vs RANK ties |
| 44 | B | Medallion recovery — recompute from Bronze |
| 45 | A | UNPIVOT syntax |

---

## 🎯 SUMMARY OF EXAMS

| Exam | Main Focus | Difficulty | Target score to pass |
|---|---|---|---|
| 1 | Core concepts, basic gotchas | Medium-Hard | 70% |
| 2 | Edge cases, multi-step reasoning | Hard | 60-65% |
| 3 | Advanced topics not covered, traps | Hard | 60-65% |
| 4 | Edge cases, trick questions | Hard | 60-65% |

