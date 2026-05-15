## SECTION 3 — DATA TRANSFORMATION AND MODELING (New Format May 2026)

**7 Subsections:**

- **3A**: Data cleaning (nulls, types, bronze → silver)
- **3B**: Combining DataFrames (joins, union)
- **3C**: Column/row manipulation (add, drop, split, rename, filter, explode)
- **3D**: Deduplication & aggregation (count, approx_count_distinct, mean, summary)
- **3E**: Spark tuning parameters
- **3F**: Gold layer objects (materialized views, views, streaming tables, tables)
- **3G**: Data quality checks & validation

---

## SUBSECTION 3A — Data Cleaning (Bronze → Silver)

---

### 3A.1 — Cleaning nulls: multiple approaches

> **Bronze table `bronze.customers` has nulls in `email`, `phone`, and `age` columns. Silver table requirements:**
> 
> - Drop rows where `email` is NULL (email is mandatory)
> - Replace NULL `phone` with "UNKNOWN"
> - Replace NULL `age` with column average
> 
> **Which PySpark code is correct?**
> 
> - A.
> 
> ```python
> from pyspark.sql.functions import col, when, avg, lit
> 
> avg_age = df.select(avg("age")).first()[0]
> 
> silver_df = (bronze_df
>     .filter(col("email").isNotNull())                     # drop null emails
>     .withColumn("phone", when(col("phone").isNull(), "UNKNOWN").otherwise(col("phone")))
>     .withColumn("age", when(col("age").isNull(), lit(avg_age)).otherwise(col("age")))
> )
> ```
> 
> - B.
> 
> ```python
> silver_df = bronze_df.dropna()  # drops all rows with any null
> ```
> 
> - C.
> 
> ```python
> silver_df = bronze_df.fillna({"email": "UNKNOWN", "phone": "UNKNOWN", "age": 0})
> ```
> 
> - D.
> 
> ```python
> silver_df = bronze_df.filter("email IS NOT NULL AND phone IS NOT NULL AND age IS NOT NULL")
> ```

**Answer: A**

Explanation:

- B is false — drops ALL rows with ANY null (too aggressive, loses data)
- C is false — fills email with "UNKNOWN" instead of dropping (violates requirement)
- D is false — drops rows where phone/age are null (requirement says fill, not drop)
- A = precise: filter email nulls, fill phone, fill age with avg

---

### 3A.2 — Null handling functions comparison

> **Match each function to its behavior:**

|Function|Behavior|Example|
|---|---|---|
|`df.dropna()`|Drop rows with ANY null in ANY column|Aggressive cleanup|
|`df.dropna(subset=["email"])`|Drop rows where `email` is null|Targeted null removal|
|`df.dropna(how="all")`|Drop rows where ALL columns are null|Only fully empty rows|
|`df.fillna({"col": value})`|Replace nulls with specified value|`fillna({"age": 0})`|
|`df.na.replace(["old"], ["new"], "col")`|Replace specific values|Replace "N/A" with null|
|`coalesce(col1, col2, default)`|First non-null value|Fallback chain|

> **Exam question:** **Which removes rows ONLY when ALL columns are null?**
> 
> - A. `df.dropna()`
> - B. `df.dropna(how="all")`
> - C. `df.dropna(how="any")`
> - D. `df.filter("* IS NOT NULL")`

**Answer: B**

---

### 3A.3 — Standardizing data types (casting)

> **Bronze table has all STRING columns (raw ingest). Silver needs proper types.**
> 
> ```python
> from pyspark.sql.functions import col, to_date, to_timestamp
> 
> silver_df = (bronze_df
>     .withColumn("order_id", col("order_id").cast("int"))
>     .withColumn("amount", col("amount").cast("double"))
>     .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
>     .withColumn("created_at", to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss"))
>     .withColumn("is_active", col("is_active").cast("boolean"))
> )
> ```
> 
> **If `amount` column contains value "abc" (non-numeric), what happens on cast to DOUBLE?**
> 
> - A. Error — pipeline fails
> - B. Value becomes NULL (cast returns null for invalid conversions)
> - C. Value stays as string "abc"
> - D. Value becomes 0.0

**Answer: B**

Explanation: Spark `cast()` returns **NULL** for values that cannot be converted. No error thrown. This is why Silver layer should also check for unexpected nulls AFTER casting.

---

### 3A.4 — SQL equivalent of data cleaning

> **Same cleaning in SQL:**
> 
> ```sql
> CREATE OR REPLACE TABLE silver.customers AS
> SELECT
>     CAST(customer_id AS INT) AS customer_id,
>     TRIM(LOWER(email)) AS email,                    -- standardize
>     COALESCE(phone, 'UNKNOWN') AS phone,            -- fill nulls
>     CAST(order_date AS DATE) AS order_date,
>     CASE 
>         WHEN age < 0 OR age > 150 THEN NULL         -- invalid → null
>         ELSE age 
>     END AS age
> FROM bronze.customers
> WHERE email IS NOT NULL                             -- remove null emails
>     AND LENGTH(TRIM(email)) > 0;                    -- remove empty strings
> ```
> 
> **Which operation does `TRIM(LOWER(email))` perform?**
> 
> - A. Removes whitespace and converts to lowercase (standardization)
> - B. Removes null values
> - C. Encrypts the email for security
> - D. Validates email format

**Answer: A**

String standardization = common Silver layer pattern: `" John@EMAIL.com "` → `"john@email.com"`

---

### 3A.5 — Writing cleaned data to Silver table

> **After cleaning, which write mode is correct for a Silver table that should be fully refreshed daily?**
> 
> - A. `silver_df.write.format("delta").mode("append").saveAsTable("silver.customers")`
> - B. `silver_df.write.format("delta").mode("overwrite").saveAsTable("silver.customers")`
> - C. `silver_df.write.format("delta").mode("error").saveAsTable("silver.customers")`
> - D. `silver_df.write.format("delta").mode("ignore").saveAsTable("silver.customers")`

**Answer: B**

|Mode|Behavior|
|---|---|
|`overwrite`|Replace entire table content with new data|
|`append`|Add rows (keeps existing data → possible duplicates)|
|`error`/`errorifexists`|Fail if table already exists|
|`ignore`|Do nothing if table exists|

"Fully refreshed daily" = `overwrite` (replace all data each run).

---

## SUBSECTION 3B — Combining DataFrames

---

### 3B.1 — Join types comparison

> **Table `orders` (1M rows) and `customers` (50K rows). Some orders have `customer_id` not in customers table (orphans).**

|Join Type|Result|Rows Returned|
|---|---|---|
|`INNER JOIN`|Only matching rows from both sides|Orders WITH matching customer|
|`LEFT JOIN`|All from left + matching from right (NULL if no match)|ALL orders (customer=NULL for orphans)|
|`RIGHT JOIN`|All from right + matching from left|ALL customers (even without orders)|
|`FULL OUTER JOIN`|All from both sides|Everything (NULLs where no match)|
|`CROSS JOIN`|Cartesian product (every combination)|1M × 50K = 50B rows (dangerous!)|
|`LEFT ANTI JOIN`|Left rows with NO match on right|Orphan orders only|
|`LEFT SEMI JOIN`|Left rows WITH match on right (no right columns)|Orders that have a customer|

---

### 3B.2 — PySpark join syntax

> **Which code correctly performs a LEFT JOIN on multiple keys?**
> 
> - A.
> 
> ```python
> result = orders_df.join(
>     customers_df,
>     (orders_df.customer_id == customers_df.customer_id) & 
>     (orders_df.region == customers_df.region),
>     "left"
> )
> ```
> 
> - B.
> 
> ```python
> result = orders_df.join(customers_df, "customer_id", "region", "left")
> ```
> 
> - C.
> 
> ```python
> result = orders_df.join(customers_df, ["customer_id", "region"], "left")
> ```
> 
> - D. Both A and C are correct

**Answer: D**

Explanation:

- A = explicit condition syntax (allows `!=`, `>`, complex conditions)
- C = shorthand for equality join on multiple columns (cleaner, deduplicates join columns)
- B = wrong syntax (positional args don't work this way)
- Difference: A keeps duplicate columns (customer_id from both sides); C automatically deduplicates join columns.

---

### 3B.3 — Broadcast join

> **Table `orders` = 500GB. Table `country_codes` = 2KB. Spark defaults to SortMergeJoin (shuffles both tables). How to force efficient BroadcastHashJoin?**
> 
> - A.
> 
> ```python
> from pyspark.sql.functions import broadcast
> result = orders_df.join(broadcast(country_codes_df), "country_code")
> ```
> 
> - B.
> 
> ```sql
> SELECT /*+ BROADCAST(c) */ o.*, c.country_name
> FROM orders o JOIN country_codes c ON o.country_code = c.country_code
> ```
> 
> - C. Increase `spark.sql.autoBroadcastJoinThreshold` to cover 2KB table
> - D. All of the above work

**Answer: D**

Explanation:

- A = PySpark explicit hint
- B = SQL hint syntax
- C = change threshold (default 10MB, 2KB is already under it — so if auto-broadcast not working, likely stale statistics)
- BroadcastHashJoin: small table sent to ALL workers → no shuffle on large table → massive speedup

---

### 3B.4 — Cross join trap

> **Data engineer accidentally writes:**
> 
> ```python
> result = orders_df.join(customers_df)  # no condition specified!
> ```
> 
> **What happens?**
> 
> - A. Error — join condition is required
> - B. Spark performs INNER JOIN on all common column names
> - C. Spark performs CROSS JOIN (Cartesian product) — potentially billions of rows
> - D. Spark performs UNION of both DataFrames

**Answer: C**

Explanation: Join without condition = **CROSS JOIN** (Cartesian product):

- 1M orders × 50K customers = 50 BILLION rows
- Usually causes OOM or runs for hours
- Spark 3.x requires explicit `crossJoin()` or config flag, but older versions allow this silently
- Always specify join condition!

---

### 3B.5 — UNION vs UNION ALL

> **Two monthly DataFrames have identical schemas. Some rows appear in both (overlap).**
> 
> ```python
> # UNION ALL: keep all rows (including duplicates)
> combined = jan_df.unionAll(feb_df)  # or .union() in PySpark (same as unionAll!)
> 
> # UNION (deduplicated): SQL only
> # SELECT * FROM jan UNION SELECT * FROM feb
> ```
> 
> **TRAP: In PySpark, `.union()` behaves like UNION ALL (no dedup!)**

|Operation|PySpark|SQL|Deduplicates?|
|---|---|---|---|
|Keep all rows|`df1.union(df2)` or `df1.unionAll(df2)`|`UNION ALL`|**NO**|
|Remove duplicates|`df1.union(df2).distinct()`|`UNION`|**YES**|

> **Exam question:** **`df1.union(df2)` in PySpark — are duplicates removed?**
> 
> - A. Yes — union always deduplicates
> - B. No — PySpark union is equivalent to SQL UNION ALL
> - C. Only if both DataFrames have the same schema
> - D. Only if `.distinct()` is called after

**Answer: B** (D is also correct for how to achieve dedup)

---

### 3B.6 — unionByName for different column orders

> **Two DataFrames have same columns but in DIFFERENT order:**
> 
> ```python
> df1: [id, name, email]
> df2: [email, id, name]
> ```
> 
> **Which combines them correctly?**
> 
> - A. `df1.union(df2)` — matches by POSITION (WRONG: id paired with email!)
> - B. `df1.unionByName(df2)` — matches by COLUMN NAME (CORRECT)
> - C. `df1.unionByName(df2, allowMissingColumns=True)` — handles extra columns too
> - D. Both B and C are correct approaches

**Answer: D**

Explanation:

- `.union()` = positional matching (DANGEROUS with different column orders)
- `.unionByName()` = name-based matching (safe, handles reordering)
- `allowMissingColumns=True` = if one DF has extra columns, fill with NULL

---

## SUBSECTION 3C — Column/Row Manipulation

---

### 3C.1 — Adding columns

> **Multiple ways to add columns in PySpark:**
> 
> ```python
> from pyspark.sql.functions import col, lit, current_timestamp, concat, when
> 
> df = (df
>     # Add literal value
>     .withColumn("source", lit("bronze_orders"))
>     # Add computed column
>     .withColumn("total", col("quantity") * col("unit_price"))
>     # Add timestamp
>     .withColumn("processed_at", current_timestamp())
>     # Add conditional column
>     .withColumn("tier", when(col("amount") > 1000, "premium").otherwise("standard"))
>     # Add concatenated column
>     .withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name")))
> )
> ```
> 
> **Which adds a column with value "ACTIVE" for all rows?**
> 
> - A. `df.withColumn("status", "ACTIVE")`
> - B. `df.withColumn("status", lit("ACTIVE"))`
> - C. `df.addColumn("status", "ACTIVE")`
> - D. `df.withColumn("status", col("ACTIVE"))`

**Answer: B**

- A is false — string not accepted directly (needs Column expression)
- B ✓ — `lit()` creates a literal Column expression
- C is false — `addColumn` doesn't exist
- D is false — `col("ACTIVE")` looks for a column named "ACTIVE"

---

### 3C.2 — Dropping columns

> **Remove sensitive columns before writing to Gold layer:**
> 
> ```python
> # Drop single column
> df = df.drop("ssn")
> 
> # Drop multiple columns
> df = df.drop("ssn", "credit_card", "password")
> 
> # Select only needed columns (inverse approach)
> df = df.select("id", "name", "email", "order_total")
> ```
> 
> **Which removes column "temp_col" from DataFrame?**
> 
> - A. `df.drop("temp_col")`
> - B. `df.remove("temp_col")`
> - C. `del df["temp_col"]`
> - D. `df.dropColumn("temp_col")`

**Answer: A** — `.drop()` is the only valid method.

---

### 3C.3 — Splitting columns

> **Column `full_address` contains: "123 Main St, New York, NY 10001". Split into parts:**
> 
> ```python
> from pyspark.sql.functions import split, col
> 
> df = (df
>     .withColumn("parts", split(col("full_address"), ", "))
>     .withColumn("street", col("parts")[0])
>     .withColumn("city", col("parts")[1])
>     .withColumn("state_zip", col("parts")[2])
>     .drop("parts")
> )
> ```
> 
> **What does `split(col("full_address"), ", ")[1]` return?**
> 
> - A. "123 Main St"
> - B. "New York"
> - C. "NY 10001"
> - D. Error — arrays are 1-indexed

**Answer: B**

Spark arrays are **0-indexed**: [0]="123 Main St", [1]="New York", [2]="NY 10001"

---

### 3C.4 — Renaming columns

> **Multiple rename approaches:**
> 
> ```python
> # Single rename
> df = df.withColumnRenamed("old_name", "new_name")
> 
> # Multiple renames with select + alias
> df = df.select(
>     col("cust_id").alias("customer_id"),
>     col("amt").alias("amount"),
>     col("dt").alias("order_date")
> )
> 
> # Rename with toDF (all columns at once)
> df = df.toDF("customer_id", "amount", "order_date", "status")
> ```
> 
> **Which renames column "amt" to "amount"?**
> 
> - A. `df.rename("amt", "amount")`
> - B. `df.withColumnRenamed("amt", "amount")`
> - C. `df.columns["amt"] = "amount"`
> - D. `df.withColumn("amount", "amt")`

**Answer: B**

---

### 3C.5 — Filtering rows

> **Multiple filter approaches:**
> 
> ```python
> # Method 1: filter() with Column expression
> df = df.filter(col("age") > 18)
> 
> # Method 2: filter() with SQL string
> df = df.filter("age > 18 AND status = 'active'")
> 
> # Method 3: where() — alias for filter()
> df = df.where(col("age") > 18)
> 
> # Method 4: Complex conditions
> df = df.filter(
>     (col("age") > 18) & 
>     (col("status") == "active") & 
>     (col("country").isin("US", "UK", "CA"))
> )
> 
> # Method 5: NOT condition
> df = df.filter(~col("status").isin("cancelled", "refunded"))
> ```
> 
> **TRAP: Python operators in PySpark conditions:**

|Python|PySpark Column|Meaning|
|---|---|---|
|`and`|`&`|AND (must wrap each condition in parentheses!)|
|`or`|`\|`|OR|
|`not`|`~`|NOT|
|`==`|`==`|Equals|
|`!=`|`!=`|Not equals|

> **Which is CORRECT syntax for multiple filter conditions?**
> 
> - A. `df.filter(col("age") > 18 and col("status") == "active")`
> - B. `df.filter((col("age") > 18) & (col("status") == "active"))`
> - C. `df.filter(col("age") > 18 && col("status") == "active")`
> - D. `df.filter(col("age") > 18, col("status") == "active")`

**Answer: B**

- A is false — Python `and` doesn't work with Column objects (ambiguous truth value error)
- C is false — `&&` doesn't exist in Python
- D is false — filter doesn't accept multiple positional args

---

### 3C.6 — Explode arrays

> **Column `tags` is `ARRAY<STRING>`: `["python", "spark", "delta"]`. Need one row per tag.**
> 
> ```python
> from pyspark.sql.functions import explode, explode_outer, posexplode
> 
> # explode: one row per array element (DROPS rows with null/empty arrays)
> df.select("id", explode("tags").alias("tag"))
> 
> # explode_outer: keeps rows with null/empty arrays (tag = NULL)
> df.select("id", explode_outer("tags").alias("tag"))
> 
> # posexplode: includes array index position
> df.select("id", posexplode("tags").alias("pos", "tag"))
> ```

|Function|NULL/empty array behavior|Extra columns|
|---|---|---|
|`explode()`|Row DROPPED|None|
|`explode_outer()`|Row KEPT (value = NULL)|None|
|`posexplode()`|Row DROPPED|Position index (0,1,2...)|

> **Table has 100 rows. 20 rows have NULL `tags` array. After `explode("tags")`, how many rows at MINIMUM?**
> 
> - A. 100 (same)
> - B. 80 (20 null rows dropped)
> - C. Less than 80 (some rows may have empty arrays too)
> - D. More than 100 (arrays with multiple elements create extra rows)

**Answer: C or D depending on data** — but the KEY point: `explode` **DROPS** rows with null/empty arrays.

---

## SUBSECTION 3D — Deduplication & Aggregation

---

### 3D.1 — Deduplication approaches

> **Table has duplicate `order_id` rows (same order processed twice). Keep only the most recent version.**
> 
> ```python
> from pyspark.sql.functions import row_number, col
> from pyspark.sql.window import Window
> 
> # Method 1: Window function (most flexible)
> window = Window.partitionBy("order_id").orderBy(col("updated_at").desc())
> deduped = (df
>     .withColumn("rn", row_number().over(window))
>     .filter(col("rn") == 1)
>     .drop("rn"))
> 
> # Method 2: dropDuplicates (keeps FIRST occurrence, non-deterministic order!)
> deduped = df.dropDuplicates(["order_id"])
> 
> # Method 3: SQL
> # SELECT * FROM (
> #   SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) as rn
> #   FROM orders
> # ) WHERE rn = 1
> ```
> 
> **Which method guarantees keeping the LATEST record per order_id?**
> 
> - A. `df.dropDuplicates(["order_id"])`
> - B. `df.distinct()`
> - C. Window function with `ROW_NUMBER() ORDER BY updated_at DESC`
> - D. `df.groupBy("order_id").first()`

**Answer: C**

- A is false — `dropDuplicates` doesn't guarantee which duplicate is kept (non-deterministic)
- B is false — `distinct()` removes exact duplicate rows only (all columns must match)
- D is false — `.first()` is non-deterministic
- C = deterministic: always keeps row with latest `updated_at`

---

### 3D.2 — Aggregation functions

> **Compare key aggregation functions:**
> 
> ```python
> from pyspark.sql.functions import count, countDistinct, approx_count_distinct, avg, sum, min, max
> 
> df.groupBy("department").agg(
>     count("*").alias("total_rows"),                    # count ALL rows
>     count("salary").alias("non_null_salaries"),        # count non-null only
>     countDistinct("employee_id").alias("unique_employees"),
>     approx_count_distinct("employee_id").alias("approx_unique"),  # faster, ~2% error
>     avg("salary").alias("avg_salary"),
>     sum("salary").alias("total_salary"),
>     min("hire_date").alias("earliest_hire"),
>     max("salary").alias("highest_salary")
> )
> ```

|Function|Counts NULLs?|Exact?|Speed|
|---|---|---|---|
|`count("*")`|**YES** (counts all rows)|Exact|Fast|
|`count("column")`|**NO** (skips nulls)|Exact|Fast|
|`countDistinct("col")`|No|**Exact**|Slow (shuffle)|
|`approx_count_distinct("col")`|No|**Approximate** (~2% error)|**Fast**|

---

### 3D.3 — count(*) vs count(col) vs countDistinct vs approx_count_distinct

> **Table `events` has 1M rows. Column `user_id` has 50K NULLs and 200K unique non-null values.**
> 
> **What does each return?**

|Expression|Result|
|---|---|
|`count("*")`|1,000,000 (all rows)|
|`count("user_id")`|950,000 (skips 50K nulls)|
|`countDistinct("user_id")`|200,000 (exact unique non-nulls)|
|`approx_count_distinct("user_id")`|~196,000-204,000 (approximate, ±2%)|

> **Exam question:** **Which is fastest for estimating unique users in a 10TB table?**
> 
> - A. `countDistinct("user_id")`
> - B. `approx_count_distinct("user_id")`
> - C. `count("user_id")`
> - D. `SELECT DISTINCT user_id` then count result

**Answer: B**

`approx_count_distinct` uses HyperLogLog algorithm — O(1) memory, single pass, ~2% error. Perfect for large-scale cardinality estimation.

---

### 3D.4 — summary() and describe()

> **Quick statistical overview:**
> 
> ```python
> # describe: count, mean, stddev, min, max
> df.describe("salary", "age").show()
> 
> # summary: same + percentiles
> df.summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max").show()
> ```
> 
> **Which function provides percentile information?**
> 
> - A. `df.describe()`
> - B. `df.summary()`
> - C. `df.stats()`
> - D. `df.profile()`

**Answer: B** — `summary()` includes percentiles (25%, 50%, 75%). `describe()` only has count, mean, stddev, min, max.

---

## SUBSECTION 3E — Spark Tuning Parameters

---

### 3E.1 — spark.sql.shuffle.partitions

> **Default = 200. Controls number of partitions after shuffle operations (joins, groupBy, etc.)**
> 
> **Scenario: Table has 10GB of data. After `groupBy`, each partition has ~50MB (200 partitions × 50MB = 10GB). Tasks complete in 2 seconds each. Is this optimal?**
> 
> - A. Yes — 50MB per partition is reasonable
> - B. No — should increase to 2000 partitions for smaller tasks
> - C. No — should decrease to 20 partitions for fewer tasks
> - D. Depends on cluster size and available memory per core

**Answer: A (generally), D (technically most correct)**

Guidelines:

```python
# Rule of thumb: target 100MB-200MB per partition after shuffle
spark.conf.set("spark.sql.shuffle.partitions", "200")  # default

# Too few partitions (e.g., 10 for 10GB = 1GB each):
#   → Tasks take too long
#   → Possible spill to disk (not enough memory per task)

# Too many partitions (e.g., 10000 for 10GB = 1MB each):
#   → Too many small tasks
#   → Scheduling overhead dominates
#   → Small file problem on writes

# Adaptive (AQE) handles this automatically:
spark.conf.set("spark.sql.adaptive.enabled", "true")  # default ON
# AQE coalesces small partitions and splits large ones at runtime
```

---

### 3E.2 — spark.default.parallelism

> **Controls parallelism for RDD operations and default partitions when no shuffle is involved.**
> 
> ```python
> spark.conf.set("spark.default.parallelism", "200")
> # Typically = 2× total cores in cluster
> # Example: 10 workers × 8 cores = 80 cores → parallelism = 160
> ```
> 
> **Exam question:** **Cluster has 5 workers with 4 cores each. What is the recommended `spark.default.parallelism`?**
> 
> - A. 5
> - B. 20
> - C. 40 (2 × total cores)
> - D. 200

**Answer: C**

Rule: `spark.default.parallelism` = 2× total executor cores = 2 × (5 workers × 4 cores) = 40.

---

### 3E.3 — spark.executor/driver.memory

> **Job fails with: "java.lang.OutOfMemoryError: Java heap space" on EXECUTOR.**
> 
> **Which parameter to increase?**
> 
> - A. `spark.driver.memory`
> - B. `spark.executor.memory`
> - C. `spark.sql.shuffle.partitions`
> - D. Both B and C can help

**Answer: D**

Explanation:

- B = direct fix: give executors more memory per task
- C = indirect fix: more partitions → smaller data per task → less memory needed
- A is false — driver OOM is different (caused by `.collect()`, large broadcast, etc.)

|Error Location|Parameter to Fix|Alternative Fix|
|---|---|---|
|Executor OOM|`spark.executor.memory`|Increase shuffle partitions|
|Driver OOM|`spark.driver.memory`|Avoid `.collect()` on large data|

---

### 3E.4 — spark.sql.autoBroadcastJoinThreshold

> **Controls when Spark automatically uses BroadcastHashJoin.**
> 
> ```python
> # Default: 10MB — tables smaller than 10MB are auto-broadcast
> spark.conf.get("spark.sql.autoBroadcastJoinThreshold")  # "10485760" (10MB in bytes)
> 
> # Increase to allow larger tables to be broadcast
> spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "100m")  # 100MB
> 
> # Disable auto-broadcast entirely
> spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
> ```
> 
> **Exam question:** **A 50MB lookup table is joined with a 2TB fact table. Spark uses SortMergeJoin (slow). How to force BroadcastHashJoin?**
> 
> - A. Set `spark.sql.autoBroadcastJoinThreshold` to `100m` (above 50MB)
> - B. Use `broadcast()` hint on the lookup table
> - C. Run `ANALYZE TABLE lookup COMPUTE STATISTICS` (refresh table size statistics)
> - D. All of the above can solve the problem

**Answer: D**

- A = raise threshold so 50MB table qualifies for auto-broadcast
- B = explicit hint regardless of threshold
- C = if Spark thinks table is >10MB due to stale stats, refreshing stats fixes it
- All three approaches result in BroadcastHashJoin.

---

### 3E.5 — Tuning parameters summary table

> **Complete reference for exam:**

|Parameter|Default|Controls|Increase When|Decrease When|
|---|---|---|---|---|
|`spark.sql.shuffle.partitions`|200|Partitions after shuffle|Data > 40GB, spill to disk|Data < 1GB, too many small tasks|
|`spark.default.parallelism`|2× cores|Default RDD parallelism|Under-utilized cluster|Over-scheduled tasks|
|`spark.executor.memory`|1g-4g|Memory per executor JVM|Executor OOM errors|Memory waste (large idle heap)|
|`spark.driver.memory`|1g-4g|Memory for driver JVM|Driver OOM (collect, broadcast)|Usually not decreased|
|`spark.sql.autoBroadcastJoinThreshold`|10MB|Max size for auto-broadcast|Known small tables > 10MB|Memory pressure from broadcasts|

---

## SUBSECTION 3F — Gold Layer Objects

---

### 3F.1 — Types of Gold layer objects

> **Compare objects you can create for BI/analytics teams:**

|Object|Definition|Data Stored?|Refresh|Use Case|
|---|---|---|---|---|
|**Table** (Delta)|Physical data stored in Delta format|Yes|Manual/ETL job|Primary fact/dimension tables|
|**View**|Saved SQL query (virtual, no storage)|No (computed on read)|Always fresh (re-executes query)|Lightweight abstractions, security|
|**Materialized View**|Pre-computed query results stored physically|Yes|Auto-refresh when source changes (SDP)|Complex aggregations for fast reads|
|**Streaming Table**|Incrementally updated from streaming source|Yes|Continuous/triggered|Append-only data (logs, events)|

---

### 3F.2 — When to use each Gold object

> **Exam question:** **BI team needs a daily revenue summary that queries fast. Data changes hourly. Which object?**
> 
> - A. View (re-computes on every query)
> - B. Materialized View (pre-computed, auto-refreshes)
> - C. Streaming Table
> - D. Regular Delta Table refreshed by scheduled job

**Answer: B or D (both valid — B if using SDP, D if using traditional ETL)**

|Scenario|Best Object|
|---|---|
|Fast reads + auto-refresh when source changes|**Materialized View** (in SDP)|
|Fast reads + manual refresh schedule|**Table** (CTAS or scheduled overwrite)|
|Always up-to-date (accepts slight latency on query)|**View**|
|Real-time append from streaming source|**Streaming Table**|

---

### 3F.3 — View vs Materialized View

> ```sql
> -- Regular View: no storage, re-computed every time
> CREATE OR REPLACE VIEW gold.daily_revenue_view AS
> SELECT order_date, SUM(amount) as total_revenue
> FROM silver.orders
> GROUP BY order_date;
> -- Query this → runs the SUM every time (slow on large data)
> 
> -- Materialized View (in SDP): stored, auto-refreshes
> CREATE MATERIALIZED VIEW gold.daily_revenue_mv AS
> SELECT order_date, SUM(amount) as total_revenue
> FROM silver.orders
> GROUP BY order_date;
> -- Query this → reads pre-computed results (fast)
> -- Auto-refreshes when silver.orders changes
> ```
> 
> **Which is TRUE about Materialized Views in Databricks?**
> 
> - A. They are only available inside Lakeflow Spark Declarative Pipelines (SDP)
> - B. They can be created anywhere like regular views
> - C. They store data AND auto-refresh, but only within SDP pipelines
> - D. They are the same as regular views but with caching

**Answer: C**

Materialized Views (as managed objects with auto-refresh) are a feature of **SDP pipelines**. Outside SDP, you simulate them with scheduled CTAS jobs.

---

### 3F.4 — Streaming Table in Gold layer

> **When would a Gold-layer streaming table make sense?**
> 
> ```sql
> -- Gold streaming table: real-time dashboard metrics
> CREATE STREAMING TABLE gold.live_order_metrics
> AS SELECT
>     window(order_time, '5 minutes') as time_window,
>     COUNT(*) as order_count,
>     SUM(amount) as revenue
> FROM STREAM(LIVE.silver_orders)
> GROUP BY window(order_time, '5 minutes');
> ```
> 
> **Use streaming table in Gold when:**
> 
> - Data must be near real-time (dashboard refreshes every few seconds)
> - Source is append-only (new events keep arriving)
> - Aggregation can be done incrementally (windowed metrics)

---

### 3F.5 — Creating Gold tables for BI

> **Best practice for BI-ready Gold tables:**
> 
> ```sql
> CREATE OR REPLACE TABLE gold.customer_360 AS
> SELECT
>     c.customer_id,
>     c.name,
>     c.segment,
>     COUNT(DISTINCT o.order_id) as total_orders,
>     SUM(o.amount) as lifetime_value,
>     MAX(o.order_date) as last_order_date,
>     DATEDIFF(current_date(), MAX(o.order_date)) as days_since_last_order
> FROM silver.customers c
> LEFT JOIN silver.orders o ON c.customer_id = o.customer_id
> GROUP BY c.customer_id, c.name, c.segment;
> 
> -- Optimize for BI queries
> ALTER TABLE gold.customer_360 CLUSTER BY (segment, customer_id);
> ```

---

## SUBSECTION 3G — Data Quality Checks

---

### 3G.1 — Delta table constraints

> **Apply quality rules directly on Delta table:**
> 
> ```sql
> -- NOT NULL constraint (enforced on write)
> ALTER TABLE silver.orders ALTER COLUMN order_id SET NOT NULL;
> 
> -- CHECK constraint (enforced on write)
> ALTER TABLE silver.orders ADD CONSTRAINT valid_amount CHECK (amount > 0);
> ALTER TABLE silver.orders ADD CONSTRAINT valid_date CHECK (order_date <= current_date());
> 
> -- Primary Key (informational only — NOT enforced)
> ALTER TABLE silver.orders ADD CONSTRAINT pk_order PRIMARY KEY (order_id);
> ```
> 
> **What happens when INSERT violates a CHECK constraint?**
> 
> - A. Row is silently dropped
> - B. Row is inserted with a warning
> - C. **INSERT fails with error** (write rejected)
> - D. Row goes to quarantine table

**Answer: C**

CHECK and NOT NULL constraints are **enforced** — writes that violate them FAIL.

---

### 3G.2 — SDP Expectations (pipeline-level quality)

> **In Lakeflow Spark Declarative Pipelines:**
> 
> ```sql
> CREATE STREAMING TABLE silver_orders (
>     -- Soft: log only (row kept)
>     CONSTRAINT valid_customer EXPECT (customer_id IS NOT NULL),
>     
>     -- Medium: drop bad rows (row removed, pipeline continues)
>     CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW,
>     
>     -- Hard: fail pipeline (immediate stop)
>     CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE
> )
> AS SELECT * FROM STREAM(LIVE.bronze_orders);
> ```

|Clause|Behavior|When to Use|
|---|---|---|
|(none)|Log metric only, **keep row**|Monitoring, non-critical fields|
|`ON VIOLATION DROP ROW`|Remove row, **pipeline continues**|Invalid but non-critical data|
|`ON VIOLATION FAIL UPDATE`|**Stop pipeline** immediately|Critical data integrity|

---

### 3G.3 — PySpark validation pattern

> **Custom validation in notebook (outside SDP):**
> 
> ```python
> from pyspark.sql.functions import col, count, when
> 
> # Count quality issues
> quality_report = df.agg(
>     count(when(col("email").isNull(), 1)).alias("null_emails"),
>     count(when(col("amount") <= 0, 1)).alias("invalid_amounts"),
>     count(when(col("order_date") > current_date(), 1)).alias("future_dates"),
>     count("*").alias("total_rows")
> ).collect()[0]
> 
> # Assert quality thresholds
> null_rate = quality_report["null_emails"] / quality_report["total_rows"]
> assert null_rate < 0.05, f"Null email rate {null_rate:.2%} exceeds 5% threshold!"
> 
> # If passes, write to Silver
> clean_df = df.filter(
>     col("email").isNotNull() & 
>     (col("amount") > 0) & 
>     (col("order_date") <= current_date())
> )
> clean_df.write.format("delta").mode("overwrite").saveAsTable("silver.orders")
> ```

---

### 3G.4 — SQL-based validation

> ```sql
> -- Check data quality before promoting to Gold
> SELECT
>     COUNT(*) as total,
>     COUNT_IF(customer_id IS NULL) as null_customers,
>     COUNT_IF(amount <= 0) as invalid_amounts,
>     COUNT_IF(order_date > current_date()) as future_dates,
>     COUNT_IF(amount <= 0) / COUNT(*) * 100 as invalid_pct
> FROM silver.orders;
> 
> -- Fail if quality threshold breached
> -- (In a notebook, use IF/ELSE logic around this query)
> ```

---

## GOTCHAS — Section 3

---

**Gotcha #1: PySpark `.union()` does NOT deduplicate**

- PySpark `union()` = SQL `UNION ALL` (keeps duplicates!)
- For dedup: `df1.union(df2).distinct()` = SQL `UNION`

**Gotcha #2: `.filter()` with Python `and`/`or` → ERROR**

- Must use `&` (AND), `|` (OR), `~` (NOT) with parentheses
- `df.filter((col("a") > 1) & (col("b") < 5))` ← parentheses required!

**Gotcha #3: `cast()` returns NULL on failure, not error**

- `"abc".cast("int")` → NULL (silently)
- Always check for nulls AFTER casting in Silver layer

**Gotcha #4: `explode()` drops NULL/empty array rows**

- Use `explode_outer()` to keep rows with null arrays

**Gotcha #5: `dropDuplicates()` is non-deterministic**

- Doesn't guarantee WHICH duplicate is kept
- For deterministic dedup: use `ROW_NUMBER()` with explicit `ORDER BY`

**Gotcha #6: `count("*")` vs `count("col")`**

- `count("*")` = ALL rows including nulls
- `count("col")` = only NON-NULL values in that column

**Gotcha #7: Broadcast join OOM risk**

- Broadcasting a table that's too large → **driver OOM** (table collected to driver first)
- Only broadcast tables that fit in driver memory

**Gotcha #8: shuffle.partitions affects ALL shuffles in query**

- Setting to 2000 = every groupBy/join creates 2000 partitions
- Use AQE instead for dynamic optimization

**Gotcha #9: Materialized View ≠ View**

- View: no storage, slow query, always fresh
- MV: has storage, fast query, refreshes on change (SDP only)
- Questions asking for "fast reads" → MV or Table. "Always latest" → View.

**Gotcha #10: CHECK constraints block writes, not reads**

- Existing bad data in table → not affected by new CHECK constraint
- Only NEW writes are validated

---

## CHEATSHEET — Section 3

| DATA CLEANING |
|---| 
| dropna()              → drop rows with ANY null |
| dropna(subset=["x"])  → drop rows where x is null |
| fillna({"col": val})  → replace nulls |
| cast("type")          → returns NULL if conversion fails |
| TRIM(LOWER(col))      → standardize strings |
| COALESCE(a, b, c)     → first non-null value |

| JOINS |
|---| 
| INNER        → only matching rows from both sides |
| LEFT         → all left + matching right (NULL if no match) |
| RIGHT        → all right + matching left |
| FULL OUTER   → all from both (NULL where no match) |
| CROSS        → cartesian product (DANGEROUS) |
| LEFT ANTI    → left rows WITHOUT match (find orphans) |
| LEFT SEMI    → left rows WITH match (no right columns) |
| BROADCAST    → small table to all workers (no shuffle) |
| Syntax: df1.join(df2, ["key1", "key2"], "left") |
| Hint:   df1.join(broadcast(df2), "key") |

| COLUMN/ROW OPERATIONS |
|---| 
| Add:     .withColumn("new", expression) |
| Drop:    .drop("col1", "col2") |
| Rename:  .withColumnRenamed("old", "new") |
| Filter:  .filter((col("a") > 1) & (col("b") == "x")) |
| Split:   split(col, ",")[0]  (0-indexed!) |
| Explode: explode("array_col") → rows |
| explode_outer → keeps nulls |
| Literal: lit("value") for constant columns |
| Cast:    col("x").cast("int") → NULL if invalid |

| AGGREGATION |
|---| 
| count("*")              → all rows (incl nulls) |
| count("col")            → non-null rows only |
| countDistinct("col")    → exact unique count (slow) |
| approx_count_distinct() → ~2% error (FAST) |
| avg("col")              → mean (skips nulls) |
| sum("col")              → total (skips nulls) |
| min/max("col")          → extremes |
| collect_list("col")     → aggregate into array |
| Pattern: df.groupBy("key").agg(func("col").alias("name")) |

| TUNING PARAMETERS |
|---| 
| spark.sql.shuffle.partitions      = 200 (post-shuffle parts) |
| spark.default.parallelism         = 2× cores (RDD default) |
| spark.executor.memory             = per-executor heap |
| spark.driver.memory               = driver heap |
| spark.sql.autoBroadcastJoinThreshold = 10MB (auto-broadcast) |
| Executor OOM → increase executor.memory OR shuffle.partitions |
| Driver OOM   → increase driver.memory OR avoid .collect() |
| Slow joins   → broadcast small table OR check statistics |
| Best default → enable AQE (handles partitions automatically) |

| GOLD LAYER OBJECTS |
|---| 
| Table (Delta)      → stored, manual refresh, fast reads |
| View               → virtual, always fresh, slow on large data |
| Materialized View  → stored, auto-refresh (SDP only), fast |
| Streaming Table    → stored, incremental append, near-RT |
| BI needs fast reads → Table or MV |
| BI needs always-latest → View |
| Real-time dashboard → Streaming Table |

| DATA QUALITY |
|---| 
| NOT NULL constraint    → write FAILS if null (enforced) |
| CHECK constraint       → write FAILS if violated (enforced) |
| PRIMARY KEY            → informational only (NOT enforced) |
| SDP: EXPECT(...)       → log only (soft) |
| SDP: ON VIOLATION DROP ROW → remove bad row (medium) |
| SDP: ON VIOLATION FAIL UPDATE → stop pipeline (hard) |


---

**Mnemonics Section 3:**

- **Joins = I-L-R-F-C-A-S**: Inner, Left, Right, Full, Cross, Anti, Semi
- **PySpark AND/OR = `& |` with `()`** (never Python `and`/`or`)
- **Dedup rule: ROW_NUMBER > dropDuplicates** (deterministic > random)
- **count rule: `*` = all, `col` = no nulls, `distinct` = unique**
- **Tuning OOM: Executor → memory/partitions, Driver → memory/no-collect**
- **Gold objects: Speed → Table/MV, Freshness → View, Real-time → Streaming**
- **Quality escalation: Log → Drop → Fail** (soft → medium → hard)