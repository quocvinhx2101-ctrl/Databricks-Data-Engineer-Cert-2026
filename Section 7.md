## SECTION 7 — GOVERNANCE AND SECURITY (New Format May 2026)

**4 Subsections:**

- **7A**: Managed vs External tables (create, modify, delete, convert)
- **7B**: Access controls (GRANT, REVOKE, DENY) via UI and SQL
- **7C**: Column-level masking & Row-level security
- **7D**: Unity Catalog ABAC policies (attribute-based access control)

---

## SUBSECTION 7A — Managed vs External Tables

---

### 7A.1 — Fundamental difference

> **Compare managed and external tables:**

||Managed Table|External Table|
|---|---|---|
|Data location|Managed by UC (cloud storage owned by metastore)|Customer-specified external location|
|`DROP TABLE`|Deletes metadata **AND data files**|Deletes metadata only (**data files preserved**)|
|Who owns storage|Databricks/UC metastore storage|Customer's cloud storage account|
|Governance|Full UC governance|Full UC governance (same!)|
|Portability|Tied to UC metastore|Data accessible outside Databricks|
|Best for|Most internal analytics tables|Shared/external data, migration scenarios|

> **Exam question:** **`DROP TABLE catalog.schema.sales;` — the table was MANAGED. What happens?**
> 
> - A. Metadata deleted, data files remain in cloud storage
> - B. Metadata AND data files are permanently deleted
> - C. Table is soft-deleted (recoverable for 7 days)
> - D. Error — cannot drop managed tables

**Answer: B (with caveat: undrop is available for 7 days)**

Explanation:

- Managed table DROP = metadata + data **marked for deletion**
- Can recover with `UNDROP TABLE` within retention period (default 7 days)
- After retention: permanently gone
- External table DROP = only metadata gone, files untouched

---

### 7A.2 — Creating managed tables

> **Default behavior — table is MANAGED when no LOCATION specified:**
> 
> ```sql
> -- Managed table (default)
> CREATE TABLE catalog.schema.orders (
>     order_id INT,
>     customer_id STRING,
>     amount DECIMAL(18,2),
>     order_date DATE
> );
> 
> -- Also managed (CTAS without LOCATION)
> CREATE TABLE catalog.schema.silver_orders AS
> SELECT * FROM catalog.schema.bronze_orders
> WHERE amount > 0;
> ```
> 
> **Where is the data physically stored?**
> 
> - A. In the user's home directory
> - B. In the metastore's managed storage location (configured by admin)
> - C. In DBFS root
> - D. On the cluster's local disk

**Answer: B**

Managed table data → metastore's root storage (e.g., `abfss://metastore-container@account.dfs.core.windows.net/`). User cannot choose or change this location.

---

### 7A.3 — Creating external tables

> **External table with explicit LOCATION:**
> 
> ```sql
> -- External table (LOCATION specified)
> CREATE TABLE catalog.schema.external_events
> LOCATION 'abfss://container@account.dfs.core.windows.net/data/events/'
> AS SELECT * FROM raw_data;
> 
> -- External table from existing data files
> CREATE TABLE catalog.schema.legacy_data
> USING DELTA
> LOCATION 'abfss://container@account.dfs.core.windows.net/legacy/parquet_data/';
> ```
> 
> **What is required to create an external table at a specific location?**
> 
> - A. EXTERNAL LOCATION or STORAGE CREDENTIAL configured in Unity Catalog
> - B. Direct cloud storage credentials in the CREATE statement
> - C. Admin permission on the metastore
> - D. The location must be empty

**Answer: A**

Unity Catalog requires:

1. **Storage Credential** — access key/service principal to cloud storage
2. **External Location** — maps credential to specific path prefix

Without these: cannot reference external cloud paths. This is how UC governs external data access.

---

### 7A.4 — Modifying tables (ALTER TABLE)

> **Which ALTER TABLE operations work on BOTH managed and external tables?**
> 
> ```sql
> -- Add column
> ALTER TABLE catalog.schema.orders ADD COLUMN notes STRING;
> 
> -- Rename column
> ALTER TABLE catalog.schema.orders RENAME COLUMN notes TO comments;
> 
> -- Change column type (only widening: INT → BIGINT, FLOAT → DOUBLE)
> ALTER TABLE catalog.schema.orders ALTER COLUMN amount TYPE DECIMAL(20,2);
> 
> -- Add constraint
> ALTER TABLE catalog.schema.orders ADD CONSTRAINT chk_amt CHECK (amount > 0);
> 
> -- Set table properties
> ALTER TABLE catalog.schema.orders SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
> 
> -- Add clustering
> ALTER TABLE catalog.schema.orders CLUSTER BY (order_date, customer_id);
> 
> -- Change owner
> ALTER TABLE catalog.schema.orders SET OWNER TO `data-engineering-team`;
> ```
> 
> **Which operation is NOT supported via ALTER TABLE?**
> 
> - A. Add a column
> - B. Change column from STRING to INT (narrowing)
> - C. Add a CHECK constraint
> - D. Rename the table

**Answer: B**

Cannot narrow types (STRING→INT may lose data). Only widening allowed:

- INT → BIGINT ✓
- FLOAT → DOUBLE ✓
- TINYINT → INT ✓
- STRING → INT ✗ (narrowing/incompatible)

---

### 7A.5 — Deleting tables: DROP behavior

> **Compare DROP behavior:**
> 
> ```sql
> -- Drop managed table
> DROP TABLE catalog.schema.managed_orders;
> -- Result: metadata gone + data files gone (undrop within 7 days)
> 
> -- Drop external table
> DROP TABLE catalog.schema.external_events;
> -- Result: metadata gone ONLY + data files REMAIN at external location
> ```
> 
> **Exam question:** **Team drops an external table by mistake. Can they recover?**
> 
> - A. No — data is permanently lost
> - B. Yes — `UNDROP TABLE` recovers metadata; data was never deleted
> - C. Yes — but requires cloud admin to restore from backup
> - D. Partially — data exists but schema information is lost

**Answer: B**

External table drop: data files untouched → `UNDROP TABLE` restores metadata → table fully recovered. Even without UNDROP, data files are still there — can re-create table pointing to same LOCATION.

---

### 7A.6 — Converting between managed and external (NEW in exam)

> **Convert a managed table to external:**
> 
> ```sql
> -- Convert managed → external (data stays in managed storage but table becomes "external" reference)
> -- Actually: Use CLONE or DEEP CLONE to copy data to external location
> 
> CREATE TABLE catalog.schema.orders_external
> DEEP CLONE catalog.schema.orders_managed
> LOCATION 'abfss://container@account.dfs.core.windows.net/orders/';
> ```
> 
> **Convert an external table to managed:**
> 
> ```sql
> -- Create new managed table from external table's data
> CREATE TABLE catalog.schema.orders_managed AS
> SELECT * FROM catalog.schema.orders_external;
> 
> -- Then drop old external table (data at old location preserved)
> DROP TABLE catalog.schema.orders_external;
> ```
> 
> **Is there a single ALTER command to convert managed ↔ external in-place?**
> 
> - A. `ALTER TABLE SET MANAGED`
> - B. `ALTER TABLE SET EXTERNAL LOCATION '...'`
> - C. No single command — must clone/copy data and recreate
> - D. `ALTER TABLE CONVERT TO EXTERNAL`

**Answer: C**

No in-place conversion command. Must:

- Managed → External: `DEEP CLONE` to external location, drop original
- External → Managed: `CREATE TABLE AS SELECT` (copies data to managed storage), drop external

---

### 7A.7 — UNDROP TABLE

> **New feature: `UNDROP TABLE` recovers dropped tables.**
> 
> ```sql
> -- Drop by accident
> DROP TABLE catalog.schema.important_data;
> 
> -- Recover within retention period (default 7 days)
> UNDROP TABLE catalog.schema.important_data;
> ```
> 
> **Which statements are TRUE about UNDROP? (Choose two.)**
> 
> - A. Works for both managed and external tables
> - B. Only works within the retention period (default 7 days)
> - C. Recovers data even after VACUUM has run
> - D. Works even after the schema has been dropped
> - E. Requires OWNER permission on the table

**Answer: A, B**

- C is false — if VACUUM deleted underlying files (managed), UNDROP restores metadata but data may be incomplete
- D is false — schema must still exist to undrop table into it
- Both managed and external tables can be undropped within retention

---

### 7A.8 — When to use managed vs external

> **Decision guide:**

|Use Case|Managed|External|
|---|---|---|
|Internal analytics (silver/gold)|**✓ (recommended)**||
|Data shared with external tools (non-Databricks)||**✓**|
|Migration from existing data lake||**✓** (point to existing files)|
|Full lifecycle management by UC|**✓**||
|Data must outlive the Databricks workspace||**✓**|
|Simplest setup (no storage config)|**✓**||
|Multi-workspace access to same files||**✓**|

---

## SUBSECTION 7B — Access Controls (GRANT, REVOKE, DENY)

---

### 7B.1 — UC privilege model overview

> **Unity Catalog uses a hierarchical privilege model:**
> 
> ```
> Metastore
>   └── Catalog ←── GRANT USE CATALOG
>         └── Schema ←── GRANT USE SCHEMA
>               └── Table/View ←── GRANT SELECT, MODIFY, etc.
> ```
> 
> **To query a table, user needs ALL of:**
> 
> 1. `USE CATALOG` on the catalog
> 2. `USE SCHEMA` on the schema
> 3. `SELECT` on the table
> 
> **If user has SELECT on table but NOT USE CATALOG on catalog → what happens?**
> 
> - A. Query succeeds (SELECT is sufficient)
> - B. Access denied — the catalog is not visible to the user
> - C. Query succeeds but returns empty results
> - D. Query succeeds with a warning

**Answer: B**

Must have **full permission chain** from top down. Missing any level = access denied.

---

### 7B.2 — GRANT syntax

> **Common GRANT operations:**
> 
> ```sql
> -- Grant catalog access
> GRANT USE CATALOG ON CATALOG prod_catalog TO `data-analysts`;
> 
> -- Grant schema access
> GRANT USE SCHEMA ON SCHEMA prod_catalog.gold TO `data-analysts`;
> 
> -- Grant table read access
> GRANT SELECT ON TABLE prod_catalog.gold.revenue TO `data-analysts`;
> 
> -- Grant write access
> GRANT MODIFY ON TABLE prod_catalog.silver.orders TO `data-engineers`;
> 
> -- Grant all privileges on schema (all current + future tables)
> GRANT ALL PRIVILEGES ON SCHEMA prod_catalog.gold TO `data-engineering-team`;
> 
> -- Grant CREATE TABLE permission
> GRANT CREATE TABLE ON SCHEMA prod_catalog.silver TO `data-engineers`;
> ```
> 
> **Which privilege allows INSERT, UPDATE, DELETE, MERGE on a table?**
> 
> - A. SELECT
> - B. MODIFY
> - C. ALL PRIVILEGES
> - D. Both B and C

**Answer: D**

|Privilege|Allows|
|---|---|
|`SELECT`|Read data (SELECT queries)|
|`MODIFY`|Write data (INSERT, UPDATE, DELETE, MERGE)|
|`CREATE TABLE`|Create new tables in schema|
|`CREATE VIEW`|Create views in schema|
|`USE CATALOG`|Navigate into catalog|
|`USE SCHEMA`|Navigate into schema|
|`ALL PRIVILEGES`|All of the above + future privileges|

---

### 7B.3 — REVOKE syntax

> **Remove previously granted privileges:**
> 
> ```sql
> -- Remove SELECT access
> REVOKE SELECT ON TABLE prod_catalog.gold.revenue FROM `former-analyst`;
> 
> -- Remove all access to a schema
> REVOKE ALL PRIVILEGES ON SCHEMA prod_catalog.gold FROM `temp-contractor`;
> 
> -- Remove schema navigation
> REVOKE USE SCHEMA ON SCHEMA prod_catalog.silver FROM `data-analysts`;
> ```
> 
> **User `alice` has SELECT granted directly AND through group `analysts`. If you REVOKE SELECT from `alice` directly:**
> 
> - A. Alice loses all access
> - B. Alice still has access through the `analysts` group
> - C. Error — cannot revoke from individual if granted through group
> - D. Both the direct and group grants are removed

**Answer: B**

Permissions are **additive** (union of all grants). If any path grants access, user has access. Must revoke from ALL sources (direct + group) to fully remove.

---

### 7B.4 — DENY privilege (NEW in exam)

> **NEW: `DENY` explicitly blocks access, OVERRIDES any grants.**
> 
> ```sql
> -- User is in "analysts" group which has SELECT on all gold tables
> -- But this user should NOT see salary data
> DENY SELECT ON TABLE prod_catalog.gold.employee_salaries TO `intern-user`;
> 
> -- DENY overrides any GRANT (direct or inherited)
> ```
> 
> **Priority order:**
> 
> ```
> DENY > GRANT
> ```
> 
> **Exam question:** **User belongs to group `all-analysts` which has `SELECT` on `gold.revenue`. Admin runs: `DENY SELECT ON TABLE gold.revenue TO user;` What happens when user queries the table?**
> 
> - A. Access denied — DENY overrides the group GRANT
> - B. Access granted — explicit GRANT through group wins
> - C. Error — cannot DENY to individual in a granted group
> - D. Access granted with audit warning

**Answer: A**

**DENY always wins**. Even if user has GRANT through 10 different groups, a single DENY blocks access. This is the key difference from just not having GRANT.

||No GRANT|REVOKE|DENY|
|---|---|---|---|
|Effect|No access (default)|Removes specific grant|**Explicitly blocks** (overrides all GRANTs)|
|Overrides GRANTs?|N/A|Only removes the specific grant|**YES — overrides ALL grants**|
|Use case|Default state|Remove mistake|**Explicitly restrict specific user/table**|

---

### 7B.5 — DENY vs REVOKE comparison

> **Scenario: Group `team` has SELECT on `schema.table`. User `bob` is in `team`. Bob should NOT access this table.**
> 
> **Option A: REVOKE from bob**
> 
> ```sql
> REVOKE SELECT ON TABLE schema.table FROM `bob`;
> -- ❌ Doesn't work! Bob never had direct grant — his access comes from group.
> -- Can't revoke what wasn't directly granted.
> ```
> 
> **Option B: DENY to bob**
> 
> ```sql
> DENY SELECT ON TABLE schema.table TO `bob`;
> -- ✅ Works! DENY overrides the group grant for bob specifically.
> ```
> 
> **When is DENY necessary?**
> 
> - A. When you want to remove a direct grant
> - B. When you want to override inherited/group-based grants for specific principals
> - C. When you want to temporarily disable access
> - D. Both B and C

**Answer: B**

DENY = surgical override when inherited permissions are too broad. Without DENY, the only option would be to restructure groups (complex, affects others).

---

### 7B.6 — Privilege inheritance

> **Privileges cascade DOWN the hierarchy:**
> 
> ```sql
> -- Grant SELECT on entire schema → applies to ALL tables in schema
> GRANT SELECT ON SCHEMA prod_catalog.gold TO `bi-team`;
> 
> -- Equivalent to granting SELECT on every current AND future table in gold schema
> ```
> 
> **New table `gold.new_metrics` is created AFTER the schema-level grant. Does `bi-team` have access?**
> 
> - A. No — grant only applies to tables that existed at grant time
> - B. Yes — schema-level grants automatically apply to new objects
> - C. Depends on the table creator's permissions
> - D. Only if explicitly granted on the new table

**Answer: B**

Schema-level grants = **automatically inherited** by all current AND future objects in that schema. No need to re-grant for new tables.

---

### 7B.7 — SHOW GRANTS

> **View current permissions:**
> 
> ```sql
> -- See who has access to a table
> SHOW GRANTS ON TABLE prod_catalog.gold.revenue;
> 
> -- See what a specific user/group can access
> SHOW GRANTS TO `data-analysts`;
> 
> -- See grants on schema
> SHOW GRANTS ON SCHEMA prod_catalog.gold;
> ```
> 
> **Which shows ALL effective permissions (including inherited) for a principal?**
> 
> - A. `SHOW GRANTS TO principal`
> - B. `SHOW GRANTS ON TABLE`
> - C. Both show different perspectives — A shows grants TO, B shows grants ON
> - D. `DESCRIBE PRIVILEGES principal`

**Answer: C**

- `SHOW GRANTS TO X` = "what can X access?" (principal perspective)
- `SHOW GRANTS ON TABLE Y` = "who can access Y?" (object perspective)

---

## SUBSECTION 7C — Column-level Masking & Row-level Security

---

### 7C.1 — Column masking: concept

> **Sensitive column `email` should show full value to admins but masked value to analysts:**
> 
> ```
> Admin sees:     john.doe@company.com
> Analyst sees:   j***@***.com
> ```
> 
> **How is this implemented in Unity Catalog?**
> 
> - A. Create two copies of the table with different columns
> - B. Apply a **column mask function** that returns different values based on user's group
> - C. Use views with CASE statements for each user
> - D. Encrypt the column with different keys per group

**Answer: B**

Column masking = UDF (SQL function) applied to a column that dynamically masks values based on the querying user's identity/groups.

---

### 7C.2 — Creating a column mask

> **Step 1: Create the masking function:**
> 
> ```sql
> CREATE OR REPLACE FUNCTION mask_email(email STRING)
> RETURNS STRING
> RETURN
>   CASE
>     WHEN is_account_group_member('data-admins') THEN email
>     ELSE CONCAT(LEFT(email, 1), '***@***.com')
>   END;
> ```
> 
> **Step 2: Apply mask to column:**
> 
> ```sql
> ALTER TABLE gold.customers
> ALTER COLUMN email SET MASK mask_email;
> ```
> 
> **Result:**
> 
> - Users in `data-admins` group → see full email
> - All others → see masked email (`j***@***.com`)
> 
> **What does `is_account_group_member()` check?**
> 
> - A. Whether the current user is in the specified group
> - B. Whether the table owner is in the group
> - C. Whether the cluster has the group permission
> - D. Whether the function creator is in the group

**Answer: A**

`is_account_group_member('group_name')` = checks the **querying user's** group membership at query time. Dynamic — same table, different results per user.

---

### 7C.3 — Column mask: advanced patterns

> **Multiple masking patterns:**
> 
> ```sql
> -- Pattern 1: Full mask (hide completely)
> CREATE FUNCTION mask_ssn(ssn STRING)
> RETURNS STRING
> RETURN CASE
>   WHEN is_account_group_member('hr-team') THEN ssn
>   ELSE '***-**-****'
> END;
> 
> -- Pattern 2: Partial mask (show last 4)
> CREATE FUNCTION mask_credit_card(cc STRING)
> RETURNS STRING
> RETURN CASE
>   WHEN is_account_group_member('finance') THEN cc
>   ELSE CONCAT('****-****-****-', RIGHT(cc, 4))
> END;
> 
> -- Pattern 3: Hash (consistent but irreversible)
> CREATE FUNCTION mask_customer_id(id STRING)
> RETURNS STRING
> RETURN CASE
>   WHEN is_account_group_member('data-engineers') THEN id
>   ELSE SHA2(id, 256)
> END;
> 
> -- Pattern 4: NULL (completely hide)
> CREATE FUNCTION mask_salary(salary DECIMAL(18,2))
> RETURNS DECIMAL(18,2)
> RETURN CASE
>   WHEN is_account_group_member('compensation-team') THEN salary
>   ELSE NULL
> END;
> ```
> 
> **Which pattern allows analysts to JOIN on masked values consistently (same input → same output)?**
> 
> - A. Full mask (`***-**-****`)
> - B. NULL
> - C. Hash (SHA2) — deterministic, same input always produces same hash
> - D. Partial mask (last 4 digits)

**Answer: C**

Hash = deterministic masking. Analysts can still JOIN and GROUP BY on hashed values (consistent). But cannot reverse to original.

---

### 7C.4 — Row-level security: concept

> **Table `gold.orders` contains orders from all regions. Each regional team should only see THEIR region's data.**
> 
> ```
> US team queries gold.orders → sees only region = 'US' rows
> EU team queries gold.orders → sees only region = 'EU' rows
> Global team queries gold.orders → sees ALL rows
> ```
> 
> **How is this implemented?**
> 
> - A. Create separate tables per region
> - B. Apply a **row filter function** that restricts rows based on querying user
> - C. Use different views per team with WHERE clauses
> - D. Grant SELECT only on specific rows (not supported)

**Answer: B**

Row filter = SQL function that returns BOOLEAN. Only rows where function returns TRUE are visible to the user.

---

### 7C.5 — Creating a row filter

> **Step 1: Create the filter function:**
> 
> ```sql
> CREATE OR REPLACE FUNCTION region_filter(region_col STRING)
> RETURNS BOOLEAN
> RETURN
>   CASE
>     WHEN is_account_group_member('global-admins') THEN TRUE
>     WHEN is_account_group_member('us-team') AND region_col = 'US' THEN TRUE
>     WHEN is_account_group_member('eu-team') AND region_col = 'EU' THEN TRUE
>     WHEN is_account_group_member('apac-team') AND region_col = 'APAC' THEN TRUE
>     ELSE FALSE
>   END;
> ```
> 
> **Step 2: Apply row filter to table:**
> 
> ```sql
> ALTER TABLE gold.orders SET ROW FILTER region_filter ON (region);
> ```
> 
> **US team member runs `SELECT COUNT(*) FROM gold.orders;` What do they get?**
> 
> - A. Count of ALL rows in the table
> - B. Count of ONLY US region rows
> - C. Error — cannot use aggregate functions with row filters
> - D. 0 — row filter blocks all aggregates

**Answer: B**

Row filter is **transparent** — user doesn't know it exists. All operations (SELECT, COUNT, JOIN, etc.) only see filtered rows. User thinks the table only contains US data.

---

### 7C.6 — Combining column mask + row filter

> **Can a table have BOTH column masks AND row filters?**
> 
> - A. No — only one security mechanism per table
> - B. Yes — they work together (filter rows FIRST, then mask columns in results)
> - C. Yes — but only on different columns
> - D. Yes — but requires OWNER permission to apply both

**Answer: B**

Can combine:

```sql
-- Table: gold.employees
-- Row filter: each manager sees only their team
-- Column mask: salary visible only to HR

ALTER TABLE gold.employees SET ROW FILTER team_filter ON (manager_id);
ALTER TABLE gold.employees ALTER COLUMN salary SET MASK mask_salary;
```

Result: Manager queries → sees only team members + salary is masked (unless they're HR).

---

### 7C.7 — Removing masks and filters

> ```sql
> -- Remove column mask
> ALTER TABLE gold.customers ALTER COLUMN email DROP MASK;
> 
> -- Remove row filter
> ALTER TABLE gold.orders DROP ROW FILTER;
> ```
> 
> **Who can add/remove column masks and row filters?**
> 
> - A. Any user with SELECT on the table
> - B. Table OWNER or metastore admin
> - C. Any user with MODIFY on the table
> - D. Only metastore admin

**Answer: B**

Only the table **owner** (or admin) can add/remove security policies. Regular users with SELECT/MODIFY cannot change masking rules.

---

## SUBSECTION 7D — Unity Catalog ABAC Policies (NEW)

---

### 7D.1 — What is ABAC?

> **ABAC = Attribute-Based Access Control. How does it differ from RBAC (Role-Based)?**

||RBAC (Traditional)|ABAC (New)|
|---|---|---|
|Access based on|User's role/group membership|**Attributes/tags** on data AND user|
|Granularity|Table/schema level|**Column/row level via policies**|
|Example|"Analysts can read gold schema"|"Users with clearance=secret can see columns tagged PII"|
|Flexibility|Need new groups for each scenario|**Policies adapt to tags dynamically**|
|Scalability|Explodes with many tables × groups|**Tag once, policy applies everywhere**|

> **Exam question:** **Organization has 500 tables. 50 of them have PII columns. Instead of creating grants on all 50 individually, what ABAC approach works?**
> 
> - A. Tag PII columns → create ONE policy referencing the tag → applies to all 50 tables
> - B. Create 50 separate GRANT statements
> - C. Create a group per table
> - D. Use views to filter PII columns

**Answer: A**

ABAC = **tag-driven governance**. Tag once → policy covers all tagged objects automatically.

---

### 7D.2 — Tags in Unity Catalog

> **Tags = metadata labels applied to catalogs, schemas, tables, or columns.**
> 
> ```sql
> -- Tag a column as PII
> ALTER TABLE gold.customers ALTER COLUMN email SET TAGS ('pii' = 'true');
> ALTER TABLE gold.customers ALTER COLUMN phone SET TAGS ('pii' = 'true');
> ALTER TABLE gold.customers ALTER COLUMN ssn SET TAGS ('pii' = 'true', 'sensitivity' = 'high');
> 
> -- Tag a table
> ALTER TABLE gold.customers SET TAGS ('data_classification' = 'confidential');
> 
> -- Tag a schema
> ALTER SCHEMA gold SET TAGS ('environment' = 'production');
> ```
> 
> **Tags are:**
> 
> - Key-value pairs
> - Applied via SQL or UI
> - Queryable and searchable
> - Used by ABAC policies for dynamic access decisions

---

### 7D.3 — ABAC policy example: column masking via tags

> **Instead of creating individual column masks for each PII column, use tag-based policy:**
> 
> ```sql
> -- Conceptual ABAC policy (simplified):
> -- "Any column tagged pii=true should be masked for non-privileged users"
> 
> -- Step 1: Create mask function
> CREATE FUNCTION pii_mask(value STRING)
> RETURNS STRING
> RETURN CASE
>   WHEN is_account_group_member('pii-authorized') THEN value
>   ELSE '***MASKED***'
> END;
> 
> -- Step 2: Apply to ALL PII-tagged columns via governance policy
> -- (This is the ABAC mechanism — policy references TAG, not specific columns)
> ```
> 
> **Advantage:** When a NEW column is tagged `pii=true`, the policy **automatically applies** — no additional GRANT/mask configuration needed.

---

### 7D.4 — ABAC policy: row filtering via tags

> **Tables tagged `data_classification = 'restricted'` should only be readable by the `restricted-access` group:**
> 
> ```sql
> -- Tag tables
> ALTER TABLE gold.financial_data SET TAGS ('data_classification' = 'restricted');
> ALTER TABLE gold.hr_data SET TAGS ('data_classification' = 'restricted');
> 
> -- ABAC policy (conceptual):
> -- IF table has tag 'data_classification' = 'restricted'
> -- THEN only allow access to group 'restricted-access'
> ```
> 
> **What happens when a new table is created with tag `data_classification = 'restricted'`?**
> 
> - A. Must manually configure access for new table
> - B. ABAC policy automatically restricts access (tag-driven)
> - C. Table is publicly accessible until manually locked
> - D. Error — cannot tag during creation

**Answer: B**

Key ABAC benefit: **policies follow tags, not specific object names**. New objects with matching tags automatically inherit policy restrictions.

---

### 7D.5 — Tags vs manual grants: when to use each

> **Compare approaches:**

|Scenario|Best Approach|
|---|---|
|Small team, few tables|**RBAC** (GRANT/REVOKE per table)|
|Large org, hundreds of tables with consistent categories|**ABAC** (tag + policy)|
|One-off exception for specific user|**DENY** (specific override)|
|Dynamic masking based on data classification|**ABAC** (tag columns → auto-mask)|
|Simple "team X reads schema Y"|**RBAC** (schema-level GRANT)|
|Compliance: "all PII must be masked for non-privileged"|**ABAC** (tag PII columns → policy)|

---

### 7D.6 — Governance features working together

> **Complete governance stack:**
> 
> ```
> Layer 1: RBAC (GRANT/REVOKE/DENY)
>   → Who can access which catalog/schema/table
> 
> Layer 2: Row-level security (row filter)
>   → Which ROWS a user can see
> 
> Layer 3: Column masking
>   → How column VALUES appear per user
> 
> Layer 4: ABAC (tag-based policies)
>   → Automated governance at scale via tags
> 
> All enforced by Unity Catalog regardless of compute type!
> ```
> 
> **Critical point: UC enforcement is COMPUTE-AGNOSTIC.**
> 
> - Same rules whether user queries via SQL Warehouse, notebook, or API
> - Cannot bypass by choosing different cluster type
> - Same results on Serverless, Shared mode, Single User mode

---

### 7D.7 — Information Schema: querying tags

> **Programmatically find all PII-tagged columns:**
> 
> ```sql
> -- Query information schema for tags
> SELECT
>     table_catalog,
>     table_schema,
>     table_name,
>     column_name,
>     tag_name,
>     tag_value
> FROM system.information_schema.column_tags
> WHERE tag_name = 'pii' AND tag_value = 'true';
> ```
> 
> **This enables:**
> 
> - Compliance audits ("show all PII columns across all tables")
> - Automated policy verification
> - Data discovery and classification reports

---

## GOTCHAS — Section 7

---

**Gotcha #1: DROP managed table = data DELETED (DROP external = data preserved)**

- Most common confusion on exam
- Managed: UC owns data → DROP destroys it (recoverable via UNDROP within 7 days)
- External: customer owns data → DROP only removes metadata

**Gotcha #2: Permission chain is MANDATORY (USE CATALOG + USE SCHEMA + SELECT)**

- Having SELECT on a table is NOT enough
- Must also have USE CATALOG on the catalog AND USE SCHEMA on the schema
- Missing any level → access denied

**Gotcha #3: DENY > GRANT (always)**

- DENY overrides ALL grants (direct, inherited, group-based)
- Single DENY blocks access regardless of how many GRANTs exist
- Use DENY for exceptions: "everyone in group can access EXCEPT this user"

**Gotcha #4: REVOKE ≠ DENY**

- REVOKE = remove a specific grant (doesn't block inherited access)
- DENY = actively block access (overrides all grants)
- If access comes from group: REVOKE from user does nothing; DENY from user works

**Gotcha #5: Schema-level grants apply to FUTURE objects too**

- `GRANT SELECT ON SCHEMA X TO group` → new tables in X auto-visible to group
- No need to re-grant for each new table

**Gotcha #6: Column masks are TRANSPARENT to users**

- User doesn't get an error — they get masked value
- `SELECT email FROM table` returns `j***@***.com` (not "access denied")
- User may not even know masking exists

**Gotcha #7: Row filters apply to ALL operations**

- SELECT, COUNT, JOIN, aggregate — ALL only see filtered rows
- `COUNT(*)` returns filtered count, not total
- User cannot know other rows exist

**Gotcha #8: UC governance is compute-agnostic**

- Same rules on SQL Warehouse, All-Purpose cluster, Job cluster, Serverless
- Cannot bypass by switching compute
- Only exception: "No Isolation" mode (legacy, bypasses UC — avoid!)

**Gotcha #9: Tags are metadata — they don't enforce anything alone**

- Tags = labels only. They require POLICIES referencing them to enforce access.
- Tag without policy = useful for discovery but no security effect.

**Gotcha #10: Converting managed ↔ external requires data copy**

- No `ALTER TABLE CONVERT` command
- Must DEEP CLONE (or CTAS) + DROP original
- Data is physically copied to new location

---

## CHEATSHEET — Section 7

| MANAGED vs EXTERNAL TABLES |
|---| 
| MANAGED              EXTERNAL |
| Data location:   UC-managed storage    Customer-specified path |
| DROP TABLE:      Deletes data+metadata Deletes metadata ONLY |
| CREATE syntax:   No LOCATION clause    Must specify LOCATION |
| UNDROP:          ✓ (7 days)            ✓ (7 days, data intact) |
| Convert:         DEEP CLONE → external CTAS → managed |
| Best for:        Internal analytics    Shared/external data |
| External requires: |
| Storage Credential + External Location configured in UC |

| ACCESS CONTROLS |
|---| 
| GRANT:   Give access |
| GRANT SELECT ON TABLE t TO `user/group`; |
| GRANT USE CATALOG ON CATALOG c TO `group`; |
| GRANT ALL PRIVILEGES ON SCHEMA s TO `team`; |
| REVOKE:  Remove specific grant |
| REVOKE SELECT ON TABLE t FROM `user`; |
| ⚠️ Doesn't block inherited/group access |
| DENY:    Explicitly block (OVERRIDES all grants) |
| DENY SELECT ON TABLE t TO `user`; |
| ✓ Blocks even if group has GRANT |
| Priority: DENY > GRANT > no grant |
| Permission chain (ALL required): |
| USE CATALOG → USE SCHEMA → SELECT/MODIFY |
| Missing ANY level = access denied |
| Inheritance: |
| Schema-level GRANT → applies to all current + future tables |
| Catalog-level GRANT → applies to all schemas + tables |

| PRIVILEGES REFERENCE |
|---| 
| USE CATALOG     → navigate into catalog (prerequisite) |
| USE SCHEMA      → navigate into schema (prerequisite) |
| SELECT          → read data from table/view |
| MODIFY          → write data (INSERT/UPDATE/DELETE/MERGE) |
| CREATE TABLE    → create tables in schema |
| CREATE VIEW     → create views in schema |
| CREATE FUNCTION → create functions in schema |
| ALL PRIVILEGES  → everything above + future privileges |
| OWNERSHIP       → full control (transfer, drop, alter) |

| COLUMN MASKING |
|---| 
| Concept: Same table, different column VALUES per user |
| Create function: |
| CREATE FUNCTION mask_fn(val STRING) RETURNS STRING |
| RETURN CASE |
| WHEN is_account_group_member('admins') THEN val |
| ELSE '***' |
| END; |
| Apply:  ALTER TABLE t ALTER COLUMN c SET MASK mask_fn; |
| Remove: ALTER TABLE t ALTER COLUMN c DROP MASK; |
| Key: Transparent — user gets masked value, NOT error |
| Key: Only OWNER can add/remove masks |
| Key: Applied at query time — different users see different vals |
| Patterns: full mask, partial, hash (for JOINs), NULL |

| ROW-LEVEL SECURITY |
|---| 
| Concept: Same table, different ROWS visible per user |
| Create function: |
| CREATE FUNCTION filter_fn(region STRING) RETURNS BOOLEAN |
| RETURN CASE |
| WHEN is_account_group_member('global') THEN TRUE |
| WHEN is_account_group_member('us') AND region='US' |
| THEN TRUE |
| ELSE FALSE |
| END; |
| Apply:  ALTER TABLE t SET ROW FILTER filter_fn ON (region); |
| Remove: ALTER TABLE t DROP ROW FILTER; |
| Key: ALL operations see filtered data (SELECT, COUNT, JOIN) |
| Key: User doesn't know other rows exist |
| Key: Can combine with column masking on same table |

| ABAC (ATTRIBUTE-BASED ACCESS CONTROL) |
|---| 
| Tags: key-value metadata on catalog/schema/table/column |
| ALTER TABLE t ALTER COLUMN c SET TAGS ('pii'='true'); |
| ALTER TABLE t SET TAGS ('classification'='confidential'); |
| Policies reference tags (not specific object names): |
| "All columns tagged pii=true → mask for non-privileged" |
| "All tables tagged restricted → limit access" |
| Benefits: |
| • Scale: one policy covers hundreds of tagged objects |
| • Dynamic: new objects with tags auto-inherit policy |
| • Auditability: query information_schema.column_tags |
| ⚠️ Tags alone DON'T enforce — need policies referencing them |
| ABAC vs RBAC: |
| RBAC = access based on user role/group |
| ABAC = access based on data attributes (tags) |
| Best practice: use BOTH together |

| GOVERNANCE ENFORCEMENT |
|---| 
| Unity Catalog enforces on ALL compute types: |
| SQL Warehouse ✓ |
| Serverless ✓ |
| Shared cluster ✓ |
| Single User cluster ✓ |
| Job cluster ✓ |
| No Isolation cluster ✗ (LEGACY — bypasses UC, avoid!) |
| Cannot bypass governance by switching compute. |
| Same masks/filters/permissions regardless of access method. |


---

**Mnemonics Section 7:**

- **Managed = "DROP = gone"** — UC owns data, dropping kills it
- **External = "DROP = metadata only"** — your storage, your data survives
- **Permission chain = CUS** — Catalog (USE) → Schema (USE) → Select
- **DENY > GRANT always** — one DENY beats a thousand GRANTs
- **REVOKE ≠ DENY** — REVOKE removes specific grant; DENY actively BLOCKS
- **Masks = transparent** — user gets modified value, not error
- **Row filter = invisible** — user thinks table only has their data
- **ABAC = Tag → Policy → Automatic** — tag once, enforce everywhere
- **Tags alone = labels only** — need policies to enforce
- **UC enforcement = compute-agnostic** — same rules everywhere

---

## 🎯 EXAM READINESS SUMMARY (All 7 Sections)

|Section|Status|Key Focus Areas|
|---|---|---|
|1. Databricks Platform|✅|Architecture, Delta, UC, Compute selection|
|2. Data Ingestion|✅|Auto Loader vs COPY INTO vs Lakeflow Connect|
|3. Transformation|✅|Joins, cleaning, tuning, Gold objects, quality|
|4. Lakeflow Jobs|✅|DAG, triggers, branching, retry, repair|
|5. CI/CD|✅|Repos (can't merge!), Bundles, CLI, variables|
|6. Troubleshooting|✅|Skew, spill, OOM (driver vs executor), Liquid Clustering|
|7. Governance|✅|DENY>GRANT, masks, row filters, ABAC, managed vs external|