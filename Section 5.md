## SECTION 5 — IMPLEMENTING CI/CD (New Format May 2026)

**4 Subsections:**

- **5A**: Git integration (Repos, branches, commits, PRs)
- **5B**: Automation Bundles — variables & overrides (multi-environment)
- **5C**: Deploy Automation Bundles across environments
- **5D**: Databricks CLI for CI/CD workflows

---

## SUBSECTION 5A — Git Integration (Databricks Repos)

---

### 5A.1 — What is Databricks Repos?

> **A data engineer wants to version-control their notebooks and collaborate via Git. Which Databricks feature integrates directly with Git providers (GitHub, GitLab, Azure DevOps)?**
> 
> - A. Databricks Workflows
> - B. Databricks Repos (Git Folders)
> - C. Unity Catalog
> - D. Delta Lake transaction log

**Answer: B**

Databricks Repos:

- Clone remote Git repos into workspace
- Work with branches, commits, pull/push
- Supports: GitHub, GitLab, Azure DevOps, Bitbucket, AWS CodeCommit
- Syncs notebooks, Python files, SQL files, YAML configs

---

### 5A.2 — Git workflow within Databricks UI

> **Correct sequence for a data engineer making changes to a production pipeline via Git:**
> 
> 1. **Create/switch to feature branch** (never edit `main` directly)
> 2. **Edit notebooks/code** in the feature branch
> 3. **Commit changes** with descriptive message
> 4. **Push** commits to remote repository
> 5. **Create Pull Request** (PR) for code review
> 6. **Merge** PR into `main` after approval
> 7. Production deployment triggered by CI/CD pipeline
> 
> **Which step CANNOT be performed directly in the Databricks UI?**
> 
> - A. Creating a new branch
> - B. Committing changes
> - C. Pushing to remote
> - D. Merging branches (resolving conflicts)

**Answer: D**

Explanation:

- Databricks Repos supports: clone, branch, commit, push, pull, create PR link
- **Merge** (especially with conflict resolution) must be done in external Git tool (GitHub UI, CLI, etc.)
- PR review/approval also happens externally (GitHub/GitLab)

---

### 5A.3 — Branch operations in Repos

> **Data engineer is on `main` branch and needs to develop a new feature without affecting production code.**
> 
> **Correct sequence:**
> 
> ```
> Step 1: In Repos UI → Click branch dropdown → "Create branch"
>         Name: "feature/add-quality-checks"
>         
> Step 2: Workspace automatically switches to new branch
>         
> Step 3: Edit notebooks, add new files
>         
> Step 4: Git dialog → Stage changes → Commit message → Commit & Push
> ```
> 
> **What happens to files in workspace when switching from `main` to `feature/add-quality-checks`?**
> 
> - A. Files are duplicated (both branches visible simultaneously)
> - B. Workspace files update to reflect the selected branch's content
> - C. Files remain unchanged until manually synced
> - D. A new workspace folder is created for the new branch

**Answer: B**

Workspace shows **exactly one branch at a time**. Switching branches = workspace files instantly change to that branch's content. Like `git checkout` locally.

---

### 5A.4 — Committing and pushing

> **After editing 3 notebooks in a feature branch, the engineer opens the Git dialog.**
> 
> **What must they do to save changes to the remote repository?**
> 
> - A. Click "Commit" only (automatically pushes)
> - B. Click "Commit" then separately click "Push"
> - C. Click "Save" (Git integration auto-commits on save)
> - D. Changes are automatically synced in real-time

**Answer: B**

Two-step process:

- **Commit** = save snapshot locally (in workspace) with message
- **Push** = upload committed changes to remote Git repo
- Can commit multiple times before pushing (batch commits)
- Saving a notebook ≠ committing (must explicitly commit via Git dialog)

---

### 5A.5 — Pull Request workflow

> **Engineer finished feature work, committed and pushed to `feature/add-quality-checks`. Now needs review.**
> 
> **How to create a Pull Request from Databricks?**
> 
> - A. Databricks Repos provides a "Create PR" button that opens the PR in the Git provider's UI (GitHub/GitLab)
> - B. PRs are created and reviewed entirely within Databricks
> - C. PRs cannot be created from Databricks — must go to Git provider manually
> - D. `dbutils.repos.createPR()` command

**Answer: A**

Databricks provides a **link/button** to create PR in the external Git provider. The actual PR creation, review, approval, and merge happen in GitHub/GitLab/Azure DevOps — not inside Databricks.

---

### 5A.6 — What CAN vs CANNOT do in Databricks Repos

> **Classify each operation:**

|Operation|In Databricks UI?|External Git tool?|
|---|---|---|
|Clone repository|✓|✓|
|Create branch|✓|✓|
|Switch branches|✓|✓|
|Commit changes|✓|✓|
|Push to remote|✓|✓|
|Pull from remote|✓|✓|
|Create Pull Request (link)|✓ (opens external)|✓|
|Review/approve PR|✗|✓|
|**Merge branches**|**✗**|✓|
|**Resolve conflicts**|**✗**|✓|
|**Rebase**|**✗**|✓|
|**Git reset/revert**|**✗**|✓|
|View commit history|✓ (limited)|✓ (full)|

---

### 5A.7 — Repos best practices

> **Which is the recommended Git workflow for a data engineering team?**
> 
> - A. Everyone edits `main` branch directly, commits often
> - B. Feature branches per task → PR → code review → merge to `main` → CI/CD deploys
> - C. Each engineer has their own permanent branch, manually copies code to production
> - D. No branching — use notebook revision history instead

**Answer: B**

Standard Git Flow for data engineering:

```
main (production) ←── PR merge ←── feature/task-123
                                         │
                                    develop & test
                                         │
                                    commit & push
```

---

## SUBSECTION 5B — Automation Bundles: Variables & Overrides

---

### 5B.1 — What are Automation Bundles?

> **Formerly known as "Databricks Asset Bundles" (DAB). What are they?**
> 
> - A. Compressed ZIP files containing notebooks
> - B. YAML-defined packages that declare Databricks resources (jobs, pipelines, etc.) as code, deployable across environments
> - C. Docker containers for running Databricks workloads
> - D. Unity Catalog packages for sharing tables

**Answer: B**

Automation Bundles = **Infrastructure-as-Code** for Databricks:

- Define jobs, pipelines, clusters, permissions in YAML
- Version-controlled in Git
- Deploy to multiple environments (dev/test/prod)
- Reproducible, auditable, CI/CD-friendly

---

### 5B.2 — Bundle structure

> **Standard Automation Bundle project layout:**
> 
> ```
> my-pipeline/
> ├── databricks.yml              ← Main configuration (REQUIRED)
> ├── resources/
> │   ├── jobs.yml                ← Job definitions
> │   └── pipelines.yml           ← SDP pipeline definitions
> ├── src/
> │   ├── ingest.py               ← Notebook/code
> │   ├── transform.py
> │   └── quality_checks.sql
> ├── tests/
> │   └── test_transform.py
> └── .databricks/
>     └── bundle/                  ← Auto-generated state (don't edit)
> ```
> 
> **Which file is the REQUIRED entry point for any Automation Bundle?**
> 
> - A. `resources/jobs.yml`
> - B. `databricks.yml`
> - C. `bundle.config`
> - D. `.databricks/bundle.yml`

**Answer: B**

`databricks.yml` = main config file. Defines: bundle name, variables, targets, resources.

---

### 5B.3 — Variables: definition and usage

> **Variables allow parameterizing bundles for different environments.**
> 
> ```yaml
> # databricks.yml
> bundle:
>   name: sales-etl-pipeline
> 
> variables:
>   catalog:
>     description: "Target Unity Catalog"
>     default: dev_catalog
>   warehouse_id:
>     description: "SQL Warehouse for queries"
>     default: "abc123"
>   notification_email:
>     description: "Alert email"
>     default: "dev-team@company.com"
> 
> resources:
>   jobs:
>     daily_etl:
>       name: "Sales ETL - ${var.catalog}"
>       tasks:
>         - task_key: ingest
>           notebook_task:
>             notebook_path: ./src/ingest.py
>             base_parameters:
>               target_catalog: ${var.catalog}
>       email_notifications:
>         on_failure:
>           - ${var.notification_email}
> ```
> 
> **What does `${var.catalog}` resolve to by default?**
> 
> - A. The literal string "${var.catalog}"
> - B. "dev_catalog" (the default value defined in variables section)
> - C. Empty string
> - D. Error — variables must be provided at deploy time

**Answer: B**

`${var.name}` = variable reference. Resolves to `default` value unless overridden by target.

---

### 5B.4 — Target-specific overrides

> **Same codebase, different configs per environment:**
> 
> ```yaml
> # databricks.yml
> variables:
>   catalog:
>     default: dev_catalog
>   notification_email:
>     default: "dev-team@company.com"
> 
> targets:
>   dev:
>     workspace:
>       host: https://adb-dev.azuredatabricks.net
>     default: true    # ← default target when none specified
> 
>   staging:
>     workspace:
>       host: https://adb-staging.azuredatabricks.net
>     variables:
>       catalog: staging_catalog
>       notification_email: "staging-alerts@company.com"
> 
>   prod:
>     workspace:
>       host: https://adb-prod.azuredatabricks.net
>     variables:
>       catalog: prod_catalog
>       notification_email: "oncall-team@company.com"
>     run_as:
>       service_principal_name: "prod-etl-sp"
> ```
> 
> **When deployed with `--target prod`, what value does `${var.catalog}` resolve to?**
> 
> - A. dev_catalog
> - B. staging_catalog
> - C. prod_catalog
> - D. Error — must specify at command line

**Answer: C**

Resolution order: **Target override > Variable default**

- `--target prod` → look in `targets.prod.variables.catalog` → "prod_catalog"
- If not in target → fall back to `variables.catalog.default` → "dev_catalog"

---

### 5B.5 — Why variables matter for CI/CD

> **Without variables, what would the team have to do for multi-environment deployment?**
> 
> - A. Maintain 3 separate copies of all YAML files (one per environment)
> - B. Manually edit config files before each deployment
> - C. Use only one environment for everything
> - D. Both A and B are common anti-patterns that variables solve

**Answer: D**

Variables enable: **One codebase → multiple environments**

- Same notebooks, same logic
- Only configs differ: catalogs, warehouse IDs, email recipients, cluster sizes
- No code duplication, no manual edits

---

### 5B.6 — run_as: Service principal for production

> **In production target, `run_as: service_principal_name: "prod-etl-sp"` is configured.**
> 
> **What does this mean?**
> 
> - A. The job runs with the deploying user's identity
> - B. The job runs under a service principal identity (non-human account)
> - C. The job requires manual approval from the service principal owner
> - D. The service principal deploys the bundle

**Answer: B**

`run_as` = job execution identity:

- **Dev**: runs as the developer (their permissions)
- **Prod**: runs as service principal (dedicated non-human account with specific grants)
- Why: security (least privilege), auditability (clear ownership), no dependency on individual user accounts

---

## SUBSECTION 5C — Deploy Automation Bundles Across Environments

---

### 5C.1 — Deployment workflow

> **Standard CI/CD pipeline for Automation Bundles:**
> 
> ```
> Developer                    CI/CD Pipeline              Environments
> ─────────                    ─────────────              ────────────
> 1. Code change               
> 2. Commit & Push ──────────→ 3. CI triggered
>                              4. databricks bundle validate
>                              5. Run tests
>                              6. databricks bundle deploy --target staging
>                              7. Integration tests on staging
>                              8. Manual approval gate
>                              9. databricks bundle deploy --target prod ──→ PROD live
> ```
> 
> **Which step verifies YAML syntax and resource references WITHOUT deploying?**
> 
> - A. `databricks bundle deploy --dry-run`
> - B. `databricks bundle validate`
> - C. `databricks bundle test`
> - D. `databricks bundle check`

**Answer: B**

`validate` = parse YAML, resolve variables, check references → report errors. No deployment, no cost.

---

### 5C.2 — What gets deployed

> **When `databricks bundle deploy --target prod` runs, what happens on the target workspace?**
> 
> - A. Only YAML files are uploaded
> - B. Notebooks/code are synced AND workspace resources (jobs, pipelines) are created/updated
> - C. Only jobs are created; notebooks must be uploaded separately
> - D. A Docker container is launched in the workspace

**Answer: B**

Deploy = two actions:

1. **Sync files**: notebooks, Python scripts, SQL files → uploaded to workspace path
2. **Create/update resources**: Jobs, Pipelines, Clusters → created or updated via API

Result: workspace has runnable jobs pointing to uploaded notebooks.

---

### 5C.3 — Promoting same code across environments

> **Key principle: SAME code, DIFFERENT config.**
> 
> ```
> Bundle deployed to dev:
>   - Job reads from dev_catalog.bronze.orders
>   - Writes to dev_catalog.silver.orders
>   - Sends alerts to dev-team@company.com
>   - Uses small cluster (2 workers)
> 
> SAME bundle deployed to prod:
>   - Job reads from prod_catalog.bronze.orders
>   - Writes to prod_catalog.silver.orders
>   - Sends alerts to oncall-team@company.com
>   - Uses large cluster (10 workers)
> ```
> 
> **How does the notebook code reference the correct catalog without hardcoding?**
> 
> ```python
> # In notebook (src/ingest.py):
> catalog = dbutils.widgets.get("target_catalog")  # passed from job parameter
> spark.sql(f"USE CATALOG {catalog}")
> df = spark.table("bronze.orders")  # resolves to correct catalog
> ```
> 
> **The job passes `target_catalog = ${var.catalog}` which resolves per target.**

---

### 5C.4 — Bundle destroy

> **Engineer finished testing in staging and wants to clean up all deployed resources.**
> 
> **Which command removes all bundle resources from a target workspace?**
> 
> - A. `databricks bundle destroy --target staging`
> - B. `databricks bundle undeploy --target staging`
> - C. `databricks bundle delete --target staging`
> - D. Manual deletion through UI only

**Answer: A**

`destroy` = remove all resources (jobs, pipelines, uploaded files) created by this bundle from target workspace. Clean teardown.

---

### 5C.5 — Bundle state management

> **How does the bundle know what was previously deployed (to update vs create)?**
> 
> - A. It stores state in `.databricks/bundle/` directory locally and in the workspace
> - B. It queries all workspace resources and matches by name
> - C. It has no state — always creates new resources
> - D. State is stored in Unity Catalog

**Answer: A**

Bundle state:

- **Local**: `.databricks/bundle/` directory (tracked in `.gitignore` usually)
- **Remote**: state file in workspace (under bundle deploy path)
- Enables: update existing resources (not duplicate), detect drift, clean destroy

---

## SUBSECTION 5D — Databricks CLI for CI/CD

---

### 5D.1 — CLI commands for bundles

> **Match each CLI command to its purpose:**

|Command|Purpose|
|---|---|
|`databricks bundle init`|Create new bundle project from template|
|`databricks bundle validate`|Check YAML syntax + resolve variables (no deploy)|
|`databricks bundle deploy --target X`|Deploy resources to target workspace|
|`databricks bundle run --target X job_name`|Trigger a job run on target|
|`databricks bundle destroy --target X`|Remove all deployed resources|

> **Exam question:** **CI pipeline needs to: 1) check config validity, 2) deploy to staging, 3) run the job, 4) verify results.**
> 
> **Correct sequence of CLI commands:**
> 
> - A. `validate` → `deploy --target staging` → `run --target staging daily_etl` → verify
> - B. `deploy --target staging` → `validate` → `run` → verify
> - C. `run --target staging` → `deploy` → `validate` → verify
> - D. `init` → `deploy` → `run` → `validate`

**Answer: A**

Always: validate FIRST → deploy → run. Never deploy without validation.

---

### 5D.2 — CLI authentication

> **How does the Databricks CLI authenticate in CI/CD pipelines (e.g., GitHub Actions)?**
> 
> - A. Interactive browser login each time
> - B. Service principal token or OAuth stored as CI/CD secret
> - C. Username/password in plain text
> - D. SSH key pair

**Answer: B**

CI/CD authentication:

```bash
# Option 1: Personal Access Token (for dev)
export DATABRICKS_HOST=https://adb-prod.azuredatabricks.net
export DATABRICKS_TOKEN=dapi_xxxx

# Option 2: Service Principal OAuth (recommended for CI/CD)
export DATABRICKS_HOST=https://adb-prod.azuredatabricks.net
export DATABRICKS_CLIENT_ID=xxx
export DATABRICKS_CLIENT_SECRET=yyy

# Then run:
databricks bundle validate
databricks bundle deploy --target prod
```

Best practice: Service principal + secrets stored in CI/CD platform (GitHub Secrets, Azure Key Vault).

---

### 5D.3 — CLI in GitHub Actions (example)

> **What does this CI/CD pipeline do?**
> 
> ```yaml
> # .github/workflows/deploy-prod.yml
> name: Deploy to Production
> on:
>   push:
>     branches: [main]
> 
> jobs:
>   deploy:
>     runs-on: ubuntu-latest
>     steps:
>       - uses: actions/checkout@v4
>       
>       - name: Install Databricks CLI
>         run: pip install databricks-cli
>       
>       - name: Validate bundle
>         run: databricks bundle validate
>         env:
>           DATABRICKS_HOST: ${{ secrets.PROD_HOST }}
>           DATABRICKS_TOKEN: ${{ secrets.PROD_TOKEN }}
>       
>       - name: Deploy to production
>         run: databricks bundle deploy --target prod
>         env:
>           DATABRICKS_HOST: ${{ secrets.PROD_HOST }}
>           DATABRICKS_TOKEN: ${{ secrets.PROD_TOKEN }}
> ```
> 
> **When does this pipeline run?**
> 
> - A. On every commit to any branch
> - B. Only when code is pushed/merged to `main` branch
> - C. Manually triggered
> - D. On a daily schedule

**Answer: B**

`on: push: branches: [main]` = triggers only on push to main. Typical production deployment: feature branch → PR → merge to main → auto-deploy.

---

### 5D.4 — CLI: other useful commands

> **Beyond bundles, the CLI manages workspace assets:**
> 
> ```bash
> # List jobs
> databricks jobs list
> 
> # Get job details
> databricks jobs get --job-id 12345
> 
> # Trigger job run
> databricks jobs run-now --job-id 12345
> 
> # Upload file to workspace
> databricks workspace import ./local/notebook.py /Workspace/Users/me/notebook.py
> 
> # List clusters
> databricks clusters list
> 
> # Manage secrets
> databricks secrets create-scope --scope prod-secrets
> databricks secrets put --scope prod-secrets --key api-key
> ```
> 
> **Which CLI command uploads a local notebook to the workspace?**
> 
> - A. `databricks workspace import`
> - B. `databricks notebooks upload`
> - C. `databricks fs cp`
> - D. `databricks bundle sync`

**Answer: A**

`workspace import` = upload file to workspace. `fs cp` = DBFS file operations (different).

---

### 5D.5 — Validate vs Deploy: what each checks

> **`databricks bundle validate` catches which errors?**

|Caught by `validate`|NOT caught (only at deploy/runtime)|
|---|---|
|YAML syntax errors|Insufficient permissions on target|
|Invalid variable references|Cluster type not available in region|
|Missing required fields|Network connectivity issues|
|Invalid resource configurations|Notebook code errors|
|Unresolved `${var.X}` references|Data quality issues|

> **Exam question:** **Bundle has a typo in notebook path: `./src/ingestt.py` (file doesn't exist). When is this caught?**
> 
> - A. `databricks bundle validate`
> - B. `databricks bundle deploy`
> - C. `databricks bundle run` (at runtime when job tries to execute)
> - D. Depends on validation strictness settings

**Answer: A**

`validate` checks file references and reports missing files. This is a key benefit — catch errors before deploying.

---

### 5D.6 — Full CI/CD lifecycle

> **Complete lifecycle of a code change:**
> 
> ```
> 1. Developer creates feature branch in Databricks Repos
> 2. Develops and tests code interactively in dev workspace
> 3. Commits and pushes to Git
> 4. Creates Pull Request → team reviews
> 5. PR merged to main
> 6. CI/CD pipeline triggered:
>    a. databricks bundle validate
>    b. databricks bundle deploy --target staging
>    c. databricks bundle run --target staging (integration test)
>    d. Results verified (automated or manual)
>    e. databricks bundle deploy --target prod
> 7. Production job now runs on schedule/trigger
> ```
> 
> **At which step does production deployment happen?**
> 
> - A. Step 3 (on push)
> - B. Step 5 (on merge to main)
> - C. Step 6e (after CI/CD validation passes)
> - D. Step 7 (when job runs)

**Answer: C**

Deployment (creating/updating prod resources) = Step 6e. Job RUNNING (processing data) = Step 7. These are distinct — deploy ≠ run.

---

## GOTCHAS — Section 5

---

**Gotcha #1: Merge CANNOT be done in Databricks Repos**

- Branch, commit, push = ✓ in Databricks
- Merge, conflict resolution, rebase = must use external Git tool
- Most common exam trap in this section

**Gotcha #2: Commit ≠ Push**

- Commit = local snapshot (saved in workspace only)
- Push = upload to remote Git repo
- Forgetting to push = teammates don't see changes

**Gotcha #3: Switching branches changes workspace files instantly**

- No copy — workspace shows ONE branch at a time
- Unsaved changes may be lost when switching!
- Always commit before switching branches

**Gotcha #4: `validate` doesn't deploy anything**

- Zero cost, zero side effects
- Only checks syntax + references
- Always run before deploy

**Gotcha #5: `deploy` doesn't run the job**

- Deploy = create/update resources on workspace
- Run = trigger actual job execution
- Separate commands: `deploy` then `run`

**Gotcha #6: `destroy` is irreversible**

- Deletes all resources deployed by the bundle
- No confirmation by default in CI/CD (be careful!)
- Won't delete data in tables — only jobs/pipelines/uploaded files

**Gotcha #7: Variables resolve at DEPLOY time, not runtime**

- `${var.catalog}` becomes literal value "prod_catalog" when deployed
- Cannot change at runtime without redeploying
- For runtime parameters: use job parameters + widgets instead

**Gotcha #8: Target `default: true` means "used when no --target specified"**

- `databricks bundle deploy` (no flag) → uses default target
- Best practice: dev = default, require explicit `--target prod` for production

**Gotcha #9: Service Principal for production**

- Dev: okay to run as user identity
- Prod: should ALWAYS use service principal (`run_as`)
- Reason: user leaving company = broken jobs. SP = permanent.

**Gotcha #10: Bundle state in `.databricks/` should be gitignored**

- Local state = `.databricks/bundle/` directory
- Contains deployment metadata (resource IDs, workspace paths)
- Environment-specific → shouldn't be committed to Git

---

## CHEATSHEET — Section 5

| GIT INTEGRATION (REPOS) |
|---| 
| IN Databricks: |
| Clone repo ✓   Branch ✓   Commit ✓   Push ✓   Pull ✓ |
| Create PR link ✓   View history ✓ |
| NOT in Databricks (external only): |
| Merge ✗   Resolve conflicts ✗   Rebase ✗   Reset ✗ |
| PR review/approve ✗ |
| Best practice workflow: |
| feature branch → develop → commit → push → PR → merge main |

| AUTOMATION BUNDLES |
|---| 
| Formerly: Databricks Asset Bundles (DAB) |
| Now: Automation Bundles / Declarative Automation Bundles |
| Key file: databricks.yml (REQUIRED) |
| Structure: |
| databricks.yml ← config + variables + targets + resources |
| resources/     ← job/pipeline YAML definitions |
| src/           ← notebooks, Python files, SQL |
| Variables: |
| Define:  variables: { catalog: { default: "dev_catalog" } } |
| Use:     ${var.catalog} |
| Override: targets.prod.variables.catalog: "prod_catalog" |
| Resolve: at DEPLOY time (not runtime) |
| Targets: |
| dev:     default: true, workspace: host_dev |
| staging: variables: {catalog: staging_cat} |
| prod:    variables: {catalog: prod_cat}, run_as: SP |

| DATABRICKS CLI |
|---| 
| Bundle commands: |
| databricks bundle init          → create new project |
| databricks bundle validate      → check syntax (NO deploy) |
| databricks bundle deploy -t X   → deploy to target X |
| databricks bundle run -t X job  → trigger job run |
| databricks bundle destroy -t X  → remove all resources |
| CI/CD order: validate → deploy → run (never skip validate) |
| Authentication (CI/CD): |
| DATABRICKS_HOST + DATABRICKS_TOKEN (PAT) |
| or DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET (SP) |
| Store in CI secrets (GitHub Secrets, Azure Key Vault) |
| Other useful: |
| databricks jobs list/get/run-now |
| databricks workspace import |
| databricks secrets create-scope/put |

| CI/CD LIFECYCLE |
|---| 
| Developer flow: |
| 1. Branch (in Repos) |
| 2. Develop & test interactively |
| 3. Commit & Push |
| 4. Create PR (link from Databricks → GitHub) |
| 5. Review & Merge (in GitHub) |
| CI/CD pipeline (automated): |
| 1. Triggered on merge to main |
| 2. validate (catch errors early) |
| 3. deploy --target staging (test environment) |
| 4. run integration tests |
| 5. deploy --target prod (production) |
| Key principles: |
| • Same code, different config (via variables/targets) |
| • Never edit prod directly — always through CI/CD |
| • Service principal for prod (not user identity) |
| • validate before every deploy |

| VARIABLE RESOLUTION |
|---| 
| Priority (highest wins): |
| 1. CLI flag: --var="catalog=override_catalog" |
| 2. Target-specific override: targets.prod.variables.catalog |
| 3. Variable default: variables.catalog.default |
| Example: |
| databricks bundle deploy --target prod |
| → ${var.catalog} = targets.prod.variables.catalog |
| → "prod_catalog" |
| databricks bundle deploy --target prod --var="catalog=test" |
| → ${var.catalog} = CLI override |
| → "test" (CLI wins over target config) |


---

**Mnemonics Section 5:**

- **Repos can't MERGE** — remember "M for Missing in Databricks"
- **CLI order = VDR** — Validate, Deploy, Run (never skip V)
- **Variables resolve at DEPLOY, not RUN** — bundle is "baked" when deployed
- **Target override > Default** — specific beats general
- **Prod = Service Principal** — never user identity in production
- **commit ≠ push** — commit = local, push = remote (two steps!)
- **`destroy` = nuclear** — removes all bundle resources from workspace
- **`.databricks/` = gitignore** — state is environment-specific, not shared
- **DAB is now "Automation Bundles"** — same thing, new name on exam