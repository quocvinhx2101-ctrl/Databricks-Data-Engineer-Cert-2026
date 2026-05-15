## Sections REMOVED from the new exam (May 4, 2026) compared to the old exam (Nov 30, 2025):

**Completely removed:**
* **Delta Sharing** — old exam asked for details (advantages, limitations, cross-cloud cost, recipient types). The new exam no longer has this as a separate objective.
* **Lakehouse Federation** — the concept of querying external data sources without copying. Completely removed.
* **Databricks Connect** — connecting a local IDE to a Databricks cluster. No longer in scope.
* **Notebook functionality** — old exam had a separate section on magic commands, widgets, revision history. The new exam does not separate this.

**Reduced weight (no longer a separate objective):**
* **Audit logs** — old exam asked how to use audit logs for monitoring. New exam does not explicitly list this.
* **Lineage** — old exam asked about column-level lineage, upstream/downstream. New exam does not mention it.
* **Medallion Architecture** — old exam explicitly named it. New exam still uses bronze/silver/gold concepts but does not ask for the definition of medallion.
* **Structured Streaming details** — old exam asked deeply about watermark, output modes. New exam only focuses on Auto Loader + triggers.

**Summary:** The new exam removes "nice to know" sections (Delta Sharing, Federation, Connect) and replaces them with **more hands-on, practical** sections (CI/CD, ABAC, Liquid Clustering, data-driven triggers, conditional tasks).


*Used Read Asset By Id, Execute Code, Fetch Omitted Content*

Based on the number of objectives (sub-bullets) in the PDF, here is my analysis:

## Estimated Distribution (45 questions / 33 objectives)

| Section | Objectives | Estimated Questions | Weight |
| --- | --- | --- | --- |
| 1. Databricks Platform | 2 | ~3 questions | **~7%** |
| 2. Data Ingestion & Loading | **7** | **~9-10 questions** | **~20-22%** ⭐ |
| 3. Transformation & Modeling | **7** | **~9-10 questions** | **~20-22%** ⭐ |
| 4. Lakeflow Jobs | 4 | ~5-6 questions | ~12-13% |
| 5. CI/CD | 4 | ~5-6 questions | ~12-13% |
| 6. Troubleshooting & Optimization | 5 | ~6-7 questions | ~14-15% |
| 7. Governance & Security | 4 | ~5-6 questions | ~12-13% |

## Analysis:

**⭐ Section 2 + 3 make up nearly HALF the exam (~40-44%)** — this is clearly the biggest focus. Each section has 7 objectives, the most in the entire exam.

**Section 6 ranks 3rd** — 5 objectives, including Spark UI (hard) + Liquid Clustering (new) + OOM diagnosis. This is the "sorting" section between pass and fail.

**Section 1 is the lightest** — only 2 objectives, foundational nature. Few questions but easy points.

## Study Strategy:

1. **Must be solid:** Section 2 + 3 (mastery = ~20 correct questions/45)
2. **Must understand deeply:** Section 6 (Spark UI, OOM, Liquid Clustering — easy to get wrong without practice)
3. **Memorize patterns:** Section 4, 5, 7 (theoretical nature, remembering patterns is enough)
4. **Get free points:** Section 1 (easy, few questions, don't lose points here)

Also notable: the **Recommended Training** section lists 5 courses — including Lakeflow Connect, Lakeflow Jobs, SDP, DevOps Essentials, and Unity Catalog. This confirms that Ingestion + Jobs + CI/CD + Governance are the main pillars.


## New names
This is the service renaming table in the new format (May 2026):

| OLD Name | NEW Name | Nature |
| --- | --- | --- |
| Databricks Asset Bundles (DAB) | **Automation Bundles** / Declarative Automation Bundles | YAML-based IaC deploy jobs/pipelines |
| Delta Live Tables (DLT) | **Lakeflow Spark Declarative Pipelines (SDP)** | ETL pipeline framework (streaming tables, MV, expectations) |
| Workflows | **Lakeflow Jobs** | Job orchestration, scheduling, DAG tasks |
| *(completely new)* | **Lakeflow Connect** | Managed ingestion from databases + SaaS |

Basically Databricks consolidates everything related to data engineering under the **"Lakeflow"** brand:

* **Lakeflow Jobs** = run and schedule
* **Lakeflow Spark Declarative Pipelines** = write ETL pipelines
* **Lakeflow Connect** = ingest from external sources

And **Automation Bundles** = how to package + deploy everything above via CI/CD.

**Tip for exam day:** Seeing "Lakeflow" = all belong to the Data Engineering stack. Seeing "Declarative" = pipeline (because you declare WHAT not HOW). Seeing "Automation Bundle" = old DAB (YAML + CLI + multi-env deploy).