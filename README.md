# DataHub Metadata-Aware Code Gen Agent

An AI-powered data engineering agent that reads real-time table schemas, security tags, column types, and lineage graphs from DataHub to automatically generate production-ready pipeline bundles (Apache Airflow DAGs, dbt models, and data quality tests) directly onto Git feature branches.

---

## Overview

Hand-written data pipelines often break due to schema drift, unhandled PII compliance violations, and undetected downstream breaking changes. 

The **Metadata-Aware Code Generation Agent** bridges data governance platforms and automated CI/CD workflows. By querying DataHub prior to code generation, the agent inspects live structural schemas, security classifications, and lineage relationships to build fully compliant, validated multi-artifact code bundles on the first try.

---

## Key Features

* **Automated Governance and PII Masking:** Detects `PII` tags on sensitive columns (e.g., `customer_email`) via DataHub and automatically injects cryptographic `SHA256` hashing functions into generated SQL transformation models.
* **Multi-Artifact Production Bundles:** Rather than outputting single scripts, the agent generates cohesive pipeline bundles:
  * **Orchestration:** `dags/orders_ingestion_dag.py` (Apache Airflow DAG)
  * **Transformation:** `models/stg_orders.sql` (dbt SQL transformation model)
  * **Data Quality:** `models/schema.yml` (dbt data quality assertions enforcing `not_null` and `unique` rules based on DataHub primary keys)
* **Lineage-Aware Impact Analysis:** Traces DataHub lineage graphs to automatically output affected downstream assets (such as Looker dashboards and Snowflake analytics tables) inside the Pull Request summary.
* **Automated Git Workspace Integration:** Handles feature branch creation, multi-file workspace writes, and automated commits programmatically.
* **Resilient Execution:** Built with exponential backoff retry mechanisms to withstand API rate limits and network latency.

---

## Repository Structure

```text
datahub-metadata-agent/
├── dags/
│   └── orders_ingestion_dag.py    # Generated Airflow DAG
├── models/
│   ├── stg_orders.sql             # Generated dbt SQL model with PII hashing
│   └── schema.yml                 # Generated dbt quality assertions
├── sample_artifacts/              # Sample generated outputs for demonstration
├── .gitignore                     # Git tracking exclusions
├── git_automation.py              # Main agent execution script
├── requirements.txt               # Python package dependencies
└── README.md                      # Project documentation