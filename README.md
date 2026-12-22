Production-Grade AWS Data Lakehouse & ETL Pipeline (NASA NEO API)

A resilient, event-driven Extract, Transform, Load (ETL) and serverless analytics pipeline engineered to ingest Near-Earth Object (NEO) telemetry from the NASA API, flatten nested JSON payloads with Polars, retrieve credentials dynamically via AWS Secrets Manager, persist Hive-partitioned Parquet files to an Amazon S3 data lake, automatically catalog new partitions via AWS Lambda + AWS Glue + Amazon Athena, and visualize live insights in Metabase.
Containerized with Docker Compose, orchestrated via Prefect 3, and validated on every push and Pull Request through GitHub Actions CI/CD using keyless AWS IAM OIDC authentication and Ruff.

Architecture & Tech Stack

• Language: Python 3.14 (httpx, boto3, polars, pytest, ruff)
• Orchestration: Prefect 3.x (Self-hosted server + process worker with automated retries, backoff, healthchecks, and cron scheduling)
• Data Processing: Polars (High-performance columnar transformations, nested struct/list unnesting, and Parquet serialization)
• Cloud Data Lakehouse & Serverless Automation (AWS):
	• Amazon S3 (ca-central-1): Hive-style date-partitioned Parquet storage (first/date=YYYY-MM-DD/NASA.parquet) + Athena query result staging.
	• AWS Lambda (Event-Driven): Triggered automatically on s3:ObjectCreated:* events under first/*.parquet to extract the date= partition and execute ALTER TABLE ... ADD IF NOT EXISTS PARTITION in Athena.
	• AWS Glue Data Catalog & Amazon Athena: Serverless metadata registry (nasa_db.neo_events) and SQL query engine with automatic partition pruning.
	• AWS Secrets Manager (us-east-2): Secure, dynamic API key retrieval with cold-start retry handling.
	• AWS IAM & OIDC: Least-privilege policies and keyless GitHub Actions federation (sts:AssumeRoleWithWebIdentity).
• Business Intelligence (BI): Metabase (Containerized self-service BI querying Amazon Athena live over S3).
• Containers & DevOps: Docker, Docker Compose (with service healthchecks), GitHub Actions CI, Branch Protection Rules, and Ruff linting.

End-to-End Pipeline & Event-Driven Flow

AWS Secrets Manager ──▶ NASA NEO REST API (7-Day Window) ──▶ Polars (Unnest & Clean) ──▶ S3 (date=YYYY-MM-DD/NASA.parquet)
▲                                                                                                │
│                                                                                    S3 Event Notification
└─── Orchestrated by Prefect 3 & Docker Compose                                                  ▼
AWS Lambda (Partition Registrar)
│
▼
AWS Glue Catalog + Athena ◀── Metabase BI1. Secret Resolution: On flow startup, main.py queries AWS Secrets Manager (nasa-api-key) with built-in retry handling to securely fetch credentials without hardcoding secrets.
2. Dynamic Window Extraction: Computes a rolling 7-day date window at runtime (now - timedelta(days=7) to now)—while supporting custom start_date / end_date overrides for historical backfills—and fetches telemetry via pooled httpx.Client sessions with strict connect/read timeouts.
3. Columnar Transformation: Flattens deeply nested JSON structures (estimated diameters, relative velocities, and miss distances across multiple units) into clean Polars DataFrames, casts date schemas, and serializes NASA.parquet.
4. Hive-Partitioned Cloud Ingestion: Uploads the Parquet artifact into a date-partitioned Amazon S3 prefix (s3://samson-first-etl-bucket-2026/first/date=YYYY-MM-DD/NASA.parquet).
5. Event-Driven Partition Registration (S3 → Lambda → Glue/Athena): An S3 event trigger (first/*.parquet) wakes up the register-nasa-athena-partition AWS Lambda function in milliseconds, extracts date=YYYY-MM-DD from the object key, and registers the new partition in AWS Glue Data Catalog via Amazon Athena.
6. Live BI Visualization (Metabase): Metabase connects directly to AwsDataCatalog (nasa_db.neo_events) in ca-central-1, enabling live SQL queries, partition pruning (WHERE date = '...'), and interactive dashboards without duplicating data.

Project Structure

├── .github/
│   └── workflows/
│       └── ci.yml                       # GitHub Actions CI (OIDC auth, Ruff, pytest, Docker build)
├── main.py                              # Core Prefect flow, dynamic date window, task retries & Secrets Manager
├── get_api.py                           # NASA API client and Polars nested JSON flattening
├── uploading_to_aws_s3_bucket.py        # S3 upload handler with boto3 and ClientError handling
├── test_get_api.py                      # Dual-layer test suite (mocked unit tests + live integration tests)
├── Dockerfile                           # Hardened non-root Python 3.14 image
├── docker-compose.yaml                  # Multi-container stack (Prefect Server + Worker + Metabase + healthchecks)
├── prefect.yaml                         # Prefect deployment configuration and daily cron schedule
├── requirements.txt                     # Pinned Python dependencies (including ruff & pytest)
├── .dockerignore                        # Excludes secrets, virtualenvs, and local artifacts from image
├── .gitignore                           # Repository hygiene rules for logs, caches, and Parquet outputs
├── .prefectignore                       # Prefect deployment artifact exclusion rules
└── README.md
CI/CD & Security Engineering

• Automated GitHub Actions CI (.github/workflows/ci.yml): Every push and Pull Request targeting main automatically runs Ruff linting (ruff check .), pytest unit & integration suites, and a full Docker image build verification.
• Protected main Branch: Branch protection rules require changes to go through a Pull Request and pass test-and-build before merging into main.
• Keyless AWS OIDC Federation: GitHub Actions authenticates to AWS via short-lived OIDC tokens (id-token: write) pinned strictly to this repository's immutable GitHub ID—eliminating long-lived AWS access keys in GitHub Secrets.
• Container Hardening: The Dockerfile runs under a dedicated non-root user (samson:etlgroup, UID/GID 1000) with PYTHONUNBUFFERED=1 and mounts host AWS profiles read-only (:ro) at runtime.

Getting Started (Docker Compose)


1. Prerequisites

• Docker & Docker Compose installed
• An AWS CLI profile (e.g., samson-etl) configured locally with permissions for secretsmanager:GetSecretValue (us-east-2) and s3:PutObject (ca-central-1)
• A secret named nasa-api-key stored in AWS Secrets Manager ({"api-key": "YOUR_NASA_KEY"})
• AWS Glue table nasa_db.neo_events pointing to s3://samson-first-etl-bucket-2026/first/ (partitioned by date STRING) and S3 event trigger wired to register-nasa-athena-partition Lambda

2. Launch the Full Stack (Prefect + Worker + Metabase)

Build and start all services with healthcheck gating:
docker compose up --build -d• Prefect UI: Open http://localhost:4200 to monitor flow runs, logs, and schedules (scheduled daily at 03:30 AM America/Toronto in prefect.yaml).
• Metabase BI: Open http://localhost:3000 to query nasa_db.neo_events via Amazon Athena and explore interactive NEO dashboards.

3. Run the Test Suite Locally

Execute unit and integration tests inside a clean container:
docker build -t etl-image .
docker run --rm -v ~/.aws:/home/samson/.aws:ro -e AWS_PROFILE=samson-etl etl-image