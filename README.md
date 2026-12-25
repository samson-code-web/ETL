Production-Grade AWS Data Lakehouse & ETL Pipeline (NASA NEO API)

A resilient, event-driven Extract, Transform, Load (ETL) and serverless analytics pipeline engineered to ingest Near-Earth Object (NEO) telemetry from the NASA API, flatten nested JSON payloads with Polars, retrieve credentials dynamically via AWS Secrets Manager, persist Hive-partitioned Parquet files to an Amazon S3 data lake, automatically catalog new partitions via AWS Lambda + AWS Glue + Amazon Athena, and visualize live insights in Metabase.
Containerized with Docker Compose, orchestrated via Prefect 3, and validated on every push and Pull Request through GitHub Actions CI/CD. AWS IAM OIDC is used only by the main-branch live integration job.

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
AWS Glue Catalog + Athena ◀── Metabase BI

1. Secret Resolution: On flow startup, `main.py` queries AWS Secrets Manager (`nasa-api-key`) with retry handling, then passes the API key to the extraction task.
2. Dynamic Window Extraction: Computes a rolling 7-day date window at runtime (now - timedelta(days=7) to now)—while supporting custom `start_date` / `end_date` overrides for historical backfills—and fetches telemetry via pooled `httpx.Client` sessions with strict connect/read timeouts.
3. Columnar Transformation: Flattens deeply nested JSON structures (estimated diameters, relative velocities, and miss distances across multiple units) into clean Polars DataFrames, casts date schemas, and writes to the fixed local `NASA.parquet` path, replacing the same file on subsequent runs.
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
├── test_get_api.py                      # Mocked unit tests and optional live integration test
├── Dockerfile                           # Hardened non-root Python 3.14 image
├── docker-compose.yaml                  # Multi-container stack (Prefect Server + Worker + Metabase + healthchecks)
├── prefect.yaml                         # Prefect deployment configuration and weekly cron schedule
├── requirements.txt                     # Pinned Python dependencies (including ruff & pytest)
├── .dockerignore                        # Excludes secrets, virtualenvs, and local artifacts from image
├── .gitignore                           # Repository hygiene rules for logs, caches, and Parquet outputs
├── .prefectignore                       # Prefect deployment artifact exclusion rules
└── README.md
CI/CD & Security Engineering

• Automated GitHub Actions CI (.github/workflows/ci.yml): Every push and Pull Request targeting main runs Ruff, unit tests, and a Docker image build; live AWS/NASA integration tests run only on pushes to main.
• Protected main Branch: Branch protection rules require changes to go through a Pull Request and pass test-and-build before merging into main.
• Keyless AWS OIDC Federation: As configured externally, the AWS role trusts your GitHub robot from only the two approved repositories. This workflow requests OIDC credentials only on pushes to `main`; keep the external trust policy's `aud` restricted to `sts.amazonaws.com` and its `sub` constrained to the approved repository/ref identities.
• Container Hardening: The Dockerfile runs under a dedicated non-root user (samson:etlgroup, UID/GID 1000) with `PYTHONUNBUFFERED=1`. Compose binds the Prefect and Metabase ports to localhost and mounts the host AWS profile read-only; read-only mounting prevents changes to the credential files but does not prevent the container from using them.

Getting Started (Docker Compose)


1. Prerequisites

• Docker & Docker Compose installed
• An AWS CLI profile named `samson-etl` configured locally with `secretsmanager:GetSecretValue` access for `nasa-api-key` and `s3:PutObject` access for the intended bucket/prefix
• A secret named nasa-api-key stored in AWS Secrets Manager ({"api-key": "YOUR_NASA_KEY"})
• AWS Glue table nasa_db.neo_events pointing to s3://samson-first-etl-bucket-2026/first/ (partitioned by date STRING) and S3 event trigger wired to register-nasa-athena-partition Lambda

2. Launch the Full Stack (Prefect + Worker + Metabase)

Build and start all services with healthcheck gating:
docker compose up --build -d
• Prefect UI: Open http://localhost:4200 to monitor flow runs, logs, and schedules (scheduled every Monday at 03:30 AM America/Toronto in prefect.yaml).
• Metabase BI: Open http://localhost:3000 to query nasa_db.neo_events via Amazon Athena and explore interactive NEO dashboards.

3. Run the Test Suite Locally

Run the unit tests inside a clean container (the live AWS/NASA integration test is skipped unless explicitly enabled):
docker build -t etl-image .
docker run --rm -v ~/.aws:/home/samson/.aws:ro -e AWS_PROFILE=samson-etl etl-image

To run the live integration test, add `-e RUN_AWS_INTEGRATION_TESTS=1` to the `docker run` command and use an AWS profile with the required Secrets Manager permissions.