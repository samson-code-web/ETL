# Production-Grade AWS ETL Pipeline (NASA NEO API)

A resilient, cloud-native Extract, Transform, Load (ETL) data pipeline engineered to ingest Near Earth Object (NEO) telemetry data from the **NASA API**, flatten and structure nested JSON payloads with **Polars**, retrieve credentials dynamically via **AWS Secrets Manager**, and persist Parquet outputs to an **Amazon S3** data lake.

Containerized with **Docker Compose**, orchestrated via **Prefect 3**, and validated on every commit through **GitHub Actions CI/CD** using keyless **AWS IAM OIDC** authentication.

---

## Architecture & Tech Stack

- **Language:** Python 3.14 (`httpx`, `boto3`, `polars`, `pytest`, `ruff`)
- **Orchestration:** Prefect 3.x (Self-hosted server + process worker with automated retries, backoff, and cron scheduling)
- **Data Processing:** Polars (High-performance columnar transformations, nested struct/list unnesting, and Parquet serialization)
- **Cloud Infrastructure (AWS):**
  - **Amazon S3:** Object storage for processed columnar artifacts (`NASA.parquet`).
  - **AWS Secrets Manager:** Secure, dynamic API key retrieval with cold-start retry handling.
  - **AWS IAM & OIDC:** Least-privilege policies and keyless GitHub Actions federation (`sts:AssumeRoleWithWebIdentity`).
- **Containers & DevOps:** Docker, Docker Compose, GitHub Actions CI, and Ruff linting.

---

## Pipeline Workflow

```text
AWS Secrets Manager ──▶ NASA NEO REST API (Paginated) ──▶ Polars (Unnest & Clean) ──▶ NASA.parquet ──▶ Amazon S3
        ▲                                                                                                ▲
        └────────────────────────── Orchestrated by Prefect 3 & Docker Compose ──────────────────────────┘
```

1. **Secret Resolution:** On flow startup, the pipeline queries **AWS Secrets Manager** (`nasa-api-key`) with built-in retry handling to securely fetch credentials without hardcoding secrets.
2. **Extraction & Pagination:** Streams paginated NASA NEO feed endpoints via pooled `httpx.Client` sessions with strict connect/read timeouts and HTTP exception handling.
3. **Columnar Transformation:** Flattens deeply nested JSON structures (estimated diameters, relative velocities, and miss distances across multiple units) into clean **Polars** DataFrames, casts date schemas, and writes a local Parquet file (`NASA.parquet`).
4. **Cloud Ingestion:** Uploads the Parquet artifact directly into a scoped **Amazon S3** prefix (`s3://samson-first-etl-bucket-2026/first/NASA.parquet`).

---

## Project Structure

```text
├── .github/
│   └── workflows/
│       └── ci.yml                 # GitHub Actions CI (OIDC auth, Ruff, pytest, Docker build)
├── main.py                        # Core Prefect flow, task retries, and Secrets Manager logic
├── get_api.py                     # NASA API pagination, httpx client, and Polars flattening
├── uploading_to_s3_bucket.py      # S3 upload handler with boto3 and ClientError handling
├── test_get_api.py                # Dual-layer test suite (mocked unit tests + live integration tests)
├── Dockerfile                     # Hardened non-root Python 3.14 image
├── docker-compose.yml             # Multi-container stack (Prefect Server + Worker + healthchecks)
├── prefect.yaml                   # Prefect deployment configuration and daily cron schedule
├── requirements.txt               # Pinned Python dependencies
├── .dockerignore                  # Excludes secrets, virtualenvs, and local artifacts from image
├── .gitignore                     # Repository hygiene rules for logs, caches, and Parquet outputs
└── .prefectignore                 # Prefect deployment artifact exclusion rules
```

---

## CI/CD & Security Engineering

- **Automated GitHub Actions CI (`.github/workflows/ci.yml`):** Every push and pull request to `main` automatically runs **Ruff** linting, **pytest** unit & integration suites, and a full **Docker image build verification**.
- **Keyless AWS OIDC Federation:** GitHub Actions authenticates to AWS via short-lived OIDC tokens (`id-token: write`) scoped strictly to this repository and `main` branch—eliminating long-lived AWS access keys in GitHub Secrets.
- **Container Hardening:** The `Dockerfile` executes under a dedicated non-root user (`samson:etlgroup`, UID/GID `1000`) with `PYTHONUNBUFFERED=1` and mounts host AWS profiles read-only (`:ro`) at runtime.

---

## Getting Started (Docker Compose)

### 1. Prerequisites
- Docker & Docker Compose installed
- An AWS CLI profile (e.g., `samson-etl`) configured locally with permissions for `secretsmanager:GetSecretValue` and `s3:PutObject`
- A secret named `nasa-api-key` stored in **AWS Secrets Manager** (`{"api-key": "YOUR_NASA_KEY"}`)

### 2. Launch the Prefect Stack
Build and start the Prefect server and worker containers:

```bash
docker compose up --build -d
```

- **Prefect UI:** Open `http://localhost:4200` to monitor flow runs, logs, and schedules.
- **Automated Schedule:** Configured in `prefect.yaml` to run daily at **03:30 AM (`America/Toronto`)**.

### 3. Run the Test Suite Locally
Execute unit and integration tests inside a clean container:

```bash
docker build -t etl-image .
docker run --rm -v ~/.aws:/home/samson/.aws:ro -e AWS_PROFILE=samson-etl etl-image
```
