# Iceberg Metadata Migration — Task Runner
# Install just: https://github.com/casey/just

set dotenv-load

# ---------------------------------------------------------------------------
# Local development
# ---------------------------------------------------------------------------

# Seed Iceberg table via Lakekeeper REST catalog
seed-rest:
    docker compose -f infra/docker-compose.yml --profile rest up -d
    docker compose -f infra/docker-compose.yml --profile rest --profile seed-rest run --rm seed-rest

# Seed Iceberg table via SQLite SQL catalog
seed-sql:
    docker compose -f infra/docker-compose.yml up -d minio minio-init
    docker compose -f infra/docker-compose.yml --profile seed-sql run --rm seed-sql

# Seed Iceberg table via Hive Metastore catalog
seed-hms:
    docker compose -f infra/docker-compose.yml --profile hms up -d
    docker compose -f infra/docker-compose.yml --profile hms --profile seed-hms run --rm seed-hms

# Seed all catalog types
seed-all:
    docker compose -f infra/docker-compose.yml --profile rest --profile hms up -d
    docker compose -f infra/docker-compose.yml --profile rest --profile seed-rest run --rm seed-rest
    docker compose -f infra/docker-compose.yml --profile seed-sql run --rm seed-sql
    docker compose -f infra/docker-compose.yml --profile hms --profile seed-hms run --rm seed-hms

# ---------------------------------------------------------------------------
# Testing
# ---------------------------------------------------------------------------

# Run unit tests (fast, no Docker needed)
test:
    uv run pytest tests/ -x --ignore=tests/integration

# Run Lambda handler unit tests (fast, no Docker)
test-lambda:
    uv run pytest tests/test_lambda/ -v

# Run REST catalog local tests
test-rest:
    uv run pytest -m rest -v

# Run SQL catalog local tests
test-sql:
    uv run pytest -m sql -v

# Run HMS catalog local tests
test-hms:
    uv run pytest -m hms -v

# Run all local catalog tests
test-local:
    uv run pytest -m "rest or sql or hms" -v

# Run full AWS integration tests (requires AWS credentials in .env)
test-integration:
    uv run pytest -m integration -v

# Run only Glue ETL integration tests
test-glue:
    uv run pytest tests/integration/test_glue_verify.py -m integration -v

# Run only EMR Serverless integration tests
test-emr:
    uv run pytest tests/integration/test_emr_verify.py -m integration -v

# Run only Athena integration tests
test-athena:
    uv run pytest tests/integration/test_athena_verify.py -m integration -v

# Run only Lambda integration tests (requires deployed test Lambda + AWS creds)
test-lambda-integration:
    uv run pytest tests/integration/test_lambda_invoke.py -m integration -v

# Lambda release gate: provision sandbox, run differential-equivalence test, destroy
# Teardown runs even on test failure via shell trap.
test-lambda-release:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just tf-sandbox-destroy' EXIT
    just tf-sandbox-apply
    export SANDBOX_LAMBDA_FUNCTION_NAME=$(cd infra/terraform/sandbox && terraform output -raw sandbox_lambda_function_name)
    just lambda-build
    just lambda-push-sandbox
    uv run pytest tests/integration/test_lambda_invoke.py -m integration -v

# Apply sandbox once and run the gate test (no teardown — iterate manually, destroy with tf-sandbox-destroy)
test-lambda-release-dev:
    #!/usr/bin/env bash
    set -euo pipefail
    just tf-sandbox-apply
    export SANDBOX_LAMBDA_FUNCTION_NAME=$(cd infra/terraform/sandbox && terraform output -raw sandbox_lambda_function_name)
    just lambda-build
    just lambda-push-sandbox
    uv run pytest tests/integration/test_lambda_invoke.py -m integration -v

# Run everything
test-all:
    uv run pytest -m "rest or sql or hms or integration" -v

# ---------------------------------------------------------------------------
# Infrastructure
# ---------------------------------------------------------------------------

# Start all Docker services
infra-up:
    docker compose -f infra/docker-compose.yml --profile rest --profile hms up -d

# Stop all Docker services and remove volumes
infra-down:
    docker compose -f infra/docker-compose.yml --profile rest --profile hms down -v

# Terraform init (reads backend config from .env: TF_STATE_BUCKET, AWS_REGION)
tf-init:
    cd infra/terraform && terraform init \
        -backend-config="bucket={{env('TF_STATE_BUCKET')}}" \
        -backend-config="key=terraform/iceberg-migration.tfstate" \
        -backend-config="region={{env('AWS_REGION')}}"

# Terraform plan (reads vars from .env: AWS_TEST_BUCKET, AWS_REGION)
tf-plan:
    cd infra/terraform && terraform plan \
        -var="aws_region={{env('AWS_REGION')}}" \
        -var="s3_bucket={{env('AWS_TEST_BUCKET')}}"

# Terraform apply (reads vars from .env: AWS_TEST_BUCKET, AWS_REGION)
tf-apply:
    cd infra/terraform && terraform apply -auto-approve \
        -var="aws_region={{env('AWS_REGION')}}" \
        -var="s3_bucket={{env('AWS_TEST_BUCKET')}}"

# Terraform destroy (reads vars from .env: AWS_TEST_BUCKET, AWS_REGION)
tf-destroy:
    cd infra/terraform && terraform destroy \
        -var="aws_region={{env('AWS_REGION')}}" \
        -var="s3_bucket={{env('AWS_TEST_BUCKET')}}"

# Init the sandbox Terraform workspace (separate state from main)
tf-sandbox-init:
    cd infra/terraform/sandbox && terraform init \
        -backend-config="bucket={{env('TF_STATE_BUCKET')}}" \
        -backend-config="key=terraform/iceberg-migration-sandbox.tfstate" \
        -backend-config="region={{env('AWS_REGION')}}"

# Apply the no-egress sandbox VPC + ECR + Lambda
tf-sandbox-apply:
    cd infra/terraform/sandbox && terraform apply -auto-approve \
        -var="aws_region={{env('AWS_REGION')}}" \
        -var="s3_bucket={{env('AWS_TEST_BUCKET')}}"

# Destroy the sandbox stack (safe: never touches main stack resources)
tf-sandbox-destroy:
    cd infra/terraform/sandbox && terraform destroy -auto-approve \
        -var="aws_region={{env('AWS_REGION')}}" \
        -var="s3_bucket={{env('AWS_TEST_BUCKET')}}"

# ---------------------------------------------------------------------------
# Lambda
# ---------------------------------------------------------------------------

# Build the Lambda container image (x86_64; pass --platform on Apple Silicon)
lambda-build:
    docker build --platform linux/amd64 -t iceberg-migrate-lambda:latest .

# Push the Lambda image to ECR (requires AWS_ACCOUNT_ID + AWS_REGION in .env, and just lambda-build + just tf-apply first)
lambda-push:
    aws ecr get-login-password --region {{env('AWS_REGION')}} | docker login --username AWS --password-stdin {{env('AWS_ACCOUNT_ID')}}.dkr.ecr.{{env('AWS_REGION')}}.amazonaws.com
    docker tag iceberg-migrate-lambda:latest {{env('AWS_ACCOUNT_ID')}}.dkr.ecr.{{env('AWS_REGION')}}.amazonaws.com/iceberg-migration-lambda:latest
    docker push {{env('AWS_ACCOUNT_ID')}}.dkr.ecr.{{env('AWS_REGION')}}.amazonaws.com/iceberg-migration-lambda:latest

# Push the Lambda image to the sandbox ECR repo
lambda-push-sandbox:
    aws ecr get-login-password --region {{env('AWS_REGION')}} | docker login --username AWS --password-stdin {{env('AWS_ACCOUNT_ID')}}.dkr.ecr.{{env('AWS_REGION')}}.amazonaws.com
    docker tag iceberg-migrate-lambda:latest {{env('AWS_ACCOUNT_ID')}}.dkr.ecr.{{env('AWS_REGION')}}.amazonaws.com/iceberg-migration-sandbox:latest
    docker push {{env('AWS_ACCOUNT_ID')}}.dkr.ecr.{{env('AWS_REGION')}}.amazonaws.com/iceberg-migration-sandbox:latest

# ---------------------------------------------------------------------------
# Code quality
# ---------------------------------------------------------------------------

# Run linter
lint:
    uv run ruff check .
    uv run ruff format --check .

# Run linter with auto-fix
lint-fix:
    uv run ruff check --fix .
    uv run ruff format .

# Run type checker
typecheck:
    uv run basedpyright src/

# Run all checks (lint + typecheck + unit tests)
check:
    uv run ruff check .
    uv run ruff format --check .
    uv run basedpyright src/
    uv run pytest tests/ -x --ignore=tests/integration

# ---------------------------------------------------------------------------
# Go port (go/) + Python-vs-Go benchmark (bench/, see bench/REPORT.md)
# ---------------------------------------------------------------------------

# Build the Go CLI (Go 1.27, PGO from go/cmd/iceberg-migrate/default.pgo)
go-build:
    cd go && GOTOOLCHAIN=go1.27.2 go build -pgo=auto -o bin/iceberg-migrate ./cmd/iceberg-migrate

# Go unit tests
go-test:
    cd go && GOTOOLCHAIN=go1.27.2 go vet ./... && GOTOOLCHAIN=go1.27.2 go test ./...

# Start RustFS (S3, :9000) and Moto server (AWS emulator for Glue, :5000)
bench-up:
    docker run -d --name rustfs -p 9000:9000 -e RUSTFS_ACCESS_KEY=rustfsadmin -e RUSTFS_SECRET_KEY=rustfsadmin rustfs/rustfs:latest
    docker run -d --name moto -p 5000:5000 motoserver/moto:latest

# Stop the benchmark emulators
bench-down:
    docker rm -f rustfs moto

# Seed tables, check Python/Go output equivalence, run the benchmark
bench: go-build
    #!/usr/bin/env bash
    set -euo pipefail
    . bench/env.sh
    uv pip install -q 'pyiceberg[sql-sqlite,pyarrow]==0.11.1'
    uv run python -c "import boto3; boto3.client('glue').create_database(DatabaseInput={'Name':'bench'})" || true
    uv run python bench/seed.py small 10 10 deflate
    uv run python bench/seed.py medium_null 100 20 null
    uv run python bench/seed.py medium 100 20 deflate
    uv run python bench/seed.py medium_zstd 100 20 zstd
    uv run python bench/seed.py large 300 50 deflate
    for t in small medium_null medium medium_zstd large; do uv run python bench/compare.py $t; done
    uv run python bench/run.py 5 small medium medium_null medium_zstd large
