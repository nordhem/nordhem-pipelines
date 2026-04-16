# nordhem-pipelines

Dagster pipelines for the Nordhem Data Platform. Ingests Synthea synthetic data into PostgreSQL and refreshes the MinIO data lake.

## Assets

| Asset | Depends On | Purpose |
|---|---|---|
| `generate_synthetic_employers` | — | Creates tenants, employers, policies in Postgres using faker (fixed seed) |
| `ingest_synthea` | `generate_synthetic_employers` | Loads Synthea CSVs into `nordhem_source` — idempotent upserts |
| `platform_refresh` | `ingest_synthea` | Full reload of all Postgres tables → MinIO bronze layer as Parquet |
| `dbt_transforms` | `platform_refresh` | Placeholder — triggers dbt via Trino (Phase 5) |

All assets are fully idempotent — safe to re-run any number of times.

## Quick Start

```bash
# 1. Copy environment variables
cp .env.example .env

# 2. Install dependencies (Python 3.12 managed by uv)
uv sync

# 3. Generate Synthea data (one-time)
bash synthea/generate.sh

# 4. Start the Dagster UI
uv run dagster dev -m nordhem_pipelines
```

Dagster UI will be available at http://localhost:3000

## Synthea

The Synthea jar is not committed (192MB). Download it before running:

```bash
cd synthea
wget https://github.com/synthetichealth/synthea/releases/latest/download/synthea-with-dependencies.jar
bash generate.sh
```

Generated CSVs land in `synthea/output/csv/` — gitignored.

## Prerequisites

- Docker running with `nordhem-infra` services healthy (`docker-compose up -d` in `nordhem-infra`)
- Java 21+ installed (for Synthea)
- `uv` installed

## Part of the Nordhem Platform

| Repo | Purpose |
|---|---|
| [nordhem-infra](https://github.com/nordhem/nordhem-infra) | Docker Compose infrastructure |
| [nordhem-pipelines](https://github.com/nordhem/nordhem-pipelines) | This repo |
| [nordhem-transforms](https://github.com/nordhem/nordhem-transforms) | dbt models |
| [nordhem-dashboards](https://github.com/nordhem/nordhem-dashboards) | Superset dashboards |
| [nordhem-docs](https://github.com/nordhem/nordhem-docs) | Architecture docs |
