import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
import boto3
import io
from dagster import asset, get_dagster_logger
from sqlalchemy import text, inspect
from nordhem_pipelines.resources import PostgresResource, MinioResource

BRONZE_TABLES = [
    ("reference", "diagnoses"),
    ("reference", "procedure_codes"),
    ("reference", "plan_types"),
    ("reference", "providers"),
    ("operational", "tenants"),
    ("operational", "employers"),
    ("operational", "members"),
    ("operational", "member_contact"),
    ("operational", "member_status_history"),
    ("operational", "plans"),
    ("operational", "policies"),
    ("operational", "provider_networks"),
    ("operational", "enrollments"),
    ("operational", "claims"),
    ("operational", "claim_lines"),
]


@asset(deps=["ingest_synthea"])
def platform_refresh(postgres: PostgresResource, minio: MinioResource) -> None:
    """Full reload of all nordhem_source tables → MinIO as Parquet files in the bronze layer.
    Overwrites on every run — idempotent.
    """
    log = get_dagster_logger()
    engine = postgres.get_engine()
    s3 = minio.get_client()

    for schema, table in BRONZE_TABLES:
        with engine.connect() as conn:
            df = pd.read_sql(
                text(f"SELECT * FROM {schema}.{table}"),
                conn
            )

        if df.empty:
            log.info(f"Skipping {schema}.{table} — no rows")
            continue

        # Convert UUID columns to string for Parquet compatibility
        for col in df.columns:
            if df[col].dtype == object:
                df[col] = df[col].astype(str)

        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)

        key = f"bronze/{schema}/{table}/data.parquet"
        s3.put_object(Bucket=minio.bucket, Key=key, Body=buffer.getvalue())
        log.info(f"Wrote {len(df)} rows → s3://{minio.bucket}/{key}")

    log.info("platform_refresh complete")
