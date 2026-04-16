from dagster import Definitions, load_assets_from_modules
from nordhem_pipelines import assets
from nordhem_pipelines.jobs import daily_pipeline_job
from nordhem_pipelines.schedules import daily_schedule
from nordhem_pipelines.resources import PostgresResource, MinioResource
import os

all_assets = load_assets_from_modules([assets])

defs = Definitions(
    assets=all_assets,
    jobs=[daily_pipeline_job],
    schedules=[daily_schedule],
    resources={
        "postgres": PostgresResource(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            user=os.getenv("POSTGRES_USER", "nordhem"),
            password=os.getenv("POSTGRES_PASSWORD", "nordhem_secret"),
            database=os.getenv("POSTGRES_DB", "nordhem_source"),
        ),
        "minio": MinioResource(
            endpoint=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            access_key=os.getenv("MINIO_ACCESS_KEY", "nordhem"),
            secret_key=os.getenv("MINIO_SECRET_KEY", "nordhem_secret"),
            bucket=os.getenv("MINIO_BUCKET", "nordhem-lake"),
        ),
    },
)
