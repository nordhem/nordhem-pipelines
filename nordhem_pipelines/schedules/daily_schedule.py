from dagster import ScheduleDefinition
from nordhem_pipelines.jobs import daily_pipeline_job

daily_schedule = ScheduleDefinition(
    job=daily_pipeline_job,
    cron_schedule="0 2 * * *",  # 2am daily
)
