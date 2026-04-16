from dagster import define_asset_job, AssetSelection

daily_pipeline_job = define_asset_job(
    name="daily_pipeline",
    selection=AssetSelection.all(),
)
