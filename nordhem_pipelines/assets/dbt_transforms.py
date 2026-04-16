from dagster import asset, get_dagster_logger


@asset(deps=["platform_refresh"])
def dbt_transforms() -> None:
    """Placeholder — triggers dbt runs via Trino (bronze → silver → gold).
    Implemented in Phase 5 alongside nordhem-transforms.
    """
    log = get_dagster_logger()
    log.info("dbt_transforms placeholder — not yet implemented")
