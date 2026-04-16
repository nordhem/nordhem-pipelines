from faker import Faker
from dagster import asset, get_dagster_logger
from sqlalchemy import text
from nordhem_pipelines.resources import PostgresResource

TENANTS = [
    {"tenant_code": "acme_health", "tenant_name": "Acme Health Corp"},
    {"tenant_code": "nordic_benefits", "tenant_name": "Nordic Benefits Group"},
    {"tenant_code": "glacier_hr", "tenant_name": "Glacier HR Solutions"},
]

SEED = 42


@asset
def generate_synthetic_employers(postgres: PostgresResource) -> None:
    """Creates tenants, employers, policies, and provider_networks in nordhem_source.
    Uses a fixed faker seed — identical output on every run. All upserts are idempotent.
    """
    log = get_dagster_logger()
    fake = Faker()
    Faker.seed(SEED)

    engine = postgres.get_engine()

    with engine.begin() as conn:
        # ── Tenants ──────────────────────────────────────────────────────────
        for t in TENANTS:
            conn.execute(text("""
                INSERT INTO operational.tenants (tenant_code, tenant_name)
                VALUES (:tenant_code, :tenant_name)
                ON CONFLICT (tenant_code) DO NOTHING
            """), t)
        log.info(f"Upserted {len(TENANTS)} tenants")

        tenant_rows = conn.execute(text(
            "SELECT tenant_id, tenant_code FROM operational.tenants WHERE tenant_code = ANY(:codes)"
        ), {"codes": [t["tenant_code"] for t in TENANTS]}).fetchall()
        tenant_map = {row.tenant_code: row.tenant_id for row in tenant_rows}

        # ── Employers — 5 per tenant ─────────────────────────────────────────
        employer_count = 0
        for tenant_code, tenant_id in tenant_map.items():
            for _ in range(5):
                conn.execute(text("""
                    INSERT INTO operational.employers
                        (tenant_id, employer_name, industry_code, employee_count, state, city, zip_code, effective_date)
                    VALUES
                        (:tenant_id, :employer_name, :industry_code, :employee_count, :state, :city, :zip_code, :effective_date)
                    ON CONFLICT DO NOTHING
                """), {
                    "tenant_id": str(tenant_id),
                    "employer_name": fake.company(),
                    "industry_code": fake.bothify(text="??##"),
                    "employee_count": fake.random_int(min=50, max=5000),
                    "state": fake.state_abbr(),
                    "city": fake.city(),
                    "zip_code": fake.zipcode(),
                    "effective_date": fake.date_between(start_date="-5y", end_date="-1y"),
                })
                employer_count += 1
        log.info(f"Inserted {employer_count} employers")

        employer_rows = conn.execute(text(
            "SELECT employer_id, tenant_id FROM operational.employers"
        )).fetchall()

        # ── Plans — fetch from plans table (populated by ingest_synthea) ─────
        # Provider networks and policies are linked after ingest_synthea runs.
        # This asset only seeds tenants and employers.

    log.info("generate_synthetic_employers complete")
